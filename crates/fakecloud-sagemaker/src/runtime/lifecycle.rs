//! Endpoint status transitions driven by the container runtime.
//!
//! `CreateEndpoint`, `UpdateEndpoint` and `UpdateEndpointWeightsAndCapacities`
//! record the new configuration and put the endpoint in `Creating` /
//! `Updating`; a detached task then converges the containers on what the
//! stored records say and settles the status:
//!
//! * success: `InService`, no `FailureReason`;
//! * a failed create: `Failed` with the `FailureReason`;
//! * a failed update of an `InService` endpoint: AWS rolls back, so the
//!   endpoint returns to `InService` on its previous configuration (still
//!   served by the previous containers, which a failed pass leaves alone) with
//!   the `FailureReason` set;
//! * a failed update of an endpoint that was already `Failed`: nothing is
//!   serving, so there is nothing to return to and it stays `Failed` on its
//!   previous configuration with the new `FailureReason`.
//!
//! One task runs per endpoint. A change that arrives while it runs marks the
//! endpoint dirty and the task converges again before settling, so the status
//! never reports `InService` for a configuration that is not yet running.
//!
//! Without a container runtime an endpoint is control-plane only: it reports
//! `InService` as soon as the record is written, and invoking it answers
//! `ServiceUnavailable`.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use parking_lot::Mutex;
use serde_json::{Map, Value};

use fakecloud_core::delivery::DeliveryBus;
use fakecloud_persistence::SnapshotHook;

use super::containers::{parse_s3_uri, EndpointRuntime, ModelArtifacts};
use super::spec::endpoint_spec;
use crate::state::{SageMakerData, SharedSageMakerState};

/// `FailureReason` is at most 1024 characters in the model.
const MAX_FAILURE_REASON: usize = 1024;

/// Reads model artifacts from fakecloud's own S3.
pub struct BusArtifacts(pub Arc<DeliveryBus>);

impl ModelArtifacts for BusArtifacts {
    fn fetch(&self, account: &str, s3_uri: &str) -> Result<Vec<u8>, String> {
        let (bucket, key) =
            parse_s3_uri(s3_uri).ok_or_else(|| format!("'{s3_uri}' is not an s3:// object URI"))?;
        self.0.get_object_from_s3(account, bucket, key)
    }
}

/// Artifacts for a service wired to no S3: every fetch fails with that reason.
struct NoArtifacts;

impl ModelArtifacts for NoArtifacts {
    fn fetch(&self, _account: &str, _s3_uri: &str) -> Result<Vec<u8>, String> {
        Err("S3 is not available to fetch model data from".to_string())
    }
}

/// What a failed update restores.
#[derive(Debug, Clone)]
pub struct Rollback {
    pub config_name: Option<Value>,
    pub variants: Option<Value>,
    /// Whether the endpoint was `Failed` before the update: it has nothing
    /// serving, so a failed update leaves it `Failed`, not `InService`.
    pub was_failed: bool,
    /// The incarnation of the endpoint this baseline belongs to
    /// ([`EndpointRuntime::incarnation`]): a baseline never carries over to an
    /// endpoint created again under the same name.
    pub incarnation: (u64, u64),
}

impl Rollback {
    /// What `endpoint` is running now.
    pub fn of(endpoint: &Value) -> Self {
        Self {
            config_name: endpoint.get("EndpointConfigName").cloned(),
            variants: endpoint.get("ProductionVariants").cloned(),
            was_failed: endpoint.get("EndpointStatus").and_then(Value::as_str) == Some("Failed"),
            incarnation: (0, 0),
        }
    }

    /// The status an endpoint returns to when its update fails.
    pub fn status(&self) -> &'static str {
        if self.was_failed {
            "Failed"
        } else {
            "InService"
        }
    }
}

#[derive(Default)]
struct Convergence {
    running: HashSet<String>,
    dirty: HashSet<String>,
}

/// The endpoint lifecycle driver.
pub struct Lifecycle {
    runtime: Arc<EndpointRuntime>,
    artifacts: Arc<dyn ModelArtifacts>,
    convergence: Mutex<Convergence>,
    /// The bus asynchronous invocations read and write S3 and notify SNS on.
    bus: Option<Arc<DeliveryBus>>,
    /// Per-endpoint permits bounding concurrent asynchronous invocations.
    async_slots: Mutex<HashMap<String, (usize, Arc<tokio::sync::Semaphore>)>>,
}

impl Lifecycle {
    pub fn new(runtime: Arc<EndpointRuntime>, bus: Option<Arc<DeliveryBus>>) -> Self {
        let artifacts: Arc<dyn ModelArtifacts> = match &bus {
            Some(bus) => Arc::new(BusArtifacts(bus.clone())),
            None => Arc::new(NoArtifacts),
        };
        Self {
            runtime,
            artifacts,
            convergence: Mutex::new(Convergence::default()),
            bus,
            async_slots: Mutex::new(HashMap::new()),
        }
    }

    pub fn bus(&self) -> Option<&Arc<DeliveryBus>> {
        self.bus.as_ref()
    }

    /// The semaphore bounding endpoint `key`'s asynchronous invocations to
    /// `permits` at once. A changed size replaces the semaphore; invocations
    /// already holding the old one finish under it.
    pub(crate) fn async_slots(&self, key: &str, permits: usize) -> Arc<tokio::sync::Semaphore> {
        let mut g = self.async_slots.lock();
        match g.get(key) {
            Some((n, s)) if *n == permits => s.clone(),
            _ => {
                let s = Arc::new(tokio::sync::Semaphore::new(permits));
                g.insert(key.to_string(), (permits, s.clone()));
                s
            }
        }
    }

    pub fn runtime(&self) -> &Arc<EndpointRuntime> {
        &self.runtime
    }

    /// Converge `name`'s containers on its stored configuration in the
    /// background. `rollback` is what a failed update restores (`None` for a
    /// create). Must not be called holding the SageMaker state lock.
    pub fn request(
        self: &Arc<Self>,
        state: &SharedSageMakerState,
        persist: Option<SnapshotHook>,
        account: &str,
        region: &str,
        name: &str,
        rollback: Option<Rollback>,
    ) {
        let key = endpoint_key(state, account, region, name);
        let rollback = rollback.map(|r| Rollback {
            incarnation: self.runtime.incarnation(&key),
            ..r
        });
        {
            let mut c = self.convergence.lock();
            if !c.running.insert(key.clone()) {
                c.dirty.insert(key);
                return;
            }
        }
        let this = self.clone();
        let state = state.clone();
        let (account, region, name) = (account.to_string(), region.to_string(), name.to_string());
        tokio::spawn(async move {
            this.run(state, persist, key, account, region, name, rollback)
                .await;
        });
    }

    #[allow(clippy::too_many_arguments)]
    async fn run(
        &self,
        state: SharedSageMakerState,
        persist: Option<SnapshotHook>,
        key: String,
        account: String,
        region: String,
        name: String,
        mut rollback: Option<Rollback>,
    ) {
        loop {
            // `None`: the endpoint was deleted while this ran. The snapshot
            // is what this pass converges on: if it succeeds it is what runs,
            // and so what a later change that fails must go back to.
            // Read before the state: a delete between the two can only make
            // this pass look stale (a needless redo), never current.
            let incarnation = self.runtime.incarnation(&key);
            let (spec, serving) = {
                let g = state.read();
                let found = g
                    .get(&account)
                    .filter(|d| d.resolve_key("Endpoint", &name).is_some());
                (
                    found.map(|d| endpoint_spec(d, &account, &region, &name)),
                    found
                        .and_then(|d| d.resolve_key("Endpoint", &name))
                        .and_then(|k| found.and_then(|d| d.get_resource("Endpoint", &k)))
                        .map(|r| Rollback {
                            was_failed: false,
                            incarnation,
                            ..Rollback::of(r)
                        }),
                )
            };
            // A baseline from before the endpoint was deleted and created
            // again is not this endpoint's.
            if rollback
                .as_ref()
                .is_some_and(|r| r.incarnation != incarnation)
            {
                rollback = None;
            }
            let Some(spec) = spec else {
                self.finish(&key);
                self.teardown_if_gone(&state, &key, &account, &name).await;
                return;
            };
            let outcome = match &spec {
                Ok(spec) => self
                    .runtime
                    .converge(&key, spec, self.artifacts.as_ref())
                    .await
                    .map_err(|e| e.to_string()),
                Err(reason) => Err(reason.clone()),
            };
            // The endpoint was deleted (and perhaps created again) while this
            // pass ran: what it started belongs to the deleted one. Remove
            // that and converge the current endpoint from scratch.
            if self.runtime.incarnation(&key) != incarnation {
                let ids = self.runtime.detach(&key);
                self.runtime.remove_ids(&ids).await;
                rollback = None;
                continue;
            }
            // A change that arrived during the pass needs another one before
            // the endpoint can report a settled status. Settling under the
            // convergence lock keeps a racing request from being overwritten.
            {
                let mut c = self.convergence.lock();
                let converged = outcome.is_ok();
                if c.dirty.remove(&key) {
                    // A later change replaces the baseline a failure returns
                    // to: when this pass worked, what it converged is running.
                    if converged {
                        rollback = serving;
                    }
                    continue;
                }
                if !self.settle(
                    &state,
                    &account,
                    &region,
                    &name,
                    &spec,
                    outcome,
                    rollback.as_ref(),
                ) {
                    // The configuration changed under the pass: converge on it.
                    if converged {
                        rollback = serving;
                    }
                    continue;
                }
                c.running.remove(&key);
            }
            if let Some(persist) = &persist {
                persist().await;
            }
            // A delete that raced the settle leaves containers behind.
            self.teardown_if_gone(&state, &key, &account, &name).await;
            return;
        }
    }

    /// Remove `key`'s containers if endpoint `name` does not exist (checked
    /// again once the endpoint's lock is held, so one created in the
    /// meantime keeps its containers).
    async fn teardown_if_gone(
        &self,
        state: &SharedSageMakerState,
        key: &str,
        account: &str,
        name: &str,
    ) {
        self.runtime
            .teardown_if(key, || {
                state
                    .read()
                    .get(account)
                    .is_none_or(|d| d.resolve_key("Endpoint", name).is_none())
            })
            .await;
    }

    fn finish(&self, key: &str) {
        let mut c = self.convergence.lock();
        c.running.remove(key);
        c.dirty.remove(key);
    }

    /// Record the outcome of a pass that converged `spec`. `false` when the
    /// stored configuration no longer matches `spec`: nothing is recorded and
    /// the caller converges again.
    #[allow(clippy::too_many_arguments)]
    fn settle(
        &self,
        state: &SharedSageMakerState,
        account: &str,
        region: &str,
        name: &str,
        spec: &Result<super::spec::EndpointSpec, String>,
        outcome: Result<(), String>,
        rollback: Option<&Rollback>,
    ) -> bool {
        let mut g = state.write();
        let Some(data) = g.get_mut(account) else {
            return true;
        };
        if endpoint_spec(data, account, region, name) != *spec {
            return false;
        }
        let Some(record) = data
            .resolve_key("Endpoint", name)
            .and_then(|k| data.get_resource_mut("Endpoint", &k))
            .and_then(Value::as_object_mut)
        else {
            return true;
        };
        match outcome {
            Ok(()) => set_status(record, "InService", None),
            Err(reason) => {
                let reason = truncate(&reason);
                match rollback {
                    Some(prev) => {
                        restore_record(record, prev);
                        set_status(record, prev.status(), Some(&reason));
                    }
                    None => set_status(record, "Failed", Some(&reason)),
                }
            }
        }
        true
    }

    /// Tear down `name`'s containers (a deleted endpoint).
    pub fn teardown(&self, key: String) {
        // Detach now, while the endpoint is known to be the deleted one: a
        // same-named endpoint created before the removal runs must keep its
        // own containers.
        self.runtime.retire(&key);
        let ids = self.runtime.detach(&key);
        let runtime = self.runtime.clone();
        tokio::spawn(async move { runtime.remove_ids(&ids).await });
    }
}

/// The key endpoint `name` is tracked under: its ARN.
pub fn endpoint_key(
    state: &SharedSageMakerState,
    account: &str,
    region: &str,
    name: &str,
) -> String {
    state
        .read()
        .get(account)
        .and_then(|d| endpoint_arn(d, name))
        .unwrap_or_else(|| crate::service::sagemaker_arn(region, account, "endpoint", name))
}

/// The ARN stored on endpoint `name`'s record.
pub fn endpoint_arn(data: &SageMakerData, name: &str) -> Option<String> {
    data.resolve_key("Endpoint", name)
        .and_then(|k| data.get_resource("Endpoint", &k))
        .and_then(|r| r.get("EndpointArn"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// Record a status (and `FailureReason`) on an endpoint.
pub fn set_status(record: &mut Map<String, Value>, status: &str, failure: Option<&str>) {
    record.insert("EndpointStatus".into(), Value::String(status.to_string()));
    record.insert("LastModifiedTime".into(), crate::service::now_epoch());
    match failure {
        Some(reason) => {
            record.insert("FailureReason".into(), Value::String(reason.to_string()));
        }
        None => {
            record.remove("FailureReason");
        }
    }
}

pub(crate) fn restore_record(record: &mut Map<String, Value>, prev: &Rollback) {
    if let Some(name) = &prev.config_name {
        record.insert("EndpointConfigName".into(), name.clone());
    }
    match &prev.variants {
        Some(v) => {
            record.insert("ProductionVariants".into(), v.clone());
        }
        None => {
            record.remove("ProductionVariants");
        }
    }
}

fn truncate(reason: &str) -> String {
    reason.chars().take(MAX_FAILURE_REASON).collect()
}

#[cfg(test)]
mod tests;
