//! Docker/Podman-backed inference containers for SageMaker endpoints.
//!
//! An endpoint runs, for each production variant, `InitialInstanceCount`
//! instances of the variant's model containers. Each container is started the
//! way SageMaker starts one: the image's entrypoint is given the argument
//! `serve`, the container listens on 8080 (`GET /ping` answers 200 once it is
//! ready, `POST /invocations` runs inference), the model's `Environment` is
//! set, and its `ModelDataUrl` artifacts are extracted into `/opt/ml/model`.
//!
//! [`EndpointRuntime::converge`] is the one bring-up path (create, update,
//! weight and capacity changes, restart recovery). It starts only what the new
//! [`EndpointSpec`] needs that is not already running, and swaps the endpoint
//! over to it once everything is ready: an update that fails leaves the
//! previous containers serving, and removes what the failed pass started.
//! Every CLI call is time-bounded, so a wedged daemon fails a bring-up
//! instead of hanging it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::process::Command;

use fakecloud_core::container_net::{output_within, HostNetworking};

use super::spec::CONTAINER_PORT;
use super::spec::{ContainerSpec, DeployedVariant, EndpointSpec, ModelData, VariantSpec};

/// Env var that disables the backend (control-plane-only endpoints), e.g. for
/// the terraform-provider acceptance harness, which asserts response formats.
pub const DISABLE_ENV: &str = "FAKECLOUD_SAGEMAKER_DISABLE_BACKEND";

/// Whether [`DISABLE_ENV`] asks for control-plane-only endpoints.
pub fn backend_disabled() -> bool {
    std::env::var(DISABLE_ENV).is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

/// Budget for a container-CLI call that only touches the local daemon.
const CLI_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a freshly started container gets to answer `GET /ping`. SageMaker
/// itself allows a container eight minutes to pass its health check.
const READY_TIMEOUT: Duration = Duration::from_secs(300);
/// How long [`EndpointRuntime::stop_all`] waits for in-flight bring-ups to
/// remove their own containers.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(3);
/// Where a model's artifacts are extracted inside the container.
const MODEL_DIR: &str = "/opt/ml/model";

/// Why an endpoint could not be brought up: the reason it reports as its
/// `FailureReason`.
#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    #[error("{0}")]
    Failed(String),
}

fn failed(msg: impl Into<String>) -> RuntimeError {
    RuntimeError::Failed(msg.into())
}

/// Where the model artifacts of an `s3://` URI are read from.
pub trait ModelArtifacts: Send + Sync {
    /// The object `s3_uri` names, read as `account`.
    fn fetch(&self, account: &str, s3_uri: &str) -> Result<Vec<u8>, String>;
}

/// Split `s3://bucket/key` into its bucket and key.
pub fn parse_s3_uri(uri: &str) -> Option<(&str, &str)> {
    let rest = uri.strip_prefix("s3://")?;
    let (bucket, key) = rest.split_once('/')?;
    (!bucket.is_empty() && !key.is_empty()).then_some((bucket, key))
}

/// One running container.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunningContainer {
    pub id: String,
    /// The container's `ContainerHostname`.
    pub hostname: Option<String>,
    /// Where fakecloud reaches the published inference port.
    pub host: String,
    pub port: u16,
}

/// One instance of a variant: a container per model container.
pub type Instance = Vec<RunningContainer>;

/// A variant as it runs now.
#[derive(Debug, Clone)]
pub struct VariantView {
    pub name: String,
    pub weight: f64,
    pub serial: bool,
    pub instances: Vec<Instance>,
}

#[derive(Debug, Clone)]
struct TrackedVariant {
    spec: VariantSpec,
    weight: f64,
    instances: Vec<Instance>,
}

/// Docker/Podman-backed endpoint runtime. Endpoints are keyed by endpoint ARN.
#[derive(Debug, Clone)]
pub struct EndpointRuntime {
    cli: String,
    net: HostNetworking,
    /// `fakecloud-<pid>`: the ownership label the startup reaper uses.
    instance_id: String,
    /// Random per-process id: shutdown's reap matches this, never the pid
    /// label, which two containerized fakecloud processes can share.
    owner_id: String,
    http: reqwest::Client,
    /// The port fakecloud's own server listens on, for ECR pulls.
    server_port: u16,
    registry_host: String,
    docker_config: Option<Arc<tempfile::TempDir>>,
    endpoints: Arc<Mutex<HashMap<String, Vec<TrackedVariant>>>>,
    /// Endpoints with a bring-up in flight.
    inflight: Arc<Mutex<HashMap<String, usize>>>,
    locks: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    closed: Arc<AtomicBool>,
    /// Per-endpoint count of deletions, and a count of resets: together the
    /// incarnation of an endpoint key. A convergence pass that started under
    /// an earlier one converged a deleted endpoint.
    generations: Arc<Mutex<HashMap<String, u64>>>,
    resets: Arc<std::sync::atomic::AtomicU64>,
    /// Resets of a single account, by account id.
    account_resets: Arc<Mutex<HashMap<String, u64>>>,
}

impl EndpointRuntime {
    /// The runtime, or `None` when no container CLI answers or the backend is
    /// disabled via [`DISABLE_ENV`]. Endpoints then stay control-plane only.
    /// `server_port` is the port the main fakecloud server bound to, needed to
    /// resolve ECR image URIs against the local registry.
    pub fn new(server_port: u16) -> Option<Self> {
        if backend_disabled() {
            return None;
        }
        let cli = fakecloud_core::container_net::detect_container_cli()?;
        let net = HostNetworking::detect(&cli);
        Self::with_cli(cli, net, server_port)
    }

    pub(crate) fn with_cli(cli: String, net: HostNetworking, server_port: u16) -> Option<Self> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .ok()?;
        let registry_host = fakecloud_core::container_net::ecr_registry_host(&cli);
        Some(Self {
            cli,
            net,
            instance_id: format!("fakecloud-{}", std::process::id()),
            owner_id: uuid::Uuid::new_v4().simple().to_string(),
            http,
            server_port,
            registry_host,
            docker_config: local_registry_docker_config(server_port).map(Arc::new),
            endpoints: Arc::new(Mutex::new(HashMap::new())),
            inflight: Arc::new(Mutex::new(HashMap::new())),
            locks: Arc::new(Mutex::new(HashMap::new())),
            closed: Arc::new(AtomicBool::new(false)),
            generations: Arc::new(Mutex::new(HashMap::new())),
            resets: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            account_resets: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// A runtime that already tracks `variants` for endpoint `key`, with no
    /// container engine behind it.
    #[cfg(test)]
    pub(crate) fn for_tests(key: &str, variants: Vec<VariantView>) -> Self {
        let net = HostNetworking {
            host_alias: "host.docker.internal".into(),
            add_host_arg: None,
            sibling_host: "127.0.0.1".into(),
        };
        let rt = Self::with_cli("true".into(), net, 4566).unwrap();
        let tracked = variants
            .into_iter()
            .map(|v| TrackedVariant {
                spec: VariantSpec {
                    name: v.name,
                    model_name: None,
                    containers: Vec::new(),
                    serial: v.serial,
                },
                weight: v.weight,
                instances: v.instances,
            })
            .collect();
        rt.endpoints.lock().insert(key.to_string(), tracked);
        rt
    }

    pub fn cli_name(&self) -> &str {
        &self.cli
    }

    fn lock_for(&self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.locks
            .lock()
            .entry(key.to_string())
            .or_default()
            .clone()
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// The variants of endpoint `key` as they run now, `None` when none run.
    pub fn variants(&self, key: &str) -> Option<Vec<VariantView>> {
        self.endpoints.lock().get(key).map(|vs| {
            vs.iter()
                .map(|v| VariantView {
                    name: v.spec.name.clone(),
                    weight: v.weight,
                    serial: v.spec.serial,
                    instances: v.instances.clone(),
                })
                .collect()
        })
    }

    /// The HTTP client used to talk to containers.
    pub(crate) fn http(&self) -> &reqwest::Client {
        &self.http
    }

    /// The endpoint ARNs whose containers this runtime tracks.
    pub fn tracked_endpoints(&self) -> Vec<String> {
        self.endpoints.lock().keys().cloned().collect()
    }

    /// How many instances of `variant` run on endpoint `key`.
    pub fn instance_count(&self, key: &str, variant: &str) -> usize {
        self.endpoints
            .lock()
            .get(key)
            .and_then(|vs| vs.iter().find(|v| v.spec.name == variant))
            .map_or(0, |v| v.instances.len())
    }

    /// Bring endpoint `key` in line with `spec` and wait until every container
    /// it needs answers `/ping`.
    ///
    /// A variant whose container spec is unchanged keeps the instances it
    /// has (dropping any the daemon says are gone, adding or removing to reach
    /// the new count); a variant whose spec changed, or that is new, gets new
    /// instances; a variant no longer in the spec is retired. The endpoint
    /// switches to the new set only once all of it is ready, then the retired
    /// containers are removed. On failure nothing changes for the endpoint and
    /// the containers this pass started are removed.
    pub async fn converge(
        &self,
        key: &str,
        spec: &EndpointSpec,
        artifacts: &dyn ModelArtifacts,
    ) -> Result<(), RuntimeError> {
        *self.inflight.lock().entry(key.to_string()).or_default() += 1;
        let result = self.converge_locked(key, spec, artifacts).await;
        let mut inflight = self.inflight.lock();
        if let Some(n) = inflight.get_mut(key) {
            *n -= 1;
            if *n == 0 {
                inflight.remove(key);
            }
        }
        result
    }

    async fn converge_locked(
        &self,
        key: &str,
        spec: &EndpointSpec,
        artifacts: &dyn ModelArtifacts,
    ) -> Result<(), RuntimeError> {
        let lock = self.lock_for(key);
        let _held = lock.lock().await;
        if self.is_closed() {
            return Err(failed("fakecloud is shutting down"));
        }
        let current: Vec<TrackedVariant> =
            self.endpoints.lock().get(key).cloned().unwrap_or_default();
        let mut started: Vec<RunningContainer> = Vec::new();
        let mut retired: Vec<Instance> = Vec::new();
        let mut next: Vec<TrackedVariant> = Vec::with_capacity(spec.variants.len());
        let mut matched = vec![false; current.len()];

        for dv in &spec.variants {
            let reused = current
                .iter()
                .enumerate()
                .find(|(i, t)| !matched[*i] && t.spec == dv.spec);
            let mut instances: Vec<Instance> = Vec::new();
            if let Some((i, t)) = reused {
                matched[i] = true;
                for inst in &t.instances {
                    if self.instance_gone(inst).await {
                        retired.push(inst.clone());
                    } else {
                        instances.push(inst.clone());
                    }
                }
            }
            let want = if dv.spec.containers.is_empty() {
                0
            } else {
                dv.instances as usize
            };
            while instances.len() > want {
                retired.extend(instances.pop());
            }
            while instances.len() < want {
                match self.start_instance(key, spec, dv, artifacts).await {
                    Ok(instance) => {
                        started.extend(instance.iter().cloned());
                        instances.push(instance);
                    }
                    Err(e) => {
                        for c in &started {
                            self.remove_container(&c.id).await;
                        }
                        return Err(e);
                    }
                }
            }
            next.push(TrackedVariant {
                spec: dv.spec.clone(),
                weight: dv.weight,
                instances,
            });
        }
        for (i, t) in current.iter().enumerate() {
            if !matched[i] {
                retired.extend(t.instances.iter().cloned());
            }
        }
        self.endpoints.lock().insert(key.to_string(), next);
        for inst in &retired {
            for c in inst {
                self.remove_container(&c.id).await;
            }
        }
        Ok(())
    }

    /// Which incarnation of endpoint `key` is current: it changes whenever the
    /// endpoint is deleted ([`Self::retire`]) or the state is reset
    /// ([`Self::retire_all`]).
    pub fn incarnation(&self, key: &str) -> (u64, u64) {
        let account_resets = Self::account_of(key)
            .and_then(|a| self.account_resets.lock().get(a).copied())
            .unwrap_or(0);
        (
            self.generations.lock().get(key).copied().unwrap_or(0),
            self.resets.load(Ordering::SeqCst) + account_resets,
        )
    }

    /// The account of an endpoint key
    /// (`arn:aws:sagemaker:<region>:<account>:endpoint/<name>`).
    fn account_of(key: &str) -> Option<&str> {
        key.split(':').nth(4)
    }

    /// Mark every endpoint of `account_id` deleted (an account reset),
    /// whether or not its containers are tracked yet. Other accounts'
    /// endpoints are untouched.
    pub fn retire_account(&self, account_id: &str) {
        *self
            .account_resets
            .lock()
            .entry(account_id.to_string())
            .or_default() += 1;
    }

    /// Mark endpoint `key` deleted: whatever a convergence pass in flight is
    /// doing belongs to an incarnation that no longer exists.
    pub fn retire(&self, key: &str) {
        *self.generations.lock().entry(key.to_string()).or_default() += 1;
    }

    /// Mark every endpoint deleted (a state reset).
    pub fn retire_all(&self) {
        self.resets.fetch_add(1, Ordering::SeqCst);
    }

    /// Stop tracking endpoint `key` and hand back the ids of its containers,
    /// without touching the daemon. A deleted endpoint is detached when it is
    /// deleted, so the containers of a same-named endpoint created right
    /// after are never mistaken for the deleted one's.
    pub fn detach(&self, key: &str) -> Vec<String> {
        self.endpoints
            .lock()
            .remove(key)
            .unwrap_or_default()
            .iter()
            .flat_map(|v| v.instances.iter().flatten().map(|c| c.id.clone()))
            .collect()
    }

    /// [`Self::detach`] every tracked endpoint whose key satisfies `pick`,
    /// returning all their containers' ids. A reset takes its snapshot with
    /// this at the moment it clears the state, so endpoints created after it
    /// are not part of it.
    pub fn detach_where(&self, pick: impl Fn(&str) -> bool) -> Vec<String> {
        let mut endpoints = self.endpoints.lock();
        let keys: Vec<String> = endpoints.keys().filter(|k| pick(k)).cloned().collect();
        keys.iter()
            .filter_map(|k| endpoints.remove(k))
            .flatten()
            .flat_map(|v| v.instances.into_iter().flatten().map(|c| c.id))
            .collect()
    }

    /// Remove containers by id (those [`Self::detach`] returned).
    pub async fn remove_ids(&self, ids: &[String]) {
        for id in ids {
            self.remove_container(id).await;
        }
    }

    /// Remove endpoint `key`'s containers.
    pub async fn teardown(&self, key: &str) {
        self.teardown_if(key, || true).await;
    }

    /// Remove endpoint `key`'s containers if `still_gone` holds once the
    /// endpoint's lock is taken: the endpoint may have been created again
    /// while this waited, and its containers are not ours to remove. Only
    /// containers this runtime tracks are removed, never everything carrying
    /// the endpoint's label, which a newer endpoint of the same ARN (or a
    /// concurrent bring-up of it) shares.
    pub async fn teardown_if(&self, key: &str, still_gone: impl FnOnce() -> bool) {
        let lock = self.lock_for(key);
        let _held = lock.lock().await;
        if !still_gone() {
            return;
        }
        let ids = self.detach(key);
        self.remove_ids(&ids).await;
    }

    /// Remove every container this process started (graceful shutdown). A
    /// bring-up still in flight is told to stop and given a few seconds to
    /// remove its own containers.
    pub async fn stop_all(&self) {
        self.closed.store(true, Ordering::SeqCst);
        let all: Vec<TrackedVariant> = self
            .endpoints
            .lock()
            .drain()
            .flat_map(|(_, vs)| vs)
            .collect();
        for v in &all {
            for inst in &v.instances {
                for c in inst {
                    self.remove_container(&c.id).await;
                }
            }
        }
        let deadline = Instant::now() + SHUTDOWN_GRACE;
        while !self.inflight.lock().is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        self.reap_matching(&[format!("label=fakecloud-sagemaker-owner={}", self.owner_id)])
            .await;
    }

    async fn start_instance(
        &self,
        key: &str,
        spec: &EndpointSpec,
        dv: &DeployedVariant,
        artifacts: &dyn ModelArtifacts,
    ) -> Result<Instance, RuntimeError> {
        let mut instance: Instance = Vec::with_capacity(dv.spec.containers.len());
        for ctr in &dv.spec.containers {
            match self.start_container(key, spec, ctr, artifacts).await {
                Ok(running) => instance.push(running),
                Err(e) => {
                    for c in &instance {
                        self.remove_container(&c.id).await;
                    }
                    return Err(e);
                }
            }
        }
        Ok(instance)
    }

    async fn start_container(
        &self,
        key: &str,
        spec: &EndpointSpec,
        ctr: &ContainerSpec,
        artifacts: &dyn ModelArtifacts,
    ) -> Result<RunningContainer, RuntimeError> {
        if self.is_closed() {
            return Err(failed("fakecloud is shutting down"));
        }
        let image = self.ensure_image(&ctr.image).await?;
        // Fetch before creating anything, so a missing artifact leaves no
        // container behind.
        let model_dir = match &ctr.model_data {
            Some(md) => Some(self.prepare_model_dir(&spec.account, md, artifacts).await?),
            None => None,
        };
        let mut args: Vec<String> = vec![
            "create".into(),
            "-p".into(),
            format!(":{CONTAINER_PORT}"),
            "--label".into(),
            format!("fakecloud-sagemaker-endpoint={key}"),
            "--label".into(),
            format!("fakecloud-sagemaker-owner={}", self.owner_id),
            "--label".into(),
            format!("fakecloud-instance={}", self.instance_id),
        ];
        self.net.push_add_host_args(&mut args);
        let mut env: Vec<(String, String)> = vec![
            ("AWS_REGION".into(), spec.region.clone()),
            ("AWS_DEFAULT_REGION".into(), spec.region.clone()),
        ];
        // The model's own environment wins over the defaults above.
        for (k, v) in &ctr.environment {
            env.retain(|(name, _)| name != k);
            env.push((k.clone(), v.clone()));
        }
        for (k, v) in env {
            args.push("-e".into());
            args.push(format!("{k}={v}"));
        }
        args.push(image);
        // SageMaker runs the image as `docker run <image> serve`.
        args.push("serve".into());
        let argv: Vec<&str> = args.iter().map(String::as_str).collect();
        let created = self.cli_call(&argv).await.map_err(failed)?;
        if !created.status.success() {
            return Err(failed(format!(
                "could not create the container for image {}: {}",
                ctr.image,
                String::from_utf8_lossy(&created.stderr).trim()
            )));
        }
        let id = String::from_utf8_lossy(&created.stdout).trim().to_string();
        if self.is_closed() {
            self.remove_container(&id).await;
            return Err(failed("fakecloud is shutting down"));
        }
        match self.start_created(&id, ctr, model_dir.as_ref()).await {
            Ok(running) => {
                tracing::info!(endpoint = %key, container_id = %id, image = %ctr.image, "endpoint container started");
                Ok(running)
            }
            Err(why) => {
                let diag = self.diagnostics(&id).await;
                self.remove_container(&id).await;
                Err(failed(format!("{why}; {diag}")))
            }
        }
    }

    async fn start_created(
        &self,
        id: &str,
        ctr: &ContainerSpec,
        model_dir: Option<&tempfile::TempDir>,
    ) -> Result<RunningContainer, String> {
        if let Some(dir) = model_dir {
            // The tree under `dir` is `opt/ml/model/...`; copying `opt` into
            // `/` creates whatever the image lacks of the path (`docker cp`
            // needs the destination directory to exist).
            let src = format!("{}", dir.path().join("opt").display());
            let dest = format!("{id}:/");
            let out = self.cli_call(&["cp", &src, &dest]).await?;
            if !out.status.success() {
                return Err(format!(
                    "could not copy the model artifacts into the container: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                ));
            }
        }
        let started = self.cli_call(&["start", id]).await?;
        if !started.status.success() {
            return Err(format!(
                "container start failed: {}",
                String::from_utf8_lossy(&started.stderr).trim()
            ));
        }
        let port = self.lookup_port(id).await?;
        let running = RunningContainer {
            id: id.to_string(),
            hostname: ctr.hostname.clone(),
            host: self.net.sibling_host.clone(),
            port,
        };
        self.wait_ready(&running).await?;
        Ok(running)
    }

    /// The image reference to create a container from, pulled if need be.
    async fn ensure_image(&self, image: &str) -> Result<String, RuntimeError> {
        let docker_config = self.docker_config.as_ref().map(|d| d.path().to_path_buf());
        let local = fakecloud_core::ecr_uri::translate_to_local_at(
            image,
            &self.registry_host,
            self.server_port,
        );
        let Some(local_uri) = local else {
            fakecloud_core::container_image::ensure_image(&self.cli, None, image)
                .await
                .map_err(|e| failed(format!("could not pull {image}: {e}")))?;
            return Ok(image.to_string());
        };
        fakecloud_core::container_image::pull_image(
            &self.cli,
            docker_config.as_deref(),
            &local_uri,
            fakecloud_core::container_image::RegistryTransport::for_local_rewrite(true),
        )
        .await
        .map_err(|e| failed(format!("could not pull {image}: {e}")))?;
        // Run under the AWS URI the model named. A digest-pinned reference
        // cannot be a tag target, so it runs under the local one.
        if fakecloud_core::ecr_uri::is_digest_ref(image) {
            return Ok(local_uri);
        }
        let _ = self.cli_call(&["tag", &local_uri, image]).await;
        Ok(image.to_string())
    }

    /// Fetch a container's model artifacts and lay them out as the directory
    /// `/opt/ml/model` is populated from.
    async fn prepare_model_dir(
        &self,
        account: &str,
        data: &ModelData,
        artifacts: &dyn ModelArtifacts,
    ) -> Result<tempfile::TempDir, RuntimeError> {
        let bytes = artifacts.fetch(account, &data.s3_uri).map_err(|e| {
            failed(format!(
                "could not download the model data from {}: {e}",
                data.s3_uri
            ))
        })?;
        let file_name = parse_s3_uri(&data.s3_uri)
            .and_then(|(_, key)| key.rsplit('/').next())
            .unwrap_or("model")
            .to_string();
        let compressed = data.compressed;
        let s3_uri = data.s3_uri.clone();
        tokio::task::spawn_blocking(move || lay_out_model(&bytes, compressed, &file_name))
            .await
            .map_err(|e| failed(format!("model extraction failed: {e}")))?
            .map_err(|e| failed(format!("could not unpack the model data {s3_uri}: {e}")))
    }

    async fn lookup_port(&self, id: &str) -> Result<u16, String> {
        let out = self
            .cli_call(&["port", id, &CONTAINER_PORT.to_string()])
            .await?;
        if !out.status.success() {
            return Err(format!(
                "port lookup failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        let text = String::from_utf8_lossy(&out.stdout);
        fakecloud_core::container_net::parse_published_port(&text).ok_or_else(|| {
            format!(
                "no published port for {CONTAINER_PORT} in '{}'",
                text.trim()
            )
        })
    }

    /// Wait until the container answers `GET /ping` with 200.
    async fn wait_ready(&self, running: &RunningContainer) -> Result<(), String> {
        let url = format!("http://{}:{}/ping", running.host, running.port);
        let start = Instant::now();
        while start.elapsed() < READY_TIMEOUT {
            if self.is_closed() {
                return Err("fakecloud is shutting down".to_string());
            }
            if self
                .http
                .get(&url)
                .send()
                .await
                .is_ok_and(|r| r.status() == reqwest::StatusCode::OK)
            {
                return Ok(());
            }
            if self.exited(&running.id).await {
                return Err("the container exited before it passed its health check".to_string());
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        Err(format!(
            "the container did not answer GET /ping with 200 within {}s",
            READY_TIMEOUT.as_secs()
        ))
    }

    async fn exited(&self, id: &str) -> bool {
        self.cli_call(&["inspect", "--format", "{{.State.Status}}", id])
            .await
            .is_ok_and(|o| matches!(String::from_utf8_lossy(&o.stdout).trim(), "exited" | "dead"))
    }

    /// Whether any container of `instance` is definitively gone: the daemon
    /// says it no longer exists or has exited. Any other answer (a CLI
    /// failure, a daemon outage) is not proof.
    async fn instance_gone(&self, instance: &Instance) -> bool {
        for c in instance {
            let Ok(out) = self
                .cli_call(&["inspect", "--format", "{{.State.Status}}", &c.id])
                .await
            else {
                continue;
            };
            if container_gone_verdict(
                out.status.success(),
                &String::from_utf8_lossy(&out.stdout),
                &String::from_utf8_lossy(&out.stderr),
            ) {
                return true;
            }
        }
        false
    }

    async fn remove_container(&self, id: &str) {
        let _ = self.cli_call(&["rm", "-f", id]).await;
    }

    async fn reap_matching(&self, filters: &[String]) {
        let mut args: Vec<&str> = vec!["ps", "-aq"];
        for f in filters {
            args.extend(["--filter", f.as_str()]);
        }
        let Ok(out) = self.cli_call(&args).await else {
            return;
        };
        if !out.status.success() {
            return;
        }
        for id in String::from_utf8_lossy(&out.stdout).split_whitespace() {
            self.remove_container(id).await;
        }
    }

    async fn cli_call(&self, args: &[&str]) -> Result<std::process::Output, String> {
        let mut cmd = Command::new(&self.cli);
        cmd.args(args);
        output_within(&mut cmd, CLI_TIMEOUT)
            .await
            .map_err(|e| format!("{} {}: {e}", self.cli, args.first().unwrap_or(&"")))
    }

    async fn diagnostics(&self, id: &str) -> String {
        let state = self
            .cli_call(&[
                "inspect",
                "--format",
                "status={{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}}",
                id,
            ])
            .await
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_default();
        let logs = self
            .cli_call(&["logs", "--tail", "40", id])
            .await
            .map(|o| {
                let mut s = String::from_utf8_lossy(&o.stdout).into_owned();
                s.push_str(&String::from_utf8_lossy(&o.stderr));
                s.trim().to_string()
            })
            .unwrap_or_else(|e| format!("<logs failed: {e}>"));
        format!("container state [{state}]; recent logs:\n{logs}")
    }
}

/// Whether an `inspect --format {{.State.Status}}` answer proves the
/// container is gone.
fn container_gone_verdict(success: bool, stdout: &str, stderr: &str) -> bool {
    if success {
        return matches!(stdout.trim(), "exited" | "dead");
    }
    let err = stderr.to_ascii_lowercase();
    err.contains("no such container") || err.contains("no such object")
}

/// Docker config with auth for fakecloud's ECR, so pulls of ECR image URIs
/// need no `docker login`. Authorizes every host the local registry is
/// addressed by.
fn local_registry_docker_config(server_port: u16) -> Option<tempfile::TempDir> {
    use base64::Engine;
    let dir = tempfile::TempDir::new().ok()?;
    let auth = base64::engine::general_purpose::STANDARD.encode("AWS:fakecloud-sagemaker-runtime");
    let auths: serde_json::Map<String, serde_json::Value> =
        fakecloud_core::container_net::registry_auth_hosts(server_port)
            .into_iter()
            .map(|host| (host, serde_json::json!({ "auth": auth })))
            .collect();
    let config = serde_json::json!({ "auths": auths });
    std::fs::write(dir.path().join("config.json"), config.to_string()).ok()?;
    Some(dir)
}

/// Lay a model's artifacts out in a fresh directory: a gzipped tarball is
/// extracted; a single object is placed under its file name.
fn lay_out_model(
    bytes: &[u8],
    compressed: bool,
    file_name: &str,
) -> Result<tempfile::TempDir, String> {
    let tmp = tempfile::TempDir::new().map_err(|e| e.to_string())?;
    let dir = tmp.path().join(MODEL_DIR.trim_start_matches('/'));
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    if compressed {
        let gz = flate2::read::GzDecoder::new(bytes);
        let mut archive = tar::Archive::new(gz);
        archive.set_preserve_permissions(true);
        // `unpack` refuses entries that would land outside `dir`.
        archive.unpack(&dir).map_err(|e| e.to_string())?;
    } else {
        std::fs::write(dir.join(file_name), bytes).map_err(|e| e.to_string())?;
    }
    Ok(tmp)
}

#[cfg(test)]
mod tests;
