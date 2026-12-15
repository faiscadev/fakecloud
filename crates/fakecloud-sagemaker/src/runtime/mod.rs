//! Amazon SageMaker Runtime (`InvokeEndpoint`, `InvokeEndpointAsync`,
//! `InvokeEndpointWithResponseStream`): the restJson1 data plane that sends
//! inference requests to the endpoints the control plane creates.
//!
//! The SageMaker Runtime SDK signs as `sagemaker`, the control plane's own
//! scope, so one service answers both. The control plane always names its
//! operation in `X-Amz-Target`; a request without one is a runtime request and
//! is routed by method and path (`POST /endpoints/{EndpointName}/...`).
//!
//! The wire contract is the Smithy model in `aws-models/sagemaker-runtime.json`:
//! the endpoint name is an `@httpLabel`, every other input is an `@httpHeader`
//! (or the raw payload), and the errors are the model's `ValidationError`,
//! `ModelError`, `ModelNotReadyException`, `ServiceUnavailable`,
//! `InternalFailure` and `InternalDependencyException`.

use std::sync::Arc;

use http::{Method, StatusCode};
use serde_json::Value;

use fakecloud_core::service::{AwsRequest, AwsResponse, AwsServiceError};

use crate::service::{Ctx, SageMakerService};

use containers::EndpointRuntime;
use lifecycle::Lifecycle;

pub(crate) mod async_invoke;
pub mod containers;
pub(crate) mod eventstream;
pub(crate) mod invoke;
pub mod lifecycle;
pub mod spec;
#[cfg(test)]
pub(crate) mod testing;
pub(crate) mod validate;

use validate::{header, validation_error};

/// Largest `InvokeEndpoint` / `InvokeEndpointWithResponseStream` payload the
/// model allows (`BodyBlob`).
const MAX_BODY_BYTES: usize = 6_291_456;

/// The operations of the SageMaker Runtime API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RuntimeOp {
    /// `InvokeEndpoint`.
    Sync,
    /// `InvokeEndpointAsync`.
    Async,
    /// `InvokeEndpointWithResponseStream`.
    ResponseStream,
}

impl RuntimeOp {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Sync => "InvokeEndpoint",
            Self::Async => "InvokeEndpointAsync",
            Self::ResponseStream => "InvokeEndpointWithResponseStream",
        }
    }
}

/// The operation and endpoint name a request addresses: `POST
/// /endpoints/{EndpointName}/{invocations | async-invocations |
/// invocations-response-stream}`. `segments` are the percent-decoded path
/// segments.
pub(crate) fn resolve(method: &Method, segments: &[String]) -> Option<(RuntimeOp, String)> {
    if *method != Method::POST {
        return None;
    }
    let [endpoints, name, tail] = segments else {
        return None;
    };
    if endpoints != "endpoints" {
        return None;
    }
    let op = match tail.as_str() {
        "invocations" => RuntimeOp::Sync,
        "async-invocations" => RuntimeOp::Async,
        "invocations-response-stream" => RuntimeOp::ResponseStream,
        _ => return None,
    };
    Some((op, name.clone()))
}

/// `ValidationError` for an endpoint that does not exist in the caller's
/// account, in the service's wording.
fn endpoint_not_found(name: &str, account: &str) -> AwsServiceError {
    validation_error(format!("Endpoint {name} of account {account} not found."))
}

impl SageMakerService {
    /// The endpoint lifecycle driver, `None` without a container runtime.
    pub(crate) fn lifecycle(&self) -> Option<&Arc<Lifecycle>> {
        self.lifecycle.as_ref()
    }

    /// The container runtime endpoints run on, if there is one.
    pub fn endpoint_runtime(&self) -> Option<&Arc<EndpointRuntime>> {
        self.lifecycle.as_ref().map(|l| l.runtime())
    }

    /// Converge endpoint `name`'s containers on its stored configuration, in
    /// the background. Must not be called holding the state lock.
    pub(crate) fn start_convergence(
        &self,
        ctx: &Ctx,
        name: &str,
        rollback: Option<lifecycle::Rollback>,
    ) {
        if let Some(l) = &self.lifecycle {
            l.request(
                &self.state,
                self.snapshot_hook(),
                &ctx.account,
                &ctx.region,
                name,
                rollback,
            );
        }
    }

    /// Remove a deleted endpoint's containers in the background.
    pub(crate) fn teardown_endpoint(&self, key: String) {
        if let Some(l) = &self.lifecycle {
            l.teardown(key);
        }
    }

    /// Bring back the containers of endpoints a previous process left in
    /// service (or mid-bring-up): none survive a restart, so each is
    /// converged again, `Updating` until it answers.
    pub fn recover_persisted_endpoints(&self) {
        let Some(l) = &self.lifecycle else {
            return;
        };
        let mut todo: Vec<(String, String, String)> = Vec::new();
        {
            let mut g = self.state.write();
            for (account, data) in g.iter_mut() {
                for (name, record) in data.list_resource_entries("Endpoint") {
                    let status = record.get("EndpointStatus").and_then(Value::as_str);
                    let live = matches!(
                        status,
                        None | Some(
                            "InService"
                                | "Creating"
                                | "Updating"
                                | "SystemUpdating"
                                | "RollingBack"
                        )
                    );
                    if !live {
                        continue;
                    }
                    let region = record
                        .get("EndpointArn")
                        .and_then(Value::as_str)
                        .and_then(|arn| arn.split(':').nth(3))
                        .unwrap_or("us-east-1")
                        .to_string();
                    if let Some(obj) = data
                        .get_resource_mut("Endpoint", &name)
                        .and_then(Value::as_object_mut)
                    {
                        let next = if status == Some("Creating") {
                            "Creating"
                        } else {
                            "Updating"
                        };
                        lifecycle::set_status(obj, next, None);
                    }
                    todo.push((account.to_string(), region, name));
                }
            }
        }
        for (account, region, name) in todo {
            l.request(
                &self.state,
                self.snapshot_hook(),
                &account,
                &region,
                &name,
                None,
            );
        }
    }

    /// Handle a SageMaker Runtime request (one routed without an
    /// `X-Amz-Target`).
    pub(crate) async fn handle_runtime(
        &self,
        req: AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let Some((op, endpoint)) = resolve(&req.method, &req.path_segments) else {
            return Err(AwsServiceError::action_not_implemented(
                "sagemaker",
                &format!("{} {}", req.method, req.raw_path),
            ));
        };
        tracing::debug!(op = op.name(), %endpoint, "sagemaker runtime request");
        validate::endpoint_name(&endpoint)?;
        validate_request(op, &req)?;
        self.require_endpoint(&req.account_id, &endpoint)?;
        match op {
            RuntimeOp::Sync => self.invoke_endpoint(&req, &endpoint).await,
            RuntimeOp::ResponseStream => self.invoke_endpoint_stream(&req, &endpoint).await,
            RuntimeOp::Async => self.invoke_endpoint_async(&req, &endpoint),
        }
    }

    /// `InvokeEndpoint`.
    async fn invoke_endpoint(
        &self,
        req: &AwsRequest,
        endpoint: &str,
    ) -> Result<AwsResponse, AwsServiceError> {
        let (runtime, selected) = self.route_invocation(req, endpoint)?;
        invoke::invoke(runtime.http(), &selected, req).await
    }

    /// `InvokeEndpointWithResponseStream`.
    async fn invoke_endpoint_stream(
        &self,
        req: &AwsRequest,
        endpoint: &str,
    ) -> Result<AwsResponse, AwsServiceError> {
        let (runtime, selected) = self.route_invocation(req, endpoint)?;
        invoke::invoke_stream(runtime.http(), &selected, req).await
    }

    /// `InvokeEndpointAsync`: accept the request and run it in the background.
    fn invoke_endpoint_async(
        &self,
        req: &AwsRequest,
        endpoint: &str,
    ) -> Result<AwsResponse, AwsServiceError> {
        let (runtime, key) = self.serving_endpoint(req, endpoint)?;
        let text = |name: &str| req.headers.get(name).and_then(|v| v.to_str().ok());
        let input_location = text("x-amzn-sagemaker-inputlocation");
        match (req.body.is_empty(), input_location) {
            (false, Some(_)) => {
                return Err(validate::validation_error(
                    "Body and InputLocation are mutually exclusive; provide exactly one of them.",
                ))
            }
            (true, None) => {
                return Err(validate::validation_error(
                    "Either Body or InputLocation must be provided.",
                ))
            }
            _ => {}
        }
        if req.body.len() > async_invoke::MAX_INLINE_BODY {
            return Err(validate::validation_error(format!(
                "1 validation error detected: Value at 'body' failed to satisfy constraint: \
                 Member must have length less than or equal to {}",
                async_invoke::MAX_INLINE_BODY
            )));
        }
        let config = {
            let g = self.state.read();
            g.get(&req.account_id)
                .and_then(|d| {
                    let endpoint_rec =
                        d.get_resource("Endpoint", &d.resolve_key("Endpoint", endpoint)?)?;
                    let cfg = endpoint_rec.get("EndpointConfigName")?.as_str()?;
                    d.get_resource("EndpointConfig", &d.resolve_key("EndpointConfig", cfg)?)
                        .and_then(async_invoke::AsyncConfig::from_record)
                })
                .ok_or_else(|| async_invoke::not_async(endpoint, &req.account_id))?
        };
        let lifecycle = self.lifecycle().expect("a runtime implies a lifecycle");
        let Some(bus) = lifecycle.bus().cloned() else {
            return Err(AwsServiceError::aws_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailable",
                "fakecloud has no S3 to read inputs from and write results to.",
            ));
        };
        let inference_id = text("x-amzn-sagemaker-inference-id")
            .map(str::to_string)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let locations = async_invoke::locations(
            &config,
            &inference_id,
            text("x-amzn-sagemaker-s3outputpathextension"),
            text("x-amzn-sagemaker-filename"),
        )
        .ok_or_else(|| {
            validate::validation_error(format!(
                "The asynchronous output path of endpoint {endpoint} is not an s3:// location."
            ))
        })?;
        let instances: usize = runtime
            .variants(&key)
            .unwrap_or_default()
            .iter()
            .map(|v| v.instances.len())
            .sum();
        let slots = lifecycle.async_slots(&key, async_invoke::slot_count(&config, instances));
        let response = async_invoke::accepted(&inference_id, &locations);
        let job = async_invoke::Job {
            runtime: runtime.clone(),
            bus,
            slots,
            config,
            account: req.account_id.clone(),
            region: req.region.clone(),
            endpoint: endpoint.to_string(),
            endpoint_key: key,
            inference_id,
            locations,
            headers: req.headers.clone(),
            inline_body: (!req.body.is_empty()).then(|| req.body.clone()),
            input_location: input_location.map(str::to_string),
            ttl: async_invoke::ttl(&req.headers),
            timeout: async_invoke::timeout(&req.headers),
            received: chrono::Utc::now(),
        };
        tokio::spawn(async_invoke::run(job));
        Ok(response)
    }

    /// Check the endpoint serves traffic and choose where the request goes.
    fn route_invocation(
        &self,
        req: &AwsRequest,
        endpoint: &str,
    ) -> Result<(&Arc<EndpointRuntime>, invoke::Selected), AwsServiceError> {
        let (runtime, key) = self.serving_endpoint(req, endpoint)?;
        let variants = runtime.variants(&key).unwrap_or_default();
        let text = |name: &str| req.headers.get(name).and_then(|v| v.to_str().ok());
        let steer = invoke::Steering {
            target_variant: text("x-amzn-sagemaker-target-variant"),
            target_container: text("x-amzn-sagemaker-target-container-hostname"),
            session_id: text("x-amzn-sagemaker-session-id"),
        };
        let selected = invoke::select(&variants, steer, invoke::roll(), invoke::next_tick())
            .map_err(|e| invoke::select_error(e, endpoint, &req.account_id))?;
        Ok((runtime, selected))
    }

    /// The container runtime and ARN of endpoint `endpoint`, once it is known
    /// to take traffic.
    fn serving_endpoint(
        &self,
        req: &AwsRequest,
        endpoint: &str,
    ) -> Result<(&Arc<EndpointRuntime>, String), AwsServiceError> {
        let (status, key) = {
            let g = self.state.read();
            let data = g.get(&req.account_id);
            let status = data
                .and_then(|d| {
                    d.resolve_key("Endpoint", endpoint)
                        .and_then(|k| d.get_resource("Endpoint", &k))
                })
                .and_then(|r| r.get("EndpointStatus"))
                .and_then(Value::as_str)
                .map(str::to_string);
            let key = data
                .and_then(|d| lifecycle::endpoint_arn(d, endpoint))
                .unwrap_or_default();
            (status, key)
        };
        // An endpoint keeps serving while it is being updated.
        let serving = matches!(
            status.as_deref(),
            None | Some("InService" | "Updating" | "SystemUpdating" | "RollingBack")
        );
        if !serving {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ValidationError",
                format!(
                    "Endpoint {endpoint} of account {} is not in service.",
                    req.account_id
                ),
            ));
        }
        let Some(runtime) = self.endpoint_runtime() else {
            return Err(AwsServiceError::aws_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailable",
                format!(
                    "Endpoint {endpoint} has no running inference containers: fakecloud has no container runtime."
                ),
            ));
        };
        Ok((runtime, key))
    }

    /// The stored endpoint record, or the not-found `ValidationError`.
    fn require_endpoint(&self, account: &str, name: &str) -> Result<(), AwsServiceError> {
        let g = self.state.read();
        let found = g
            .get(account)
            .and_then(|d| d.resolve_key("Endpoint", name))
            .is_some();
        if found {
            Ok(())
        } else {
            Err(endpoint_not_found(name, account))
        }
    }
}

/// A header validator: the value of one `@httpHeader` input member.
type HeaderCheck = fn(&str) -> Result<(), AwsServiceError>;

/// The `(header, validator)` pairs `op` takes, from the model's input shapes.
/// Header names are lower-case, as `HeaderMap` keys them.
fn header_checks(op: RuntimeOp) -> Vec<(&'static str, HeaderCheck)> {
    let mut checks: Vec<(&'static str, HeaderCheck)> = vec![
        (
            "x-amzn-sagemaker-custom-attributes",
            validate::custom_attributes,
        ),
        ("x-amzn-sagemaker-inference-id", validate::inference_id),
    ];
    match op {
        RuntimeOp::Sync | RuntimeOp::ResponseStream => {
            checks.extend([
                ("content-type", validate::content_type as HeaderCheck),
                ("x-amzn-sagemaker-target-variant", validate::target_variant),
                (
                    "x-amzn-sagemaker-target-container-hostname",
                    validate::target_container_hostname,
                ),
                (
                    "x-amzn-sagemaker-inference-component",
                    validate::inference_component_name,
                ),
                ("x-amzn-sagemaker-session-id", validate::session_id),
                (
                    "x-amzn-sagemaker-prefix-aware-id",
                    validate::prefix_aware_id,
                ),
            ]);
            if op == RuntimeOp::Sync {
                checks.extend([
                    ("accept", validate::accept as HeaderCheck),
                    ("x-amzn-sagemaker-target-model", validate::target_model),
                    (
                        "x-amzn-sagemaker-enable-explanations",
                        validate::enable_explanations,
                    ),
                ]);
            } else {
                // The stream operation's `Accept` member is bound to a
                // SageMaker-specific header.
                checks.push(("x-amzn-sagemaker-accept", validate::accept));
            }
        }
        RuntimeOp::Async => checks.extend([
            (
                "x-amzn-sagemaker-content-type",
                validate::content_type as HeaderCheck,
            ),
            ("x-amzn-sagemaker-accept", validate::accept),
            ("x-amzn-sagemaker-inputlocation", validate::input_location),
            (
                "x-amzn-sagemaker-s3outputpathextension",
                validate::s3_output_path_extension,
            ),
            ("x-amzn-sagemaker-filename", validate::filename),
            (
                "x-amzn-sagemaker-requestttlseconds",
                validate::request_ttl_seconds,
            ),
            (
                "x-amzn-sagemaker-invocationtimeoutseconds",
                validate::invocation_timeout_seconds,
            ),
        ]),
    }
    checks
}

/// Validate the headers and payload of `op` against the model's constraints.
fn validate_request(op: RuntimeOp, req: &AwsRequest) -> Result<(), AwsServiceError> {
    for (name, check) in header_checks(op) {
        if let Some(value) = header(&req.headers, name, name)? {
            check(value)?;
        }
    }
    if op != RuntimeOp::Async && req.body.len() > MAX_BODY_BYTES {
        return Err(validation_error(format!(
            "1 validation error detected: Value at 'body' failed to satisfy constraint: \
             Member must have length less than or equal to {MAX_BODY_BYTES}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn segs(parts: &[&str]) -> Vec<String> {
        parts.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn resolves_the_three_operations_by_path() {
        for (tail, op) in [
            ("invocations", RuntimeOp::Sync),
            ("async-invocations", RuntimeOp::Async),
            ("invocations-response-stream", RuntimeOp::ResponseStream),
        ] {
            assert_eq!(
                resolve(&Method::POST, &segs(&["endpoints", "ep-1", tail])),
                Some((op, "ep-1".to_string()))
            );
        }
    }

    #[test]
    fn rejects_other_methods_and_paths() {
        let path = segs(&["endpoints", "ep-1", "invocations"]);
        assert_eq!(resolve(&Method::GET, &path), None);
        assert_eq!(resolve(&Method::PUT, &path), None);
        for bad in [
            segs(&["endpoints", "ep-1"]),
            segs(&["endpoints", "ep-1", "invocation"]),
            segs(&["endpoint", "ep-1", "invocations"]),
            segs(&["endpoints", "ep-1", "invocations", "extra"]),
            segs(&[]),
        ] {
            assert_eq!(resolve(&Method::POST, &bad), None, "{bad:?}");
        }
    }

    fn service() -> SageMakerService {
        use fakecloud_core::multi_account::MultiAccountState;
        let state = std::sync::Arc::new(parking_lot::RwLock::new(MultiAccountState::new(
            "000000000000",
            "us-east-1",
            "",
        )));
        SageMakerService::new(state)
    }

    fn runtime_request(path: &[&str], headers: &[(&str, &str)], body: &'static [u8]) -> AwsRequest {
        let mut map = http::HeaderMap::new();
        for (k, v) in headers {
            map.insert(
                http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                v.parse().unwrap(),
            );
        }
        AwsRequest {
            service: "sagemaker".into(),
            action: String::new(),
            region: "us-east-1".into(),
            account_id: "000000000000".into(),
            request_id: "req".into(),
            headers: map,
            query_params: std::collections::HashMap::new(),
            body: bytes::Bytes::from_static(body),
            body_stream: parking_lot::Mutex::new(None),
            path_segments: segs(path),
            raw_path: format!("/{}", path.join("/")),
            raw_query: String::new(),
            method: Method::POST,
            is_query_protocol: false,
            access_key_id: None,
            principal: None,
        }
    }

    fn call(svc: &SageMakerService, req: AwsRequest) -> AwsServiceError {
        use fakecloud_core::service::AwsService;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        match rt.block_on(svc.handle(req)) {
            Ok(r) => panic!("expected an error, got {}", r.status),
            Err(e) => e,
        }
    }

    fn assert_error(err: &AwsServiceError, want_status: StatusCode, want_code: &str) -> String {
        match err {
            AwsServiceError::AwsError {
                status,
                code,
                message,
                ..
            } => {
                assert_eq!(
                    (*status, code.as_str()),
                    (want_status, want_code),
                    "{message}"
                );
                message.clone()
            }
            other => panic!("expected an AWS error, got {other:?}"),
        }
    }

    fn add_endpoint(svc: &SageMakerService, name: &str) {
        let mut g = svc.state.write();
        g.get_or_create("000000000000").put_resource(
            "Endpoint",
            name,
            serde_json::json!({"EndpointName": name}),
        );
    }

    #[test]
    fn an_unknown_endpoint_is_a_validation_error_naming_it() {
        let svc = service();
        let err = call(
            &svc,
            runtime_request(&["endpoints", "missing", "invocations"], &[], b"{}"),
        );
        let msg = assert_error(&err, StatusCode::BAD_REQUEST, "ValidationError");
        assert_eq!(msg, "Endpoint missing of account 000000000000 not found.");
    }

    #[test]
    fn every_operation_reports_an_unknown_endpoint() {
        let svc = service();
        for tail in [
            "invocations",
            "async-invocations",
            "invocations-response-stream",
        ] {
            let err = call(
                &svc,
                runtime_request(&["endpoints", "ghost", tail], &[], b""),
            );
            assert_error(&err, StatusCode::BAD_REQUEST, "ValidationError");
        }
    }

    #[test]
    fn an_endpoint_in_another_account_is_not_found() {
        let svc = service();
        let mut g = svc.state.write();
        g.get_or_create("111111111111").put_resource(
            "Endpoint",
            "theirs",
            serde_json::json!({"EndpointName": "theirs"}),
        );
        drop(g);
        let err = call(
            &svc,
            runtime_request(&["endpoints", "theirs", "invocations"], &[], b""),
        );
        assert_error(&err, StatusCode::BAD_REQUEST, "ValidationError");
    }

    #[test]
    fn an_endpoint_with_no_containers_is_service_unavailable() {
        let svc = service();
        add_endpoint(&svc, "ep-1");
        let err = call(
            &svc,
            runtime_request(&["endpoints", "ep-1", "invocations"], &[], b"{}"),
        );
        assert_error(&err, StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable");
    }

    #[test]
    fn a_malformed_endpoint_name_fails_before_the_lookup() {
        let svc = service();
        let err = call(
            &svc,
            runtime_request(&["endpoints", "bad_name", "invocations"], &[], b""),
        );
        let msg = assert_error(&err, StatusCode::BAD_REQUEST, "ValidationError");
        assert!(msg.contains("'endpointName'"), "{msg}");
    }

    #[test]
    fn malformed_headers_are_rejected_per_operation() {
        let svc = service();
        add_endpoint(&svc, "ep-1");
        for (tail, header, value) in [
            (
                "invocations",
                "x-amzn-sagemaker-target-variant",
                "bad_variant",
            ),
            ("invocations", "x-amzn-sagemaker-session-id", "bad id"),
            (
                "invocations",
                "x-amzn-sagemaker-inference-id",
                " blank-lead",
            ),
            (
                "invocations-response-stream",
                "x-amzn-sagemaker-inference-component",
                "-x",
            ),
        ] {
            let err = call(
                &svc,
                runtime_request(&["endpoints", "ep-1", tail], &[(header, value)], b""),
            );
            assert_error(&err, StatusCode::BAD_REQUEST, "ValidationError");
        }
    }

    #[test]
    fn a_header_valid_for_one_operation_is_not_checked_on_another() {
        // `TargetVariant` is not a member of `InvokeEndpointAsync`'s input.
        let svc = service();
        add_endpoint(&svc, "ep-1");
        let err = call(
            &svc,
            runtime_request(
                &["endpoints", "ep-1", "async-invocations"],
                &[("x-amzn-sagemaker-target-variant", "bad_variant")],
                b"",
            ),
        );
        // It is not rejected as a validation error; it reaches the endpoint.
        assert_error(&err, StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable");
    }

    #[test]
    fn an_unrouted_runtime_path_is_not_implemented() {
        let svc = service();
        let err = call(&svc, runtime_request(&["endpoints", "ep-1"], &[], b""));
        assert!(
            matches!(err, AwsServiceError::ActionNotImplemented { .. }),
            "{err:?}"
        );
    }

    #[test]
    fn the_control_plane_is_unaffected_by_runtime_routing() {
        use fakecloud_core::service::AwsService;
        let svc = service();
        let mut req = runtime_request(&[], &[], b"{}");
        req.action = "ListEndpoints".into();
        req.raw_path = "/".into();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let resp = rt
            .block_on(svc.handle(req))
            .expect("ListEndpoints succeeds");
        assert_eq!(resp.status, StatusCode::OK);
    }

    #[test]
    fn operation_names_match_the_model() {
        assert_eq!(RuntimeOp::Sync.name(), "InvokeEndpoint");
        assert_eq!(RuntimeOp::Async.name(), "InvokeEndpointAsync");
        assert_eq!(
            RuntimeOp::ResponseStream.name(),
            "InvokeEndpointWithResponseStream"
        );
    }
}
