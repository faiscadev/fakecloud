//! `InvokeEndpointAsync`: accept the request (202), then run it against the
//! endpoint's containers in the background and write the answer to the
//! endpoint's `AsyncInferenceConfig` output location in fakecloud's S3 (or the
//! error to its failure location), notifying the configured SNS topics.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::{SecondsFormat, Utc};
use http::{HeaderMap, StatusCode};
use serde_json::{json, Value};

use fakecloud_core::delivery::DeliveryBus;
use fakecloud_core::service::{AwsResponse, AwsServiceError};

use super::containers::EndpointRuntime;
use super::invoke;

/// Largest inline `Body` of `InvokeEndpointAsync`.
pub(crate) const MAX_INLINE_BODY: usize = 128_000;
/// Default `RequestTTLSeconds`: 6 hours.
const DEFAULT_TTL: u64 = 21_600;
/// Default `InvocationTimeoutSeconds`: 15 minutes.
const DEFAULT_TIMEOUT: u64 = 900;
/// Concurrent invocations per instance when the configuration sets none.
const DEFAULT_CONCURRENCY: usize = 4;

/// An endpoint's `AsyncInferenceConfig`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AsyncConfig {
    pub output_path: String,
    pub failure_path: Option<String>,
    pub success_topic: Option<String>,
    pub error_topic: Option<String>,
    pub max_concurrent_per_instance: usize,
}

impl AsyncConfig {
    pub(crate) fn from_record(config: &Value) -> Option<Self> {
        let c = config.get("AsyncInferenceConfig")?;
        let out = c.get("OutputConfig")?;
        let s = |v: Option<&Value>| {
            v.and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        };
        Some(Self {
            output_path: s(out.get("S3OutputPath"))?,
            failure_path: s(out.get("S3FailurePath")),
            success_topic: s(out.pointer("/NotificationConfig/SuccessTopic")),
            error_topic: s(out.pointer("/NotificationConfig/ErrorTopic")),
            max_concurrent_per_instance: c
                .pointer("/ClientConfig/MaxConcurrentInvocationsPerInstance")
                .and_then(Value::as_u64)
                .map_or(DEFAULT_CONCURRENCY, |n| n.max(1) as usize),
        })
    }
}

/// Split `s3://bucket[/prefix]` into the bucket and the prefix (no slashes at
/// either end).
fn split_prefix(uri: &str) -> Option<(String, String)> {
    let rest = uri.strip_prefix("s3://")?;
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    (!bucket.is_empty()).then(|| (bucket.to_string(), prefix.trim_matches('/').to_string()))
}

fn join_key(parts: &[&str]) -> String {
    parts
        .iter()
        .map(|p| p.trim_matches('/'))
        .filter(|p| !p.is_empty())
        .collect::<Vec<_>>()
        .join("/")
}

/// Where the answer and the error of an invocation are written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Locations {
    pub output: String,
    pub failure: String,
}

/// `OutputLocation` and `FailureLocation`: `<path>/[<extension>/]<file>.out`
/// where `<file>` is `Filename` or the inference id, and
/// `<failure path or output path>/[<extension>/]<id>-error.out`.
pub(crate) fn locations(
    config: &AsyncConfig,
    inference_id: &str,
    extension: Option<&str>,
    filename: Option<&str>,
) -> Option<Locations> {
    let (obucket, oprefix) = split_prefix(&config.output_path)?;
    let (fbucket, fprefix) = match &config.failure_path {
        Some(p) => split_prefix(p)?,
        None => (obucket.clone(), oprefix.clone()),
    };
    let ext = extension.unwrap_or("");
    let out_name = filename.map_or_else(|| format!("{inference_id}.out"), str::to_string);
    Some(Locations {
        output: format!("s3://{obucket}/{}", join_key(&[&oprefix, ext, &out_name])),
        failure: format!(
            "s3://{fbucket}/{}",
            join_key(&[&fprefix, ext, &format!("{inference_id}-error.out")])
        ),
    })
}

/// Everything a background invocation needs.
pub(crate) struct Job {
    pub runtime: Arc<EndpointRuntime>,
    pub bus: Arc<DeliveryBus>,
    pub slots: Arc<tokio::sync::Semaphore>,
    pub config: AsyncConfig,
    pub account: String,
    pub region: String,
    pub endpoint: String,
    pub endpoint_key: String,
    pub inference_id: String,
    pub locations: Locations,
    pub headers: HeaderMap,
    pub inline_body: Option<Bytes>,
    pub input_location: Option<String>,
    pub ttl: Duration,
    pub timeout: Duration,
    pub received: chrono::DateTime<Utc>,
}

/// The permits an endpoint's invocations share.
pub(crate) fn slot_count(config: &AsyncConfig, instances: usize) -> usize {
    config.max_concurrent_per_instance * instances.max(1)
}

pub(crate) fn ttl(headers: &HeaderMap) -> Duration {
    secs(headers, "x-amzn-sagemaker-requestttlseconds", DEFAULT_TTL)
}

pub(crate) fn timeout(headers: &HeaderMap) -> Duration {
    secs(
        headers,
        "x-amzn-sagemaker-invocationtimeoutseconds",
        DEFAULT_TIMEOUT,
    )
}

fn secs(headers: &HeaderMap, name: &str, default: u64) -> Duration {
    Duration::from_secs(
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(default),
    )
}

/// The 202 answer: `InferenceId` in the body, the locations as headers.
pub(crate) fn accepted(inference_id: &str, locations: &Locations) -> AwsResponse {
    let mut headers = HeaderMap::new();
    for (name, value) in [
        ("x-amzn-sagemaker-outputlocation", &locations.output),
        ("x-amzn-sagemaker-failurelocation", &locations.failure),
    ] {
        if let Ok(v) = http::HeaderValue::from_str(value) {
            headers.insert(http::HeaderName::from_static(name), v);
        }
    }
    AwsResponse {
        status: StatusCode::ACCEPTED,
        content_type: "application/json".to_string(),
        body: fakecloud_core::service::ResponseBody::Bytes(Bytes::from(
            json!({ "InferenceId": inference_id }).to_string(),
        )),
        headers,
    }
}

fn s3_target(uri: &str) -> Result<(String, String), String> {
    super::containers::parse_s3_uri(uri)
        .map(|(b, k)| (b.to_string(), k.to_string()))
        .ok_or_else(|| format!("'{uri}' is not an s3:// object location"))
}

fn put(job: &Job, uri: &str, body: Vec<u8>, content_type: Option<&str>) -> Result<(), String> {
    let (bucket, key) = s3_target(uri)?;
    job.bus
        .put_object_to_s3(&job.account, &bucket, &key, body, content_type)
}

/// Run one accepted invocation to its end: answer or error written, topic
/// notified.
pub(crate) async fn run(job: Job) {
    let outcome = execute(&job).await;
    let now = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let text = |name: &str| {
        job.headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    let mut request = json!({ "endpointName": job.endpoint });
    if let Some(ct) = text("x-amzn-sagemaker-content-type") {
        request["contentType"] = json!(ct);
    }
    if let Some(a) = text("x-amzn-sagemaker-accept") {
        request["accept"] = json!(a);
    }
    if let Some(l) = &job.input_location {
        request["inputLocation"] = json!(l);
    }
    let (topic, event) = match outcome {
        Ok((content_type, body)) => {
            match put(&job, &job.locations.output, body, content_type.as_deref()) {
                Ok(()) => (
                    job.config.success_topic.clone(),
                    event(
                        &job,
                        &now,
                        &request,
                        "Completed",
                        None,
                        content_type.as_deref(),
                        &job.locations.output,
                    ),
                ),
                Err(e) => {
                    let reason = format!(
                        "Unable to write the response to {}: {e}",
                        job.locations.output
                    );
                    fail(&job, &now, &request, reason)
                }
            }
        }
        Err(reason) => fail(&job, &now, &request, reason),
    };
    if let Some(topic) = topic {
        job.bus.publish_to_sns(&topic, &event.to_string(), None);
    }
}

fn event(
    job: &Job,
    now: &str,
    request: &Value,
    status: &str,
    failure: Option<&str>,
    content_type: Option<&str>,
    location: &str,
) -> Value {
    let mut response = json!({ "outputLocation": location });
    if let Some(ct) = content_type {
        response["contentType"] = json!(ct);
    }
    let mut e = json!({
        "awsRegion": job.region,
        "eventTime": now,
        "receivedTime": job.received.to_rfc3339_opts(SecondsFormat::Millis, true),
        "invocationStatus": status,
        "requestParameters": request,
        "inferenceId": job.inference_id,
        "responseParameters": response,
        "eventVersion": "1.0",
        "eventSource": "aws:sagemaker",
        "eventName": "InferenceResult",
    });
    if let Some(f) = failure {
        e["failureReason"] = json!(f);
    }
    e
}

/// Record a failure: the reason goes to the failure location, and the error
/// topic (not the success one) is the one to notify.
fn fail(job: &Job, now: &str, request: &Value, reason: String) -> (Option<String>, Value) {
    if let Err(e) = put(
        job,
        &job.locations.failure,
        reason.clone().into_bytes(),
        Some("text/plain"),
    ) {
        tracing::warn!(
            endpoint = %job.endpoint,
            inference_id = %job.inference_id,
            error = %e,
            "could not write the async inference failure"
        );
    }
    (
        job.config.error_topic.clone(),
        event(
            job,
            now,
            request,
            "Failed",
            Some(&reason),
            None,
            &job.locations.failure,
        ),
    )
}

/// The container's answer (its content type and body), or the failure reason.
async fn execute(job: &Job) -> Result<(Option<String>, Vec<u8>), String> {
    let permit = tokio::time::timeout(job.ttl, job.slots.clone().acquire_owned())
        .await
        .map_err(|_| {
            format!(
                "The request expired after waiting {} seconds in the queue.",
                job.ttl.as_secs()
            )
        })?
        .map_err(|_| "The endpoint was deleted.".to_string())?;
    let _permit = permit;

    let body = match (&job.inline_body, &job.input_location) {
        (Some(b), _) => b.clone(),
        (None, Some(loc)) => {
            let (bucket, key) = s3_target(loc)?;
            Bytes::from(
                job.bus
                    .get_object_from_s3(&job.account, &bucket, &key)
                    .map_err(|e| format!("Unable to read the input at {loc}: {e}"))?,
            )
        }
        (None, None) => Bytes::new(),
    };

    let variants = job.runtime.variants(&job.endpoint_key).unwrap_or_default();
    let selected = invoke::select(
        &variants,
        invoke::Steering::default(),
        invoke::roll(),
        invoke::next_tick(),
    )
    .map_err(|_| {
        format!(
            "Endpoint {} has no running inference containers.",
            job.endpoint
        )
    })?;
    let text = |name: &str| {
        job.headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    let mut content_type = text("x-amzn-sagemaker-content-type");
    let accept = text("x-amzn-sagemaker-accept");
    let mut body = body;
    let last = selected.containers.len() - 1;
    let mut answer = None;
    for (i, c) in selected.containers.iter().enumerate() {
        let r = tokio::time::timeout(
            job.timeout,
            invoke::call_container_within(
                job.runtime.http(),
                c,
                &job.headers,
                content_type.as_deref(),
                if i == last { accept.as_deref() } else { None },
                body.clone(),
                job.timeout,
            ),
        )
        .await
        .map_err(|_| {
            format!(
                "The invocation timed out after {} seconds.",
                job.timeout.as_secs()
            )
        })?
        .map_err(|e| e.message())?;
        content_type = r.content_type.clone().or(content_type);
        body = r.body.clone();
        answer = Some(r);
    }
    let r = answer.expect("a selection always has a container");
    Ok((r.content_type, r.body.to_vec()))
}

/// The `ValidationError` for an endpoint that takes no asynchronous requests.
pub(crate) fn not_async(endpoint: &str, account: &str) -> AwsServiceError {
    super::validate::validation_error(format!(
        "Endpoint {endpoint} of account {account} is not configured for asynchronous inference."
    ))
}

#[cfg(test)]
mod tests;
