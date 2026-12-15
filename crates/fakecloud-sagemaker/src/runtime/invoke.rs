//! `InvokeEndpoint`: pick a production variant, an instance and a container,
//! then proxy the request to the container's `/invocations` route and return
//! what it answers byte for byte.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};

use fakecloud_core::service::{AwsRequest, AwsResponse, AwsServiceError, ResponseBody};

use super::containers::{RunningContainer, VariantView};
use super::eventstream;

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// How long SageMaker waits for a container to answer one invocation.
pub(crate) const INVOCATION_TIMEOUT: Duration = Duration::from_secs(60);

/// Request headers passed on to the container as they are.
const FORWARDED: &[&str] = &[
    "content-type",
    "accept",
    "x-amzn-sagemaker-custom-attributes",
    "x-amzn-sagemaker-inference-id",
    "x-amzn-sagemaker-target-model",
    "x-amzn-sagemaker-enable-explanations",
    "x-amzn-sagemaker-session-id",
    "x-amzn-sagemaker-prefix-aware-id",
];

/// Container response headers handed back to the caller.
const RETURNED: &[&str] = &[
    "x-amzn-sagemaker-custom-attributes",
    "x-amzn-sagemaker-new-session-id",
    "x-amzn-sagemaker-closed-session-id",
];

static ROUND_ROBIN: AtomicUsize = AtomicUsize::new(0);

/// Where one invocation goes.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Selected {
    pub variant: String,
    /// The containers to call, in order (several only for a serial pipeline).
    pub containers: Vec<RunningContainer>,
}

/// Why no container could be chosen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SelectError {
    /// `TargetVariant` names no variant of the endpoint.
    VariantNotFound(String),
    /// `TargetContainerHostname` names no container of the chosen instance.
    ContainerNotFound(String),
    /// Nothing is running to receive the request.
    NoCapacity,
}

/// What steers the choice, from the request headers.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Steering<'a> {
    pub target_variant: Option<&'a str>,
    pub target_container: Option<&'a str>,
    pub session_id: Option<&'a str>,
}

/// Choose the variant (by weight, or the one named), the instance (a session
/// sticks to one, otherwise round-robin) and the container(s). `roll` is a
/// uniform number in `[0, 1)` and `tick` a rotating counter, passed in so the
/// choice is testable.
pub(crate) fn select(
    variants: &[VariantView],
    steer: Steering<'_>,
    roll: f64,
    tick: usize,
) -> Result<Selected, SelectError> {
    let variant = match steer.target_variant {
        Some(name) => {
            let v = variants
                .iter()
                .find(|v| v.name == name)
                .ok_or_else(|| SelectError::VariantNotFound(name.to_string()))?;
            if v.instances.is_empty() {
                return Err(SelectError::NoCapacity);
            }
            v
        }
        None => {
            let live: Vec<&VariantView> = variants
                .iter()
                .filter(|v| v.weight > 0.0 && !v.instances.is_empty())
                .collect();
            let total: f64 = live.iter().map(|v| v.weight).sum();
            let mut point = roll.clamp(0.0, 1.0) * total;
            let mut chosen = None;
            for v in &live {
                if point < v.weight {
                    chosen = Some(*v);
                    break;
                }
                point -= v.weight;
            }
            chosen
                .or_else(|| live.last().copied())
                .ok_or(SelectError::NoCapacity)?
        }
    };
    let index = match steer.session_id {
        Some(id) => session_instance(id, &variant.instances),
        None => tick % variant.instances.len(),
    };
    let instance = &variant.instances[index];
    let containers = if variant.serial {
        instance.clone()
    } else if let Some(host) = steer.target_container {
        let c = instance
            .iter()
            .find(|c| c.hostname.as_deref() == Some(host))
            .ok_or_else(|| SelectError::ContainerNotFound(host.to_string()))?;
        vec![c.clone()]
    } else {
        instance.first().cloned().into_iter().collect()
    };
    if containers.is_empty() {
        return Err(SelectError::NoCapacity);
    }
    Ok(Selected {
        variant: variant.name.clone(),
        containers,
    })
}

/// The instance a session sticks to: rendezvous hashing over the instances'
/// container ids, so scaling the variant only moves the sessions that must
/// move (those of a removed instance, and the share a new instance takes),
/// where hashing modulo the count would reshuffle nearly every session.
fn session_instance(session: &str, instances: &[Vec<RunningContainer>]) -> usize {
    instances
        .iter()
        .enumerate()
        .max_by_key(|(_, inst)| {
            let mut h = DefaultHasher::new();
            session.hash(&mut h);
            inst.first().map(|c| c.id.as_str()).hash(&mut h);
            h.finish()
        })
        .map_or(0, |(i, _)| i)
}

/// A fresh uniform number in `[0, 1)`.
pub(crate) fn roll() -> f64 {
    (uuid::Uuid::new_v4().as_u128() >> 75) as f64 / (1u128 << 53) as f64
}

pub(crate) fn next_tick() -> usize {
    ROUND_ROBIN.fetch_add(1, Ordering::Relaxed)
}

/// The `ValidationError` for a failed selection.
pub(crate) fn select_error(e: SelectError, endpoint: &str, account: &str) -> AwsServiceError {
    match e {
        SelectError::VariantNotFound(v) => AwsServiceError::aws_error(
            StatusCode::BAD_REQUEST,
            "ValidationError",
            format!("Variant {v} for Endpoint {endpoint} of account {account} not found."),
        ),
        SelectError::ContainerNotFound(h) => AwsServiceError::aws_error(
            StatusCode::BAD_REQUEST,
            "ValidationError",
            format!("Container {h} for Endpoint {endpoint} of account {account} not found."),
        ),
        SelectError::NoCapacity => AwsServiceError::aws_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "ServiceUnavailable",
            format!("Endpoint {endpoint} has no running inference containers."),
        ),
    }
}

/// The name SageMaker uses for a container in its messages.
fn container_label(c: &RunningContainer) -> &str {
    c.hostname.as_deref().unwrap_or("primary")
}

fn model_error(status: u16, label: &str, body: &[u8]) -> AwsServiceError {
    let original = String::from_utf8_lossy(body).trim().to_string();
    let kind = if status < 500 { "client" } else { "server" };
    AwsServiceError::aws_error_with_fields(
        StatusCode::FAILED_DEPENDENCY,
        "ModelError",
        format!("Received {kind} error ({status}) from {label} with message \"{original}\"."),
        vec![
            ("OriginalStatusCode".to_string(), status.to_string()),
            (
                "OriginalMessage".to_string(),
                serde_json::Value::String(original).to_string(),
            ),
        ],
    )
}

/// POST `body` to one container's `/invocations` and return its answer once
/// the status line is in. Non-2xx answers and transport failures become the
/// model's `ModelError`.
pub(crate) async fn post_container(
    http: &reqwest::Client,
    container: &RunningContainer,
    headers: &HeaderMap,
    content_type: Option<&str>,
    accept: Option<&str>,
    body: Bytes,
    timeout: Duration,
) -> Result<reqwest::Response, AwsServiceError> {
    let label = container_label(container);
    let url = format!("http://{}:{}/invocations", container.host, container.port);
    let mut rb = http.post(url).timeout(timeout).body(body);
    for name in FORWARDED {
        if matches!(*name, "content-type" | "accept") {
            continue;
        }
        if let Some(v) = headers.get(*name).and_then(|v| v.to_str().ok()) {
            rb = rb.header(*name, v);
        }
    }
    if let Some(ct) = content_type {
        rb = rb.header("content-type", ct);
    }
    if let Some(a) = accept {
        rb = rb.header("accept", a);
    }
    let resp = match rb.send().await {
        Ok(r) => r,
        Err(e) if e.is_timeout() => {
            return Err(AwsServiceError::aws_error(
                StatusCode::FAILED_DEPENDENCY,
                "ModelError",
                format!(
                    "Your invocation timed out while waiting for a response from container {label}."
                ),
            ))
        }
        Err(e) => {
            return Err(AwsServiceError::aws_error(
                StatusCode::FAILED_DEPENDENCY,
                "ModelError",
                format!("Unable to reach container {label}: {e}"),
            ))
        }
    };
    let status = resp.status().as_u16();
    if !(200..300).contains(&status) {
        let bytes = resp.bytes().await.unwrap_or_default();
        return Err(model_error(status, label, &bytes));
    }
    Ok(resp)
}

/// What a container answered.
pub(crate) struct ContainerReply {
    pub content_type: Option<String>,
    pub headers: Vec<(&'static str, String)>,
    pub body: Bytes,
}

/// The headers of a container answer that go back to the caller.
fn returned_headers(resp: &reqwest::Response) -> Vec<(&'static str, String)> {
    RETURNED
        .iter()
        .filter_map(|name| {
            resp.headers()
                .get(*name)
                .and_then(|v| v.to_str().ok())
                .map(|v| (*name, v.to_string()))
        })
        .collect()
}

fn content_type_of(resp: &reqwest::Response) -> Option<String> {
    resp.headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

/// POST to one container and read the whole answer.
pub(crate) async fn call_container(
    http: &reqwest::Client,
    container: &RunningContainer,
    headers: &HeaderMap,
    content_type: Option<&str>,
    accept: Option<&str>,
    body: Bytes,
) -> Result<ContainerReply, AwsServiceError> {
    call_container_within(
        http,
        container,
        headers,
        content_type,
        accept,
        body,
        INVOCATION_TIMEOUT,
    )
    .await
}

/// [`call_container`] with its own time limit.
pub(crate) async fn call_container_within(
    http: &reqwest::Client,
    container: &RunningContainer,
    headers: &HeaderMap,
    content_type: Option<&str>,
    accept: Option<&str>,
    body: Bytes,
    timeout: Duration,
) -> Result<ContainerReply, AwsServiceError> {
    let resp = post_container(
        http,
        container,
        headers,
        content_type,
        accept,
        body,
        timeout,
    )
    .await?;
    let content_type = content_type_of(&resp);
    let out = returned_headers(&resp);
    let bytes = resp.bytes().await.map_err(|e| {
        AwsServiceError::aws_error(
            StatusCode::FAILED_DEPENDENCY,
            "ModelError",
            format!(
                "Container {} closed the connection: {e}",
                container_label(container)
            ),
        )
    })?;
    Ok(ContainerReply {
        content_type,
        headers: out,
        body: bytes,
    })
}

/// Run the whole `InvokeEndpoint` against `selected`: one container, or a
/// serial pipeline feeding each container's answer to the next.
pub(crate) async fn invoke(
    http: &reqwest::Client,
    selected: &Selected,
    req: &AwsRequest,
) -> Result<AwsResponse, AwsServiceError> {
    let accept = header(&req.headers, "accept");
    let mut content_type = header(&req.headers, "content-type").map(str::to_string);
    let mut body = req.body.clone();
    let last = selected.containers.len() - 1;
    let mut reply = None;
    for (i, c) in selected.containers.iter().enumerate() {
        let r = call_container(
            http,
            c,
            &req.headers,
            content_type.as_deref(),
            if i == last { accept } else { None },
            body.clone(),
        )
        .await?;
        content_type = r.content_type.clone().or(content_type);
        body = r.body.clone();
        reply = Some(r);
    }
    let reply = reply.expect("a selection always has a container");
    let mut headers = HeaderMap::new();
    for (name, value) in &reply.headers {
        if let Ok(v) = HeaderValue::from_str(value) {
            headers.insert(HeaderName::from_static(name), v);
        }
    }
    if let Ok(v) = HeaderValue::from_str(&selected.variant) {
        headers.insert(
            HeaderName::from_static("x-amzn-invoked-production-variant"),
            v,
        );
    }
    Ok(AwsResponse {
        status: StatusCode::OK,
        content_type: reply
            .content_type
            .unwrap_or_else(|| "application/octet-stream".to_string()),
        body: ResponseBody::Bytes(reply.body),
        headers,
    })
}

/// How long a response stream may run.
const STREAM_TIMEOUT: Duration = Duration::from_secs(3600);

/// `InvokeEndpointWithResponseStream`: like [`invoke`], but the last
/// container's answer is returned as an event stream, one `PayloadPart` per
/// chunk the container sent. A failure after the stream has started ends it
/// with an in-stream `ModelStreamError`, as the status line is already gone.
pub(crate) async fn invoke_stream(
    http: &reqwest::Client,
    selected: &Selected,
    req: &AwsRequest,
) -> Result<AwsResponse, AwsServiceError> {
    let accept = header(&req.headers, "x-amzn-sagemaker-accept");
    let mut content_type = header(&req.headers, "content-type").map(str::to_string);
    let mut body = req.body.clone();
    let last = selected.containers.len() - 1;
    for c in &selected.containers[..last] {
        let r = call_container(http, c, &req.headers, content_type.as_deref(), None, body).await?;
        content_type = r.content_type.or(content_type);
        body = r.body;
    }
    let container = &selected.containers[last];
    let mut resp = post_container(
        http,
        container,
        &req.headers,
        content_type.as_deref(),
        accept,
        body,
        STREAM_TIMEOUT,
    )
    .await?;
    let answer_type = content_type_of(&resp);
    let returned = returned_headers(&resp);
    let mut frames = Vec::new();
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) if !chunk.is_empty() => {
                frames.extend(eventstream::payload_part(&chunk));
            }
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(e) => {
                frames.extend(eventstream::model_stream_error(
                    &format!(
                        "Container {} ended the response stream early: {e}",
                        container_label(container)
                    ),
                    "500",
                ));
                break;
            }
        }
    }
    let mut headers = HeaderMap::new();
    for (name, value) in &returned {
        if let Ok(v) = HeaderValue::from_str(value) {
            headers.insert(HeaderName::from_static(name), v);
        }
    }
    if let Some(v) = answer_type
        .as_deref()
        .and_then(|v| HeaderValue::from_str(v).ok())
    {
        headers.insert(HeaderName::from_static("x-amzn-sagemaker-content-type"), v);
    }
    if let Ok(v) = HeaderValue::from_str(&selected.variant) {
        headers.insert(
            HeaderName::from_static("x-amzn-invoked-production-variant"),
            v,
        );
    }
    Ok(AwsResponse {
        status: StatusCode::OK,
        content_type: "application/vnd.amazon.eventstream".to_string(),
        body: ResponseBody::Bytes(Bytes::from(frames)),
        headers,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn rc(id: &str, hostname: Option<&str>) -> RunningContainer {
        RunningContainer {
            id: id.into(),
            hostname: hostname.map(str::to_string),
            host: "127.0.0.1".into(),
            port: 1,
        }
    }

    fn view(
        name: &str,
        weight: f64,
        serial: bool,
        instances: Vec<Vec<RunningContainer>>,
    ) -> VariantView {
        VariantView {
            name: name.into(),
            weight,
            serial,
            instances,
        }
    }

    fn pick(
        vs: &[VariantView],
        steer: Steering<'_>,
        roll: f64,
        tick: usize,
    ) -> Result<Selected, SelectError> {
        select(vs, steer, roll, tick)
    }

    #[test]
    fn variants_are_chosen_by_weight() {
        let vs = vec![
            view("a", 1.0, false, vec![vec![rc("a1", None)]]),
            view("b", 3.0, false, vec![vec![rc("b1", None)]]),
        ];
        let s = Steering::default();
        assert_eq!(pick(&vs, s, 0.0, 0).unwrap().variant, "a");
        assert_eq!(pick(&vs, s, 0.24, 0).unwrap().variant, "a");
        assert_eq!(pick(&vs, s, 0.26, 0).unwrap().variant, "b");
        assert_eq!(pick(&vs, s, 0.999, 0).unwrap().variant, "b");
    }

    #[test]
    fn zero_weight_and_empty_variants_never_get_traffic() {
        let vs = vec![
            view("off", 0.0, false, vec![vec![rc("o", None)]]),
            view("empty", 1.0, false, vec![]),
            view("on", 0.5, false, vec![vec![rc("n", None)]]),
        ];
        for roll in [0.0, 0.5, 0.99] {
            assert_eq!(
                pick(&vs, Steering::default(), roll, 0).unwrap().variant,
                "on"
            );
        }
    }

    #[test]
    fn target_variant_overrides_weights_even_at_zero() {
        let vs = vec![
            view("a", 1.0, false, vec![vec![rc("a1", None)]]),
            view("off", 0.0, false, vec![vec![rc("o", None)]]),
        ];
        let s = Steering {
            target_variant: Some("off"),
            ..Steering::default()
        };
        assert_eq!(pick(&vs, s, 0.0, 0).unwrap().variant, "off");
        let s = Steering {
            target_variant: Some("nope"),
            ..Steering::default()
        };
        assert_eq!(
            pick(&vs, s, 0.0, 0),
            Err(SelectError::VariantNotFound("nope".into()))
        );
    }

    #[test]
    fn instances_rotate_and_sessions_stick() {
        let vs = vec![view(
            "a",
            1.0,
            false,
            vec![
                vec![rc("i0", None)],
                vec![rc("i1", None)],
                vec![rc("i2", None)],
            ],
        )];
        let ids: Vec<String> = (0..4)
            .map(|t| {
                pick(&vs, Steering::default(), 0.0, t).unwrap().containers[0]
                    .id
                    .clone()
            })
            .collect();
        assert_eq!(ids, ["i0", "i1", "i2", "i0"]);
        let s = Steering {
            session_id: Some("sess"),
            ..Steering::default()
        };
        let first = pick(&vs, s, 0.0, 0).unwrap();
        for t in 1..6 {
            assert_eq!(pick(&vs, s, 0.0, t).unwrap(), first);
        }
    }

    #[test]
    fn a_session_stays_put_when_other_instances_come_and_go() {
        let inst = |id: &str| vec![rc(id, None)];
        let sessions: Vec<String> = (0..60).map(|i| format!("session-{i}")).collect();
        let on = |instances: Vec<Vec<RunningContainer>>, s: &str| {
            let vs = vec![view("a", 1.0, false, instances)];
            let steer = Steering {
                session_id: Some(s),
                ..Steering::default()
            };
            pick(&vs, steer, 0.0, 0).unwrap().containers[0].id.clone()
        };
        let four = || vec![inst("i0"), inst("i1"), inst("i2"), inst("i3")];
        let mut moved_on_removal = 0;
        let mut moved_on_growth = 0;
        for s in &sessions {
            let before = on(four(), s);
            // Removing an instance the session is not on leaves it alone.
            let mut fewer = four();
            fewer.retain(|i| i[0].id != "i3");
            let after_removal = on(fewer, s);
            if before != "i3" {
                assert_eq!(before, after_removal, "{s}");
            } else {
                moved_on_removal += 1;
            }
            // A new instance takes some sessions and never reshuffles the rest.
            let mut more = four();
            more.push(inst("i4"));
            let after_growth = on(more, s);
            if after_growth != before {
                assert_eq!(after_growth, "i4", "{s}");
                moved_on_growth += 1;
            }
        }
        assert!(moved_on_removal > 0 && moved_on_growth > 0);
        assert!(moved_on_growth < sessions.len() / 2, "{moved_on_growth}");
    }

    #[test]
    fn containers_are_picked_by_hostname_or_run_serially() {
        let inst = vec![rc("c1", Some("one")), rc("c2", Some("two"))];
        let direct = vec![view("a", 1.0, false, vec![inst.clone()])];
        let s = Steering {
            target_container: Some("two"),
            ..Steering::default()
        };
        assert_eq!(pick(&direct, s, 0.0, 0).unwrap().containers[0].id, "c2");
        let s = Steering {
            target_container: Some("three"),
            ..Steering::default()
        };
        assert_eq!(
            pick(&direct, s, 0.0, 0),
            Err(SelectError::ContainerNotFound("three".into()))
        );
        assert_eq!(
            pick(&direct, Steering::default(), 0.0, 0)
                .unwrap()
                .containers
                .len(),
            1
        );
        let serial = vec![view("a", 1.0, true, vec![inst])];
        let ids: Vec<_> = pick(&serial, Steering::default(), 0.0, 0)
            .unwrap()
            .containers
            .iter()
            .map(|c| c.id.clone())
            .collect();
        assert_eq!(ids, ["c1", "c2"]);
    }

    #[test]
    fn nothing_running_is_no_capacity() {
        assert_eq!(
            pick(&[], Steering::default(), 0.0, 0),
            Err(SelectError::NoCapacity)
        );
    }

    #[test]
    fn roll_stays_in_unit_interval() {
        for _ in 0..1000 {
            let r = roll();
            assert!((0.0..1.0).contains(&r));
        }
    }

    /// A one-shot HTTP server: answers every request with `response`, and
    /// reports the request text it saw.
    async fn serve(response: &'static str) -> (u16, tokio::sync::mpsc::UnboundedReceiver<String>) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = l.accept().await else {
                    return;
                };
                let tx = tx.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let mut n = 0;
                    // Read until the body (small) has arrived.
                    loop {
                        let r = s.read(&mut buf[n..]).await.unwrap_or(0);
                        n += r;
                        let text = String::from_utf8_lossy(&buf[..n]).to_string();
                        if r == 0
                            || text.contains("\r\n\r\n") && n > text.find("\r\n\r\n").unwrap() + 4
                        {
                            let _ = tx.send(text);
                            break;
                        }
                    }
                    let _ = s.write_all(response.as_bytes()).await;
                });
            }
        });
        (port, rx)
    }

    fn container(port: u16, hostname: Option<&str>) -> RunningContainer {
        RunningContainer {
            id: "x".into(),
            hostname: hostname.map(str::to_string),
            host: "127.0.0.1".into(),
            port,
        }
    }

    fn request(body: &'static str, headers: &[(&str, &str)]) -> AwsRequest {
        let mut h = HeaderMap::new();
        for (k, v) in headers {
            h.insert(
                HeaderName::from_bytes(k.as_bytes()).unwrap(),
                HeaderValue::from_str(v).unwrap(),
            );
        }
        AwsRequest {
            service: "sagemaker".into(),
            action: String::new(),
            region: "us-east-1".into(),
            account_id: "000000000000".into(),
            request_id: "req".into(),
            headers: h,
            query_params: std::collections::HashMap::new(),
            body: Bytes::from_static(body.as_bytes()),
            body_stream: parking_lot::Mutex::new(None),
            path_segments: vec![],
            raw_path: "/".into(),
            raw_query: String::new(),
            method: http::Method::POST,
            is_query_protocol: false,
            access_key_id: None,
            principal: None,
        }
    }

    #[tokio::test]
    async fn the_container_answer_is_returned_byte_for_byte() {
        let (port, mut seen) = serve(
            "HTTP/1.1 200 OK\r\nContent-Type: text/csv\r\nX-Amzn-SageMaker-Custom-Attributes: back\r\nContent-Length: 5\r\nConnection: close\r\n\r\n1,2,3",
        )
        .await;
        let sel = Selected {
            variant: "AllTraffic".into(),
            containers: vec![container(port, None)],
        };
        let req = request(
            "hello",
            &[
                ("content-type", "text/plain"),
                ("accept", "text/csv"),
                ("x-amzn-sagemaker-custom-attributes", "mine"),
                ("x-amzn-sagemaker-target-variant", "AllTraffic"),
            ],
        );
        let resp = invoke(&reqwest::Client::new(), &sel, &req).await.unwrap();
        assert_eq!(resp.status, StatusCode::OK);
        assert_eq!(resp.content_type, "text/csv");
        let ResponseBody::Bytes(b) = &resp.body else {
            panic!("bytes")
        };
        assert_eq!(&b[..], b"1,2,3");
        assert_eq!(
            resp.headers["x-amzn-invoked-production-variant"],
            "AllTraffic"
        );
        assert_eq!(resp.headers["x-amzn-sagemaker-custom-attributes"], "back");
        let text = seen.recv().await.unwrap().to_ascii_lowercase();
        assert!(text.starts_with("post /invocations "), "{text}");
        assert!(text.contains("content-type: text/plain"));
        assert!(text.contains("accept: text/csv"));
        assert!(text.contains("x-amzn-sagemaker-custom-attributes: mine"));
        assert!(!text.contains("target-variant"));
        assert!(text.ends_with("hello"));
    }

    #[tokio::test]
    async fn container_errors_become_model_errors() {
        for (status_line, code, kind) in [
            ("400 Bad Request", 400, "client"),
            ("503 Service Unavailable", 503, "server"),
        ] {
            let response: &'static str = Box::leak(
                format!(
                    "HTTP/1.1 {status_line}\r\nContent-Length: 4\r\nConnection: close\r\n\r\nnope"
                )
                .into_boxed_str(),
            );
            let (port, _seen) = serve(response).await;
            let sel = Selected {
                variant: "v".into(),
                containers: vec![container(port, None)],
            };
            let err = invoke(&reqwest::Client::new(), &sel, &request("x", &[]))
                .await
                .err()
                .unwrap();
            let AwsServiceError::AwsError {
                status,
                code: c,
                message,
                extra_fields,
                ..
            } = err
            else {
                panic!("aws error")
            };
            assert_eq!(status, StatusCode::FAILED_DEPENDENCY);
            assert_eq!(c, "ModelError");
            assert_eq!(
                message,
                format!("Received {kind} error ({code}) from primary with message \"nope\".")
            );
            assert!(extra_fields.contains(&("OriginalStatusCode".into(), code.to_string())));
            assert!(extra_fields.contains(&("OriginalMessage".into(), "\"nope\"".into())));
        }
    }

    #[tokio::test]
    async fn an_unreachable_container_is_a_model_error() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        drop(l);
        let sel = Selected {
            variant: "v".into(),
            containers: vec![container(port, None)],
        };
        let err = invoke(&reqwest::Client::new(), &sel, &request("x", &[]))
            .await
            .err()
            .unwrap();
        assert_eq!(err.code(), "ModelError");
    }

    #[tokio::test]
    async fn a_serial_pipeline_feeds_each_answer_to_the_next() {
        let (p1, mut s1) = serve("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 3\r\nConnection: close\r\n\r\n{1}").await;
        let (p2, mut s2) = serve("HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 4\r\nConnection: close\r\n\r\nDONE").await;
        let sel = Selected {
            variant: "v".into(),
            containers: vec![container(p1, Some("pre")), container(p2, Some("model"))],
        };
        let req = request(
            "raw",
            &[("content-type", "text/csv"), ("accept", "text/plain")],
        );
        let resp = invoke(&reqwest::Client::new(), &sel, &req).await.unwrap();
        assert_eq!(resp.content_type, "text/plain");
        let first = s1.recv().await.unwrap().to_ascii_lowercase();
        assert!(first.contains("content-type: text/csv") && first.ends_with("raw"));
        assert!(!first.contains("accept: text/plain"), "{first}");
        let second = s2.recv().await.unwrap().to_ascii_lowercase();
        assert!(
            second.contains("content-type: application/json") && second.ends_with("{1}"),
            "{second}"
        );
        assert!(second.contains("accept: text/plain"));
    }

    /// Frames of an event stream as `(event or exception type, payload)`.
    fn frames(mut buf: &[u8]) -> Vec<(String, Vec<u8>)> {
        let mut out = Vec::new();
        while !buf.is_empty() {
            let (h, p, total) = super::super::eventstream::tests::decode(buf);
            let kind = h
                .iter()
                .find(|(n, _)| n == ":event-type" || n == ":exception-type")
                .unwrap()
                .1
                .clone();
            out.push((kind, p));
            buf = &buf[total..];
        }
        out
    }

    /// Answer with chunked `parts`, pausing between them; `finish` ends the
    /// body cleanly, otherwise the connection drops mid-stream.
    async fn serve_chunked(parts: &'static [&'static str], finish: bool) -> u16 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        tokio::spawn(async move {
            let Ok((mut s, _)) = l.accept().await else {
                return;
            };
            let mut buf = vec![0u8; 8192];
            let _ = s.read(&mut buf).await;
            let _ = s
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/jsonlines\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
                .await;
            for p in parts {
                let _ = s
                    .write_all(format!("{:x}\r\n{p}\r\n", p.len()).as_bytes())
                    .await;
                let _ = s.flush().await;
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
            if finish {
                let _ = s.write_all(b"0\r\n\r\n").await;
            }
        });
        port
    }

    #[tokio::test]
    async fn a_stream_is_one_payload_part_per_chunk() {
        let port = serve_chunked(&["one", "two"], true).await;
        let sel = Selected {
            variant: "v".into(),
            containers: vec![container(port, None)],
        };
        let req = request("q", &[("x-amzn-sagemaker-accept", "application/jsonlines")]);
        let resp = invoke_stream(&reqwest::Client::new(), &sel, &req)
            .await
            .unwrap();
        assert_eq!(resp.content_type, "application/vnd.amazon.eventstream");
        assert_eq!(
            resp.headers["x-amzn-sagemaker-content-type"],
            "application/jsonlines"
        );
        assert_eq!(resp.headers["x-amzn-invoked-production-variant"], "v");
        let ResponseBody::Bytes(b) = &resp.body else {
            panic!("bytes")
        };
        let f = frames(b);
        assert_eq!(
            f,
            [
                ("PayloadPart".to_string(), b"one".to_vec()),
                ("PayloadPart".to_string(), b"two".to_vec())
            ]
        );
    }

    #[tokio::test]
    async fn a_stream_cut_short_ends_with_a_model_stream_error() {
        let port = serve_chunked(&["one"], false).await;
        let sel = Selected {
            variant: "v".into(),
            containers: vec![container(port, None)],
        };
        let resp = invoke_stream(&reqwest::Client::new(), &sel, &request("q", &[]))
            .await
            .unwrap();
        let ResponseBody::Bytes(b) = &resp.body else {
            panic!("bytes")
        };
        let f = frames(b);
        assert_eq!(f[0], ("PayloadPart".to_string(), b"one".to_vec()));
        assert_eq!(f.last().unwrap().0, "ModelStreamError");
        let v: serde_json::Value = serde_json::from_slice(&f.last().unwrap().1).unwrap();
        assert_eq!(v["ErrorCode"], "500");
    }

    #[tokio::test]
    async fn a_stream_container_error_is_a_model_error_before_any_frame() {
        let (port, _s) = serve("HTTP/1.1 500 Internal Server Error\r\nContent-Length: 3\r\nConnection: close\r\n\r\nerr").await;
        let sel = Selected {
            variant: "v".into(),
            containers: vec![container(port, None)],
        };
        let err = invoke_stream(&reqwest::Client::new(), &sel, &request("q", &[]))
            .await
            .err()
            .unwrap();
        assert_eq!(err.code(), "ModelError");
    }

    #[tokio::test]
    async fn a_stream_forwards_content_type_and_accept_to_the_container() {
        let (port, mut seen) =
            serve("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok").await;
        let sel = Selected {
            variant: "v".into(),
            containers: vec![container(port, None)],
        };
        let req = request(
            "q",
            &[
                ("content-type", "text/csv"),
                ("x-amzn-sagemaker-accept", "application/jsonlines"),
            ],
        );
        invoke_stream(&reqwest::Client::new(), &sel, &req)
            .await
            .unwrap();
        let text = seen.recv().await.unwrap().to_ascii_lowercase();
        assert!(text.contains("content-type: text/csv"), "{text}");
        assert!(text.contains("accept: application/jsonlines"), "{text}");
    }
}
