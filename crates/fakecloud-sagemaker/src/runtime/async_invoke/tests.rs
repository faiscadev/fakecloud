use std::collections::HashMap;

use parking_lot::Mutex;

use fakecloud_core::delivery::{S3Delivery, SnsDelivery};

use super::*;
use crate::runtime::containers::{RunningContainer, VariantView};

fn config() -> AsyncConfig {
    AsyncConfig {
        output_path: "s3://out-bucket/results/".into(),
        failure_path: None,
        success_topic: Some("arn:aws:sns:us-east-1:000000000000:ok".into()),
        error_topic: Some("arn:aws:sns:us-east-1:000000000000:bad".into()),
        max_concurrent_per_instance: 4,
    }
}

#[test]
fn the_config_is_read_from_the_endpoint_config_record() {
    let record = json!({
        "AsyncInferenceConfig": {
            "OutputConfig": {
                "S3OutputPath": "s3://b/p",
                "S3FailurePath": "s3://f/q",
                "NotificationConfig": {"SuccessTopic": "arn:ok", "ErrorTopic": "arn:err"}
            },
            "ClientConfig": {"MaxConcurrentInvocationsPerInstance": 2}
        }
    });
    let c = AsyncConfig::from_record(&record).unwrap();
    assert_eq!(c.output_path, "s3://b/p");
    assert_eq!(c.failure_path.as_deref(), Some("s3://f/q"));
    assert_eq!(c.success_topic.as_deref(), Some("arn:ok"));
    assert_eq!(c.error_topic.as_deref(), Some("arn:err"));
    assert_eq!(c.max_concurrent_per_instance, 2);
    assert!(AsyncConfig::from_record(&json!({})).is_none());
    let minimal = json!({"AsyncInferenceConfig": {"OutputConfig": {"S3OutputPath": "s3://b"}}});
    let c = AsyncConfig::from_record(&minimal).unwrap();
    assert_eq!(c.max_concurrent_per_instance, DEFAULT_CONCURRENCY);
    assert!(c.success_topic.is_none());
}

#[test]
fn locations_follow_the_output_and_failure_paths() {
    let l = locations(&config(), "id-1", None, None).unwrap();
    assert_eq!(l.output, "s3://out-bucket/results/id-1.out");
    assert_eq!(l.failure, "s3://out-bucket/results/id-1-error.out");

    let mut c = config();
    c.failure_path = Some("s3://fail-bucket/errs".into());
    let l = locations(&c, "id-1", Some("a/b"), Some("mine.json")).unwrap();
    assert_eq!(l.output, "s3://out-bucket/results/a/b/mine.json");
    assert_eq!(l.failure, "s3://fail-bucket/errs/a/b/id-1-error.out");

    c.output_path = "s3://bare".into();
    assert_eq!(
        locations(&c, "x", None, None).unwrap().output,
        "s3://bare/x.out"
    );
    c.output_path = "not-s3".into();
    assert!(locations(&c, "x", None, None).is_none());
}

#[test]
fn headers_set_the_ttl_and_timeout() {
    let mut h = HeaderMap::new();
    assert_eq!(ttl(&h), Duration::from_secs(21_600));
    assert_eq!(timeout(&h), Duration::from_secs(900));
    h.insert("x-amzn-sagemaker-requestttlseconds", "90".parse().unwrap());
    h.insert(
        "x-amzn-sagemaker-invocationtimeoutseconds",
        "5".parse().unwrap(),
    );
    assert_eq!(ttl(&h), Duration::from_secs(90));
    assert_eq!(timeout(&h), Duration::from_secs(5));
}

#[test]
fn the_accepted_answer_carries_the_id_and_locations() {
    let l = locations(&config(), "id-1", None, None).unwrap();
    let r = accepted("id-1", &l);
    assert_eq!(r.status, StatusCode::ACCEPTED);
    assert_eq!(
        r.headers["x-amzn-sagemaker-outputlocation"],
        "s3://out-bucket/results/id-1.out"
    );
    assert_eq!(
        r.headers["x-amzn-sagemaker-failurelocation"],
        "s3://out-bucket/results/id-1-error.out"
    );
    let fakecloud_core::service::ResponseBody::Bytes(b) = &r.body else {
        panic!("bytes")
    };
    assert_eq!(
        serde_json::from_slice::<Value>(b).unwrap(),
        json!({"InferenceId": "id-1"})
    );
}

#[derive(Default)]
struct FakeS3(Mutex<HashMap<String, Vec<u8>>>);

impl S3Delivery for FakeS3 {
    fn put_object(
        &self,
        account_id: &str,
        bucket: &str,
        key: &str,
        body: Vec<u8>,
        _content_type: Option<&str>,
    ) -> Result<(), String> {
        self.0
            .lock()
            .insert(format!("{account_id}/{bucket}/{key}"), body);
        Ok(())
    }
    fn get_object(&self, account_id: &str, bucket: &str, key: &str) -> Result<Vec<u8>, String> {
        self.0
            .lock()
            .get(&format!("{account_id}/{bucket}/{key}"))
            .cloned()
            .ok_or_else(|| "NoSuchKey".to_string())
    }
}

#[derive(Default)]
struct FakeSns(Mutex<Vec<(String, Value)>>);

impl SnsDelivery for FakeSns {
    fn publish_to_topic(&self, topic_arn: &str, message: &str, _subject: Option<&str>) {
        self.0.lock().push((
            topic_arn.to_string(),
            serde_json::from_str(message).unwrap(),
        ));
    }
}

/// A container server answering `/invocations` with `status` and `body`.
async fn container(status: &'static str, body: &'static str) -> RunningContainer {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = l.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let _ = s.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: text/csv\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
            });
        }
    });
    RunningContainer {
        id: "c".into(),
        hostname: None,
        host: "127.0.0.1".into(),
        port,
    }
}

struct Harness {
    s3: Arc<FakeS3>,
    sns: Arc<FakeSns>,
    job: Job,
}

async fn harness(status: &'static str, body: &'static str) -> Harness {
    let s3 = Arc::new(FakeS3::default());
    let sns = Arc::new(FakeSns::default());
    let bus = Arc::new(DeliveryBus::new().with_s3(s3.clone()).with_sns(sns.clone()));
    let c = container(status, body).await;
    let rt = crate::runtime::containers::EndpointRuntime::for_tests("ep-key", {
        vec![VariantView {
            name: "AllTraffic".into(),
            weight: 1.0,
            serial: false,
            instances: vec![vec![c]],
        }]
    });
    let cfg = config();
    let locations = locations(&cfg, "id-1", None, None).unwrap();
    let job = Job {
        runtime: Arc::new(rt),
        bus,
        slots: Arc::new(tokio::sync::Semaphore::new(1)),
        config: cfg,
        account: "000000000000".into(),
        region: "us-east-1".into(),
        endpoint: "ep".into(),
        endpoint_key: "ep-key".into(),
        inference_id: "id-1".into(),
        locations,
        headers: HeaderMap::new(),
        inline_body: Some(Bytes::from_static(b"a,b")),
        input_location: None,
        ttl: Duration::from_secs(60),
        timeout: Duration::from_secs(5),
        received: Utc::now(),
    };
    Harness { s3, sns, job }
}

#[tokio::test]
async fn a_successful_invocation_writes_the_output_and_notifies_success() {
    let h = harness("200 OK", "1,2").await;
    run(h.job).await;
    let stored = h.s3.0.lock();
    assert_eq!(
        stored["000000000000/out-bucket/results/id-1.out"],
        b"1,2".to_vec()
    );
    assert!(!stored.keys().any(|k| k.ends_with("-error.out")));
    let sent = h.sns.0.lock();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, "arn:aws:sns:us-east-1:000000000000:ok");
    assert_eq!(sent[0].1["invocationStatus"], "Completed");
    assert_eq!(sent[0].1["inferenceId"], "id-1");
    assert_eq!(
        sent[0].1["responseParameters"]["outputLocation"],
        "s3://out-bucket/results/id-1.out"
    );
    assert_eq!(sent[0].1["eventSource"], "aws:sagemaker");
}

#[tokio::test]
async fn a_container_error_writes_the_failure_and_notifies_the_error_topic() {
    let h = harness("500 Internal Server Error", "kaboom").await;
    run(h.job).await;
    let stored = h.s3.0.lock();
    assert!(!stored.keys().any(|k| k.ends_with("id-1.out")));
    let failure =
        String::from_utf8(stored["000000000000/out-bucket/results/id-1-error.out"].clone())
            .unwrap();
    assert!(failure.contains("kaboom"), "{failure}");
    let sent = h.sns.0.lock();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, "arn:aws:sns:us-east-1:000000000000:bad");
    assert_eq!(sent[0].1["invocationStatus"], "Failed");
    assert!(sent[0].1["failureReason"]
        .as_str()
        .unwrap()
        .contains("kaboom"));
}

#[tokio::test]
async fn an_input_location_is_read_from_s3() {
    let mut h = harness("200 OK", "ok").await;
    h.s3.put_object("000000000000", "in", "data.csv", b"x,y".to_vec(), None)
        .unwrap();
    h.job.inline_body = None;
    h.job.input_location = Some("s3://in/data.csv".into());
    run(h.job).await;
    assert!(h
        .s3
        .0
        .lock()
        .contains_key("000000000000/out-bucket/results/id-1.out"));
}

#[tokio::test]
async fn a_missing_input_fails_the_invocation() {
    let mut h = harness("200 OK", "ok").await;
    h.job.inline_body = None;
    h.job.input_location = Some("s3://in/missing.csv".into());
    run(h.job).await;
    let sent = h.sns.0.lock();
    assert_eq!(sent[0].1["invocationStatus"], "Failed");
    assert!(sent[0].1["failureReason"]
        .as_str()
        .unwrap()
        .contains("missing.csv"));
}

#[tokio::test]
async fn a_request_that_waits_past_its_ttl_expires() {
    let mut h = harness("200 OK", "ok").await;
    h.job.slots = Arc::new(tokio::sync::Semaphore::new(0));
    h.job.ttl = Duration::from_millis(50);
    run(h.job).await;
    let sent = h.sns.0.lock();
    assert_eq!(sent[0].1["invocationStatus"], "Failed");
    assert!(sent[0].1["failureReason"]
        .as_str()
        .unwrap()
        .contains("expired"));
}

#[test]
fn slots_scale_with_the_instances() {
    assert_eq!(slot_count(&config(), 3), 12);
    assert_eq!(slot_count(&config(), 0), 4);
}
