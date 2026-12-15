//! End-to-end tests for SageMaker endpoint container lifecycle, driven through
//! the real `aws-sdk-sagemaker` client against a live fakecloud server. The
//! container engine is a scripted stand-in (`FAKECLOUD_CONTAINER_CLI`) that
//! records every call and points the readiness probe at an in-process `/ping`
//! server, so no Docker daemon is needed.

use std::os::unix::fs::PermissionsExt;
use std::time::Duration;

use aws_sdk_sagemaker::types::{
    ContainerDefinition, EndpointStatus, ProductionVariant, ProductionVariantInstanceType,
};
use fakecloud_testkit::TestServer;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn client(server: &TestServer) -> aws_sdk_sagemaker::Client {
    let conf = aws_sdk_sagemaker::config::Builder::from(&server.aws_config().await).build();
    aws_sdk_sagemaker::Client::from_conf(conf)
}

/// A fake inference container: `/ping` is 200, `/invocations` echoes the body
/// upper-cased (400 `bad input` when it is `bad`) and reflects the custom
/// attributes header. Returns the port.
async fn ping_server() -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = vec![0u8; 65536];
                let mut n = 0;
                let text = loop {
                    let r = s.read(&mut buf[n..]).await.unwrap_or(0);
                    n += r;
                    let text = String::from_utf8_lossy(&buf[..n]).to_string();
                    if let Some(i) = text.find("\r\n\r\n") {
                        let len = text
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                            })
                            .unwrap_or(0);
                        if n >= i + 4 + len {
                            break text;
                        }
                    }
                    if r == 0 {
                        break text;
                    }
                };
                let body = text.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
                let resp = if text.starts_with("GET /ping") {
                    "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_string()
                } else if body == "stream" {
                    "HTTP/1.1 200 OK\r\nContent-Type: application/jsonlines\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n".to_string()
                } else if body == "bad" {
                    "HTTP/1.1 400 Bad Request\r\nContent-Length: 9\r\nConnection: close\r\n\r\nbad input".to_string()
                } else {
                    let attrs = text
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .starts_with("x-amzn-sagemaker-custom-attributes:")
                                .then(|| l.split_once(':').unwrap().1.trim().to_string())
                        })
                        .unwrap_or_default();
                    let out = body.to_uppercase();
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nX-Amzn-SageMaker-Custom-Attributes: {attrs}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{out}",
                        out.len()
                    )
                };
                let _ = s.write_all(resp.as_bytes()).await;
            });
        }
    });
    port
}

fn fake_cli(dir: &std::path::Path, ping_port: u16) -> (String, std::path::PathBuf) {
    let log = dir.join("calls.log");
    let script = dir.join("fake-docker");
    let body = format!(
        r#"#!/bin/sh
echo "$@" >> "{log}"
case "$1" in
  create) echo "cid-$$-$(date +%s%N)" ;;
  port) echo "0.0.0.0:{port}" ;;
  inspect) echo running ;;
esac
exit 0
"#,
        log = log.display(),
        port = ping_port
    );
    std::fs::write(&script, body).unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    (script.display().to_string(), log)
}

async fn wait_status(
    c: &aws_sdk_sagemaker::Client,
    name: &str,
    want: EndpointStatus,
) -> aws_sdk_sagemaker::operation::describe_endpoint::DescribeEndpointOutput {
    for _ in 0..200 {
        let d = c
            .describe_endpoint()
            .endpoint_name(name)
            .send()
            .await
            .unwrap();
        if d.endpoint_status() == Some(&want) {
            return d;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("endpoint {name} never reached {want:?}");
}

#[tokio::test]
async fn endpoint_runs_containers_and_deleting_it_removes_them() {
    let dir = tempfile::tempdir().unwrap();
    let port = ping_server().await;
    let (cli, log) = fake_cli(dir.path(), port);
    let server = TestServer::start_with_env(&[("FAKECLOUD_CONTAINER_CLI", &cli)]).await;
    let c = client(&server).await;

    c.create_model()
        .model_name("m")
        .execution_role_arn("arn:aws:iam::123456789012:role/r")
        .primary_container(ContainerDefinition::builder().image("my/image:1").build())
        .send()
        .await
        .unwrap();
    c.create_endpoint_config()
        .endpoint_config_name("cfg")
        .production_variants(
            ProductionVariant::builder()
                .variant_name("AllTraffic")
                .model_name("m")
                .initial_instance_count(2)
                .instance_type(ProductionVariantInstanceType::MlM5Large)
                .build(),
        )
        .send()
        .await
        .unwrap();
    c.create_endpoint()
        .endpoint_name("ep")
        .endpoint_config_name("cfg")
        .send()
        .await
        .unwrap();

    let d = wait_status(&c, "ep", EndpointStatus::InService).await;
    assert_eq!(d.production_variants().len(), 1);

    let calls = std::fs::read_to_string(&log).unwrap();
    let creates: Vec<_> = calls.lines().filter(|l| l.starts_with("create")).collect();
    assert_eq!(creates.len(), 2, "one container per instance: {calls}");
    assert!(creates.iter().all(|l| l.ends_with("serve")), "{calls}");
    assert!(creates.iter().all(|l| l.contains("my/image:1")), "{calls}");

    c.delete_endpoint()
        .endpoint_name("ep")
        .send()
        .await
        .unwrap();
    for _ in 0..100 {
        let calls = std::fs::read_to_string(&log).unwrap();
        if calls.lines().filter(|l| l.starts_with("rm")).count() >= 2 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "containers were not removed: {}",
        std::fs::read_to_string(&log).unwrap()
    );
}

#[tokio::test]
async fn invoke_endpoint_proxies_to_the_container() {
    let dir = tempfile::tempdir().unwrap();
    let port = ping_server().await;
    let (cli, _log) = fake_cli(dir.path(), port);
    let server = TestServer::start_with_env(&[("FAKECLOUD_CONTAINER_CLI", &cli)]).await;
    let c = client(&server).await;
    c.create_model()
        .model_name("m")
        .execution_role_arn("arn:aws:iam::123456789012:role/r")
        .primary_container(ContainerDefinition::builder().image("my/image:1").build())
        .send()
        .await
        .unwrap();
    c.create_endpoint_config()
        .endpoint_config_name("cfg")
        .production_variants(
            ProductionVariant::builder()
                .variant_name("AllTraffic")
                .model_name("m")
                .initial_instance_count(1)
                .instance_type(ProductionVariantInstanceType::MlM5Large)
                .build(),
        )
        .send()
        .await
        .unwrap();
    c.create_endpoint()
        .endpoint_name("ep")
        .endpoint_config_name("cfg")
        .send()
        .await
        .unwrap();
    wait_status(&c, "ep", EndpointStatus::InService).await;

    let conf = aws_sdk_sagemakerruntime::config::Builder::from(&server.aws_config().await).build();
    let rt = aws_sdk_sagemakerruntime::Client::from_conf(conf);

    let ok = rt
        .invoke_endpoint()
        .endpoint_name("ep")
        .content_type("text/plain")
        .custom_attributes("trace=1")
        .body(aws_sdk_sagemakerruntime::primitives::Blob::new("hello"))
        .send()
        .await
        .expect("invoke_endpoint");
    assert_eq!(ok.body().unwrap().as_ref(), b"HELLO");
    assert_eq!(ok.content_type(), Some("text/plain"));
    assert_eq!(ok.invoked_production_variant(), Some("AllTraffic"));
    assert_eq!(ok.custom_attributes(), Some("trace=1"));

    let bad = rt
        .invoke_endpoint()
        .endpoint_name("ep")
        .body(aws_sdk_sagemakerruntime::primitives::Blob::new("bad"))
        .send()
        .await
        .expect_err("model error")
        .into_service_error();
    match bad {
        aws_sdk_sagemakerruntime::operation::invoke_endpoint::InvokeEndpointError::ModelError(
            e,
        ) => {
            assert_eq!(e.original_status_code(), Some(400));
            assert_eq!(e.original_message(), Some("bad input"));
        }
        other => panic!("expected ModelError, got {other:?}"),
    }

    let missing = rt
        .invoke_endpoint()
        .endpoint_name("ep")
        .target_variant("Nope")
        .body(aws_sdk_sagemakerruntime::primitives::Blob::new("x"))
        .send()
        .await
        .expect_err("validation error")
        .into_service_error();
    assert!(matches!(
        missing,
        aws_sdk_sagemakerruntime::operation::invoke_endpoint::InvokeEndpointError::ValidationError(
            _
        )
    ));
}

#[tokio::test]
async fn invoke_endpoint_with_response_stream_delivers_the_chunks() {
    use aws_sdk_sagemakerruntime::types::ResponseStream;

    let dir = tempfile::tempdir().unwrap();
    let port = ping_server().await;
    let (cli, _log) = fake_cli(dir.path(), port);
    let server = TestServer::start_with_env(&[("FAKECLOUD_CONTAINER_CLI", &cli)]).await;
    let c = client(&server).await;
    c.create_model()
        .model_name("m")
        .execution_role_arn("arn:aws:iam::123456789012:role/r")
        .primary_container(ContainerDefinition::builder().image("my/image:1").build())
        .send()
        .await
        .unwrap();
    c.create_endpoint_config()
        .endpoint_config_name("cfg")
        .production_variants(
            ProductionVariant::builder()
                .variant_name("AllTraffic")
                .model_name("m")
                .initial_instance_count(1)
                .instance_type(ProductionVariantInstanceType::MlM5Large)
                .build(),
        )
        .send()
        .await
        .unwrap();
    c.create_endpoint()
        .endpoint_name("ep")
        .endpoint_config_name("cfg")
        .send()
        .await
        .unwrap();
    wait_status(&c, "ep", EndpointStatus::InService).await;

    let conf = aws_sdk_sagemakerruntime::config::Builder::from(&server.aws_config().await).build();
    let rt = aws_sdk_sagemakerruntime::Client::from_conf(conf);
    let mut out = rt
        .invoke_endpoint_with_response_stream()
        .endpoint_name("ep")
        .content_type("text/plain")
        .body(aws_sdk_sagemakerruntime::primitives::Blob::new("stream"))
        .send()
        .await
        .expect("invoke_endpoint_with_response_stream");
    assert_eq!(out.invoked_production_variant(), Some("AllTraffic"));
    assert_eq!(out.content_type(), Some("application/jsonlines"));
    let mut got = Vec::new();
    while let Some(ev) = out.body.recv().await.expect("event") {
        match ev {
            ResponseStream::PayloadPart(p) => got.extend_from_slice(p.bytes().unwrap().as_ref()),
            other => panic!("unexpected event {other:?}"),
        }
    }
    assert_eq!(got, b"abcdef");
}

async fn poll_object(s3: &aws_sdk_s3::Client, bucket: &str, key: &str) -> Vec<u8> {
    for _ in 0..100 {
        if let Ok(o) = s3.get_object().bucket(bucket).key(key).send().await {
            return o.body.collect().await.unwrap().into_bytes().to_vec();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("s3://{bucket}/{key} never appeared");
}

#[tokio::test]
async fn invoke_endpoint_async_writes_results_to_s3_and_notifies() {
    use aws_sdk_sagemaker::types::{
        AsyncInferenceConfig, AsyncInferenceNotificationConfig, AsyncInferenceOutputConfig,
    };

    let dir = tempfile::tempdir().unwrap();
    let port = ping_server().await;
    let (cli, _log) = fake_cli(dir.path(), port);
    let server = TestServer::start_with_env(&[("FAKECLOUD_CONTAINER_CLI", &cli)]).await;
    let c = client(&server).await;
    let s3 = server.s3_client().await;
    let sns = server.sns_client().await;
    let sqs = server.sqs_client().await;

    s3.create_bucket().bucket("async-io").send().await.unwrap();
    let topic = sns
        .create_topic()
        .name("results")
        .send()
        .await
        .unwrap()
        .topic_arn
        .unwrap();
    let queue = sqs
        .create_queue()
        .queue_name("results")
        .send()
        .await
        .unwrap()
        .queue_url
        .unwrap();
    let queue_arn = sqs
        .get_queue_attributes()
        .queue_url(&queue)
        .attribute_names(aws_sdk_sqs::types::QueueAttributeName::QueueArn)
        .send()
        .await
        .unwrap()
        .attributes
        .unwrap()
        .remove(&aws_sdk_sqs::types::QueueAttributeName::QueueArn)
        .unwrap();
    sns.subscribe()
        .topic_arn(&topic)
        .protocol("sqs")
        .endpoint(&queue_arn)
        .send()
        .await
        .unwrap();

    c.create_model()
        .model_name("m")
        .execution_role_arn("arn:aws:iam::123456789012:role/r")
        .primary_container(ContainerDefinition::builder().image("my/image:1").build())
        .send()
        .await
        .unwrap();
    c.create_endpoint_config()
        .endpoint_config_name("cfg")
        .production_variants(
            ProductionVariant::builder()
                .variant_name("AllTraffic")
                .model_name("m")
                .initial_instance_count(1)
                .instance_type(ProductionVariantInstanceType::MlM5Large)
                .build(),
        )
        .async_inference_config(
            AsyncInferenceConfig::builder()
                .output_config(
                    AsyncInferenceOutputConfig::builder()
                        .s3_output_path("s3://async-io/out")
                        .notification_config(
                            AsyncInferenceNotificationConfig::builder()
                                .success_topic(&topic)
                                .error_topic(&topic)
                                .build(),
                        )
                        .build(),
                )
                .build(),
        )
        .send()
        .await
        .unwrap();
    c.create_endpoint()
        .endpoint_name("ep")
        .endpoint_config_name("cfg")
        .send()
        .await
        .unwrap();
    wait_status(&c, "ep", EndpointStatus::InService).await;

    let conf = aws_sdk_sagemakerruntime::config::Builder::from(&server.aws_config().await).build();
    let rt = aws_sdk_sagemakerruntime::Client::from_conf(conf);

    // A request whose input lives in S3.
    s3.put_object()
        .bucket("async-io")
        .key("in/a.txt")
        .body("hello".as_bytes().to_vec().into())
        .send()
        .await
        .unwrap();
    let accepted = rt
        .invoke_endpoint_async()
        .endpoint_name("ep")
        .input_location("s3://async-io/in/a.txt")
        .content_type("text/plain")
        .inference_id("job-1")
        .send()
        .await
        .expect("invoke_endpoint_async");
    assert_eq!(accepted.inference_id(), Some("job-1"));
    assert_eq!(
        accepted.output_location(),
        Some("s3://async-io/out/job-1.out")
    );
    assert_eq!(
        accepted.failure_location(),
        Some("s3://async-io/out/job-1-error.out")
    );
    assert_eq!(
        poll_object(&s3, "async-io", "out/job-1.out").await,
        b"HELLO"
    );

    let msg = loop {
        let r = sqs
            .receive_message()
            .queue_url(&queue)
            .wait_time_seconds(1)
            .send()
            .await
            .unwrap();
        if let Some(m) = r.messages().first() {
            break m.body().unwrap().to_string();
        }
    };
    let envelope: serde_json::Value = serde_json::from_str(&msg).unwrap();
    let event: serde_json::Value =
        serde_json::from_str(envelope["Message"].as_str().unwrap()).unwrap();
    assert_eq!(event["invocationStatus"], "Completed");
    assert_eq!(event["inferenceId"], "job-1");
    assert_eq!(
        event["responseParameters"]["outputLocation"],
        "s3://async-io/out/job-1.out"
    );

    // A request the container rejects lands at the failure location.
    s3.put_object()
        .bucket("async-io")
        .key("in/bad.txt")
        .body("bad".as_bytes().to_vec().into())
        .send()
        .await
        .unwrap();
    rt.invoke_endpoint_async()
        .endpoint_name("ep")
        .input_location("s3://async-io/in/bad.txt")
        .inference_id("job-2")
        .send()
        .await
        .unwrap();
    let failure = poll_object(&s3, "async-io", "out/job-2-error.out").await;
    assert!(String::from_utf8_lossy(&failure).contains("bad input"));

    // Without an inference id one is generated, and the filename is honoured.
    let generated = rt
        .invoke_endpoint_async()
        .endpoint_name("ep")
        .input_location("s3://async-io/in/a.txt")
        .filename("named.json")
        .send()
        .await
        .unwrap();
    assert!(!generated.inference_id().unwrap().is_empty());
    assert_eq!(
        generated.output_location(),
        Some("s3://async-io/out/named.json")
    );

    // Neither an input nor a body is a validation error; so is an endpoint
    // with no AsyncInferenceConfig.
    let err = rt
        .invoke_endpoint_async()
        .endpoint_name("ep")
        .send()
        .await
        .expect_err("no input")
        .into_service_error();
    assert!(matches!(
        err,
        aws_sdk_sagemakerruntime::operation::invoke_endpoint_async::InvokeEndpointAsyncError::ValidationError(_)
    ));
}

#[tokio::test]
async fn invoke_endpoint_async_needs_an_async_endpoint() {
    let dir = tempfile::tempdir().unwrap();
    let port = ping_server().await;
    let (cli, _log) = fake_cli(dir.path(), port);
    let server = TestServer::start_with_env(&[("FAKECLOUD_CONTAINER_CLI", &cli)]).await;
    let c = client(&server).await;
    c.create_model()
        .model_name("m")
        .execution_role_arn("arn:aws:iam::123456789012:role/r")
        .primary_container(ContainerDefinition::builder().image("my/image:1").build())
        .send()
        .await
        .unwrap();
    c.create_endpoint_config()
        .endpoint_config_name("cfg")
        .production_variants(
            ProductionVariant::builder()
                .variant_name("AllTraffic")
                .model_name("m")
                .initial_instance_count(1)
                .instance_type(ProductionVariantInstanceType::MlM5Large)
                .build(),
        )
        .send()
        .await
        .unwrap();
    c.create_endpoint()
        .endpoint_name("ep")
        .endpoint_config_name("cfg")
        .send()
        .await
        .unwrap();
    wait_status(&c, "ep", EndpointStatus::InService).await;
    let conf = aws_sdk_sagemakerruntime::config::Builder::from(&server.aws_config().await).build();
    let rt = aws_sdk_sagemakerruntime::Client::from_conf(conf);
    let err = rt
        .invoke_endpoint_async()
        .endpoint_name("ep")
        .input_location("s3://b/k")
        .send()
        .await
        .expect_err("not async")
        .into_service_error();
    assert!(
        matches!(
            err,
            aws_sdk_sagemakerruntime::operation::invoke_endpoint_async::InvokeEndpointAsyncError::ValidationError(_)
        ),
        "{err:?}"
    );
}
