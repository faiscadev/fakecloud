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

/// Serves `200` to anything; returns the port.
async fn ping_server() -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let _ = s.read(&mut buf).await;
                let _ = s
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await;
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
