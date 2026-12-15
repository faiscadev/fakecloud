//! SageMaker endpoints against a real container engine: a locally built echo
//! image is deployed and invoked through the real `aws-sdk-sagemakerruntime`.
//! Like the other container tests these fail, not skip, without Docker/Podman.

use std::io::Write;
use std::process::{Command, Stdio};
use std::time::Duration;

use aws_sdk_sagemaker::types::{
    ContainerDefinition, EndpointStatus, ProductionVariant, ProductionVariantInstanceType,
};
use aws_sdk_sagemakerruntime::primitives::Blob;
use fakecloud_testkit::{detect_container_cli, TestServer};

const SERVER: &str = r#"
import os, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *a): pass
    def reply(self, code, body, ctype="text/plain", extra=()):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        for k, v in extra: self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)
    def do_GET(self):
        if self.path == "/ping": self.reply(200, b"")
        else: self.reply(404, b"no")
    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(n)
        if self.path != "/invocations": return self.reply(404, b"no")
        if body == b"bad": return self.reply(400, b"bad input")
        if body == b"env": return self.reply(200, os.environ.get("GREETING", "").encode())
        if body == b"args": return self.reply(200, " ".join(sys.argv[1:]).encode())
        if body == b"stream":
            self.send_response(200)
            self.send_header("Content-Type", "application/jsonlines")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for part in (b"abc", b"def"):
                self.wfile.write(b"%x\r\n%s\r\n" % (len(part), part)); self.wfile.flush()
            self.wfile.write(b"0\r\n\r\n")
            return
        attrs = self.headers.get("X-Amzn-SageMaker-Custom-Attributes", "")
        self.reply(200, body.upper(), "text/plain", [("X-Amzn-SageMaker-Custom-Attributes", attrs)])

ThreadingHTTPServer(("0.0.0.0", 8080), H).serve_forever()
"#;

fn cli() -> String {
    let cli = detect_container_cli();
    let ok = Command::new(&cli)
        .arg("info")
        .output()
        .is_ok_and(|o| o.status.success());
    assert!(ok, "{cli} is required: these tests run real containers");
    cli
}

/// Build the echo image (python from a base already pulled for Lambda tests).
fn build_image(cli: &str) -> String {
    let tag = format!(
        "fakecloud-e2e-sagemaker-echo:{}",
        uuid::Uuid::new_v4().simple()
    );
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("server.py"), SERVER).unwrap();
    std::fs::write(
        dir.path().join("Dockerfile"),
        "FROM public.ecr.aws/lambda/python:3.12\nCOPY server.py /server.py\nENTRYPOINT [\"python3\", \"/server.py\"]\n",
    )
    .unwrap();
    let mut child = Command::new(cli)
        .args(["build", "-q", "-t", &tag, "."])
        .current_dir(dir.path())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().map(|mut s| s.flush());
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "image build failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    tag
}

fn endpoint_containers(cli: &str, arn: &str) -> Vec<String> {
    let out = Command::new(cli)
        .args([
            "ps",
            "-aq",
            "--filter",
            &format!("label=fakecloud-sagemaker-endpoint={arn}"),
        ])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .map(str::to_string)
        .collect()
}

async fn wait_status(c: &aws_sdk_sagemaker::Client, name: &str, want: EndpointStatus) {
    for _ in 0..600 {
        let d = c
            .describe_endpoint()
            .endpoint_name(name)
            .send()
            .await
            .unwrap();
        if d.endpoint_status() == Some(&want) {
            return;
        }
        assert_ne!(
            d.endpoint_status(),
            Some(&EndpointStatus::Failed),
            "endpoint failed: {:?}",
            d.failure_reason()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("endpoint {name} never reached {want:?}");
}

#[tokio::test]
async fn a_real_container_serves_every_runtime_operation() {
    let cli = cli();
    let image = build_image(&cli);
    let server = TestServer::start().await;
    let c = aws_sdk_sagemaker::Client::from_conf(
        aws_sdk_sagemaker::config::Builder::from(&server.aws_config().await).build(),
    );
    c.create_model()
        .model_name("m")
        .execution_role_arn("arn:aws:iam::123456789012:role/r")
        .primary_container(
            ContainerDefinition::builder()
                .image(&image)
                .environment("GREETING", "hello-env")
                .build(),
        )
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
    let arn = c
        .create_endpoint()
        .endpoint_name("ep")
        .endpoint_config_name("cfg")
        .send()
        .await
        .unwrap()
        .endpoint_arn
        .unwrap();
    wait_status(&c, "ep", EndpointStatus::InService).await;
    assert_eq!(endpoint_containers(&cli, &arn).len(), 1);

    let rt = aws_sdk_sagemakerruntime::Client::from_conf(
        aws_sdk_sagemakerruntime::config::Builder::from(&server.aws_config().await).build(),
    );
    let ok = rt
        .invoke_endpoint()
        .endpoint_name("ep")
        .content_type("text/plain")
        .custom_attributes("trace=1")
        .body(Blob::new("hello"))
        .send()
        .await
        .expect("invoke_endpoint");
    assert_eq!(ok.body().unwrap().as_ref(), b"HELLO");
    assert_eq!(ok.custom_attributes(), Some("trace=1"));
    assert_eq!(ok.invoked_production_variant(), Some("AllTraffic"));

    let env = rt
        .invoke_endpoint()
        .endpoint_name("ep")
        .body(Blob::new("env"))
        .send()
        .await
        .unwrap();
    assert_eq!(env.body().unwrap().as_ref(), b"hello-env");
    let args = rt
        .invoke_endpoint()
        .endpoint_name("ep")
        .body(Blob::new("args"))
        .send()
        .await
        .unwrap();
    assert_eq!(args.body().unwrap().as_ref(), b"serve");

    let bad = rt
        .invoke_endpoint()
        .endpoint_name("ep")
        .body(Blob::new("bad"))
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

    let mut stream = rt
        .invoke_endpoint_with_response_stream()
        .endpoint_name("ep")
        .body(Blob::new("stream"))
        .send()
        .await
        .expect("stream");
    let mut got = Vec::new();
    while let Some(ev) = stream.body.recv().await.expect("event") {
        if let aws_sdk_sagemakerruntime::types::ResponseStream::PayloadPart(p) = ev {
            got.extend_from_slice(p.bytes().unwrap().as_ref());
        }
    }
    assert_eq!(got, b"abcdef");

    c.delete_endpoint()
        .endpoint_name("ep")
        .send()
        .await
        .unwrap();
    for _ in 0..100 {
        if endpoint_containers(&cli, &arn).is_empty() {
            let _ = Command::new(&cli).args(["rmi", "-f", &image]).output();
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("containers survived DeleteEndpoint");
}
