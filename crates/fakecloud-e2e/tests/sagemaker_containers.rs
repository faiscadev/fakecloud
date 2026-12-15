//! SageMaker endpoints against a real container engine: a locally built echo
//! image is deployed and called through the real `aws-sdk-sagemakerruntime`.
//! Like the other container tests these fail, not skip, without Docker/Podman.

use std::process::{Command, Stdio};
use std::time::Duration;

use aws_sdk_sagemaker::types::{
    AsyncInferenceConfig, AsyncInferenceNotificationConfig, AsyncInferenceOutputConfig,
    ContainerDefinition, EndpointStatus, InferenceExecutionConfig, InferenceExecutionMode,
    ProductionVariant, ProductionVariantInstanceType,
};
use aws_sdk_sagemakerruntime::operation::invoke_endpoint::InvokeEndpointError;
use aws_sdk_sagemakerruntime::primitives::Blob;
use fakecloud_testkit::{detect_container_cli, TestServer};

/// The echo container. The request body picks what it does:
/// `env` -> `$GREETING`, `variant` -> `$VARIANT`, `who` -> its hostname,
/// `args` -> its arguments, `model` -> `/opt/ml/model/model.txt`, `bad` -> a
/// 400, `stream` -> a chunked answer, anything else -> upper-cased + `$SUFFIX`.
const SERVER: &str = r#"
import os, socket, sys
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
        if body == b"variant": return self.reply(200, os.environ.get("VARIANT", "").encode())
        if body == b"who": return self.reply(200, socket.gethostname().encode())
        if body == b"model": return self.reply(200, open("/opt/ml/model/model.txt", "rb").read())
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
        self.reply(200, body.upper() + os.environ.get("SUFFIX", "").encode(), "text/plain", [("X-Amzn-SageMaker-Custom-Attributes", attrs)])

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
    let child = Command::new(cli)
        .args(["build", "-q", "-t", &tag, "."])
        .current_dir(dir.path())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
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

struct Env {
    cli: String,
    image: String,
    server: TestServer,
    c: aws_sdk_sagemaker::Client,
    rt: aws_sdk_sagemakerruntime::Client,
    s3: aws_sdk_s3::Client,
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = Command::new(&self.cli)
            .args(["rmi", "-f", &self.image])
            .output();
    }
}

async fn env_on(server: TestServer) -> Env {
    let cli = cli();
    let image = build_image(&cli);
    let conf = server.aws_config().await;
    Env {
        c: aws_sdk_sagemaker::Client::from_conf(
            aws_sdk_sagemaker::config::Builder::from(&conf).build(),
        ),
        rt: aws_sdk_sagemakerruntime::Client::from_conf(
            aws_sdk_sagemakerruntime::config::Builder::from(&conf).build(),
        ),
        s3: server.s3_client().await,
        cli,
        image,
        server,
    }
}

async fn env() -> Env {
    env_on(TestServer::start().await).await
}

fn container(
    image: &str,
    vars: &[(&str, &str)],
) -> aws_sdk_sagemaker::types::builders::ContainerDefinitionBuilder {
    let mut b = ContainerDefinition::builder().image(image);
    for (k, v) in vars {
        b = b.environment(*k, *v);
    }
    b
}

fn variant(name: &str, model: &str, instances: i32, weight: f32) -> ProductionVariant {
    ProductionVariant::builder()
        .variant_name(name)
        .model_name(model)
        .initial_instance_count(instances)
        .initial_variant_weight(weight)
        .instance_type(ProductionVariantInstanceType::MlM5Large)
        .build()
}

impl Env {
    async fn model(&self, name: &str, vars: &[(&str, &str)]) {
        self.c
            .create_model()
            .model_name(name)
            .execution_role_arn("arn:aws:iam::123456789012:role/r")
            .primary_container(container(&self.image, vars).build())
            .send()
            .await
            .unwrap();
    }

    async fn config(&self, name: &str, variants: Vec<ProductionVariant>) {
        let mut b = self.c.create_endpoint_config().endpoint_config_name(name);
        for v in variants {
            b = b.production_variants(v);
        }
        b.send().await.unwrap();
    }

    /// Create `name` on `config` and wait until it is in service.
    async fn deploy(&self, name: &str, config: &str) -> String {
        let arn = self
            .c
            .create_endpoint()
            .endpoint_name(name)
            .endpoint_config_name(config)
            .send()
            .await
            .unwrap()
            .endpoint_arn
            .unwrap();
        self.wait(name, EndpointStatus::InService).await;
        arn
    }

    async fn wait(&self, name: &str, want: EndpointStatus) {
        for _ in 0..600 {
            let d = self
                .c
                .describe_endpoint()
                .endpoint_name(name)
                .send()
                .await
                .unwrap();
            if d.endpoint_status() == Some(&want) {
                return;
            }
            if want != EndpointStatus::Failed {
                assert_ne!(
                    d.endpoint_status(),
                    Some(&EndpointStatus::Failed),
                    "endpoint failed: {:?}",
                    d.failure_reason()
                );
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        panic!("endpoint {name} never reached {want:?}");
    }

    /// The text the container answers to `body`.
    async fn ask(&self, endpoint: &str, body: &str) -> String {
        let out = self
            .rt
            .invoke_endpoint()
            .endpoint_name(endpoint)
            .body(Blob::new(body))
            .send()
            .await
            .unwrap_or_else(|e| panic!("invoke {body}: {e:?}"));
        String::from_utf8(out.body().unwrap().as_ref().to_vec()).unwrap()
    }

    async fn describe(
        &self,
        name: &str,
    ) -> aws_sdk_sagemaker::operation::describe_endpoint::DescribeEndpointOutput {
        self.c
            .describe_endpoint()
            .endpoint_name(name)
            .send()
            .await
            .unwrap()
    }

    async fn containers_of(&self, arn: &str, want: usize) {
        for _ in 0..150 {
            if endpoint_containers(&self.cli, arn).len() == want {
                return;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        panic!(
            "expected {want} containers, found {:?}",
            endpoint_containers(&self.cli, arn)
        );
    }
}

#[tokio::test]
async fn a_real_container_serves_every_runtime_operation() {
    let e = env().await;
    e.model("m", &[("GREETING", "hello-env")]).await;
    e.config("cfg", vec![variant("AllTraffic", "m", 1, 1.0)])
        .await;
    let arn = e.deploy("ep-basic", "cfg").await;
    e.containers_of(&arn, 1).await;

    let ok =
        e.rt.invoke_endpoint()
            .endpoint_name("ep-basic")
            .content_type("text/plain")
            .custom_attributes("trace=1")
            .body(Blob::new("hello"))
            .send()
            .await
            .expect("invoke_endpoint");
    assert_eq!(ok.body().unwrap().as_ref(), b"HELLO");
    assert_eq!(ok.custom_attributes(), Some("trace=1"));
    assert_eq!(ok.invoked_production_variant(), Some("AllTraffic"));
    assert_eq!(e.ask("ep-basic", "env").await, "hello-env");
    assert_eq!(e.ask("ep-basic", "args").await, "serve");

    let bad =
        e.rt.invoke_endpoint()
            .endpoint_name("ep-basic")
            .body(Blob::new("bad"))
            .send()
            .await
            .expect_err("model error")
            .into_service_error();
    match bad {
        InvokeEndpointError::ModelError(m) => {
            assert_eq!(m.original_status_code(), Some(400));
            assert_eq!(m.original_message(), Some("bad input"));
        }
        other => panic!("expected ModelError, got {other:?}"),
    }

    let mut stream =
        e.rt.invoke_endpoint_with_response_stream()
            .endpoint_name("ep-basic")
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

    e.c.delete_endpoint()
        .endpoint_name("ep-basic")
        .send()
        .await
        .unwrap();
    e.containers_of(&arn, 0).await;
}

#[tokio::test]
async fn instances_variants_and_sessions_route_like_sagemaker() {
    let e = env().await;
    e.model("a", &[("VARIANT", "a")]).await;
    e.model("b", &[("VARIANT", "b")]).await;
    e.config(
        "cfg",
        vec![variant("VarA", "a", 2, 1.0), variant("VarB", "b", 1, 0.0)],
    )
    .await;
    let arn = e.deploy("ep-routing", "cfg").await;
    e.containers_of(&arn, 3).await;

    // Weight 0 gets no traffic; the two instances of VarA share it.
    let mut hosts = std::collections::HashSet::new();
    for _ in 0..8 {
        hosts.insert(e.ask("ep-routing", "who").await);
    }
    for _ in 0..4 {
        assert_eq!(e.ask("ep-routing", "variant").await, "a");
    }
    assert_eq!(hosts.len(), 2, "both instances serve: {hosts:?}");

    // TargetVariant reaches the zero-weight variant.
    let b =
        e.rt.invoke_endpoint()
            .endpoint_name("ep-routing")
            .target_variant("VarB")
            .body(Blob::new("variant"))
            .send()
            .await
            .unwrap();
    assert_eq!(b.body().unwrap().as_ref(), b"b");
    assert_eq!(b.invoked_production_variant(), Some("VarB"));

    // A session sticks to one instance.
    let mut seen = std::collections::HashSet::new();
    for _ in 0..6 {
        let r =
            e.rt.invoke_endpoint()
                .endpoint_name("ep-routing")
                .target_variant("VarA")
                .session_id("my-session")
                .body(Blob::new("who"))
                .send()
                .await
                .unwrap();
        seen.insert(r.body().unwrap().as_ref().to_vec());
    }
    assert_eq!(seen.len(), 1);

    // An unknown variant is a ValidationError.
    let err =
        e.rt.invoke_endpoint()
            .endpoint_name("ep-routing")
            .target_variant("Nope")
            .body(Blob::new("x"))
            .send()
            .await
            .expect_err("unknown variant")
            .into_service_error();
    assert!(matches!(err, InvokeEndpointError::ValidationError(_)));

    // Scaling a variant through the weights API scales its containers.
    e.c.update_endpoint_weights_and_capacities()
        .endpoint_name("ep-routing")
        .desired_weights_and_capacities(
            aws_sdk_sagemaker::types::DesiredWeightAndCapacity::builder()
                .variant_name("VarA")
                .desired_instance_count(1)
                .build(),
        )
        .send()
        .await
        .unwrap();
    e.wait("ep-routing", EndpointStatus::InService).await;
    e.containers_of(&arn, 2).await;
}

#[tokio::test]
async fn multi_container_models_run_directly_or_as_a_serial_pipeline() {
    let e = env().await;
    let pipeline = |mode: InferenceExecutionMode| {
        e.c.create_model()
            .execution_role_arn("arn:aws:iam::123456789012:role/r")
            .inference_execution_config(InferenceExecutionConfig::builder().mode(mode).build())
            .containers(
                container(&e.image, &[("SUFFIX", "-1")])
                    .container_hostname("one")
                    .build(),
            )
            .containers(
                container(&e.image, &[("SUFFIX", "-2")])
                    .container_hostname("two")
                    .build(),
            )
    };
    pipeline(InferenceExecutionMode::Serial)
        .model_name("serial")
        .send()
        .await
        .unwrap();
    pipeline(InferenceExecutionMode::Direct)
        .model_name("direct")
        .send()
        .await
        .unwrap();
    e.config("cs", vec![variant("AllTraffic", "serial", 1, 1.0)])
        .await;
    e.config("cd", vec![variant("AllTraffic", "direct", 1, 1.0)])
        .await;
    let sarn = e.deploy("serial-ep", "cs").await;
    let darn = e.deploy("direct-ep", "cd").await;
    e.containers_of(&sarn, 2).await;
    e.containers_of(&darn, 2).await;

    // Serial: each container's answer feeds the next. "hello" -> "HELLO-1" -> "HELLO-1-2".
    assert_eq!(e.ask("serial-ep", "hello").await, "HELLO-1-2");

    // Direct: the hostname picks the container, the first one by default.
    assert_eq!(e.ask("direct-ep", "hello").await, "HELLO-1");
    let two =
        e.rt.invoke_endpoint()
            .endpoint_name("direct-ep")
            .target_container_hostname("two")
            .body(Blob::new("hello"))
            .send()
            .await
            .unwrap();
    assert_eq!(two.body().unwrap().as_ref(), b"HELLO-2");
    let err =
        e.rt.invoke_endpoint()
            .endpoint_name("direct-ep")
            .target_container_hostname("three")
            .body(Blob::new("hello"))
            .send()
            .await
            .expect_err("unknown container")
            .into_service_error();
    assert!(matches!(err, InvokeEndpointError::ValidationError(_)));
}

#[tokio::test]
async fn model_data_is_copied_from_s3_into_the_container() {
    let e = env().await;
    e.s3.create_bucket().bucket("models").send().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("model.txt"), "weights-v1").unwrap();
    let tgz = dir.path().join("model.tar.gz");
    let status = Command::new("tar")
        .args(["czf"])
        .arg(&tgz)
        .arg("-C")
        .arg(dir.path())
        .arg("model.txt")
        .status()
        .unwrap();
    assert!(status.success());
    e.s3.put_object()
        .bucket("models")
        .key("m/model.tar.gz")
        .body(std::fs::read(&tgz).unwrap().into())
        .send()
        .await
        .unwrap();
    e.c.create_model()
        .model_name("m")
        .execution_role_arn("arn:aws:iam::123456789012:role/r")
        .primary_container(
            container(&e.image, &[])
                .model_data_url("s3://models/m/model.tar.gz")
                .build(),
        )
        .send()
        .await
        .unwrap();
    e.config("cfg", vec![variant("AllTraffic", "m", 1, 1.0)])
        .await;
    e.deploy("ep-model", "cfg").await;
    assert_eq!(e.ask("ep-model", "model").await, "weights-v1");

    // Model data that is not in S3 fails the endpoint, with the reason.
    e.c.create_model()
        .model_name("missing")
        .execution_role_arn("arn:aws:iam::123456789012:role/r")
        .primary_container(
            container(&e.image, &[])
                .model_data_url("s3://models/nope/model.tar.gz")
                .build(),
        )
        .send()
        .await
        .unwrap();
    e.config("cfg2", vec![variant("AllTraffic", "missing", 1, 1.0)])
        .await;
    e.c.create_endpoint()
        .endpoint_name("ep-model-2")
        .endpoint_config_name("cfg2")
        .send()
        .await
        .unwrap();
    e.wait("ep-model-2", EndpointStatus::Failed).await;
    assert!(e
        .describe("ep-model-2")
        .await
        .failure_reason()
        .unwrap()
        .contains("nope/model.tar.gz"));
}

#[tokio::test]
async fn updates_swap_containers_and_failed_ones_roll_back() {
    let e = env().await;
    e.model("v1", &[("GREETING", "one")]).await;
    e.model("v2", &[("GREETING", "two")]).await;
    e.c.create_model()
        .model_name("broken")
        .execution_role_arn("arn:aws:iam::123456789012:role/r")
        .primary_container(
            ContainerDefinition::builder()
                .image("127.0.0.1:1/fakecloud-e2e/does-not-exist:0")
                .build(),
        )
        .send()
        .await
        .unwrap();
    e.config("c1", vec![variant("AllTraffic", "v1", 1, 1.0)])
        .await;
    e.config("c2", vec![variant("AllTraffic", "v2", 1, 1.0)])
        .await;
    e.config("c3", vec![variant("AllTraffic", "broken", 1, 1.0)])
        .await;
    let arn = e.deploy("ep-update", "c1").await;
    assert_eq!(e.ask("ep-update", "env").await, "one");

    // A good update serves the new model once it is in service, then only
    // the new container remains.
    e.c.update_endpoint()
        .endpoint_name("ep-update")
        .endpoint_config_name("c2")
        .send()
        .await
        .unwrap();
    // The old container keeps answering while the new one starts.
    assert!(matches!(
        e.ask("ep-update", "env").await.as_str(),
        "one" | "two"
    ));
    e.wait("ep-update", EndpointStatus::InService).await;
    assert_eq!(
        e.describe("ep-update").await.endpoint_status(),
        Some(&EndpointStatus::InService)
    );
    e.containers_of(&arn, 1).await;
    assert_eq!(e.ask("ep-update", "env").await, "two");

    // An update whose image cannot be pulled rolls back, still serving "two".
    e.c.update_endpoint()
        .endpoint_name("ep-update")
        .endpoint_config_name("c3")
        .send()
        .await
        .unwrap();
    for _ in 0..120 {
        let d = e.describe("ep-update").await;
        if d.failure_reason().is_some() {
            assert_eq!(d.endpoint_status(), Some(&EndpointStatus::InService));
            assert_eq!(d.endpoint_config_name(), Some("c2"));
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        e.describe("ep-update").await.failure_reason().is_some(),
        "update never failed"
    );
    assert_eq!(e.ask("ep-update", "env").await, "two");
    e.containers_of(&arn, 1).await;

    // A create with that image is Failed, and leaves no container behind.
    e.c.create_endpoint()
        .endpoint_name("bad")
        .endpoint_config_name("c3")
        .send()
        .await
        .unwrap();
    e.wait("bad", EndpointStatus::Failed).await;
    assert!(e.describe("bad").await.failure_reason().is_some());
    let err =
        e.rt.invoke_endpoint()
            .endpoint_name("bad")
            .body(Blob::new("x"))
            .send()
            .await
            .expect_err("failed endpoint")
            .into_service_error();
    assert!(
        matches!(err, InvokeEndpointError::ValidationError(_)),
        "{err:?}"
    );
}

#[tokio::test]
async fn async_inference_runs_in_the_container_and_reports_through_s3_and_sns() {
    let e = env().await;
    let sns = e.server.sns_client().await;
    let sqs = e.server.sqs_client().await;
    e.s3.create_bucket()
        .bucket("async-io")
        .send()
        .await
        .unwrap();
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

    e.model("m", &[]).await;
    e.c.create_endpoint_config()
        .endpoint_config_name("cfg")
        .production_variants(variant("AllTraffic", "m", 1, 1.0))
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
    e.deploy("ep-async", "cfg").await;

    let put = |key: &'static str, body: &'static str| {
        let s3 = e.s3.clone();
        async move {
            s3.put_object()
                .bucket("async-io")
                .key(key)
                .body(body.as_bytes().to_vec().into())
                .send()
                .await
                .unwrap();
        }
    };
    put("in/a.txt", "hello").await;
    let accepted =
        e.rt.invoke_endpoint_async()
            .endpoint_name("ep-async")
            .input_location("s3://async-io/in/a.txt")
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
        poll_object(&e.s3, "async-io", "out/job-1.out").await,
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

    // The container rejects this input: the reason lands at the failure location.
    put("in/bad.txt", "bad").await;
    e.rt.invoke_endpoint_async()
        .endpoint_name("ep-async")
        .input_location("s3://async-io/in/bad.txt")
        .inference_id("job-2")
        .send()
        .await
        .unwrap();
    let failure = poll_object(&e.s3, "async-io", "out/job-2-error.out").await;
    assert!(String::from_utf8_lossy(&failure).contains("bad input"));

    // The inline body (newer than the SDK's model) goes straight over HTTP.
    let r = reqwest::Client::new()
        .post(format!("{}/endpoints/ep-async/async-invocations", e.server.endpoint()))
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/sagemaker/aws4_request, SignedHeaders=host, Signature=x",
        )
        .header("x-amzn-sagemaker-inference-id", "job-3")
        .body("inline")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 202);
    assert_eq!(
        poll_object(&e.s3, "async-io", "out/job-3.out").await,
        b"INLINE"
    );

    // Body and InputLocation together, or neither, are rejected.
    let both = reqwest::Client::new()
        .post(format!("{}/endpoints/ep-async/async-invocations", e.server.endpoint()))
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/sagemaker/aws4_request, SignedHeaders=host, Signature=x",
        )
        .header("x-amzn-sagemaker-inputlocation", "s3://async-io/in/a.txt")
        .body("inline")
        .send()
        .await
        .unwrap();
    assert_eq!(both.status(), 400);
    assert!(both.text().await.unwrap().contains("mutually exclusive"));

    // Neither an inline body nor an InputLocation is rejected too.
    let neither = reqwest::Client::new()
        .post(format!(
            "{}/endpoints/ep-async/async-invocations",
            e.server.endpoint()
        ))
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=test/20260101/us-east-1/sagemaker/aws4_request, SignedHeaders=host, Signature=x",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(neither.status(), 400);
    assert!(neither.text().await.unwrap().contains("ValidationError"));

    // A plain endpoint takes no async requests.
    e.config("plain", vec![variant("AllTraffic", "m", 1, 1.0)])
        .await;
    e.deploy("sync-only", "plain").await;
    let err =
        e.rt.invoke_endpoint_async()
            .endpoint_name("sync-only")
            .input_location("s3://async-io/in/a.txt")
            .send()
            .await
            .expect_err("not async")
            .into_service_error();
    assert!(matches!(
        err,
        aws_sdk_sagemakerruntime::operation::invoke_endpoint_async::InvokeEndpointAsyncError::ValidationError(_)
    ));
}

async fn poll_object(s3: &aws_sdk_s3::Client, bucket: &str, key: &str) -> Vec<u8> {
    for _ in 0..150 {
        if let Ok(o) = s3.get_object().bucket(bucket).key(key).send().await {
            return o.body.collect().await.unwrap().into_bytes().to_vec();
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("s3://{bucket}/{key} never appeared");
}

#[tokio::test]
async fn reset_removes_containers_and_a_restart_brings_endpoints_back() {
    let data = tempfile::tempdir().unwrap();
    let server = TestServer::start_full(
        &[],
        &[
            "--storage-mode",
            "persistent",
            "--data-path",
            &data.path().display().to_string(),
        ],
    )
    .await;
    let mut e = env_on(server).await;
    e.model("m", &[("GREETING", "persisted")]).await;
    e.config("cfg", vec![variant("AllTraffic", "m", 1, 1.0)])
        .await;
    let arn = e.deploy("ep-reset", "cfg").await;
    assert_eq!(e.ask("ep-reset", "env").await, "persisted");

    // A restart loses the containers; the persisted endpoint is re-converged.
    e.server.restart().await;
    let conf = e.server.aws_config().await;
    e.c = aws_sdk_sagemaker::Client::from_conf(
        aws_sdk_sagemaker::config::Builder::from(&conf).build(),
    );
    e.rt = aws_sdk_sagemakerruntime::Client::from_conf(
        aws_sdk_sagemakerruntime::config::Builder::from(&conf).build(),
    );
    e.wait("ep-reset", EndpointStatus::InService).await;
    e.containers_of(&arn, 1).await;
    assert_eq!(e.ask("ep-reset", "env").await, "persisted");

    // Resetting the server removes the endpoint and its containers.
    let r = reqwest::Client::new()
        .post(format!("{}/_reset", e.server.endpoint()))
        .send()
        .await
        .unwrap();
    assert!(r.status().is_success());
    e.containers_of(&arn, 0).await;
}

#[tokio::test]
async fn without_a_container_runtime_creating_an_endpoint_fails() {
    let dir = tempfile::tempdir().unwrap();
    let cli = cli();
    let server = TestServer::start_with_env(&[("FAKECLOUD_CONTAINER_CLI", "false")]).await;
    let conf = server.aws_config().await;
    let c = aws_sdk_sagemaker::Client::from_conf(
        aws_sdk_sagemaker::config::Builder::from(&conf).build(),
    );
    let rt = aws_sdk_sagemakerruntime::Client::from_conf(
        aws_sdk_sagemakerruntime::config::Builder::from(&conf).build(),
    );
    drop((dir, cli));
    c.create_model()
        .model_name("m")
        .execution_role_arn("arn:aws:iam::123456789012:role/r")
        .primary_container(ContainerDefinition::builder().image("any/image:1").build())
        .send()
        .await
        .unwrap();
    c.create_endpoint_config()
        .endpoint_config_name("cfg")
        .production_variants(variant("AllTraffic", "m", 1, 1.0))
        .send()
        .await
        .unwrap();
    c.create_endpoint()
        .endpoint_name("ep")
        .endpoint_config_name("cfg")
        .send()
        .await
        .unwrap();
    let d = c
        .describe_endpoint()
        .endpoint_name("ep")
        .send()
        .await
        .unwrap();
    assert_eq!(d.endpoint_status(), Some(&EndpointStatus::Failed));
    assert!(d.failure_reason().unwrap().contains("No container runtime"));
    let err = rt
        .invoke_endpoint()
        .endpoint_name("ep")
        .body(Blob::new("x"))
        .send()
        .await
        .expect_err("failed endpoint")
        .into_service_error();
    assert!(
        matches!(err, InvokeEndpointError::ValidationError(_)),
        "{err:?}"
    );
}

#[tokio::test]
async fn with_the_backend_disabled_endpoints_are_control_plane_only() {
    let server = TestServer::start_with_env(&[
        ("FAKECLOUD_CONTAINER_CLI", "false"),
        ("FAKECLOUD_SAGEMAKER_DISABLE_BACKEND", "1"),
    ])
    .await;
    let conf = server.aws_config().await;
    let c = aws_sdk_sagemaker::Client::from_conf(
        aws_sdk_sagemaker::config::Builder::from(&conf).build(),
    );
    let rt = aws_sdk_sagemakerruntime::Client::from_conf(
        aws_sdk_sagemakerruntime::config::Builder::from(&conf).build(),
    );
    c.create_model()
        .model_name("m")
        .execution_role_arn("arn:aws:iam::123456789012:role/r")
        .primary_container(ContainerDefinition::builder().image("any/image:1").build())
        .send()
        .await
        .unwrap();
    c.create_endpoint_config()
        .endpoint_config_name("cfg")
        .production_variants(variant("AllTraffic", "m", 1, 1.0))
        .send()
        .await
        .unwrap();
    c.create_endpoint()
        .endpoint_name("ep")
        .endpoint_config_name("cfg")
        .send()
        .await
        .unwrap();
    let d = c
        .describe_endpoint()
        .endpoint_name("ep")
        .send()
        .await
        .unwrap();
    assert_eq!(d.endpoint_status(), Some(&EndpointStatus::InService));
    let err = rt
        .invoke_endpoint()
        .endpoint_name("ep")
        .body(Blob::new("x"))
        .send()
        .await
        .expect_err("no containers")
        .into_service_error();
    assert!(
        matches!(err, InvokeEndpointError::ServiceUnavailable(_)),
        "{err:?}"
    );
}
