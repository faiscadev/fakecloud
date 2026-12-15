//! End-to-end tests for the SageMaker Runtime API (`InvokeEndpoint`,
//! `InvokeEndpointAsync`, `InvokeEndpointWithResponseStream`), driven through
//! the real `aws-sdk-sagemakerruntime` client against a live fakecloud server.
//!
//! The runtime SDK signs as `sagemaker`, the control plane's scope, so these
//! also prove a runtime request is told apart from a control-plane one.

use aws_sdk_sagemakerruntime::error::SdkError;
use aws_sdk_sagemakerruntime::operation::invoke_endpoint::InvokeEndpointError;
use aws_sdk_sagemakerruntime::primitives::Blob;
use fakecloud_testkit::TestServer;

async fn runtime_client(server: &TestServer) -> aws_sdk_sagemakerruntime::Client {
    let conf = aws_sdk_sagemakerruntime::config::Builder::from(&server.aws_config().await).build();
    aws_sdk_sagemakerruntime::Client::from_conf(conf)
}

#[tokio::test]
async fn invoking_an_unknown_endpoint_is_a_validation_error() {
    let server = TestServer::start().await;
    let client = runtime_client(&server).await;

    let err = client
        .invoke_endpoint()
        .endpoint_name("does-not-exist")
        .content_type("application/json")
        .body(Blob::new(b"{}".to_vec()))
        .send()
        .await
        .expect_err("no such endpoint");

    match err {
        SdkError::ServiceError(e) => match e.into_err() {
            InvokeEndpointError::ValidationError(v) => {
                let message = v.message().expect("message");
                assert!(
                    message.starts_with("Endpoint does-not-exist of account ")
                        && message.ends_with(" not found."),
                    "{message}"
                );
            }
            other => panic!("expected ValidationError, got {other:?}"),
        },
        other => panic!("expected a service error, got {other:?}"),
    }
}

#[tokio::test]
async fn the_other_operations_also_reject_an_unknown_endpoint() {
    let server = TestServer::start().await;
    let client = runtime_client(&server).await;

    let err = client
        .invoke_endpoint_with_response_stream()
        .endpoint_name("does-not-exist")
        .body(Blob::new(b"{}".to_vec()))
        .send()
        .await
        .expect_err("no such endpoint");
    assert!(
        err.into_service_error().is_validation_error(),
        "stream: expected ValidationError"
    );

    let err = client
        .invoke_endpoint_async()
        .endpoint_name("does-not-exist")
        .input_location("s3://bucket/input.json")
        .send()
        .await
        .expect_err("no such endpoint");
    assert!(
        err.into_service_error().is_validation_error(),
        "async: expected ValidationError"
    );
}
