mod helpers;

use std::io::Write;

use helpers::TestServer;

fn docker_available() -> bool {
    std::process::Command::new("docker")
        .arg("info")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn require_docker_or_skip(test: &str) -> bool {
    if docker_available() {
        return true;
    }
    if std::env::var("CI").is_ok() {
        panic!("docker is required for {test} in CI");
    }
    eprintln!("skipping {test}: docker is not available");
    false
}

#[tokio::test]
async fn cloudformation_create_stack_with_sqs_queue() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;
    let sqs_client = server.sqs_client().await;

    let template = r#"{
        "Resources": {
            "MyQueue": {
                "Type": "AWS::SQS::Queue",
                "Properties": {
                    "QueueName": "cf-test-queue"
                }
            }
        }
    }"#;

    let result = cf_client
        .create_stack()
        .stack_name("test-sqs-stack")
        .template_body(template)
        .send()
        .await
        .unwrap();

    assert!(result.stack_id().is_some());

    // Verify the queue was actually created
    let queues = sqs_client.list_queues().send().await.unwrap();
    let urls = queues.queue_urls();
    assert!(
        urls.iter().any(|u| u.contains("cf-test-queue")),
        "Queue cf-test-queue should exist, got: {urls:?}"
    );
}

#[tokio::test]
async fn cloudformation_create_stack_with_sns_topic_and_subscription() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;
    let sns_client = server.sns_client().await;
    let sqs_client = server.sqs_client().await;

    let template = r#"{
        "Resources": {
            "MyTopic": {
                "Type": "AWS::SNS::Topic",
                "Properties": {
                    "TopicName": "cf-test-topic"
                }
            },
            "MyQueue": {
                "Type": "AWS::SQS::Queue",
                "Properties": {
                    "QueueName": "cf-sub-queue"
                }
            },
            "MySub": {
                "Type": "AWS::SNS::Subscription",
                "Properties": {
                    "TopicArn": "arn:aws:sns:us-east-1:123456789012:cf-test-topic",
                    "Protocol": "sqs",
                    "Endpoint": "arn:aws:sqs:us-east-1:123456789012:cf-sub-queue"
                }
            }
        }
    }"#;

    cf_client
        .create_stack()
        .stack_name("test-sns-stack")
        .template_body(template)
        .send()
        .await
        .unwrap();

    // Verify topic was created
    let topics = sns_client.list_topics().send().await.unwrap();
    let topic_arns: Vec<String> = topics
        .topics()
        .iter()
        .filter_map(|t| t.topic_arn().map(|s| s.to_string()))
        .collect();
    assert!(
        topic_arns.iter().any(|a| a.contains("cf-test-topic")),
        "Topic cf-test-topic should exist, got: {topic_arns:?}"
    );

    // Verify queue was created
    let queues = sqs_client.list_queues().send().await.unwrap();
    assert!(queues
        .queue_urls()
        .iter()
        .any(|u| u.contains("cf-sub-queue")));

    // Verify subscription was created
    let subs = sns_client.list_subscriptions().send().await.unwrap();
    assert!(
        subs.subscriptions().iter().any(|s| {
            s.topic_arn()
                .map(|a| a.contains("cf-test-topic"))
                .unwrap_or(false)
        }),
        "Subscription should exist"
    );
}

#[tokio::test]
async fn cloudformation_delete_stack_removes_resources() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;
    let sqs_client = server.sqs_client().await;

    let template = r#"{
        "Resources": {
            "MyQueue": {
                "Type": "AWS::SQS::Queue",
                "Properties": {
                    "QueueName": "cf-delete-queue"
                }
            }
        }
    }"#;

    cf_client
        .create_stack()
        .stack_name("delete-stack")
        .template_body(template)
        .send()
        .await
        .unwrap();

    // Verify queue exists
    let queues = sqs_client.list_queues().send().await.unwrap();
    assert!(queues
        .queue_urls()
        .iter()
        .any(|u| u.contains("cf-delete-queue")));

    // Delete the stack
    cf_client
        .delete_stack()
        .stack_name("delete-stack")
        .send()
        .await
        .unwrap();

    // Verify queue is gone
    let queues = sqs_client.list_queues().send().await.unwrap();
    assert!(
        !queues
            .queue_urls()
            .iter()
            .any(|u| u.contains("cf-delete-queue")),
        "Queue should be deleted after stack deletion"
    );
}

#[tokio::test]
async fn cloudformation_describe_stacks() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;

    let template = r#"{
        "Description": "Test stack description",
        "Resources": {
            "MyQueue": {
                "Type": "AWS::SQS::Queue",
                "Properties": {
                    "QueueName": "cf-describe-queue"
                }
            }
        }
    }"#;

    cf_client
        .create_stack()
        .stack_name("describe-stack")
        .template_body(template)
        .send()
        .await
        .unwrap();

    let result = cf_client
        .describe_stacks()
        .stack_name("describe-stack")
        .send()
        .await
        .unwrap();

    let stacks = result.stacks();
    assert_eq!(stacks.len(), 1);
    let stack = &stacks[0];
    assert_eq!(stack.stack_name(), Some("describe-stack"));
    assert_eq!(
        stack.stack_status().map(|s| s.as_str()),
        Some("CREATE_COMPLETE")
    );
}

#[tokio::test]
async fn cloudformation_list_stacks() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;

    let template = r#"{
        "Resources": {
            "Q1": {
                "Type": "AWS::SQS::Queue",
                "Properties": { "QueueName": "cf-list-q1" }
            }
        }
    }"#;

    cf_client
        .create_stack()
        .stack_name("list-stack-1")
        .template_body(template)
        .send()
        .await
        .unwrap();

    let template2 = r#"{
        "Resources": {
            "Q2": {
                "Type": "AWS::SQS::Queue",
                "Properties": { "QueueName": "cf-list-q2" }
            }
        }
    }"#;

    cf_client
        .create_stack()
        .stack_name("list-stack-2")
        .template_body(template2)
        .send()
        .await
        .unwrap();

    let result = cf_client.list_stacks().send().await.unwrap();
    let summaries = result.stack_summaries();
    assert!(summaries.len() >= 2);
}

#[tokio::test]
async fn cloudformation_list_stack_resources() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;

    let template = r#"{
        "Resources": {
            "Queue1": {
                "Type": "AWS::SQS::Queue",
                "Properties": { "QueueName": "cf-res-q1" }
            },
            "Queue2": {
                "Type": "AWS::SQS::Queue",
                "Properties": { "QueueName": "cf-res-q2" }
            }
        }
    }"#;

    cf_client
        .create_stack()
        .stack_name("resources-stack")
        .template_body(template)
        .send()
        .await
        .unwrap();

    let result = cf_client
        .list_stack_resources()
        .stack_name("resources-stack")
        .send()
        .await
        .unwrap();

    let summaries = result.stack_resource_summaries();
    assert_eq!(summaries.len(), 2);

    let logical_ids: Vec<&str> = summaries
        .iter()
        .filter_map(|r| r.logical_resource_id())
        .collect();
    assert!(logical_ids.contains(&"Queue1"));
    assert!(logical_ids.contains(&"Queue2"));
}

#[tokio::test]
async fn cloudformation_create_stack_with_s3_bucket() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;
    let s3_client = server.s3_client().await;

    let template = r#"{
        "Resources": {
            "MyBucket": {
                "Type": "AWS::S3::Bucket",
                "Properties": {
                    "BucketName": "cf-test-bucket"
                }
            }
        }
    }"#;

    cf_client
        .create_stack()
        .stack_name("s3-stack")
        .template_body(template)
        .send()
        .await
        .unwrap();

    // Verify the bucket was created
    let buckets = s3_client.list_buckets().send().await.unwrap();
    let bucket_names: Vec<&str> = buckets.buckets().iter().filter_map(|b| b.name()).collect();
    assert!(
        bucket_names.contains(&"cf-test-bucket"),
        "Bucket cf-test-bucket should exist, got: {bucket_names:?}"
    );
}

#[tokio::test]
async fn cloudformation_describe_stack_resources() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;

    let template = r#"{
        "Resources": {
            "MyQueue": {
                "Type": "AWS::SQS::Queue",
                "Properties": { "QueueName": "cf-dsr-queue" }
            }
        }
    }"#;

    cf_client
        .create_stack()
        .stack_name("dsr-stack")
        .template_body(template)
        .send()
        .await
        .unwrap();

    let result = cf_client
        .describe_stack_resources()
        .stack_name("dsr-stack")
        .send()
        .await
        .unwrap();

    let resources = result.stack_resources();
    assert_eq!(resources.len(), 1);
    assert_eq!(resources[0].logical_resource_id(), Some("MyQueue"));
    assert_eq!(resources[0].resource_type(), Some("AWS::SQS::Queue"));
}

#[tokio::test]
async fn cloudformation_get_template() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;

    let template = r#"{"Resources":{"Q":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"cf-gt-queue"}}}}"#;

    cf_client
        .create_stack()
        .stack_name("gt-stack")
        .template_body(template)
        .send()
        .await
        .unwrap();

    let result = cf_client
        .get_template()
        .stack_name("gt-stack")
        .send()
        .await
        .unwrap();

    let body = result.template_body().unwrap();
    assert!(body.contains("AWS::SQS::Queue"));
    assert!(body.contains("cf-gt-queue"));
}

#[tokio::test]
async fn cloudformation_update_stack() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;
    let sqs_client = server.sqs_client().await;

    let template_v1 = r#"{
        "Resources": {
            "Queue1": {
                "Type": "AWS::SQS::Queue",
                "Properties": { "QueueName": "cf-update-q1" }
            }
        }
    }"#;

    cf_client
        .create_stack()
        .stack_name("update-stack")
        .template_body(template_v1)
        .send()
        .await
        .unwrap();

    // Update: remove Queue1, add Queue2
    let template_v2 = r#"{
        "Resources": {
            "Queue2": {
                "Type": "AWS::SQS::Queue",
                "Properties": { "QueueName": "cf-update-q2" }
            }
        }
    }"#;

    cf_client
        .update_stack()
        .stack_name("update-stack")
        .template_body(template_v2)
        .send()
        .await
        .unwrap();

    // Verify Queue1 is gone and Queue2 exists
    let queues = sqs_client.list_queues().send().await.unwrap();
    let urls = queues.queue_urls();
    assert!(
        !urls.iter().any(|u| u.contains("cf-update-q1")),
        "Queue1 should be removed after update"
    );
    assert!(
        urls.iter().any(|u| u.contains("cf-update-q2")),
        "Queue2 should exist after update"
    );

    // Verify status is UPDATE_COMPLETE
    let desc = cf_client
        .describe_stacks()
        .stack_name("update-stack")
        .send()
        .await
        .unwrap();
    assert_eq!(
        desc.stacks()[0].stack_status().map(|s| s.as_str()),
        Some("UPDATE_COMPLETE")
    );
}

/// Create a ZIP file in memory containing a single file.
fn make_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let buf = Vec::new();
    let cursor = std::io::Cursor::new(buf);
    let mut writer = zip::ZipWriter::new(cursor);
    for (name, content) in entries {
        let options = zip::write::SimpleFileOptions::default().unix_permissions(0o755);
        writer.start_file(*name, options).unwrap();
        writer.write_all(content).unwrap();
    }
    let cursor = writer.finish().unwrap();
    cursor.into_inner()
}

async fn get_lambda_invocations(endpoint: &str) -> serde_json::Value {
    let client = reqwest::Client::new();
    let resp = client
        .get(format!("{endpoint}/_fakecloud/lambda/invocations"))
        .send()
        .await
        .unwrap();
    resp.json::<serde_json::Value>().await.unwrap()
}

#[tokio::test]
async fn cloudformation_custom_resource_invokes_lambda() {
    if !require_docker_or_skip("cloudformation_custom_resource_invokes_lambda") {
        return;
    }
    use aws_sdk_lambda::primitives::Blob;
    use aws_sdk_lambda::types::{FunctionCode, Runtime};

    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;
    let lambda_client = server.lambda_client().await;

    // 1. A handler that answers CloudFormation at its ResponseURL (a
    //    custom resource that never answers fails after its ServiceTimeout).
    let python_code = CUSTOM_RESOURCE_HANDLER;

    let zip = make_zip(&[("lambda_function.py", python_code.as_bytes())]);

    let function_name = "cf-custom-handler";
    lambda_client
        .create_function()
        .function_name(function_name)
        .runtime(Runtime::Python312)
        .role("arn:aws:iam::123456789012:role/lambda-role")
        .handler("lambda_function.lambda_handler")
        .code(FunctionCode::builder().zip_file(Blob::new(zip)).build())
        .send()
        .await
        .unwrap();

    let lambda_arn = format!(
        "arn:aws:lambda:us-east-1:123456789012:function:{}",
        function_name
    );

    // 2. Create a CF stack with a Custom::MyResource
    let template = serde_json::json!({
        "Resources": {
            "MyCustom": {
                "Type": "Custom::MyResource",
                "Properties": {
                    "ServiceToken": lambda_arn,
                    "Foo": "bar",
                    "Count": 42
                }
            }
        }
    });

    let result = cf_client
        .create_stack()
        .stack_name("custom-resource-stack")
        .template_body(template.to_string())
        .send()
        .await
        .unwrap();
    assert!(result.stack_id().is_some());

    // 3. Assert CloudFormation invoked the Lambda with the correct custom resource event
    let mut invocation_payload = None;
    for _ in 0..10 {
        let invocations = get_lambda_invocations(server.endpoint()).await;
        if let Some(inv_list) = invocations["invocations"].as_array() {
            if let Some(inv) = inv_list.iter().find(|inv| {
                inv["functionArn"] == lambda_arn && inv["source"] == "aws:lambda:delivery"
            }) {
                invocation_payload = Some(inv["payload"].clone());
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }

    let invocation_payload = invocation_payload.expect(
        "CloudFormation should have recorded a Lambda delivery invocation for the custom resource",
    );

    // The introspection endpoint returns the event as structured JSON.
    let invocation_event = invocation_payload;

    assert_eq!(invocation_event["RequestType"], "Create");
    assert_eq!(invocation_event["ResourceType"], "Custom::MyResource");
    assert_eq!(invocation_event["LogicalResourceId"], "MyCustom");
    assert_eq!(invocation_event["ResourceProperties"]["Foo"], "bar");
    assert_eq!(invocation_event["ResourceProperties"]["Count"], 42);

    // 4. The stack is complete once the handler answered; deleting it sends a
    //    Delete with the resource's properties and waits for that answer too.
    wait_for_stack_status(&cf_client, "custom-resource-stack", "CREATE_COMPLETE").await;
    cf_client
        .delete_stack()
        .stack_name("custom-resource-stack")
        .send()
        .await
        .unwrap();
    let mut delete_event = None;
    for _ in 0..60 {
        let invocations = get_lambda_invocations(server.endpoint()).await;
        if let Some(inv) = invocations["invocations"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|inv| {
                inv["functionArn"] == lambda_arn && inv["payload"]["RequestType"] == "Delete"
            })
        {
            delete_event = Some(inv["payload"].clone());
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    let delete_event = delete_event.expect("the stack delete invokes the handler");
    assert_eq!(delete_event["PhysicalResourceId"], "custom-MyCustom");
    assert_eq!(delete_event["ResourceProperties"]["Foo"], "bar");
    assert_eq!(delete_event["ResourceProperties"]["Count"], 42);
    wait_for_stack_status(&cf_client, "custom-resource-stack", "DELETE_COMPLETE").await;
}

/// Poll a stack (by name, deleted ones included via its events) until it
/// reaches `status`.
async fn wait_for_stack_status(
    cf: &aws_sdk_cloudformation::Client,
    stack_name: &str,
    status: &str,
) {
    let mut last = String::new();
    for _ in 0..120 {
        let stacks = cf.list_stacks().send().await.unwrap();
        if let Some(s) = stacks
            .stack_summaries()
            .iter()
            .find(|s| s.stack_name() == Some(stack_name))
        {
            last = s
                .stack_status()
                .map(|s| s.as_str().to_string())
                .unwrap_or_default();
            if last == status {
                return;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    panic!("{stack_name} never reached {status} (last {last})");
}

/// A custom resource handler that answers SUCCESS at its ResponseURL.
const CUSTOM_RESOURCE_HANDLER: &str = r#"
import json
import urllib.request

def lambda_handler(event, context):
    body = json.dumps({
        "Status": "SUCCESS",
        "PhysicalResourceId": "custom-" + event["LogicalResourceId"],
        "StackId": event["StackId"],
        "RequestId": event["RequestId"],
        "LogicalResourceId": event["LogicalResourceId"],
        "Data": {},
    }).encode()
    req = urllib.request.Request(event["ResponseURL"], data=body, method="PUT")
    req.add_header("Content-Type", "")
    urllib.request.urlopen(req)
"#;

/// CloudFormation invokes a custom resource asynchronously and waits for an
/// answer at the ResponseURL until the resource's ServiceTimeout; a handler
/// that fails without answering fails the resource with CloudFormation's
/// recorded reason (`cloudformation.custom_resource_no_response` in
/// fakecloud-lambda/tests/fixtures/function-errors/aws-recordings.json).
#[tokio::test]
async fn cloudformation_custom_resource_without_answer_fails_after_service_timeout() {
    if !require_docker_or_skip(
        "cloudformation_custom_resource_without_answer_fails_after_service_timeout",
    ) {
        return;
    }
    use aws_sdk_lambda::primitives::Blob;
    use aws_sdk_lambda::types::{FunctionCode, Runtime};

    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;
    let lambda_client = server.lambda_client().await;
    let zip = make_zip(&[(
        "lambda_function.py",
        b"def lambda_handler(event, context):\n    raise ValueError('custom resource boom')\n",
    )]);
    lambda_client
        .create_function()
        .function_name("cf-silent-handler")
        .runtime(Runtime::Python312)
        .role("arn:aws:iam::123456789012:role/lambda-role")
        .handler("lambda_function.lambda_handler")
        .code(FunctionCode::builder().zip_file(Blob::new(zip)).build())
        .send()
        .await
        .unwrap();
    let template = serde_json::json!({
        "Resources": {
            "Silent": {
                "Type": "Custom::Thing",
                "Properties": {
                    "ServiceToken": "arn:aws:lambda:us-east-1:123456789012:function:cf-silent-handler",
                    "ServiceTimeout": 3
                }
            }
        }
    });
    cf_client
        .create_stack()
        .stack_name("custom-silent-stack")
        .template_body(template.to_string())
        .on_failure(aws_sdk_cloudformation::types::OnFailure::DoNothing)
        .send()
        .await
        .unwrap();
    let mut reason = None;
    for _ in 0..60 {
        let events = cf_client
            .describe_stack_events()
            .stack_name("custom-silent-stack")
            .send()
            .await
            .unwrap();
        if let Some(e) = events.stack_events().iter().find(|e| {
            e.logical_resource_id() == Some("Silent")
                && e.resource_status().map(|s| s.as_str()) == Some("CREATE_FAILED")
        }) {
            reason = e.resource_status_reason().map(str::to_string);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    let reason = reason.expect("the silent custom resource fails");
    assert!(
        reason.starts_with(
            "CloudFormation did not receive a response from your Custom Resource. Please check your logs for requestId ["
        ),
        "{reason}"
    );
    assert!(
        reason.ends_with("If you are using the Python cfn-response module, you may need to update your Lambda function code so that CloudFormation can attach the updated version."),
        "{reason}"
    );

    // Deleting the stack sends the handler a Delete it never answers either:
    // the delete fails with the same reason, as recorded.
    wait_for_stack_status(&cf_client, "custom-silent-stack", "CREATE_FAILED").await;
    cf_client
        .delete_stack()
        .stack_name("custom-silent-stack")
        .send()
        .await
        .unwrap();
    let stack = cf_client
        .describe_stacks()
        .stack_name("custom-silent-stack")
        .send()
        .await
        .unwrap();
    assert_eq!(
        stack.stacks()[0].stack_status().map(|s| s.as_str()),
        Some("DELETE_IN_PROGRESS"),
        "the delete waits for the handler"
    );
    wait_for_stack_status(&cf_client, "custom-silent-stack", "DELETE_FAILED").await;
    let events = cf_client
        .describe_stack_events()
        .stack_name("custom-silent-stack")
        .send()
        .await
        .unwrap();
    let failed = events
        .stack_events()
        .iter()
        .find(|e| {
            e.logical_resource_id() == Some("Silent")
                && e.resource_status().map(|s| s.as_str()) == Some("DELETE_FAILED")
        })
        .expect("the custom resource fails to delete");
    assert!(
        failed
            .resource_status_reason()
            .unwrap_or_default()
            .starts_with("CloudFormation did not receive a response from your Custom Resource."),
        "{failed:?}"
    );
}

#[tokio::test]
async fn cloudformation_stack_sends_sns_notification() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;
    let sns_client = server.sns_client().await;
    let sqs_client = server.sqs_client().await;

    // Create an SNS topic for stack notifications
    let topic = sns_client
        .create_topic()
        .name("cf-notifications")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    // Create an SQS queue to receive SNS messages
    let queue = sqs_client
        .create_queue()
        .queue_name("cf-notif-receiver")
        .send()
        .await
        .unwrap();
    let queue_url = queue.queue_url().unwrap().to_string();
    let queue_attrs = sqs_client
        .get_queue_attributes()
        .queue_url(&queue_url)
        .attribute_names(aws_sdk_sqs::types::QueueAttributeName::QueueArn)
        .send()
        .await
        .unwrap();
    let queue_arn = queue_attrs
        .attributes()
        .unwrap()
        .get(&aws_sdk_sqs::types::QueueAttributeName::QueueArn)
        .unwrap()
        .to_string();

    // Subscribe SQS to SNS
    sns_client
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("sqs")
        .endpoint(&queue_arn)
        .send()
        .await
        .unwrap();

    // Create a stack with NotificationARNs
    let template = r#"{
        "Resources": {
            "MyQueue": {
                "Type": "AWS::SQS::Queue",
                "Properties": {
                    "QueueName": "cf-notif-test-queue"
                }
            }
        }
    }"#;

    cf_client
        .create_stack()
        .stack_name("notif-stack")
        .template_body(template)
        .notification_arns(&topic_arn)
        .send()
        .await
        .unwrap();

    // Check SQS for the notification
    let msgs = sqs_client
        .receive_message()
        .queue_url(&queue_url)
        .max_number_of_messages(10)
        .send()
        .await
        .unwrap();

    assert!(
        !msgs.messages().is_empty(),
        "expected at least one CloudFormation notification in SQS"
    );

    let body = msgs.messages()[0].body().unwrap();
    // SNS wraps the message in a JSON envelope
    let envelope: serde_json::Value = serde_json::from_str(body).unwrap();
    let message = envelope["Message"].as_str().unwrap_or(body);
    assert!(
        message.contains("CREATE_COMPLETE"),
        "notification should contain CREATE_COMPLETE, got: {}",
        message
    );
    assert!(
        message.contains("notif-stack"),
        "notification should contain stack name"
    );
}

#[tokio::test]
async fn cloudformation_mappings_find_in_map_resolves_resource_property() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;
    let sqs_client = server.sqs_client().await;

    let template = r#"{
        "Parameters": {
            "Env": {"Type": "String"}
        },
        "Mappings": {
            "EnvMap": {
                "prod": {"QueueName": "cf-mapped-prod"},
                "dev": {"QueueName": "cf-mapped-dev"}
            }
        },
        "Resources": {
            "MyQueue": {
                "Type": "AWS::SQS::Queue",
                "Properties": {
                    "QueueName": {"Fn::FindInMap": ["EnvMap", {"Ref": "Env"}, "QueueName"]}
                }
            }
        }
    }"#;

    cf_client
        .create_stack()
        .stack_name("mappings-stack")
        .template_body(template)
        .parameters(
            aws_sdk_cloudformation::types::Parameter::builder()
                .parameter_key("Env")
                .parameter_value("prod")
                .build(),
        )
        .send()
        .await
        .unwrap();

    let queues = sqs_client.list_queues().send().await.unwrap();
    let urls = queues.queue_urls();
    assert!(
        urls.iter().any(|u| u.contains("cf-mapped-prod")),
        "Queue cf-mapped-prod should exist (resolved via Fn::FindInMap), got: {urls:?}"
    );
    assert!(
        !urls.iter().any(|u| u.contains("cf-mapped-dev")),
        "dev branch should not have been picked, got: {urls:?}"
    );
}

#[tokio::test]
async fn cloudformation_mappings_find_in_map_default_value_used_on_miss() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;
    let sqs_client = server.sqs_client().await;

    let template = r#"{
        "Mappings": {
            "EnvMap": {
                "prod": {"QueueName": "cf-default-prod"}
            }
        },
        "Resources": {
            "MyQueue": {
                "Type": "AWS::SQS::Queue",
                "Properties": {
                    "QueueName": {"Fn::FindInMap": [
                        "EnvMap",
                        "staging",
                        "QueueName",
                        {"DefaultValue": "cf-default-fallback"}
                    ]}
                }
            }
        }
    }"#;

    cf_client
        .create_stack()
        .stack_name("mappings-default-stack")
        .template_body(template)
        .send()
        .await
        .unwrap();

    let queues = sqs_client.list_queues().send().await.unwrap();
    let urls = queues.queue_urls();
    assert!(
        urls.iter().any(|u| u.contains("cf-default-fallback")),
        "Queue cf-default-fallback should exist (DefaultValue used on miss), got: {urls:?}"
    );
}

#[tokio::test]
async fn cloudformation_mappings_find_in_map_missing_no_default_validation_error() {
    let server = TestServer::start().await;
    let cf_client = server.cloudformation_client().await;

    let template = r#"{
        "Mappings": {
            "EnvMap": {
                "prod": {"QueueName": "cf-only-prod"}
            }
        },
        "Resources": {
            "MyQueue": {
                "Type": "AWS::SQS::Queue",
                "Properties": {
                    "QueueName": {"Fn::FindInMap": ["EnvMap", "staging", "QueueName"]}
                }
            }
        }
    }"#;

    // An unresolvable FindInMap is a template error, and real CloudFormation
    // rejects it up front. This test used to assert the opposite -- that the
    // error was swallowed and an empty stack reported CREATE_COMPLETE -- to
    // avoid an undeclared `ValidationError` on CreateStack. That is the
    // silent-empty-stack behaviour #2480 reported, so the error is now raised
    // instead; the conformance probe never reaches it, since it only sends
    // placeholder bodies that are not template documents.
    let sqs_client = server.sqs_client().await;
    let err = cf_client
        .create_stack()
        .stack_name("mappings-missing-stack")
        .template_body(template)
        .send()
        .await
        .expect_err("an unresolvable FindInMap must not build an empty stack");
    let msg = format!("{err:?}");
    assert!(
        msg.contains("Unable to get mapping for EnvMap::staging::QueueName"),
        "the error should name the missing mapping key, got {msg}"
    );

    // Nothing was provisioned, and no stack record was left behind.
    let queues = sqs_client.list_queues().send().await.unwrap();
    let urls = queues.queue_urls();
    assert!(
        !urls.iter().any(|u| u.contains("cf-only-prod")),
        "unresolved FindInMap should not provision the queue, got: {urls:?}"
    );
    assert!(
        cf_client
            .describe_stacks()
            .stack_name("mappings-missing-stack")
            .send()
            .await
            .is_err(),
        "a rejected template must not leave a stack record behind"
    );
}

/// `AWS::S3::Bucket` endpoint attributes follow the stack region: its
/// partition's DNS suffix (`amazonaws.com.cn` in China) and the website
/// endpoint form AWS publishes for it (dash-separated `s3-website-<region>` in
/// the legacy regions, dot-separated `s3-website.<region>` everywhere else).
#[tokio::test]
async fn s3_bucket_endpoint_attributes_follow_region() {
    let server = TestServer::start().await;
    let template = r#"{
        "Resources": {
            "Site": {"Type": "AWS::S3::Bucket", "Properties": {"BucketName": {"Fn::Sub": "site-${AWS::Region}"}}}
        },
        "Outputs": {
            "Domain": {"Value": {"Fn::GetAtt": ["Site", "DomainName"]}},
            "Regional": {"Value": {"Fn::GetAtt": ["Site", "RegionalDomainName"]}},
            "DualStack": {"Value": {"Fn::GetAtt": ["Site", "DualStackDomainName"]}},
            "Website": {"Value": {"Fn::GetAtt": ["Site", "WebsiteURL"]}}
        }
    }"#;
    for (region, domain, regional, dualstack, website) in [
        (
            "cn-north-1",
            "site-cn-north-1.s3.amazonaws.com.cn",
            "site-cn-north-1.s3.cn-north-1.amazonaws.com.cn",
            "site-cn-north-1.s3.dualstack.cn-north-1.amazonaws.com.cn",
            "http://site-cn-north-1.s3-website.cn-north-1.amazonaws.com.cn",
        ),
        (
            "eu-central-1",
            "site-eu-central-1.s3.amazonaws.com",
            "site-eu-central-1.s3.eu-central-1.amazonaws.com",
            "site-eu-central-1.s3.dualstack.eu-central-1.amazonaws.com",
            "http://site-eu-central-1.s3-website.eu-central-1.amazonaws.com",
        ),
        (
            "us-west-2",
            "site-us-west-2.s3.amazonaws.com",
            "site-us-west-2.s3.us-west-2.amazonaws.com",
            "site-us-west-2.s3.dualstack.us-west-2.amazonaws.com",
            "http://site-us-west-2.s3-website-us-west-2.amazonaws.com",
        ),
    ] {
        let cfg = server.aws_config_in(region).await;
        let cfn = aws_sdk_cloudformation::Client::new(&cfg);
        // The same stack name in every region: stacks are regional.
        let stack_name = "s3-endpoints";
        cfn.create_stack()
            .stack_name(stack_name)
            .template_body(template)
            .send()
            .await
            .unwrap_or_else(|e| panic!("create_stack in {region}: {e:?}"));
        let described = cfn
            .describe_stacks()
            .stack_name(stack_name)
            .send()
            .await
            .expect("describe_stacks");
        let stack = described.stacks().first().expect("stack present");
        assert_eq!(
            stack.stack_status().unwrap().as_str(),
            "CREATE_COMPLETE",
            "{region}: {:?}",
            stack.stack_status_reason()
        );
        let outputs: std::collections::HashMap<&str, &str> = stack
            .outputs()
            .iter()
            .filter_map(|o| Some((o.output_key()?, o.output_value()?)))
            .collect();
        assert_eq!(outputs.get("Domain").copied(), Some(domain), "{region}");
        assert_eq!(outputs.get("Regional").copied(), Some(regional), "{region}");
        assert_eq!(
            outputs.get("DualStack").copied(),
            Some(dualstack),
            "{region}"
        );
        assert_eq!(outputs.get("Website").copied(), Some(website), "{region}");
    }
}

/// A custom resource handler that takes a few seconds before it answers
/// SUCCESS at its ResponseURL, so an execution is observably in progress.
const SLOW_CUSTOM_RESOURCE_HANDLER: &str = r#"
import json
import time
import urllib.request

def lambda_handler(event, context):
    time.sleep(5)
    body = json.dumps({
        "Status": "SUCCESS",
        "PhysicalResourceId": "custom-" + event["LogicalResourceId"],
        "StackId": event["StackId"],
        "RequestId": event["RequestId"],
        "LogicalResourceId": event["LogicalResourceId"],
        "Data": {},
    }).encode()
    req = urllib.request.Request(event["ResponseURL"], data=body, method="PUT")
    req.add_header("Content-Type", "")
    urllib.request.urlopen(req)
"#;

async fn change_set_execution_status(cf: &aws_sdk_cloudformation::Client, id: &str) -> String {
    cf.describe_change_set()
        .change_set_name(id)
        .send()
        .await
        .unwrap()
        .execution_status()
        .map(|s| s.as_str().to_string())
        .unwrap_or_default()
}

/// While a change set runs, DescribeChangeSet reports `EXECUTE_IN_PROGRESS`,
/// not `AVAILABLE` ("If the change set execution status is AVAILABLE, you can
/// execute the change set", API_DescribeChangeSet, checked 2026-12-01), then
/// `EXECUTE_COMPLETE` once the stack is.
#[tokio::test]
async fn change_set_reports_execute_in_progress_while_it_runs() {
    if !require_docker_or_skip("change_set_reports_execute_in_progress_while_it_runs") {
        return;
    }
    use aws_sdk_cloudformation::types::ChangeSetType;
    use aws_sdk_lambda::primitives::Blob;
    use aws_sdk_lambda::types::{FunctionCode, Runtime};

    let server = TestServer::start().await;
    let cf = server.cloudformation_client().await;
    let lambda = server.lambda_client().await;
    let zip = make_zip(&[(
        "lambda_function.py",
        SLOW_CUSTOM_RESOURCE_HANDLER.as_bytes(),
    )]);
    lambda
        .create_function()
        .function_name("cf-slow-handler")
        .runtime(Runtime::Python312)
        // Past the 3s default, which would cut the handler off mid-sleep.
        .timeout(30)
        .role("arn:aws:iam::123456789012:role/lambda-role")
        .handler("lambda_function.lambda_handler")
        .code(FunctionCode::builder().zip_file(Blob::new(zip)).build())
        .send()
        .await
        .unwrap();
    let template = serde_json::json!({
        "Resources": {
            "Slow": {
                "Type": "Custom::Thing",
                "Properties": {
                    "ServiceToken": "arn:aws:lambda:us-east-1:123456789012:function:cf-slow-handler"
                }
            }
        }
    });
    let cs = cf
        .create_change_set()
        .stack_name("cs-execute-in-progress")
        .change_set_name("cs1")
        .change_set_type(ChangeSetType::Create)
        .template_body(template.to_string())
        .send()
        .await
        .unwrap();
    let id = cs.id().unwrap().to_string();
    assert_eq!(change_set_execution_status(&cf, &id).await, "AVAILABLE");

    cf.execute_change_set()
        .change_set_name(&id)
        .send()
        .await
        .unwrap();
    assert_eq!(
        change_set_execution_status(&cf, &id).await,
        "EXECUTE_IN_PROGRESS"
    );

    wait_for_stack_status(&cf, "cs-execute-in-progress", "CREATE_COMPLETE").await;
    assert_eq!(
        change_set_execution_status(&cf, &id).await,
        "EXECUTE_COMPLETE"
    );
}
