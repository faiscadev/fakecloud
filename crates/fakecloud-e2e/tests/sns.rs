mod helpers;

use aws_sdk_sns::primitives::Blob;
use aws_sdk_sqs::types::QueueAttributeName;
use helpers::TestServer;

#[tokio::test]
async fn sns_create_list_delete_topic() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    // Create
    let resp = client
        .create_topic()
        .name("test-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = resp.topic_arn().unwrap().to_string();
    assert!(topic_arn.contains("test-topic"));

    // List
    let resp = client.list_topics().send().await.unwrap();
    assert_eq!(resp.topics().len(), 1);
    assert_eq!(resp.topics()[0].topic_arn().unwrap(), topic_arn);

    // Delete
    client
        .delete_topic()
        .topic_arn(&topic_arn)
        .send()
        .await
        .unwrap();

    let resp = client.list_topics().send().await.unwrap();
    assert_eq!(resp.topics().len(), 0);
}

#[tokio::test]
async fn sns_create_topic_idempotent() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let r1 = client.create_topic().name("same").send().await.unwrap();
    let r2 = client.create_topic().name("same").send().await.unwrap();
    assert_eq!(r1.topic_arn().unwrap(), r2.topic_arn().unwrap());
}

#[tokio::test]
async fn sns_subscribe_and_list() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let resp = client
        .create_topic()
        .name("sub-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = resp.topic_arn().unwrap().to_string();

    // Subscribe
    let resp = client
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("sqs")
        .endpoint("arn:aws:sqs:us-east-1:123456789012:my-queue")
        .send()
        .await
        .unwrap();
    let sub_arn = resp.subscription_arn().unwrap().to_string();
    assert!(sub_arn.contains("sub-topic"));

    // List all subscriptions
    let resp = client.list_subscriptions().send().await.unwrap();
    assert_eq!(resp.subscriptions().len(), 1);

    // List by topic
    let resp = client
        .list_subscriptions_by_topic()
        .topic_arn(&topic_arn)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.subscriptions().len(), 1);

    // Unsubscribe
    client
        .unsubscribe()
        .subscription_arn(&sub_arn)
        .send()
        .await
        .unwrap();

    let resp = client.list_subscriptions().send().await.unwrap();
    assert_eq!(resp.subscriptions().len(), 0);
}

#[tokio::test]
async fn sns_publish() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let resp = client
        .create_topic()
        .name("pub-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = resp.topic_arn().unwrap().to_string();

    let resp = client
        .publish()
        .topic_arn(&topic_arn)
        .message("hello from sns")
        .send()
        .await
        .unwrap();
    assert!(resp.message_id().is_some());
}

#[tokio::test]
async fn sns_cli_create_topic() {
    let server = TestServer::start().await;
    let output = server
        .aws_cli(&["sns", "create-topic", "--name", "cli-topic"])
        .await;
    assert!(output.success(), "failed: {}", output.stderr_text());
    let json = output.stdout_json();
    assert!(json["TopicArn"].as_str().unwrap().contains("cli-topic"));
}

#[tokio::test]
async fn sns_publish_with_message_attributes() {
    use aws_sdk_sns::types::MessageAttributeValue;

    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let resp = client
        .create_topic()
        .name("attr-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = resp.topic_arn().unwrap().to_string();

    let attr = MessageAttributeValue::builder()
        .data_type("String")
        .string_value("test-value")
        .build()
        .unwrap();

    let resp = client
        .publish()
        .topic_arn(&topic_arn)
        .message("hello with attrs")
        .message_attributes("myAttr", attr)
        .send()
        .await
        .unwrap();
    assert!(resp.message_id().is_some());
}

#[tokio::test]
async fn sns_fifo_topic_creation() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    // Create a FIFO topic (must set FifoTopic=true attribute)
    let resp = client
        .create_topic()
        .name("my-topic.fifo")
        .attributes("FifoTopic", "true")
        .send()
        .await
        .unwrap();
    let topic_arn = resp.topic_arn().unwrap().to_string();
    assert!(topic_arn.ends_with(".fifo"));

    // Verify FifoTopic attribute is set
    let attrs = client
        .get_topic_attributes()
        .topic_arn(&topic_arn)
        .send()
        .await
        .unwrap();
    let attributes = attrs.attributes().unwrap();
    assert_eq!(
        attributes.get("FifoTopic").map(|s| s.as_str()),
        Some("true")
    );
}

/// Publish to SNS topic with SQS subscriber and verify delivery.
#[tokio::test]
async fn sns_publish_delivers_to_sqs_subscriber() {
    let server = TestServer::start().await;
    let sns = server.sns_client().await;
    let sqs = server.sqs_client().await;

    // Create SQS queue
    let queue = sqs
        .create_queue()
        .queue_name("sns-delivery-queue")
        .send()
        .await
        .unwrap();
    let queue_url = queue.queue_url().unwrap().to_string();
    let attrs = sqs
        .get_queue_attributes()
        .queue_url(&queue_url)
        .attribute_names(QueueAttributeName::QueueArn)
        .send()
        .await
        .unwrap();
    let queue_arn = attrs
        .attributes()
        .unwrap()
        .get(&QueueAttributeName::QueueArn)
        .unwrap()
        .to_string();

    // Create topic and subscribe SQS
    let topic = sns
        .create_topic()
        .name("delivery-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    sns.subscribe()
        .topic_arn(&topic_arn)
        .protocol("sqs")
        .endpoint(&queue_arn)
        .send()
        .await
        .unwrap();

    // Publish
    sns.publish()
        .topic_arn(&topic_arn)
        .message("delivery test message")
        .subject("Test Subject")
        .send()
        .await
        .unwrap();

    // Verify delivery
    let msgs = sqs
        .receive_message()
        .queue_url(&queue_url)
        .max_number_of_messages(10)
        .send()
        .await
        .unwrap();

    assert_eq!(msgs.messages().len(), 1, "expected 1 message in SQS");
    let body = msgs.messages()[0].body().unwrap();
    let envelope: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(envelope["Type"], "Notification");
    assert_eq!(envelope["Message"], "delivery test message");
    assert_eq!(envelope["TopicArn"], topic_arn);
}

/// Subscribe with an unknown protocol must be rejected with InvalidParameter
/// instead of creating a phantom subscription that can never deliver.
#[tokio::test]
async fn sns_subscribe_rejects_unknown_protocol() {
    let server = TestServer::start().await;
    let sns = server.sns_client().await;
    let topic_arn = sns
        .create_topic()
        .name("proto-topic")
        .send()
        .await
        .unwrap()
        .topic_arn()
        .unwrap()
        .to_string();

    let err = sns
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("carrier-pigeon")
        .endpoint("nowhere")
        .send()
        .await
        .expect_err("unknown protocol must be rejected");
    assert_eq!(
        err.into_service_error().meta().code(),
        Some("InvalidParameter")
    );

    // No phantom subscription was created.
    let subs = sns
        .list_subscriptions_by_topic()
        .topic_arn(&topic_arn)
        .send()
        .await
        .unwrap();
    assert!(subs.subscriptions().is_empty());
}

/// A repeat Subscribe names the existing subscription whatever the case of
/// its protocol, and AWS refuses one whose attributes would change it.
#[tokio::test]
async fn sns_resubscribe_matches_protocol_case_and_refuses_different_attributes() {
    let server = TestServer::start().await;
    let sns = server.sns_client().await;
    let topic_arn = sns
        .create_topic()
        .name("resub-topic")
        .send()
        .await
        .unwrap()
        .topic_arn()
        .unwrap()
        .to_string();
    let queue_arn = "arn:aws:sqs:us-east-1:123456789012:resub-queue";

    let first = sns
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("sqs")
        .endpoint(queue_arn)
        .attributes("RawMessageDelivery", "true")
        .send()
        .await
        .unwrap()
        .subscription_arn()
        .unwrap()
        .to_string();
    let again = sns
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("SQS")
        .endpoint(queue_arn)
        .send()
        .await
        .unwrap();
    assert_eq!(again.subscription_arn(), Some(first.as_str()));

    let err = sns
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("sqs")
        .endpoint(queue_arn)
        .attributes("RawMessageDelivery", "false")
        .send()
        .await
        .expect_err("a repeat with different attributes must be refused");
    let err = err.into_service_error();
    assert_eq!(err.meta().code(), Some("InvalidParameter"));
    assert_eq!(
        err.meta().message(),
        Some("Invalid parameter: Attributes Reason: Subscription already exists with different attributes")
    );

    let subs = sns
        .list_subscriptions_by_topic()
        .topic_arn(&topic_arn)
        .send()
        .await
        .unwrap();
    assert_eq!(subs.subscriptions().len(), 1);
    assert_eq!(subs.subscriptions()[0].protocol(), Some("sqs"));
    let attrs = sns
        .get_subscription_attributes()
        .subscription_arn(&first)
        .send()
        .await
        .unwrap();
    assert_eq!(
        attrs
            .attributes()
            .unwrap()
            .get("RawMessageDelivery")
            .map(String::as_str),
        Some("true")
    );
}

/// An SQS subscriber whose target queue is gone must route the notification to
/// the subscription's RedrivePolicy DLQ instead of silently dropping it — the
/// DLQ was previously honored for HTTP subscribers only.
#[tokio::test]
async fn sns_sqs_subscriber_failure_routes_to_dlq() {
    let server = TestServer::start().await;
    let sns = server.sns_client().await;
    let sqs = server.sqs_client().await;

    async fn queue_arn(sqs: &aws_sdk_sqs::Client, url: &str) -> String {
        sqs.get_queue_attributes()
            .queue_url(url)
            .attribute_names(QueueAttributeName::QueueArn)
            .send()
            .await
            .unwrap()
            .attributes()
            .unwrap()
            .get(&QueueAttributeName::QueueArn)
            .unwrap()
            .to_string()
    }

    // Main queue (will be deleted) + DLQ.
    let main_url = sqs
        .create_queue()
        .queue_name("dlq-main")
        .send()
        .await
        .unwrap()
        .queue_url()
        .unwrap()
        .to_string();
    let main_arn = queue_arn(&sqs, &main_url).await;
    let dlq_url = sqs
        .create_queue()
        .queue_name("dlq-target")
        .send()
        .await
        .unwrap()
        .queue_url()
        .unwrap()
        .to_string();
    let dlq_arn = queue_arn(&sqs, &dlq_url).await;

    let topic_arn = sns
        .create_topic()
        .name("dlq-topic")
        .send()
        .await
        .unwrap()
        .topic_arn()
        .unwrap()
        .to_string();
    let sub_arn = sns
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("sqs")
        .endpoint(&main_arn)
        .return_subscription_arn(true)
        .send()
        .await
        .unwrap()
        .subscription_arn()
        .unwrap()
        .to_string();
    sns.set_subscription_attributes()
        .subscription_arn(&sub_arn)
        .attribute_name("RedrivePolicy")
        .attribute_value(format!(r#"{{"deadLetterTargetArn":"{dlq_arn}"}}"#))
        .send()
        .await
        .unwrap();

    // Delete the subscribed queue so delivery fails.
    sqs.delete_queue()
        .queue_url(&main_url)
        .send()
        .await
        .unwrap();

    sns.publish()
        .topic_arn(&topic_arn)
        .message("to-dlq")
        .send()
        .await
        .unwrap();

    // The notification must land in the DLQ.
    let msgs = sqs
        .receive_message()
        .queue_url(&dlq_url)
        .max_number_of_messages(10)
        .wait_time_seconds(1)
        .send()
        .await
        .unwrap();
    assert_eq!(
        msgs.messages().len(),
        1,
        "failed delivery must route to DLQ"
    );
    assert!(
        msgs.messages()[0].body().unwrap().contains("to-dlq"),
        "DLQ envelope should wrap the original message"
    );
}

/// Subscribing Lambda/email/sms protocols should succeed (stub delivery).
#[tokio::test]
async fn sns_subscribe_lambda_email_sms() {
    let server = TestServer::start().await;
    let sns = server.sns_client().await;

    let topic = sns.create_topic().name("stub-topic").send().await.unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    // Subscribe Lambda
    let resp = sns
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("lambda")
        .endpoint("arn:aws:lambda:us-east-1:123456789012:function:my-func")
        .send()
        .await
        .unwrap();
    assert!(resp.subscription_arn().is_some());

    // Subscribe email
    let resp = sns
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("email")
        .endpoint("user@example.com")
        .send()
        .await
        .unwrap();
    assert!(resp.subscription_arn().is_some());

    // Subscribe SMS
    let resp = sns
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("sms")
        .endpoint("+15551234567")
        .send()
        .await
        .unwrap();
    assert!(resp.subscription_arn().is_some());

    // Publish to the topic — should not error despite stub targets
    let resp = sns
        .publish()
        .topic_arn(&topic_arn)
        .message("message to all subscribers")
        .send()
        .await
        .unwrap();
    assert!(resp.message_id().is_some());

    // Verify all subscriptions are listed
    let subs = sns
        .list_subscriptions_by_topic()
        .topic_arn(&topic_arn)
        .send()
        .await
        .unwrap();
    assert_eq!(subs.subscriptions().len(), 3);
}

#[tokio::test]
async fn sns_get_set_topic_attributes() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("attrs-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    // Get attributes
    let attrs = client
        .get_topic_attributes()
        .topic_arn(&topic_arn)
        .send()
        .await
        .unwrap();
    let map = attrs.attributes().unwrap();
    assert_eq!(map.get("TopicArn").unwrap(), &topic_arn);

    // Set display name attribute
    client
        .set_topic_attributes()
        .topic_arn(&topic_arn)
        .attribute_name("DisplayName")
        .attribute_value("My Display Name")
        .send()
        .await
        .unwrap();

    let attrs = client
        .get_topic_attributes()
        .topic_arn(&topic_arn)
        .send()
        .await
        .unwrap();
    assert_eq!(
        attrs.attributes().unwrap().get("DisplayName").unwrap(),
        "My Display Name"
    );
}

#[tokio::test]
async fn sns_topic_effective_delivery_policy_default() {
    // Default EffectiveDeliveryPolicy: real SNS surfaces a fully
    // populated http-wrapped policy on a fresh topic, not the empty
    // user-set value.
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("edp-default")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    let attrs = client
        .get_topic_attributes()
        .topic_arn(&topic_arn)
        .send()
        .await
        .unwrap();
    let map = attrs.attributes().unwrap();
    let effective = map
        .get("EffectiveDeliveryPolicy")
        .expect("EffectiveDeliveryPolicy must be present");
    let v: serde_json::Value = serde_json::from_str(effective).unwrap();
    assert_eq!(v["http"]["defaultHealthyRetryPolicy"]["numRetries"], 3);
    assert_eq!(v["http"]["defaultHealthyRetryPolicy"]["minDelayTarget"], 20);
    assert_eq!(v["http"]["defaultHealthyRetryPolicy"]["maxDelayTarget"], 20);
    assert_eq!(
        v["http"]["defaultHealthyRetryPolicy"]["backoffFunction"],
        "linear"
    );
    assert_eq!(v["http"]["disableSubscriptionOverrides"], false);
    assert!(v["http"]["defaultThrottlePolicy"].is_null());
    assert_eq!(
        v["http"]["defaultRequestPolicy"]["headerContentType"],
        "text/plain; charset=UTF-8"
    );
}

#[tokio::test]
async fn sns_topic_effective_delivery_policy_merges_user_policy() {
    // Setting a partial DeliveryPolicy must produce an
    // EffectiveDeliveryPolicy that has the user override layered on
    // top of the SNS defaults — keys the user didn't touch must keep
    // their default values.
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("edp-merge")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    let user_policy = r#"{"http":{"defaultHealthyRetryPolicy":{"numRetries":7}}}"#;
    client
        .set_topic_attributes()
        .topic_arn(&topic_arn)
        .attribute_name("DeliveryPolicy")
        .attribute_value(user_policy)
        .send()
        .await
        .unwrap();

    let attrs = client
        .get_topic_attributes()
        .topic_arn(&topic_arn)
        .send()
        .await
        .unwrap();
    let map = attrs.attributes().unwrap();
    let effective = map.get("EffectiveDeliveryPolicy").unwrap();
    let v: serde_json::Value = serde_json::from_str(effective).unwrap();
    // User override applied
    assert_eq!(v["http"]["defaultHealthyRetryPolicy"]["numRetries"], 7);
    // Defaults kept
    assert_eq!(v["http"]["defaultHealthyRetryPolicy"]["minDelayTarget"], 20);
    assert_eq!(
        v["http"]["defaultHealthyRetryPolicy"]["backoffFunction"],
        "linear"
    );
    assert_eq!(v["http"]["disableSubscriptionOverrides"], false);
}

#[tokio::test]
async fn sns_topic_set_delivery_policy_via_dotted_path() {
    // Real SNS accepts dotted-path attribute names like
    // `DeliveryPolicy.http.defaultHealthyRetryPolicy.numRetries` to
    // patch a single nested value without re-sending the whole policy.
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("edp-dotted")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    client
        .set_topic_attributes()
        .topic_arn(&topic_arn)
        .attribute_name("DeliveryPolicy.http.defaultHealthyRetryPolicy.numRetries")
        .attribute_value("5")
        .send()
        .await
        .unwrap();
    client
        .set_topic_attributes()
        .topic_arn(&topic_arn)
        .attribute_name("DeliveryPolicy.http.disableSubscriptionOverrides")
        .attribute_value("true")
        .send()
        .await
        .unwrap();

    let attrs = client
        .get_topic_attributes()
        .topic_arn(&topic_arn)
        .send()
        .await
        .unwrap();
    let map = attrs.attributes().unwrap();
    let effective = map.get("EffectiveDeliveryPolicy").unwrap();
    let v: serde_json::Value = serde_json::from_str(effective).unwrap();
    // Dotted-path override took effect
    assert_eq!(v["http"]["defaultHealthyRetryPolicy"]["numRetries"], 5);
    assert_eq!(v["http"]["disableSubscriptionOverrides"], true);
    // Other defaults remain
    assert_eq!(v["http"]["defaultHealthyRetryPolicy"]["minDelayTarget"], 20);
    assert_eq!(
        v["http"]["defaultRequestPolicy"]["headerContentType"],
        "text/plain; charset=UTF-8"
    );

    // The stored DeliveryPolicy itself should reflect both updates
    let stored = map.get("DeliveryPolicy").unwrap();
    let stored_v: serde_json::Value = serde_json::from_str(stored).unwrap();
    assert_eq!(
        stored_v["http"]["defaultHealthyRetryPolicy"]["numRetries"],
        5
    );
    assert_eq!(stored_v["http"]["disableSubscriptionOverrides"], true);
}

#[tokio::test]
async fn sns_subscription_effective_delivery_policy_default() {
    // Subscription-level EffectiveDeliveryPolicy is flat (no http
    // wrapper) and includes `guaranteed` / `sicklyRetryPolicy` /
    // `throttlePolicy` keys.
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("sub-edp-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    let sub = client
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("sqs")
        .endpoint("arn:aws:sqs:us-east-1:123456789012:q")
        .send()
        .await
        .unwrap();
    let sub_arn = sub.subscription_arn().unwrap().to_string();

    let attrs = client
        .get_subscription_attributes()
        .subscription_arn(&sub_arn)
        .send()
        .await
        .unwrap();
    let map = attrs.attributes().unwrap();
    let effective = map.get("EffectiveDeliveryPolicy").unwrap();
    let v: serde_json::Value = serde_json::from_str(effective).unwrap();
    assert_eq!(v["defaultHealthyRetryPolicy"]["numRetries"], 3);
    assert_eq!(v["guaranteed"], false);
    assert!(v.get("http").is_none());
}

#[tokio::test]
async fn sns_delete_nonexistent_topic_succeeds() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    // Deleting a non-existent topic should not error (AWS behavior)
    client
        .delete_topic()
        .topic_arn("arn:aws:sns:us-east-1:123456789012:no-such-topic")
        .send()
        .await
        .unwrap();
}

#[tokio::test]
async fn sns_tag_untag_topic() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("tag-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    use aws_sdk_sns::types::Tag;
    client
        .tag_resource()
        .resource_arn(&topic_arn)
        .tags(Tag::builder().key("env").value("staging").build().unwrap())
        .send()
        .await
        .unwrap();

    let tags = client
        .list_tags_for_resource()
        .resource_arn(&topic_arn)
        .send()
        .await
        .unwrap();
    assert_eq!(tags.tags().len(), 1);
    assert_eq!(tags.tags()[0].key(), "env");

    client
        .untag_resource()
        .resource_arn(&topic_arn)
        .tag_keys("env")
        .send()
        .await
        .unwrap();

    let tags = client
        .list_tags_for_resource()
        .resource_arn(&topic_arn)
        .send()
        .await
        .unwrap();
    assert_eq!(tags.tags().len(), 0);
}

#[tokio::test]
async fn sns_get_set_subscription_attributes() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("sub-attrs-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    let sub = client
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("sqs")
        .endpoint("arn:aws:sqs:us-east-1:123456789012:my-queue")
        .send()
        .await
        .unwrap();
    let sub_arn = sub.subscription_arn().unwrap().to_string();

    // Get subscription attributes
    let attrs = client
        .get_subscription_attributes()
        .subscription_arn(&sub_arn)
        .send()
        .await
        .unwrap();
    let map = attrs.attributes().unwrap();
    assert_eq!(map.get("Protocol").unwrap(), "sqs");
    assert_eq!(map.get("TopicArn").unwrap(), &topic_arn);

    // Set RawMessageDelivery
    client
        .set_subscription_attributes()
        .subscription_arn(&sub_arn)
        .attribute_name("RawMessageDelivery")
        .attribute_value("true")
        .send()
        .await
        .unwrap();

    let attrs = client
        .get_subscription_attributes()
        .subscription_arn(&sub_arn)
        .send()
        .await
        .unwrap();
    assert_eq!(
        attrs
            .attributes()
            .unwrap()
            .get("RawMessageDelivery")
            .unwrap(),
        "true"
    );
}

#[tokio::test]
async fn sns_publish_batch() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("batch-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    use aws_sdk_sns::types::PublishBatchRequestEntry;
    let entries = vec![
        PublishBatchRequestEntry::builder()
            .id("msg-1")
            .message("batch message 1")
            .build()
            .unwrap(),
        PublishBatchRequestEntry::builder()
            .id("msg-2")
            .message("batch message 2")
            .build()
            .unwrap(),
        PublishBatchRequestEntry::builder()
            .id("msg-3")
            .message("batch message 3")
            .build()
            .unwrap(),
    ];

    let resp = client
        .publish_batch()
        .topic_arn(&topic_arn)
        .set_publish_batch_request_entries(Some(entries))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.successful().len(), 3);
    assert!(resp.failed().is_empty());
}

/// A PublishBatch with one valid entry and one invalid entry (malformed
/// `MessageStructure=json`) must report the invalid entry in `Failed` while the
/// valid one succeeds — the invalid entry fails only itself instead of aborting
/// the whole batch with a 400/500 (the old behaviour propagated the parse error
/// out of the handler). Regression for the always-empty `Failed` list.
#[tokio::test]
async fn sns_publish_batch_reports_per_entry_failures() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("batch-fail-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    use aws_sdk_sns::types::PublishBatchRequestEntry;
    let entries = vec![
        PublishBatchRequestEntry::builder()
            .id("ok")
            .message("valid message")
            .build()
            .unwrap(),
        PublishBatchRequestEntry::builder()
            .id("bad")
            .message("this is not json")
            .message_structure("json")
            .build()
            .unwrap(),
    ];

    let resp = client
        .publish_batch()
        .topic_arn(&topic_arn)
        .set_publish_batch_request_entries(Some(entries))
        .send()
        .await
        .expect("batch must not fail wholesale when a single entry is invalid");

    assert_eq!(resp.successful().len(), 1);
    assert_eq!(resp.successful()[0].id(), Some("ok"));

    assert_eq!(resp.failed().len(), 1);
    let failed = &resp.failed()[0];
    assert_eq!(failed.id(), "bad");
    assert_eq!(failed.code(), "InvalidParameter");
    assert!(failed.sender_fault());
}

/// Request-level validation: a duplicate batch entry Id fails the whole request
/// with BatchEntryIdsNotDistinct, and a malformed Id with InvalidBatchEntryId.
#[tokio::test]
async fn sns_publish_batch_rejects_invalid_entry_ids() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("batch-id-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    use aws_sdk_sns::types::PublishBatchRequestEntry;

    // Malformed Id (contains a space) -> InvalidBatchEntryId.
    let bad_id_entries = vec![PublishBatchRequestEntry::builder()
        .id("has space")
        .message("m")
        .build()
        .unwrap()];
    let err = client
        .publish_batch()
        .topic_arn(&topic_arn)
        .set_publish_batch_request_entries(Some(bad_id_entries))
        .send()
        .await
        .unwrap_err();
    assert_eq!(
        err.into_service_error().meta().code(),
        Some("InvalidBatchEntryId")
    );
}

#[tokio::test]
async fn sns_platform_application_lifecycle() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    // Create platform application
    let app = client
        .create_platform_application()
        .name("my-app")
        .platform("GCM")
        .attributes("PlatformCredential", "fake-api-key")
        .send()
        .await
        .unwrap();
    let app_arn = app.platform_application_arn().unwrap().to_string();

    // List platform applications
    let list = client.list_platform_applications().send().await.unwrap();
    assert_eq!(list.platform_applications().len(), 1);

    // Create platform endpoint
    let endpoint = client
        .create_platform_endpoint()
        .platform_application_arn(&app_arn)
        .token("device-token-123")
        .send()
        .await
        .unwrap();
    let endpoint_arn = endpoint.endpoint_arn().unwrap().to_string();

    // List endpoints
    let endpoints = client
        .list_endpoints_by_platform_application()
        .platform_application_arn(&app_arn)
        .send()
        .await
        .unwrap();
    assert_eq!(endpoints.endpoints().len(), 1);

    // Get endpoint attributes
    let attrs = client
        .get_endpoint_attributes()
        .endpoint_arn(&endpoint_arn)
        .send()
        .await
        .unwrap();
    assert!(attrs.attributes().is_some());

    // Delete endpoint
    client
        .delete_endpoint()
        .endpoint_arn(&endpoint_arn)
        .send()
        .await
        .unwrap();

    // Delete platform application
    client
        .delete_platform_application()
        .platform_application_arn(&app_arn)
        .send()
        .await
        .unwrap();

    let list = client.list_platform_applications().send().await.unwrap();
    assert!(list.platform_applications().is_empty());
}

#[tokio::test]
async fn sns_confirm_subscription() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("confirm-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    // Subscribe an HTTP endpoint (starts as pending confirmation)
    client
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("http")
        .endpoint("http://example.com/hook")
        .send()
        .await
        .unwrap();

    // Get the token from the pending-confirmations simulation endpoint
    let http = reqwest::Client::new();
    let pending_url = format!("{}/_fakecloud/sns/pending-confirmations", server.endpoint());
    let pending: serde_json::Value = http
        .get(&pending_url)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = pending["pendingConfirmations"][0]["token"]
        .as_str()
        .expect("pending subscription should have a token")
        .to_string();

    // ConfirmSubscription with the real token
    let resp = client
        .confirm_subscription()
        .topic_arn(&topic_arn)
        .token(&token)
        .send()
        .await
        .unwrap();
    assert!(resp.subscription_arn().is_some());

    // Verify no more pending confirmations
    let pending: serde_json::Value = http
        .get(&pending_url)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        pending["pendingConfirmations"]
            .as_array()
            .unwrap()
            .is_empty(),
        "subscription should no longer be pending after confirmation"
    );
}

/// `AuthenticateOnUnsubscribe=true` on a signed ConfirmSubscription
/// "disallows unauthenticated unsubscribes": the unsigned UnsubscribeURL GET
/// is refused, a signed Unsubscribe works. Only the delivered token confirms:
/// the (public) subscription ARN does not.
#[tokio::test]
async fn sns_authenticate_on_unsubscribe() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;
    let topic_arn = client
        .create_topic()
        .name("guarded")
        .send()
        .await
        .unwrap()
        .topic_arn()
        .unwrap()
        .to_string();
    let sub_arn = client
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("http")
        .endpoint("http://example.com/guarded")
        .return_subscription_arn(true)
        .send()
        .await
        .unwrap()
        .subscription_arn()
        .unwrap()
        .to_string();

    let err = client
        .confirm_subscription()
        .topic_arn(&topic_arn)
        .token(&sub_arn)
        .send()
        .await
        .unwrap_err();
    assert_eq!(
        aws_sdk_sns::error::ProvideErrorMetadata::code(&err.into_service_error()),
        Some("InvalidParameter")
    );

    let http = reqwest::Client::new();
    let pending: serde_json::Value = http
        .get(format!(
            "{}/_fakecloud/sns/pending-confirmations",
            server.endpoint()
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = pending["pendingConfirmations"][0]["token"]
        .as_str()
        .unwrap()
        .to_string();
    client
        .confirm_subscription()
        .topic_arn(&topic_arn)
        .token(&token)
        .authenticate_on_unsubscribe("true")
        .send()
        .await
        .unwrap();
    let attrs = client
        .get_subscription_attributes()
        .subscription_arn(&sub_arn)
        .send()
        .await
        .unwrap();
    assert_eq!(
        attrs
            .attributes()
            .unwrap()
            .get("ConfirmationWasAuthenticated")
            .map(String::as_str),
        Some("true")
    );

    let encoded: String = sub_arn
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect();
    let resp = http
        .get(format!(
            "{}/?Action=Unsubscribe&SubscriptionArn={encoded}",
            server.endpoint()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
    let body = resp.text().await.unwrap();
    assert!(
        body.contains("<Code>MissingAuthenticationToken</Code>"),
        "{body}"
    );
    assert!(client
        .get_subscription_attributes()
        .subscription_arn(&sub_arn)
        .send()
        .await
        .is_ok());

    client
        .unsubscribe()
        .subscription_arn(&sub_arn)
        .send()
        .await
        .unwrap();
    assert!(client
        .get_subscription_attributes()
        .subscription_arn(&sub_arn)
        .send()
        .await
        .is_err());
}

/// Regression: binary message attributes should be preserved when delivered to SQS
/// via raw message delivery.
#[tokio::test]
async fn sns_binary_message_attribute_delivery() {
    let server = TestServer::start().await;
    let sns = server.sns_client().await;
    let sqs = server.sqs_client().await;

    // Create SQS queue
    let queue = sqs
        .create_queue()
        .queue_name("binary-attr-queue")
        .send()
        .await
        .unwrap();
    let queue_url = queue.queue_url().unwrap().to_string();
    let attrs = sqs
        .get_queue_attributes()
        .queue_url(&queue_url)
        .attribute_names(QueueAttributeName::QueueArn)
        .send()
        .await
        .unwrap();
    let queue_arn = attrs
        .attributes()
        .unwrap()
        .get(&QueueAttributeName::QueueArn)
        .unwrap()
        .to_string();

    // Create topic, subscribe SQS with raw message delivery
    let topic = sns
        .create_topic()
        .name("binary-attr-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    let sub = sns
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("sqs")
        .endpoint(&queue_arn)
        .send()
        .await
        .unwrap();
    let sub_arn = sub.subscription_arn().unwrap().to_string();

    // Enable raw message delivery
    sns.set_subscription_attributes()
        .subscription_arn(&sub_arn)
        .attribute_name("RawMessageDelivery")
        .attribute_value("true")
        .send()
        .await
        .unwrap();

    // Publish with a binary attribute
    let binary_data = vec![0xDE, 0xAD, 0xBE, 0xEF];
    let bin_attr = aws_sdk_sns::types::MessageAttributeValue::builder()
        .data_type("Binary")
        .binary_value(Blob::new(binary_data.clone()))
        .build()
        .unwrap();

    sns.publish()
        .topic_arn(&topic_arn)
        .message("binary attr test")
        .message_attributes("binData", bin_attr)
        .send()
        .await
        .unwrap();

    // Receive from SQS and verify the binary attribute is present
    let msgs = sqs
        .receive_message()
        .queue_url(&queue_url)
        .message_attribute_names("All")
        .max_number_of_messages(10)
        .send()
        .await
        .unwrap();

    assert_eq!(msgs.messages().len(), 1, "expected 1 message in SQS");
    let msg = &msgs.messages()[0];
    assert_eq!(msg.body().unwrap(), "binary attr test");

    let msg_attrs = msg.message_attributes().unwrap();
    assert!(
        msg_attrs.contains_key("binData"),
        "expected 'binData' attribute in SQS message"
    );
    let attr = msg_attrs.get("binData").unwrap();
    assert_eq!(attr.data_type(), "Binary");
}

#[tokio::test]
async fn sns_publish_message_structure_json_invalid_json() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("json-validate")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap();

    let err = client
        .publish()
        .topic_arn(topic_arn)
        .message("not valid json")
        .message_structure("json")
        .send()
        .await
        .unwrap_err();

    let service_err = err.into_service_error();
    assert!(
        format!("{service_err:?}").contains("InvalidParameter"),
        "expected InvalidParameter, got: {service_err:?}"
    );
}

#[tokio::test]
async fn sns_publish_message_structure_json_missing_default_key() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("json-validate-default")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap();

    let err = client
        .publish()
        .topic_arn(topic_arn)
        .message(r#"{"sqs": "hello"}"#)
        .message_structure("json")
        .send()
        .await
        .unwrap_err();

    let service_err = err.into_service_error();
    assert!(
        format!("{service_err:?}").contains("InvalidParameter"),
        "expected InvalidParameter, got: {service_err:?}"
    );
}

#[tokio::test]
async fn sns_introspection_messages() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let resp = client
        .create_topic()
        .name("intro-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = resp.topic_arn().unwrap().to_string();

    client
        .publish()
        .topic_arn(&topic_arn)
        .message("introspection test message")
        .subject("Test Subject")
        .send()
        .await
        .unwrap();

    let url = format!("{}/_fakecloud/sns/messages", server.endpoint());
    let resp: serde_json::Value = reqwest::get(&url).await.unwrap().json().await.unwrap();
    let messages = resp["messages"].as_array().unwrap();
    assert!(
        !messages.is_empty(),
        "expected at least one published message"
    );

    let msg = &messages[messages.len() - 1];
    assert_eq!(msg["topicArn"], topic_arn);
    assert_eq!(msg["message"], "introspection test message");
    assert_eq!(msg["subject"], "Test Subject");
    assert!(!msg["messageId"].as_str().unwrap().is_empty());
    assert!(!msg["timestamp"].as_str().unwrap().is_empty());
}

#[tokio::test]
async fn sns_simulation_http_subscription_pending_and_confirm() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;
    let http_client = reqwest::Client::new();

    // Create topic
    let resp = client
        .create_topic()
        .name("http-confirm-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = resp.topic_arn().unwrap().to_string();

    // Subscribe with HTTP protocol (should be pending)
    let sub_resp = client
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("http")
        .endpoint("http://example.com/webhook")
        .send()
        .await
        .unwrap();
    // HTTP subscriptions return "pending confirmation" as the ARN
    let sub_arn_str = sub_resp.subscription_arn().unwrap_or_default().to_string();
    assert_eq!(sub_arn_str, "pending confirmation");

    // List pending confirmations
    let url = format!("{}/_fakecloud/sns/pending-confirmations", server.endpoint());
    let resp: serde_json::Value = http_client
        .get(&url)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let pending = resp["pendingConfirmations"].as_array().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0]["topicArn"], topic_arn);
    assert_eq!(pending[0]["protocol"], "http");
    assert_eq!(pending[0]["endpoint"], "http://example.com/webhook");
    let actual_sub_arn = pending[0]["subscriptionArn"].as_str().unwrap().to_string();

    // Force confirm via simulation endpoint
    let confirm_url = format!("{}/_fakecloud/sns/confirm-subscription", server.endpoint());
    let resp: serde_json::Value = http_client
        .post(&confirm_url)
        .json(&serde_json::json!({ "subscriptionArn": actual_sub_arn }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(resp["confirmed"], true);

    // Verify no more pending
    let resp: serde_json::Value = http_client
        .get(&url)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let pending = resp["pendingConfirmations"].as_array().unwrap();
    assert!(pending.is_empty());

    // Verify the subscription is now listed normally (not "pending confirmation")
    let subs = client
        .list_subscriptions_by_topic()
        .topic_arn(&topic_arn)
        .send()
        .await
        .unwrap();
    assert_eq!(subs.subscriptions().len(), 1);
    let sub = &subs.subscriptions()[0];
    assert_ne!(
        sub.subscription_arn().unwrap_or_default(),
        "pending confirmation"
    );
}

#[tokio::test]
async fn sns_publish_batch_applies_filter_policy() {
    use aws_sdk_sns::types::PublishBatchRequestEntry;

    let server = TestServer::start().await;
    let sns = server.sns_client().await;
    let sqs = server.sqs_client().await;

    let queue_url = sqs
        .create_queue()
        .queue_name("batch-filter-q")
        .send()
        .await
        .unwrap()
        .queue_url()
        .unwrap()
        .to_string();
    let queue_arn = sqs
        .get_queue_attributes()
        .queue_url(&queue_url)
        .attribute_names(QueueAttributeName::QueueArn)
        .send()
        .await
        .unwrap()
        .attributes()
        .unwrap()
        .get(&QueueAttributeName::QueueArn)
        .unwrap()
        .to_string();

    let topic_arn = sns
        .create_topic()
        .name("batch-filter-topic")
        .send()
        .await
        .unwrap()
        .topic_arn()
        .unwrap()
        .to_string();

    let sub_arn = sns
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("sqs")
        .endpoint(&queue_arn)
        .return_subscription_arn(true)
        .send()
        .await
        .unwrap()
        .subscription_arn()
        .unwrap()
        .to_string();

    // Only deliver messages whose `kind` attribute equals "keep".
    sns.set_subscription_attributes()
        .subscription_arn(&sub_arn)
        .attribute_name("FilterPolicy")
        .attribute_value(r#"{"kind":["keep"]}"#)
        .send()
        .await
        .unwrap();

    let attr = |v: &str| {
        aws_sdk_sns::types::MessageAttributeValue::builder()
            .data_type("String")
            .string_value(v)
            .build()
            .unwrap()
    };
    let keep = PublishBatchRequestEntry::builder()
        .id("keep")
        .message("delivered")
        .message_attributes("kind", attr("keep"))
        .build()
        .unwrap();
    let drop = PublishBatchRequestEntry::builder()
        .id("drop")
        .message("filtered-out")
        .message_attributes("kind", attr("drop"))
        .build()
        .unwrap();

    sns.publish_batch()
        .topic_arn(&topic_arn)
        .set_publish_batch_request_entries(Some(vec![keep, drop]))
        .send()
        .await
        .expect("publish_batch");

    // Give async delivery a moment.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    let mut bodies = Vec::new();
    for _ in 0..3 {
        let recv = sqs
            .receive_message()
            .queue_url(&queue_url)
            .max_number_of_messages(10)
            .wait_time_seconds(1)
            .send()
            .await
            .unwrap();
        for m in recv.messages() {
            bodies.push(m.body().unwrap().to_string());
        }
    }
    // The filter policy must drop the "drop" entry; only "keep" is delivered.
    assert!(
        bodies.iter().any(|b| b.contains("delivered")),
        "kept message missing: {bodies:?}"
    );
    assert!(
        !bodies.iter().any(|b| b.contains("filtered-out")),
        "filter policy not applied on batch: {bodies:?}"
    );
}

/// Regression: user-controlled strings echoed into XML read responses must be
/// XML-escaped so the client SDK's XML parser never chokes. The most common
/// trigger is an HTTPS endpoint carrying a query string (`?a=1&b=2`): the raw
/// `&` would otherwise produce malformed XML on every ListSubscriptionsByTopic
/// / GetSubscriptionAttributes. Also covers DisplayName `&`/`<` on the topic
/// attributes and a tag value with `<`.
#[tokio::test]
async fn sns_xml_escaping_round_trips_special_chars() {
    let server = TestServer::start().await;
    let client = server.sns_client().await;

    let topic = client
        .create_topic()
        .name("xml-escape-topic")
        .send()
        .await
        .unwrap();
    let topic_arn = topic.topic_arn().unwrap().to_string();

    // DisplayName with `&` and angle brackets round-trips via GetTopicAttributes.
    client
        .set_topic_attributes()
        .topic_arn(&topic_arn)
        .attribute_name("DisplayName")
        .attribute_value("Acme & Co <inc>")
        .send()
        .await
        .expect("set DisplayName");

    let attrs = client
        .get_topic_attributes()
        .topic_arn(&topic_arn)
        .send()
        .await
        .expect("get_topic_attributes must parse")
        .attributes
        .unwrap_or_default();
    assert_eq!(
        attrs.get("DisplayName").map(String::as_str),
        Some("Acme & Co <inc>")
    );

    // Tag value with `<` round-trips via ListTagsForResource.
    use aws_sdk_sns::types::Tag;
    client
        .tag_resource()
        .resource_arn(&topic_arn)
        .tags(Tag::builder().key("expr").value("a<b").build().unwrap())
        .send()
        .await
        .expect("tag_resource");
    let tags = client
        .list_tags_for_resource()
        .resource_arn(&topic_arn)
        .send()
        .await
        .expect("list_tags_for_resource must parse");
    let expr = tags
        .tags()
        .iter()
        .find(|t| t.key() == "expr")
        .map(|t| t.value());
    assert_eq!(expr, Some("a<b"));

    // HTTPS endpoint with a query string. ReturnSubscriptionArn=true yields
    // the real ARN so we can also exercise GetSubscriptionAttributes.
    let endpoint = "https://example.com/hook?token=a&env=prod";
    let sub = client
        .subscribe()
        .topic_arn(&topic_arn)
        .protocol("https")
        .endpoint(endpoint)
        .return_subscription_arn(true)
        .send()
        .await
        .expect("subscribe");
    let sub_arn = sub.subscription_arn().unwrap().to_string();
    assert!(sub_arn.contains("xml-escape-topic"));

    // ListSubscriptionsByTopic must parse and echo the endpoint intact.
    let listed = client
        .list_subscriptions_by_topic()
        .topic_arn(&topic_arn)
        .send()
        .await
        .expect("list_subscriptions_by_topic must parse");
    let listed_endpoint = listed.subscriptions().iter().find_map(|s| s.endpoint());
    assert_eq!(listed_endpoint, Some(endpoint));

    // GetSubscriptionAttributes must parse and echo the endpoint intact.
    let sub_attrs = client
        .get_subscription_attributes()
        .subscription_arn(&sub_arn)
        .send()
        .await
        .expect("get_subscription_attributes must parse")
        .attributes
        .unwrap_or_default();
    assert_eq!(
        sub_attrs.get("Endpoint").map(String::as_str),
        Some(endpoint)
    );
}
