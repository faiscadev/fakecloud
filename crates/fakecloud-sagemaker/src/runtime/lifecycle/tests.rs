//! The endpoint lifecycle through the real control-plane API, with the
//! containers on a fake engine.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};

use fakecloud_core::multi_account::MultiAccountState;
use fakecloud_core::service::{AwsRequest, AwsService, ResponseBody};

use crate::runtime::testing::Fake;
use crate::service::SageMakerService;
use crate::state::SharedSageMakerState;

const ROLE: &str = "arn:aws:iam::000000000000:role/r";

fn shared_state() -> SharedSageMakerState {
    Arc::new(parking_lot::RwLock::new(MultiAccountState::new(
        "000000000000",
        "us-east-1",
        "",
    )))
}

fn request(action: &str, body: &Value) -> AwsRequest {
    AwsRequest {
        service: "sagemaker".into(),
        action: action.into(),
        region: "us-east-1".into(),
        account_id: "000000000000".into(),
        request_id: "req".into(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(serde_json::to_vec(body).unwrap()),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: Vec::new(),
        raw_path: "/".into(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    }
}

async fn call(svc: &SageMakerService, action: &str, body: Value) -> Result<Value, String> {
    match svc.handle(request(action, &body)).await {
        Ok(resp) => match resp.body {
            ResponseBody::Bytes(b) => Ok(serde_json::from_slice(&b).unwrap_or(Value::Null)),
            _ => Ok(Value::Null),
        },
        Err(e) => Err(e.to_string()),
    }
}

async fn ok(svc: &SageMakerService, action: &str, body: Value) -> Value {
    call(svc, action, body)
        .await
        .unwrap_or_else(|e| panic!("{action}: {e}"))
}

fn service_on(fake: &Fake, state: SharedSageMakerState) -> SageMakerService {
    SageMakerService::new(state).with_endpoint_runtime(Arc::new(fake.rt.clone()), None)
}

async fn model(svc: &SageMakerService, name: &str, image: &str) {
    ok(
        svc,
        "CreateModel",
        json!({"ModelName": name, "ExecutionRoleArn": ROLE,
               "PrimaryContainer": {"Image": image}}),
    )
    .await;
}

async fn config(svc: &SageMakerService, name: &str, model: &str, instances: u32) {
    ok(
        svc,
        "CreateEndpointConfig",
        json!({"EndpointConfigName": name, "ProductionVariants": [{
            "VariantName": "AllTraffic", "ModelName": model,
            "InitialInstanceCount": instances, "InstanceType": "ml.m5.large",
            "InitialVariantWeight": 1.0}]}),
    )
    .await;
}

async fn describe(svc: &SageMakerService, name: &str) -> Value {
    ok(svc, "DescribeEndpoint", json!({"EndpointName": name})).await
}

fn status(d: &Value) -> &str {
    d["EndpointStatus"].as_str().unwrap_or("")
}

/// Poll until the endpoint leaves its transitional status.
async fn settled(svc: &SageMakerService, name: &str) -> Value {
    for _ in 0..200 {
        let d = describe(svc, name).await;
        if !matches!(status(&d), "Creating" | "Updating") {
            return d;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{name} never settled: {}", describe(svc, name).await);
}

const ARN: &str = "arn:aws:sagemaker:us-east-1:000000000000:endpoint/ep";

#[tokio::test]
async fn an_endpoint_is_creating_until_its_containers_answer() {
    let fake = Fake::start().await;
    fake.flag("slow-create", "");
    let svc = service_on(&fake, shared_state());
    model(&svc, "m", "img:1").await;
    config(&svc, "cfg", "m", 2).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;

    assert_eq!(status(&describe(&svc, "ep").await), "Creating");
    let d = settled(&svc, "ep").await;
    assert_eq!(status(&d), "InService");
    assert!(d.get("FailureReason").is_none(), "{d}");
    assert_eq!(fake.rt.instance_count(ARN, "AllTraffic"), 2);
    assert_eq!(fake.calls("create").len(), 2);
}

#[tokio::test]
async fn a_missing_model_fails_the_endpoint_with_a_reason() {
    let fake = Fake::start().await;
    let svc = service_on(&fake, shared_state());
    model(&svc, "m", "img").await;
    config(&svc, "cfg", "m", 1).await;
    ok(&svc, "DeleteModel", json!({"ModelName": "m"})).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;

    let d = settled(&svc, "ep").await;
    assert_eq!(status(&d), "Failed");
    assert!(
        d["FailureReason"]
            .as_str()
            .unwrap()
            .contains("Could not find model \"m\""),
        "{d}"
    );
    assert!(fake.calls("create").is_empty());
}

#[tokio::test]
async fn a_container_that_will_not_start_fails_the_endpoint() {
    let fake = Fake::start().await;
    fake.flag("fail-start", "");
    let svc = service_on(&fake, shared_state());
    model(&svc, "m", "img").await;
    config(&svc, "cfg", "m", 1).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;

    let d = settled(&svc, "ep").await;
    assert_eq!(status(&d), "Failed");
    assert!(
        d["FailureReason"]
            .as_str()
            .unwrap()
            .contains("container start failed"),
        "{d}"
    );
    assert!(fake.rt.variants(ARN).is_none());
}

#[tokio::test]
async fn a_failed_update_leaves_a_failed_endpoint_failed() {
    let fake = Fake::start().await;
    fake.flag("fail-start", "");
    let svc = service_on(&fake, shared_state());
    model(&svc, "m", "img").await;
    config(&svc, "cfg", "m", 1).await;
    config(&svc, "cfg2", "m", 2).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;
    assert_eq!(status(&settled(&svc, "ep").await), "Failed");

    // Nothing serves, so an update that also fails does not make it
    // `InService`: it stays `Failed` on its previous configuration.
    ok(
        &svc,
        "UpdateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg2"}),
    )
    .await;
    let d = settled(&svc, "ep").await;
    assert_eq!(status(&d), "Failed", "{d}");
    assert_eq!(d["EndpointConfigName"], "cfg");
    assert!(d["FailureReason"].as_str().is_some());

    // An update that works brings it into service.
    std::fs::remove_file(fake.dir.join("fail-start")).unwrap();
    ok(
        &svc,
        "UpdateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg2"}),
    )
    .await;
    assert_eq!(status(&settled(&svc, "ep").await), "InService");
}

#[tokio::test]
async fn a_successful_update_swaps_to_the_new_configuration() {
    let fake = Fake::start().await;
    let svc = service_on(&fake, shared_state());
    model(&svc, "m1", "img:1").await;
    model(&svc, "m2", "img:2").await;
    config(&svc, "cfg1", "m1", 1).await;
    config(&svc, "cfg2", "m2", 1).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg1"}),
    )
    .await;
    settled(&svc, "ep").await;

    ok(
        &svc,
        "UpdateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg2"}),
    )
    .await;
    assert_eq!(status(&describe(&svc, "ep").await), "Updating");
    let d = settled(&svc, "ep").await;
    assert_eq!(status(&d), "InService");
    assert_eq!(d["EndpointConfigName"], "cfg2");
    let running = fake.rt.variants(ARN).unwrap();
    assert_eq!(running[0].instances[0][0].id, "cid2");
    assert!(fake.calls("rm").iter().any(|l| l.ends_with("cid1")));
}

#[tokio::test]
async fn a_failed_update_rolls_back_and_keeps_serving() {
    let fake = Fake::start().await;
    let svc = service_on(&fake, shared_state());
    model(&svc, "m1", "img:1").await;
    model(&svc, "m2", "img:2").await;
    config(&svc, "cfg1", "m1", 1).await;
    config(&svc, "cfg2", "m2", 1).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg1"}),
    )
    .await;
    settled(&svc, "ep").await;

    fake.flag("fail-start", "");
    ok(
        &svc,
        "UpdateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg2"}),
    )
    .await;
    let d = settled(&svc, "ep").await;
    // AWS rolls back: in service on the previous configuration, with the
    // reason the update failed.
    assert_eq!(status(&d), "InService");
    assert_eq!(d["EndpointConfigName"], "cfg1");
    assert!(
        d["FailureReason"]
            .as_str()
            .unwrap()
            .contains("container start failed"),
        "{d}"
    );
    assert_eq!(fake.rt.variants(ARN).unwrap()[0].instances[0][0].id, "cid1");
    assert!(!fake.calls("rm").iter().any(|l| l.ends_with("cid1")));
}

#[tokio::test]
async fn updating_weights_and_capacities_scales_the_variant() {
    let fake = Fake::start().await;
    let svc = service_on(&fake, shared_state());
    model(&svc, "m", "img").await;
    config(&svc, "cfg", "m", 1).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;
    settled(&svc, "ep").await;

    ok(
        &svc,
        "UpdateEndpointWeightsAndCapacities",
        json!({"EndpointName": "ep", "DesiredWeightsAndCapacities": [
            {"VariantName": "AllTraffic", "DesiredInstanceCount": 3, "DesiredWeight": 2.0}]}),
    )
    .await;
    let d = settled(&svc, "ep").await;
    assert_eq!(status(&d), "InService");
    assert_eq!(fake.rt.instance_count(ARN, "AllTraffic"), 3);
    // Unchanged instances are kept: only two more were started.
    assert_eq!(fake.calls("create").len(), 3);
    assert_eq!(fake.rt.variants(ARN).unwrap()[0].weight, 2.0);
}

#[tokio::test]
async fn deleting_an_endpoint_removes_its_containers() {
    let fake = Fake::start().await;
    let svc = service_on(&fake, shared_state());
    model(&svc, "m", "img").await;
    config(&svc, "cfg", "m", 2).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;
    settled(&svc, "ep").await;

    ok(&svc, "DeleteEndpoint", json!({"EndpointName": "ep"})).await;
    // Teardown untracks the endpoint first, then removes each container.
    for _ in 0..100 {
        if fake.rt.variants(ARN).is_none() && fake.calls("rm").len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(fake.rt.variants(ARN).is_none());
    let removed = fake.calls("rm");
    assert!(removed.iter().any(|l| l.ends_with("cid1")), "{removed:?}");
    assert!(removed.iter().any(|l| l.ends_with("cid2")), "{removed:?}");
    assert!(
        call(&svc, "DescribeEndpoint", json!({"EndpointName": "ep"}))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn recreating_a_deleted_endpoint_keeps_the_new_containers() {
    let fake = Fake::start().await;
    let svc = service_on(&fake, shared_state());
    model(&svc, "m", "img").await;
    config(&svc, "cfg", "m", 1).await;
    let create = json!({"EndpointName": "ep", "EndpointConfigName": "cfg"});
    ok(&svc, "CreateEndpoint", create.clone()).await;
    settled(&svc, "ep").await;
    assert_eq!(fake.rt.instance_count(ARN, "AllTraffic"), 1);

    // Delete and recreate under the same name (so the same ARN) at once.
    ok(&svc, "DeleteEndpoint", json!({"EndpointName": "ep"})).await;
    ok(&svc, "CreateEndpoint", create).await;
    settled(&svc, "ep").await;
    for _ in 0..100 {
        if !fake.calls("rm").is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    // The deleted endpoint's container went; the new one still runs.
    let removed = fake.calls("rm");
    assert_eq!(removed.len(), 1, "{removed:?}");
    assert!(removed[0].ends_with("cid1"), "{removed:?}");
    let alive = fake.rt.variants(ARN).expect("the new endpoint runs");
    assert_eq!(alive[0].instances[0][0].id, "cid2");
}

#[tokio::test]
async fn deleting_during_bring_up_leaves_no_containers() {
    let fake = Fake::start().await;
    fake.flag("slow-create", "");
    let svc = service_on(&fake, shared_state());
    model(&svc, "m", "img").await;
    config(&svc, "cfg", "m", 1).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;
    ok(&svc, "DeleteEndpoint", json!({"EndpointName": "ep"})).await;

    for _ in 0..200 {
        let created = fake.calls("create").len();
        let removed = fake.calls("rm").len();
        if created > 0 && removed >= created {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(fake.rt.variants(ARN).is_none());
    assert!(fake.calls("create").len() <= fake.calls("rm").len());
}

#[tokio::test]
async fn a_change_during_bring_up_converges_on_the_latest_configuration() {
    let fake = Fake::start().await;
    fake.flag("slow-create", "");
    let svc = service_on(&fake, shared_state());
    model(&svc, "m1", "img:1").await;
    model(&svc, "m2", "img:2").await;
    config(&svc, "cfg1", "m1", 1).await;
    config(&svc, "cfg2", "m2", 1).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg1"}),
    )
    .await;
    // Wait until the first bring-up is mid-create (the fake's create takes a
    // second), so the update lands while it is running.
    for _ in 0..200 {
        if !fake.calls("create").is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(fake.calls("create").len(), 1);
    ok(
        &svc,
        "UpdateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg2"}),
    )
    .await;
    assert_eq!(status(&describe(&svc, "ep").await), "Updating");

    let d = settled(&svc, "ep").await;
    assert_eq!(status(&d), "InService");
    assert_eq!(d["EndpointConfigName"], "cfg2");
    let running = fake.rt.variants(ARN).unwrap();
    assert_eq!(running[0].instances.len(), 1);
    let creates = fake.calls("create");
    assert!(
        creates.last().unwrap().ends_with("img:2 serve"),
        "{creates:?}"
    );
    // The container the first pass started is gone.
    assert!(fake.calls("rm").iter().any(|l| l.ends_with("cid1")));
}

#[tokio::test]
async fn a_later_update_that_fails_returns_to_what_the_earlier_pass_started() {
    let fake = Fake::start().await;
    fake.flag("slow-create", "");
    let svc = service_on(&fake, shared_state());
    model(&svc, "m1", "img:1").await;
    config(&svc, "cfg1", "m1", 1).await;
    // The second configuration names a model that does not exist.
    config(&svc, "cfg-bad", "no-such-model", 1).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg1"}),
    )
    .await;
    for _ in 0..200 {
        if !fake.calls("create").is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The first bring-up must still be running, or the update would not join
    // it and the test would prove nothing.
    assert_eq!(fake.calls("create").len(), 1);
    assert_eq!(status(&describe(&svc, "ep").await), "Creating");
    // Lands while the first bring-up runs, so it joins that task.
    ok(
        &svc,
        "UpdateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg-bad"}),
    )
    .await;

    // The first configuration came up and is serving; the update failed, so
    // the endpoint goes back to it, not to `Failed` (the create's baseline).
    let d = settled(&svc, "ep").await;
    assert_eq!(status(&d), "InService", "{d}");
    assert_eq!(d["EndpointConfigName"], "cfg1");
    assert!(d["FailureReason"].as_str().is_some(), "{d}");
    assert_eq!(fake.rt.instance_count(ARN, "AllTraffic"), 1);
}

#[tokio::test]
async fn an_endpoint_created_again_mid_bring_up_does_not_inherit_the_deleted_one() {
    let fake = Fake::start().await;
    fake.flag("slow-create", "");
    let svc = service_on(&fake, shared_state());
    model(&svc, "m1", "img:1").await;
    config(&svc, "cfg1", "m1", 1).await;
    // The second endpoint's configuration names a model that does not exist.
    config(&svc, "cfg-bad", "no-such-model", 1).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg1"}),
    )
    .await;
    for _ in 0..200 {
        if !fake.calls("create").is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(fake.calls("create").len(), 1);
    assert_eq!(status(&describe(&svc, "ep").await), "Creating");

    // Delete it and create one of the same name while the first bring-up is
    // still running; the new one cannot come up.
    ok(&svc, "DeleteEndpoint", json!({"EndpointName": "ep"})).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg-bad"}),
    )
    .await;

    // The new endpoint failed on its own: it did not fall back to the deleted
    // endpoint's configuration, and the deleted endpoint's container is gone.
    let d = settled(&svc, "ep").await;
    assert_eq!(status(&d), "Failed", "{d}");
    assert_eq!(d["EndpointConfigName"], "cfg-bad");
    for _ in 0..100 {
        if fake.rt.variants(ARN).is_none() && !fake.calls("rm").is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(fake.rt.variants(ARN).is_none());
    assert!(fake.calls("rm").iter().any(|l| l.ends_with("cid1")));
}

#[tokio::test]
async fn endpoints_in_service_are_brought_back_after_a_restart() {
    let fake = Fake::start().await;
    let state = shared_state();
    let first = service_on(&fake, state.clone());
    model(&first, "m", "img").await;
    config(&first, "cfg", "m", 1).await;
    ok(
        &first,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;
    settled(&first, "ep").await;

    // A new process: same persisted state, no containers.
    let next = Fake::start().await;
    let second = service_on(&next, state);
    assert_eq!(status(&describe(&second, "ep").await), "InService");
    second.recover_persisted_endpoints();
    assert_eq!(status(&describe(&second, "ep").await), "Updating");
    let d = settled(&second, "ep").await;
    assert_eq!(status(&d), "InService");
    assert_eq!(next.calls("create").len(), 1);
}

#[tokio::test]
async fn failed_endpoints_are_not_recovered() {
    let fake = Fake::start().await;
    fake.flag("fail-start", "");
    let state = shared_state();
    let svc = service_on(&fake, state.clone());
    model(&svc, "m", "img").await;
    config(&svc, "cfg", "m", 1).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;
    settled(&svc, "ep").await;

    let next = Fake::start().await;
    let second = service_on(&next, state);
    second.recover_persisted_endpoints();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(status(&describe(&second, "ep").await), "Failed");
    assert!(next.calls("create").is_empty());
}

#[tokio::test]
async fn without_a_runtime_an_endpoint_is_control_plane_only_when_asked() {
    let svc = SageMakerService::new(shared_state()).control_plane_only();
    model(&svc, "m", "img").await;
    config(&svc, "cfg", "m", 1).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;
    let d = describe(&svc, "ep").await;
    assert_eq!(status(&d), "InService");
    ok(
        &svc,
        "UpdateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;
    assert_eq!(status(&describe(&svc, "ep").await), "InService");
    ok(&svc, "DeleteEndpoint", json!({"EndpointName": "ep"})).await;
}

#[tokio::test]
async fn without_a_runtime_creating_an_endpoint_fails() {
    let svc = SageMakerService::new(shared_state());
    model(&svc, "m", "img").await;
    config(&svc, "cfg", "m", 1).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;
    let d = describe(&svc, "ep").await;
    assert_eq!(status(&d), "Failed");
    assert!(d["FailureReason"]
        .as_str()
        .unwrap()
        .contains("No container runtime"));
}

#[tokio::test]
async fn without_a_runtime_updating_a_failed_endpoint_leaves_it_failed() {
    let svc = SageMakerService::new(shared_state());
    model(&svc, "m", "img").await;
    config(&svc, "cfg", "m", 1).await;
    config(&svc, "cfg2", "m", 2).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;
    ok(
        &svc,
        "UpdateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg2"}),
    )
    .await;
    let d = describe(&svc, "ep").await;
    assert_eq!(status(&d), "Failed");
    assert_eq!(d["EndpointConfigName"], "cfg");
}

#[tokio::test]
async fn without_a_runtime_a_failed_update_keeps_the_old_configuration() {
    let svc = SageMakerService::new(shared_state()).control_plane_only();
    model(&svc, "m", "img").await;
    config(&svc, "cfg", "m", 1).await;
    config(&svc, "cfg2", "m", 2).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;
    // Switch to the runtime-less, not-opted-out behaviour mid-life by
    // updating through a service sharing the same state.
    let strict = SageMakerService::new(svc.state.clone());
    ok(
        &strict,
        "UpdateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg2"}),
    )
    .await;
    let d = describe(&strict, "ep").await;
    assert_eq!(status(&d), "InService");
    assert_eq!(d["EndpointConfigName"], "cfg");
    assert!(d["FailureReason"]
        .as_str()
        .unwrap()
        .contains("No container runtime"));
}

#[tokio::test]
async fn the_endpoint_status_is_a_listing_filter() {
    let fake = Fake::start().await;
    let svc = service_on(&fake, shared_state());
    model(&svc, "m", "img").await;
    config(&svc, "cfg", "m", 1).await;
    ok(
        &svc,
        "CreateEndpoint",
        json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
    )
    .await;
    settled(&svc, "ep").await;
    let listed = ok(&svc, "ListEndpoints", json!({"StatusEquals": "InService"})).await;
    assert_eq!(listed["Endpoints"].as_array().unwrap().len(), 1, "{listed}");
    let none = ok(&svc, "ListEndpoints", json!({"StatusEquals": "Failed"})).await;
    assert!(none["Endpoints"].as_array().unwrap().is_empty(), "{none}");
}
