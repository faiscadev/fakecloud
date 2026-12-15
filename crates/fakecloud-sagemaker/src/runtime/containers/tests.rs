//! Runtime tests against a fake container engine: a shell-script CLI that logs
//! every call, and a tiny HTTP server standing in for every container's
//! `GET /ping`. No daemon is needed.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use super::*;
use crate::runtime::spec::{ContainerSpec, DeployedVariant, EndpointSpec, ModelData, VariantSpec};
use crate::runtime::testing::{Artifacts, Fake};

fn container(image: &str) -> ContainerSpec {
    ContainerSpec {
        hostname: None,
        image: image.into(),
        model_data: None,
        environment: BTreeMap::new(),
    }
}

fn variant(name: &str, image: &str, instances: u32) -> DeployedVariant {
    DeployedVariant {
        spec: VariantSpec {
            name: name.into(),
            model_name: Some("m".into()),
            containers: vec![container(image)],
            serial: false,
        },
        instances,
        weight: 1.0,
    }
}

fn spec(variants: Vec<DeployedVariant>) -> EndpointSpec {
    EndpointSpec {
        account: "111111111111".into(),
        region: "us-west-2".into(),
        endpoint_name: "ep".into(),
        variants,
    }
}

const KEY: &str = "arn:aws:sagemaker:us-west-2:111111111111:endpoint/ep";

fn count(f: &Fake, variant: &str) -> usize {
    f.rt.instance_count(KEY, variant)
}

#[tokio::test]
async fn starts_each_instance_the_way_sagemaker_does() {
    let f = Fake::start().await;
    let mut v = variant("blue", "repo/img:1", 2);
    v.spec.containers[0]
        .environment
        .insert("SAGEMAKER_PROGRAM".into(), "inference.py".into());
    f.rt.converge(KEY, &spec(vec![v]), &Artifacts::default())
        .await
        .unwrap();

    assert_eq!(count(&f, "blue"), 2);
    let creates = f.calls("create");
    assert_eq!(creates.len(), 2);
    let c = &creates[0];
    assert!(c.contains("-p :8080"), "{c}");
    assert!(
        c.contains(&format!("--label fakecloud-sagemaker-endpoint={KEY}")),
        "{c}"
    );
    assert!(c.contains("fakecloud-sagemaker-owner="), "{c}");
    assert!(c.contains("fakecloud-instance=fakecloud-"), "{c}");
    assert!(c.contains("-e AWS_REGION=us-west-2"), "{c}");
    assert!(c.contains("-e SAGEMAKER_PROGRAM=inference.py"), "{c}");
    assert!(c.ends_with("repo/img:1 serve"), "{c}");
    assert_eq!(f.calls("start").len(), 2);
}

#[tokio::test]
async fn the_models_environment_overrides_the_defaults() {
    let f = Fake::start().await;
    let mut v = variant("blue", "img", 1);
    v.spec.containers[0]
        .environment
        .insert("AWS_REGION".into(), "eu-central-1".into());
    f.rt.converge(KEY, &spec(vec![v]), &Artifacts::default())
        .await
        .unwrap();
    let c = &f.calls("create")[0];
    assert!(c.contains("-e AWS_REGION=eu-central-1"), "{c}");
    assert!(!c.contains("AWS_REGION=us-west-2"), "{c}");
}

#[tokio::test]
async fn an_unchanged_spec_starts_nothing_new() {
    let f = Fake::start().await;
    let s = spec(vec![variant("blue", "img", 2)]);
    f.rt.converge(KEY, &s, &Artifacts::default()).await.unwrap();
    f.rt.converge(KEY, &s, &Artifacts::default()).await.unwrap();
    assert_eq!(f.calls("create").len(), 2);
    assert!(f.calls("rm").is_empty());
    assert_eq!(count(&f, "blue"), 2);
}

#[tokio::test]
async fn scaling_a_variant_adds_and_removes_only_the_difference() {
    let f = Fake::start().await;
    let a = Artifacts::default();
    f.rt.converge(KEY, &spec(vec![variant("blue", "img", 2)]), &a)
        .await
        .unwrap();
    f.rt.converge(KEY, &spec(vec![variant("blue", "img", 4)]), &a)
        .await
        .unwrap();
    assert_eq!(f.calls("create").len(), 4);
    assert_eq!(count(&f, "blue"), 4);
    f.rt.converge(KEY, &spec(vec![variant("blue", "img", 1)]), &a)
        .await
        .unwrap();
    assert_eq!(f.calls("rm").len(), 3);
    assert_eq!(count(&f, "blue"), 1);
}

#[tokio::test]
async fn a_changed_image_starts_the_new_containers_before_removing_the_old() {
    let f = Fake::start().await;
    let a = Artifacts::default();
    f.rt.converge(KEY, &spec(vec![variant("blue", "img:1", 1)]), &a)
        .await
        .unwrap();
    f.rt.converge(KEY, &spec(vec![variant("blue", "img:2", 1)]), &a)
        .await
        .unwrap();
    let log = f.log();
    let second_create = log.iter().rposition(|l| l.starts_with("create")).unwrap();
    let removal = log
        .iter()
        .position(|l| l.starts_with("rm -f cid1"))
        .unwrap();
    assert!(second_create < removal, "{log:?}");
    assert_eq!(count(&f, "blue"), 1);
    let running = f.rt.variants(KEY).unwrap();
    assert_eq!(running[0].instances[0][0].id, "cid2");
}

#[tokio::test]
async fn a_failed_update_keeps_the_old_containers_and_removes_what_it_started() {
    let f = Fake::start().await;
    let a = Artifacts::default();
    f.rt.converge(KEY, &spec(vec![variant("blue", "img:1", 1)]), &a)
        .await
        .unwrap();
    f.flag("fail-start", "");
    let err =
        f.rt.converge(KEY, &spec(vec![variant("blue", "img:2", 1)]), &a)
            .await
            .unwrap_err();
    assert!(err.to_string().contains("container start failed"), "{err}");
    // The old container still serves, and the half-started one is gone.
    let running = f.rt.variants(KEY).unwrap();
    assert_eq!(running[0].instances[0][0].id, "cid1");
    let removed = f.calls("rm");
    assert!(removed.iter().any(|l| l.ends_with("cid2")), "{removed:?}");
    assert!(!removed.iter().any(|l| l.ends_with("cid1")), "{removed:?}");
}

#[tokio::test]
async fn a_failure_carries_the_containers_logs() {
    let f = Fake::start().await;
    f.healthy.store(false, Ordering::SeqCst);
    f.flag("dead", "cid1\n");
    let err =
        f.rt.converge(
            KEY,
            &spec(vec![variant("blue", "img", 1)]),
            &Artifacts::default(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("exited before it passed its health check"),
        "{err}"
    );
    assert!(err.contains("fake container log"), "{err}");
    assert!(f.rt.variants(KEY).is_none());
}

#[tokio::test]
async fn a_partly_started_instance_is_removed_whole() {
    let f = Fake::start().await;
    let mut v = variant("blue", "img", 1);
    v.spec.containers.push(container("second"));
    // The first container starts; the second fails to.
    f.flag("fail-start-ids", "cid2\n");
    let err =
        f.rt.converge(KEY, &spec(vec![v]), &Artifacts::default())
            .await;
    assert!(err.is_err());
    let removed = f.calls("rm");
    assert!(removed.iter().any(|l| l.ends_with("cid1")), "{removed:?}");
    assert!(removed.iter().any(|l| l.ends_with("cid2")), "{removed:?}");
}

#[tokio::test]
async fn an_instance_whose_container_is_gone_is_replaced() {
    let f = Fake::start().await;
    let s = spec(vec![variant("blue", "img", 1)]);
    let a = Artifacts::default();
    f.rt.converge(KEY, &s, &a).await.unwrap();
    f.flag("gone", "cid1\n");
    f.rt.converge(KEY, &s, &a).await.unwrap();
    assert_eq!(f.calls("create").len(), 2);
    assert_eq!(f.rt.variants(KEY).unwrap()[0].instances[0][0].id, "cid2");
}

#[tokio::test]
async fn a_variant_dropped_from_the_spec_is_retired() {
    let f = Fake::start().await;
    let a = Artifacts::default();
    f.rt.converge(
        KEY,
        &spec(vec![variant("blue", "img", 1), variant("green", "img", 1)]),
        &a,
    )
    .await
    .unwrap();
    f.rt.converge(KEY, &spec(vec![variant("blue", "img", 1)]), &a)
        .await
        .unwrap();
    assert_eq!(count(&f, "green"), 0);
    assert_eq!(count(&f, "blue"), 1);
    assert_eq!(f.calls("rm").len(), 1);
}

#[tokio::test]
async fn a_variant_with_no_containers_runs_nothing() {
    let f = Fake::start().await;
    let mut v = variant("ic", "img", 2);
    v.spec.containers.clear();
    v.spec.model_name = None;
    f.rt.converge(KEY, &spec(vec![v]), &Artifacts::default())
        .await
        .unwrap();
    assert!(f.calls("create").is_empty());
    assert_eq!(count(&f, "ic"), 0);
    assert!(f.rt.variants(KEY).is_some());
}

#[tokio::test]
async fn model_artifacts_are_copied_into_the_container_before_it_starts() {
    let f = Fake::start().await;
    let mut v = variant("blue", "img", 1);
    v.spec.containers[0].model_data = Some(ModelData {
        s3_uri: "s3://bkt/model.tar.gz".into(),
        compressed: true,
    });
    let mut a = Artifacts::default();
    a.0.insert(
        "s3://bkt/model.tar.gz".into(),
        tarball(&[("weights.bin", b"w")]),
    );
    f.rt.converge(KEY, &spec(vec![v]), &a).await.unwrap();
    let log = f.log();
    let cp = log.iter().position(|l| l.starts_with("cp ")).expect("cp");
    let start = log.iter().position(|l| l.starts_with("start")).unwrap();
    assert!(cp < start, "{log:?}");
    assert!(log[cp].ends_with("cid1:/"), "{}", log[cp]);
}

#[tokio::test]
async fn missing_model_artifacts_fail_before_any_container_is_created() {
    let f = Fake::start().await;
    let mut v = variant("blue", "img", 1);
    v.spec.containers[0].model_data = Some(ModelData {
        s3_uri: "s3://bkt/absent.tar.gz".into(),
        compressed: true,
    });
    let err =
        f.rt.converge(KEY, &spec(vec![v]), &Artifacts::default())
            .await
            .unwrap_err()
            .to_string();
    assert!(
        err.contains("could not download the model data from s3://bkt/absent.tar.gz"),
        "{err}"
    );
    assert!(f.calls("create").is_empty());
}

#[tokio::test]
async fn a_model_that_is_not_a_tarball_fails_to_unpack() {
    let f = Fake::start().await;
    let mut v = variant("blue", "img", 1);
    v.spec.containers[0].model_data = Some(ModelData {
        s3_uri: "s3://bkt/model.tar.gz".into(),
        compressed: true,
    });
    let mut a = Artifacts::default();
    a.0.insert("s3://bkt/model.tar.gz".into(), b"not a tarball".to_vec());
    let err = f.rt.converge(KEY, &spec(vec![v]), &a).await.unwrap_err();
    assert!(err.to_string().contains("could not unpack"), "{err}");
    assert!(f.calls("create").is_empty());
}

#[tokio::test]
async fn teardown_removes_the_tracked_containers_and_nothing_else() {
    let f = Fake::start().await;
    f.rt.converge(
        KEY,
        &spec(vec![variant("blue", "img", 2)]),
        &Artifacts::default(),
    )
    .await
    .unwrap();
    // A container that merely carries the endpoint's label (a newer
    // endpoint of the same ARN, another process) is not ours to remove.
    f.flag("ps-out", "stray1\n");
    f.rt.teardown(KEY).await;
    assert!(f.rt.variants(KEY).is_none());
    let removed = f.calls("rm");
    for id in ["cid1", "cid2"] {
        assert!(
            removed.iter().any(|l| l.ends_with(id)),
            "{id} in {removed:?}"
        );
    }
    assert!(
        !removed.iter().any(|l| l.ends_with("stray1")),
        "{removed:?}"
    );
}

#[tokio::test]
async fn teardown_leaves_an_endpoint_that_was_created_again() {
    let f = Fake::start().await;
    f.rt.converge(
        KEY,
        &spec(vec![variant("blue", "img", 1)]),
        &Artifacts::default(),
    )
    .await
    .unwrap();
    f.rt.teardown_if(KEY, || false).await;
    assert_eq!(f.rt.instance_count(KEY, "blue"), 1);
    assert!(f.calls("rm").is_empty(), "{:?}", f.calls("rm"));
    f.rt.teardown_if(KEY, || true).await;
    assert!(f.rt.variants(KEY).is_none());
}

#[tokio::test]
async fn a_detached_endpoints_removal_spares_its_successor() {
    let f = Fake::start().await;
    f.rt.converge(
        KEY,
        &spec(vec![variant("blue", "img", 1)]),
        &Artifacts::default(),
    )
    .await
    .unwrap();
    // The endpoint is deleted, and one of the same name created before the
    // old one's containers are removed.
    let old = f.rt.detach(KEY);
    assert_eq!(old, ["cid1"]);
    f.rt.converge(
        KEY,
        &spec(vec![variant("blue", "img", 1)]),
        &Artifacts::default(),
    )
    .await
    .unwrap();
    f.rt.remove_ids(&old).await;
    let removed = f.calls("rm");
    assert_eq!(removed.len(), 1, "{removed:?}");
    assert!(removed[0].ends_with("cid1"));
    let alive = f.rt.variants(KEY).unwrap();
    assert_eq!(alive[0].instances[0][0].id, "cid2");
}

#[tokio::test]
async fn detach_where_takes_only_the_picked_endpoints() {
    let f = Fake::start().await;
    let other = "arn:aws:sagemaker:us-east-1:111111111111:endpoint/other";
    for key in [KEY, other] {
        f.rt.converge(
            key,
            &spec(vec![variant("blue", "img", 1)]),
            &Artifacts::default(),
        )
        .await
        .unwrap();
    }
    let ids = f.rt.detach_where(|k| k == other);
    assert_eq!(ids.len(), 1);
    assert!(f.rt.variants(other).is_none());
    assert!(f.rt.variants(KEY).is_some());
    assert!(f.calls("rm").is_empty());
}

#[tokio::test]
async fn an_account_reset_retires_only_that_accounts_endpoints() {
    let f = Fake::start().await;
    let other = "arn:aws:sagemaker:us-east-1:222222222222:endpoint/other";
    let (mine, theirs) = (f.rt.incarnation(KEY), f.rt.incarnation(other));
    f.rt.retire_account("222222222222");
    assert_eq!(f.rt.incarnation(KEY), mine);
    assert_ne!(f.rt.incarnation(other), theirs);
    f.rt.retire_all();
    assert_ne!(f.rt.incarnation(KEY), mine);
}

#[tokio::test]
async fn stop_all_removes_containers_and_refuses_new_bring_ups() {
    let f = Fake::start().await;
    f.rt.converge(
        KEY,
        &spec(vec![variant("blue", "img", 1)]),
        &Artifacts::default(),
    )
    .await
    .unwrap();
    f.rt.stop_all().await;
    assert!(f.rt.tracked_endpoints().is_empty());
    assert!(f.calls("rm").iter().any(|l| l.ends_with("cid1")));
    let err =
        f.rt.converge(
            KEY,
            &spec(vec![variant("blue", "img", 1)]),
            &Artifacts::default(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("shutting down"), "{err}");
}

#[test]
fn s3_uris_split_into_bucket_and_key() {
    assert_eq!(parse_s3_uri("s3://b/k"), Some(("b", "k")));
    assert_eq!(
        parse_s3_uri("s3://b/dir/k.tar.gz"),
        Some(("b", "dir/k.tar.gz"))
    );
    for bad in ["s3://b", "s3://b/", "s3:///k", "https://b/k", ""] {
        assert_eq!(parse_s3_uri(bad), None, "{bad:?}");
    }
}

fn tarball(files: &[(&str, &[u8])]) -> Vec<u8> {
    let gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    let mut builder = tar::Builder::new(gz);
    for (name, body) in files {
        let mut header = tar::Header::new_gnu();
        header.set_size(body.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append_data(&mut header, name, *body).unwrap();
    }
    builder.into_inner().unwrap().finish().unwrap()
}

#[test]
fn a_tarball_is_extracted_and_a_plain_object_is_placed_by_name() {
    let dir = lay_out_model(
        &tarball(&[("model.bin", b"abc"), ("code/inference.py", b"print(1)")]),
        true,
        "ignored",
    )
    .unwrap();
    assert_eq!(
        std::fs::read(dir.path().join("opt/ml/model/model.bin")).unwrap(),
        b"abc"
    );
    assert_eq!(
        std::fs::read(dir.path().join("opt/ml/model/code/inference.py")).unwrap(),
        b"print(1)"
    );
    let plain = lay_out_model(b"raw", false, "weights.bin").unwrap();
    assert_eq!(
        std::fs::read(plain.path().join("opt/ml/model/weights.bin")).unwrap(),
        b"raw"
    );
}

#[test]
fn a_gone_verdict_needs_proof_not_a_cli_failure() {
    assert!(container_gone_verdict(true, "exited\n", ""));
    assert!(container_gone_verdict(true, "dead", ""));
    assert!(!container_gone_verdict(true, "running", ""));
    assert!(container_gone_verdict(
        false,
        "",
        "Error: No such container: x"
    ));
    assert!(!container_gone_verdict(
        false,
        "",
        "Cannot connect to the Docker daemon"
    ));
}
