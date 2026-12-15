//! What an endpoint should be running: the containers its endpoint
//! configuration's production variants name through their models.
//!
//! Records are the JSON the control plane stored (`CreateEndpoint`,
//! `CreateEndpointConfig`, `CreateModel`), so this module only reads them; it
//! never touches containers. Two equal [`EndpointSpec`]s need the same
//! containers, so convergence compares them to decide what to keep.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::state::SageMakerData;

/// The port every SageMaker inference container serves on.
pub const CONTAINER_PORT: u16 = 8080;
/// `InitialVariantWeight` when a variant sets none.
const DEFAULT_WEIGHT: f64 = 1.0;
/// Instances of a variant when it sets no `InitialInstanceCount` (serverless
/// variants set none).
const DEFAULT_INSTANCES: u32 = 1;

/// How a `ModelDataUrl` / `ModelDataSource` object is laid out in S3.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelData {
    pub s3_uri: String,
    /// A gzipped tarball (extracted into `/opt/ml/model`); `false` for a
    /// single uncompressed object (copied there under its key's file name).
    pub compressed: bool,
}

/// One container of a production variant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContainerSpec {
    /// `ContainerHostname`: the name `TargetContainerHostname` selects the
    /// container by on a multi-container endpoint.
    pub hostname: Option<String>,
    pub image: String,
    pub model_data: Option<ModelData>,
    pub environment: BTreeMap<String, String>,
}

/// What every instance of a variant runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VariantSpec {
    pub name: String,
    pub model_name: Option<String>,
    pub containers: Vec<ContainerSpec>,
    /// `InferenceExecutionConfig.Mode = Serial`: the containers form a
    /// pipeline, each one's output the next one's input.
    pub serial: bool,
}

/// A variant's spec plus the numbers that scale it without replacing it.
#[derive(Debug, Clone, PartialEq)]
pub struct DeployedVariant {
    pub spec: VariantSpec,
    pub instances: u32,
    pub weight: f64,
}

/// Everything an endpoint should be running.
#[derive(Debug, Clone, PartialEq)]
pub struct EndpointSpec {
    pub account: String,
    pub region: String,
    pub endpoint_name: String,
    pub variants: Vec<DeployedVariant>,
}

fn str_of<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str).filter(|s| !s.is_empty())
}

fn container_spec(def: &Value) -> Result<ContainerSpec, String> {
    let image = str_of(def, "Image")
        .ok_or_else(|| "a model container names no Image".to_string())?
        .to_string();
    let model_data = if let Some(url) = str_of(def, "ModelDataUrl") {
        Some(ModelData {
            s3_uri: url.to_string(),
            compressed: true,
        })
    } else {
        def.get("ModelDataSource")
            .and_then(|s| s.get("S3DataSource"))
            .and_then(|s| {
                let uri = str_of(s, "S3Uri")?;
                let compressed = str_of(s, "CompressionType") != Some("None");
                Some(ModelData {
                    s3_uri: uri.to_string(),
                    compressed,
                })
            })
    };
    let environment = def
        .get("Environment")
        .and_then(Value::as_object)
        .map(|env| {
            env.iter()
                .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_string())))
                .collect()
        })
        .unwrap_or_default();
    Ok(ContainerSpec {
        hostname: str_of(def, "ContainerHostname").map(str::to_string),
        image,
        model_data,
        environment,
    })
}

/// The containers `model` runs: its `Containers` when it lists any, else its
/// `PrimaryContainer`.
fn model_containers(model: &Value) -> Result<Vec<ContainerSpec>, String> {
    let listed: Vec<&Value> = model
        .get("Containers")
        .and_then(Value::as_array)
        .map(|a| a.iter().collect())
        .unwrap_or_default();
    if !listed.is_empty() {
        return listed.into_iter().map(container_spec).collect();
    }
    match model.get("PrimaryContainer") {
        Some(primary) => Ok(vec![container_spec(primary)?]),
        None => Err("the model names no container".to_string()),
    }
}

fn deployed_variant(data: &SageMakerData, variant: &Value) -> Result<DeployedVariant, String> {
    let name = str_of(variant, "VariantName")
        .ok_or_else(|| "a production variant has no VariantName".to_string())?
        .to_string();
    let instances = variant
        .get("InitialInstanceCount")
        .and_then(Value::as_u64)
        .map(|n| n as u32)
        .unwrap_or(DEFAULT_INSTANCES);
    let weight = variant
        .get("InitialVariantWeight")
        .and_then(Value::as_f64)
        .unwrap_or(DEFAULT_WEIGHT);
    // An inference-component variant names no model: its containers come from
    // the components deployed to it, not from the endpoint configuration.
    let Some(model_name) = str_of(variant, "ModelName") else {
        return Ok(DeployedVariant {
            spec: VariantSpec {
                name,
                model_name: None,
                containers: Vec::new(),
                serial: false,
            },
            instances,
            weight,
        });
    };
    let model = data
        .resolve_key("Model", model_name)
        .and_then(|k| data.get_resource("Model", &k))
        .ok_or_else(|| format!("Could not find model \"{model_name}\"."))?;
    let containers =
        model_containers(model).map_err(|e| format!("Model \"{model_name}\" is unusable: {e}."))?;
    let serial = model
        .get("InferenceExecutionConfig")
        .and_then(|c| str_of(c, "Mode"))
        == Some("Serial");
    Ok(DeployedVariant {
        spec: VariantSpec {
            name,
            model_name: Some(model_name.to_string()),
            containers,
            serial,
        },
        instances,
        weight,
    })
}

/// The spec of `endpoint_name` from the stored records, or why it cannot be
/// built (a missing endpoint configuration or model, a container with no
/// image): the reason an endpoint reports as its `FailureReason`.
pub fn endpoint_spec(
    data: &SageMakerData,
    account: &str,
    region: &str,
    endpoint_name: &str,
) -> Result<EndpointSpec, String> {
    let endpoint = data
        .resolve_key("Endpoint", endpoint_name)
        .and_then(|k| data.get_resource("Endpoint", &k))
        .ok_or_else(|| format!("Endpoint \"{endpoint_name}\" does not exist."))?;
    let config_name = str_of(endpoint, "EndpointConfigName")
        .ok_or_else(|| "the endpoint names no endpoint configuration".to_string())?;
    let config = data
        .resolve_key("EndpointConfig", config_name)
        .and_then(|k| data.get_resource("EndpointConfig", &k))
        .ok_or_else(|| format!("Could not find endpoint configuration \"{config_name}\"."))?;
    let variants = config
        .get("ProductionVariants")
        .and_then(Value::as_array)
        .map(|vs| vs.iter().map(|v| deployed_variant(data, v)).collect())
        .unwrap_or_else(|| Ok(Vec::new()))?;
    // A production variant's runtime override of its weight and instance
    // count (`UpdateEndpointWeightsAndCapacities`) lives on the endpoint's
    // own variant summaries.
    let mut variants: Vec<DeployedVariant> = variants;
    if let Some(summaries) = endpoint.get("ProductionVariants").and_then(Value::as_array) {
        for v in &mut variants {
            let Some(s) = summaries
                .iter()
                .find(|s| str_of(s, "VariantName") == Some(v.spec.name.as_str()))
            else {
                continue;
            };
            if let Some(n) = s.get("DesiredInstanceCount").and_then(Value::as_u64) {
                v.instances = n as u32;
            }
            if let Some(w) = s.get("DesiredWeight").and_then(Value::as_f64) {
                v.weight = w;
            }
        }
    }
    Ok(EndpointSpec {
        account: account.to_string(),
        region: region.to_string(),
        endpoint_name: endpoint_name.to_string(),
        variants,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn data() -> SageMakerData {
        let mut d = SageMakerData::default();
        d.put_resource(
            "Model",
            "m1",
            json!({
                "ModelName": "m1",
                "PrimaryContainer": {
                    "Image": "repo/img:1",
                    "ModelDataUrl": "s3://bkt/model.tar.gz",
                    "Environment": {"A": "1", "N": 2}
                }
            }),
        );
        d.put_resource(
            "EndpointConfig",
            "cfg",
            json!({
                "EndpointConfigName": "cfg",
                "ProductionVariants": [
                    {"VariantName": "blue", "ModelName": "m1",
                     "InitialInstanceCount": 2, "InitialVariantWeight": 3.0},
                    {"VariantName": "green", "ModelName": "m1"}
                ]
            }),
        );
        d.put_resource(
            "Endpoint",
            "ep",
            json!({"EndpointName": "ep", "EndpointConfigName": "cfg"}),
        );
        d
    }

    #[test]
    fn builds_a_spec_from_the_stored_records() {
        let spec = endpoint_spec(&data(), "111", "us-east-1", "ep").unwrap();
        assert_eq!(spec.variants.len(), 2);
        let blue = &spec.variants[0];
        assert_eq!((blue.instances, blue.weight), (2, 3.0));
        let c = &blue.spec.containers[0];
        assert_eq!(c.image, "repo/img:1");
        assert_eq!(
            c.model_data,
            Some(ModelData {
                s3_uri: "s3://bkt/model.tar.gz".into(),
                compressed: true
            })
        );
        // Only string environment values are passed on.
        assert_eq!(c.environment.len(), 1);
        assert_eq!(c.environment["A"], "1");
    }

    #[test]
    fn defaults_apply_to_a_variant_that_sets_nothing() {
        let green = &endpoint_spec(&data(), "1", "r", "ep").unwrap().variants[1];
        assert_eq!((green.instances, green.weight), (1, 1.0));
    }

    #[test]
    fn variants_sharing_a_model_share_a_container_spec() {
        let spec = endpoint_spec(&data(), "1", "r", "ep").unwrap();
        assert_eq!(
            spec.variants[0].spec.containers,
            spec.variants[1].spec.containers
        );
    }

    #[test]
    fn a_missing_model_is_the_failure_reason() {
        let mut d = data();
        d.remove_resource("Model", "m1");
        let err = endpoint_spec(&d, "1", "r", "ep").unwrap_err();
        assert!(err.contains("Could not find model \"m1\""), "{err}");
    }

    #[test]
    fn a_missing_endpoint_config_is_the_failure_reason() {
        let mut d = data();
        d.remove_resource("EndpointConfig", "cfg");
        let err = endpoint_spec(&d, "1", "r", "ep").unwrap_err();
        assert!(err.contains("endpoint configuration \"cfg\""), "{err}");
    }

    #[test]
    fn a_container_without_an_image_is_unusable() {
        let mut d = data();
        d.put_resource(
            "Model",
            "m1",
            json!({"ModelName": "m1", "PrimaryContainer": {"ModelDataUrl": "s3://b/k"}}),
        );
        let err = endpoint_spec(&d, "1", "r", "ep").unwrap_err();
        assert!(err.contains("names no Image"), "{err}");
    }

    #[test]
    fn containers_win_over_the_primary_container_and_serial_is_read() {
        let mut d = data();
        d.put_resource(
            "Model",
            "m1",
            json!({
                "ModelName": "m1",
                "PrimaryContainer": {"Image": "ignored"},
                "Containers": [
                    {"Image": "a", "ContainerHostname": "first"},
                    {"Image": "b", "ContainerHostname": "second"}
                ],
                "InferenceExecutionConfig": {"Mode": "Serial"}
            }),
        );
        let spec = endpoint_spec(&d, "1", "r", "ep").unwrap();
        let v = &spec.variants[0].spec;
        assert!(v.serial);
        let names: Vec<_> = v.containers.iter().map(|c| c.hostname.clone()).collect();
        assert_eq!(
            names,
            [Some("first".to_string()), Some("second".to_string())]
        );
    }

    #[test]
    fn a_variant_without_a_model_has_no_containers() {
        let mut d = data();
        d.put_resource(
            "EndpointConfig",
            "cfg",
            json!({
                "EndpointConfigName": "cfg",
                "ProductionVariants": [{"VariantName": "ic", "InitialInstanceCount": 1}]
            }),
        );
        let spec = endpoint_spec(&d, "1", "r", "ep").unwrap();
        assert!(spec.variants[0].spec.containers.is_empty());
        assert!(spec.variants[0].spec.model_name.is_none());
    }

    #[test]
    fn model_data_source_selects_compression() {
        let mut d = data();
        d.put_resource(
            "Model",
            "m1",
            json!({
                "ModelName": "m1",
                "PrimaryContainer": {
                    "Image": "i",
                    "ModelDataSource": {"S3DataSource": {
                        "S3Uri": "s3://b/model.bin", "S3DataType": "S3Object",
                        "CompressionType": "None"}}
                }
            }),
        );
        let spec = endpoint_spec(&d, "1", "r", "ep").unwrap();
        let md = spec.variants[0].spec.containers[0]
            .model_data
            .clone()
            .unwrap();
        assert_eq!(md.s3_uri, "s3://b/model.bin");
        assert!(!md.compressed);
    }

    #[test]
    fn desired_counts_on_the_endpoint_override_the_configuration() {
        let mut d = data();
        d.put_resource(
            "Endpoint",
            "ep",
            json!({
                "EndpointName": "ep", "EndpointConfigName": "cfg",
                "ProductionVariants": [
                    {"VariantName": "blue", "DesiredInstanceCount": 4, "DesiredWeight": 0.5}
                ]
            }),
        );
        let spec = endpoint_spec(&d, "1", "r", "ep").unwrap();
        assert_eq!(
            (spec.variants[0].instances, spec.variants[0].weight),
            (4, 0.5)
        );
        assert_eq!(
            (spec.variants[1].instances, spec.variants[1].weight),
            (1, 1.0)
        );
    }
}
