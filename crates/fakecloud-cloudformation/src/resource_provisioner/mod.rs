use chrono::Utc;
use std::collections::BTreeMap;
use std::sync::Arc;
use uuid::Uuid;

use crate::state::SharedCloudFormationState;
use fakecloud_acm::{
    CertificateOptions as AcmCertificateOptions, DomainValidation as AcmDomainValidation,
    RenewalSummary as AcmRenewalSummary, SharedAcmState, StoredCertificate as AcmStoredCertificate,
};
use fakecloud_acmpca::SharedAcmPcaState;
use fakecloud_apigateway::{
    make_id as apigw_make_id, ApiKey as ApiGwApiKey, Authorizer as ApiGwAuthorizer,
    Deployment as ApiGwDeployment, Integration as ApiGwIntegration, Method as ApiGwMethod,
    Model as ApiGwModel, Resource as ApiGwResource, RestApi as ApiGwRestApi, SharedApiGatewayState,
    Stage as ApiGwStage, UsagePlan as ApiGwUsagePlan,
};
use fakecloud_apigatewayv2::{
    Authorizer as ApiGwV2Authorizer, CorsConfiguration as ApiGwV2CorsConfiguration,
    Deployment as ApiGwV2Deployment, HttpApi as ApiGwV2HttpApi, Integration as ApiGwV2Integration,
    JwtConfiguration as ApiGwV2JwtConfiguration, Route as ApiGwV2Route, SharedApiGatewayV2State,
    Stage as ApiGwV2Stage,
};
use fakecloud_application_autoscaling::{
    ScalableTarget as AppasScalableTarget, ScalingPolicy as AppasScalingPolicy,
    SharedApplicationAutoScalingState as AppasState, SuspendedState as AppasSuspendedState,
};
use fakecloud_athena::{DataCatalog, NamedQuery, PreparedStatement, SharedAthenaState, WorkGroup};
use fakecloud_aws::arn::{arn_resource, partition_for, Arn};
use fakecloud_cloudfront::{
    functions::{
        CloudFrontOriginAccessIdentityConfig, FunctionConfig, KeyGroupConfig, KeyGroupItems,
        PublicKeyConfig, StoredFunction, StoredKeyGroup, StoredOriginAccessIdentity,
        StoredPublicKey,
    },
    policies::{
        CachePolicyConfig, OriginAccessControlConfig, OriginRequestPolicyConfig,
        OriginRequestPolicyCookiesConfig, OriginRequestPolicyHeadersConfig,
        OriginRequestPolicyQueryStringsConfig, ResponseHeadersPolicyConfig, StoredCachePolicy,
        StoredOriginAccessControl, StoredOriginRequestPolicy, StoredResponseHeadersPolicy,
    },
    SharedCloudFrontState, StoredDistribution,
};
use fakecloud_cloudwatch::{
    AlarmMetricQuery, AlarmMetricStat, AlarmState, Dashboard, MetricAlarm, SharedCloudWatchState,
};
use fakecloud_cognito::{
    default_schema_attributes, AccountRecoverySetting, AdminCreateUserConfig,
    CognitoIdentityProvider, CustomDomainConfig, EmailConfiguration, IdentityPool,
    IdentityPoolRoleAttachment, PasswordPolicy, PoolPolicies, RecoveryOption, SchemaAttribute,
    SharedCognitoState, SignInPolicy, SmsConfiguration, UserPool, UserPoolClient, UserPoolDomain,
};
use fakecloud_core::delivery::DeliveryBus;
use fakecloud_dynamodb::{
    AttributeDefinition, DynamoTable, KeySchemaElement, KinesisDestination, OnDemandThroughput,
    ProvisionedThroughput, SharedDynamoDbState,
};
use fakecloud_ecr::{Repository, SharedEcrState};
use fakecloud_ecs::{
    CapacityProvider as EcsCapacityProvider, Cluster as EcsCluster, Service as EcsService,
    SharedEcsState, TagEntry as EcsTagEntry, TaskDefinition as EcsTaskDefinition,
};
use fakecloud_eks::SharedEksState;
use fakecloud_elasticache::{
    CacheCluster as EcCacheCluster, CacheParameterGroup, CacheSecurityGroup, CacheSubnetGroup,
    ElastiCacheUser as EcUser, ElastiCacheUserGroup as EcUserGroup,
    ReplicationGroup as EcReplicationGroup, SharedElastiCacheState,
};
use fakecloud_elbv2::{
    Action as ElbAction, Listener, LoadBalancer, Rule as ElbRule, RuleCondition, SharedElbv2State,
    Tag as ElbTag, TargetGroup, TargetGroupTuple,
};
use fakecloud_eventbridge::{
    ApiDestination, Archive, Connection, Endpoint, EventBus, EventRule, SharedEventBridgeState,
};
use fakecloud_firehose::{DeliveryStream, S3Destination};
use fakecloud_iam::{
    IamAccessKey, IamGroup, IamInstanceProfile, IamPolicy, IamRole, IamUser, OidcProvider,
    PolicyVersion, SamlProvider, SharedIamState, Tag, VirtualMfaDevice,
};
use fakecloud_kinesis::{build_stream_shards, KinesisConsumer, KinesisStream, SharedKinesisState};
use fakecloud_kms::provisioner as kms_provisioner;
use fakecloud_kms::SharedKmsState;
use fakecloud_lambda::{
    AttachedLayer, EventSourceMapping, FunctionAlias, FunctionUrlConfig, Layer, LayerVersion,
    SharedLambdaState,
};
use fakecloud_logs::{
    Delivery, DeliveryDestination, DeliverySource, Destination, LogStream, MetricFilter,
    MetricTransformation, QueryDefinition, ResourcePolicy, SharedLogsState, SubscriptionFilter,
};
use fakecloud_organizations::{OrganizationState, SharedOrganizationsState, POLICY_TYPE_SCP};
use fakecloud_persistence::{BucketSubresource, S3Store};
use fakecloud_rds::{DbInstance, DbParameterGroup, DbSubnetGroup, RdsTag, SharedRdsState};
use fakecloud_route53::{
    model::{HealthCheckConfig, ResourceRecordSet},
    SharedRoute53State, StoredHealthCheck,
};
use fakecloud_s3::{S3Bucket, SharedS3State};
use fakecloud_secretsmanager::{RotationRules, Secret, SecretVersion, SharedSecretsManagerState};
use fakecloud_servicediscovery::SharedServiceDiscoveryState;
use fakecloud_ses::{
    ConfigurationSet as SesConfigurationSet, ContactList as SesContactList,
    DedicatedIpPool as SesDedicatedIpPool, EmailIdentity as SesEmailIdentity,
    EmailTemplate as SesEmailTemplate, EventDestination as SesEventDestination,
    IpFilter as SesIpFilter, ReceiptAction as SesReceiptAction, ReceiptFilter as SesReceiptFilter,
    ReceiptRule as SesReceiptRule, ReceiptRuleSet as SesReceiptRuleSet, SharedSesState,
};
use fakecloud_sns::{SharedSnsState, SnsSubscription, SnsTopic};
use fakecloud_sqs::{SharedSqsState, SqsQueue};
use fakecloud_ssm::{SharedSsmState, SsmParameter};
use fakecloud_stepfunctions::{
    Activity as SfnActivity, AliasRoute, SharedStepFunctionsState, StateMachine, StateMachineAlias,
    StateMachineStatus, StateMachineType, StateMachineVersion,
};
use fakecloud_wafv2::{IpSet, RegexPatternSet, RuleGroup, SharedWafv2State, WebAcl};

use crate::state::StackResource;
use crate::template::ResourceDefinition;

/// Whether a `DeletionPolicy` / `UpdateReplacePolicy` value means the physical
/// resource should be preserved rather than destroyed. `Retain`, `Snapshot`,
/// and `RetainExceptOnCreate` all preserve it (Snapshot is treated as retain —
/// see `delete_resource_respecting_policy`); `Delete` and `None` (the CFN
/// default) do not. Comparison is case-insensitive to tolerate lenient input.
/// The error a CloudFormation resource handler fails a create with when the
/// resource's primary identifier is already taken -- e.g. a table, bucket or
/// function a deleted stack retained under `DeletionPolicy: Retain`. The
/// resource goes CREATE_FAILED (rolling the stack back) instead of the
/// provisioner overwriting, and so wiping, the existing resource.
pub(super) fn resource_already_exists(resource_type: &str, identifier: &str) -> String {
    format!("Resource of type '{resource_type}' with identifier '{identifier}' already exists.")
}

pub(crate) fn policy_retains_physical(policy: Option<&str>) -> bool {
    matches!(
        policy.map(|p| p.trim().to_ascii_lowercase()).as_deref(),
        Some("retain") | Some("snapshot") | Some("retainexceptoncreate")
    )
}

/// Convert a CFN `Tags` property (`[{Key, Value}, ...]`) into the IAM
/// crate's `Tag` Vec form. Silently skips malformed entries — the same
/// tolerant behaviour the existing IAM service uses for runtime input.
fn parse_iam_tags(value: Option<&serde_json::Value>) -> Vec<Tag> {
    let Some(arr) = value.and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|t| {
            let key = t.get("Key").and_then(|v| v.as_str())?.to_string();
            let value = t.get("Value").and_then(|v| v.as_str())?.to_string();
            Some(Tag { key, value })
        })
        .collect()
}

/// Mirror of `parse_iam_tags` but for the ELBv2 crate's separate `Tag`
/// type. Same `[{Key, Value}, ...]` JSON shape, ignored on malformed entries.
fn parse_elb_tags(value: Option<&serde_json::Value>) -> Vec<ElbTag> {
    let Some(arr) = value.and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|t| {
            let key = t.get("Key").and_then(|v| v.as_str())?.to_string();
            let value = t.get("Value").and_then(|v| v.as_str())?.to_string();
            Some(ElbTag { key, value })
        })
        .collect()
}

/// Translate CFN-shape Listener/ListenerRule actions into ELBv2 internal
/// `Action`s. Only the action-type knobs CFN exposes are wired; anything
/// not recognised becomes a bare action with no target.
fn parse_elb_actions(value: Option<&serde_json::Value>) -> Vec<ElbAction> {
    let Some(arr) = value.and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    arr.iter()
        .map(|a| {
            let action_type = a
                .get("Type")
                .and_then(|v| v.as_str())
                .unwrap_or("forward")
                .to_string();
            let target_group_arn = a
                .get("TargetGroupArn")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());
            let order = a.get("Order").and_then(|v| v.as_i64()).map(|n| n as i32);
            let redirect = a
                .get("RedirectConfig")
                .map(|r| fakecloud_elbv2::RedirectConfig {
                    protocol: r
                        .get("Protocol")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string()),
                    port: r
                        .get("Port")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string()),
                    host: r
                        .get("Host")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string()),
                    path: r
                        .get("Path")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string()),
                    query: r
                        .get("Query")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string()),
                    status_code: r
                        .get("StatusCode")
                        .and_then(|v| v.as_str())
                        .unwrap_or("HTTP_302")
                        .to_string(),
                });
            let fixed_response =
                a.get("FixedResponseConfig")
                    .map(|f| fakecloud_elbv2::FixedResponseConfig {
                        message_body: f
                            .get("MessageBody")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string()),
                        status_code: f
                            .get("StatusCode")
                            .and_then(|v| v.as_str())
                            .unwrap_or("200")
                            .to_string(),
                        content_type: f
                            .get("ContentType")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string()),
                    });
            let forward = a.get("ForwardConfig").map(|f| {
                let target_groups: Vec<TargetGroupTuple> = f
                    .get("TargetGroups")
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|t| {
                                let target_group_arn = t
                                    .get("TargetGroupArn")
                                    .and_then(|v| v.as_str())?
                                    .to_string();
                                let weight =
                                    t.get("Weight").and_then(|v| v.as_i64()).map(|n| n as i32);
                                Some(TargetGroupTuple {
                                    target_group_arn,
                                    weight,
                                })
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let stickiness = f.get("TargetGroupStickinessConfig").map(|st| {
                    fakecloud_elbv2::TargetGroupStickinessConfig {
                        enabled: st
                            .get("Enabled")
                            .and_then(|v| v.as_bool().or_else(|| v.as_str().map(|s| s == "true"))),
                        duration_seconds: st.get("DurationSeconds").and_then(|v| {
                            v.as_i64()
                                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                                .map(|n| n as i32)
                        }),
                    }
                });
                fakecloud_elbv2::ForwardConfig {
                    target_groups,
                    stickiness,
                }
            });
            ElbAction {
                action_type,
                target_group_arn,
                order,
                redirect,
                fixed_response,
                forward,
                authenticate_cognito: a
                    .get("AuthenticateCognitoConfig")
                    .map(fakecloud_elbv2::normalize_action_config),
                authenticate_oidc: a
                    .get("AuthenticateOidcConfig")
                    .map(fakecloud_elbv2::normalize_action_config),
                jwt_validation: a
                    .get("JwtValidationConfig")
                    .map(fakecloud_elbv2::normalize_action_config),
            }
        })
        .collect()
}

fn parse_elb_rule_conditions(value: Option<&serde_json::Value>) -> Vec<RuleCondition> {
    let Some(arr) = value.and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    arr.iter()
        .map(|c| {
            let field = c
                .get("Field")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let values: Vec<String> = c
                .get("Values")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|s| s.as_str().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default();
            let host_header_values: Vec<String> = c
                .get("HostHeaderConfig")
                .and_then(|v| v.get("Values"))
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|s| s.as_str().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default();
            RuleCondition {
                field,
                values,
                host_header_values,
                path_pattern_values: Vec::new(),
                http_header_name: None,
                http_header_values: Vec::new(),
                query_string_values: Vec::new(),
                http_request_method_values: Vec::new(),
                source_ip_values: Vec::new(),
            }
        })
        .collect()
}

/// Parse the `KeyPolicy` field of an `AWS::KMS::Key` /
/// `AWS::KMS::ReplicaKey` resource. CFN allows either a JSON string or
/// an inline JSON object; we serialize the object form back to a string
/// to match the [`KmsKey.policy`](fakecloud_kms::KmsKey) shape.
fn parse_key_policy(props: &serde_json::Value) -> Option<String> {
    match props.get("KeyPolicy") {
        Some(v) if v.is_string() => Some(v.as_str().unwrap_or("").to_string()),
        Some(v) => Some(serde_json::to_string(v).unwrap_or_default()),
        None => None,
    }
}

/// Parse the `Tags` field common to KMS CFN resources: an array of
/// `{Key, Value}` pairs into a sorted map.
fn parse_tag_list(props: &serde_json::Value) -> BTreeMap<String, String> {
    let mut tags: BTreeMap<String, String> = BTreeMap::new();
    if let Some(arr) = props.get("Tags").and_then(|v| v.as_array()) {
        for t in arr {
            if let (Some(k), Some(v)) = (
                t.get("Key").and_then(|x| x.as_str()),
                t.get("Value").and_then(|x| x.as_str()),
            ) {
                tags.insert(k.to_string(), v.to_string());
            }
        }
    }
    tags
}

/// Parse the `Properties` of an `AWS::KMS::Key` resource into the
/// shared [`fakecloud_kms::provisioner::KeyCreationInput`]. Defaults
/// match AWS: `ENCRYPT_DECRYPT` / `SYMMETRIC_DEFAULT` / `AWS_KMS` /
/// `Enabled=true`. `RotationPeriodInDays`, `PendingWindowInDays`, and
/// `BypassPolicyLockoutSafetyCheck` are accepted by the parser for
/// CFN compatibility but not persisted on the key — the underlying
/// KMS state doesn't model per-key rotation periods, and the deletion
/// window only matters at scheduled-deletion time which CFN delete
/// short-circuits.
fn parse_kms_key_input(props: &serde_json::Value) -> kms_provisioner::KeyCreationInput {
    kms_provisioner::KeyCreationInput {
        description: props
            .get("Description")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        key_usage: props
            .get("KeyUsage")
            .and_then(|v| v.as_str())
            .unwrap_or("ENCRYPT_DECRYPT")
            .to_string(),
        key_spec: props
            .get("KeySpec")
            .and_then(|v| v.as_str())
            .unwrap_or("SYMMETRIC_DEFAULT")
            .to_string(),
        origin: props
            .get("Origin")
            .and_then(|v| v.as_str())
            .unwrap_or("AWS_KMS")
            .to_string(),
        enabled: props
            .get("Enabled")
            .and_then(|v| v.as_bool())
            .unwrap_or(true),
        multi_region: props
            .get("MultiRegion")
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
        key_rotation_enabled: props
            .get("EnableKeyRotation")
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
        policy: parse_key_policy(props),
        tags: parse_tag_list(props),
    }
}

/// `LogGroupName` properties on Logs CFN resources may carry either a
/// log-group ARN (when they come from `{Ref: SomeLogGroup}` in the same
/// template) or a plain name. Extract the name in either case.
fn parse_log_group_name(input: &str) -> String {
    if let Some(rest) = arn_resource(input, "logs") {
        if let Some(after) = rest.split(":log-group:").nth(1) {
            // ARN ends with `:*`; trim it if present.
            return after.trim_end_matches(":*").to_string();
        }
    }
    input.to_string()
}

/// Pull the bare function name out of any shape AWS accepts for a Lambda
/// `FunctionName`: a name, a partial ARN, or a full ARN — each optionally
/// `:qualified` with an alias or version. CFN feeds this `{Ref: SomeFunction}`
/// (resolves to a name, or — for an alias — the alias ARN), `{Fn::GetAtt:
/// [F, Arn]}` (full ARN), or a literal; all shapes must land at the same map
/// key. Function names cannot contain `:`, so any trailing `:segment` on a
/// non-ARN input is always a qualifier.
fn parse_lambda_function_name(input: &str) -> String {
    // Full ARN: arn:aws:lambda:region:account:function:name[:qualifier]
    if let Some(rest) = arn_resource(input, "lambda") {
        if let Some(after) = rest.split(":function:").nth(1) {
            return after.split(':').next().unwrap_or(after).to_string();
        }
    }
    // Partial ARN: account:function:name[:qualifier]
    if let Some(after) = input.split(":function:").nth(1) {
        return after.split(':').next().unwrap_or(after).to_string();
    }
    // Bare name, optionally qualified: name[:qualifier]
    input.split(':').next().unwrap_or(input).to_string()
}

/// The policy an `AWS::Lambda::Permission` writes to, from its
/// `FunctionName`: `name`, or `name:qualifier` for a version or alias (an
/// alias's `Ref` is its ARN). `$LATEST` is the function's own policy.
fn lambda_permission_target(input: &str) -> String {
    let name = parse_lambda_function_name(input);
    let resource = arn_resource(input, "lambda")
        .and_then(|rest| rest.split(":function:").nth(1))
        .or_else(|| input.split(":function:").nth(1))
        .unwrap_or(input);
    match resource.split(':').nth(1) {
        Some(q) if !q.is_empty() && q != "$LATEST" => format!("{name}:{q}"),
        _ => name,
    }
}

/// [`lambda_permission_target`] split into the function and its qualifier.
fn split_lambda_permission_target(target: &str) -> (&str, Option<&str>) {
    match target.split_once(':') {
        Some((name, q)) => (name, Some(q)),
        None => (target, None),
    }
}

/// Recover the internal `{function}:{alias}` key used by the lambda
/// state's `aliases` / `provisioned_concurrency` maps from an alias
/// resource's physical id. The physical id is the alias ARN
/// (`arn:aws:lambda:region:account:function:name:alias`); a legacy bare
/// `name:alias` value is returned unchanged.
fn alias_state_key(physical_id: &str) -> String {
    if let Some(rest) = arn_resource(physical_id, "lambda") {
        if let Some(after) = rest.split(":function:").nth(1) {
            return after.to_string();
        }
    }
    physical_id.to_string()
}

/// All AWS::Lambda::Function CFN properties parsed and pre-defaulted into
/// their lambda-state shapes. Mirrors the lambda service's
/// `CreateFunctionInput` so create + update share one parse path.
struct LambdaFunctionProps {
    runtime: String,
    role: String,
    handler: String,
    description: String,
    timeout: i64,
    memory_size: i64,
    package_type: String,
    tags: BTreeMap<String, String>,
    environment: BTreeMap<String, String>,
    architectures: Vec<String>,
    /// Decoded `Code.ZipFile` bytes (base64 → raw). `None` when the
    /// caller specified `Code.S3Bucket`/`Code.S3Key` or `Code.ImageUri`
    /// instead — the create/update path resolves S3 separately.
    code_zip: Option<Vec<u8>>,
    s3_bucket: Option<String>,
    s3_key: Option<String>,
    image_uri: Option<String>,
    layers: Vec<String>,
    tracing_mode: Option<String>,
    kms_key_arn: Option<String>,
    ephemeral_storage_size: Option<i64>,
    vpc_config: Option<serde_json::Value>,
    snap_start: Option<serde_json::Value>,
    dead_letter_config_arn: Option<String>,
    file_system_configs: Vec<serde_json::Value>,
    logging_config: Option<serde_json::Value>,
    /// `ImageConfig` (EntryPoint / Command / WorkingDirectory) overrides
    /// for an image-package function.
    image_config: Option<serde_json::Value>,
    /// `ReservedConcurrentExecutions`, applied as the function's reserved
    /// concurrency (PutFunctionConcurrency).
    reserved_concurrent_executions: Option<i64>,
    /// `CapacityProviderConfig`: the capacity provider a Lambda Managed
    /// Instances function runs on (shape-checked, resolved at provision).
    capacity_provider_config: Option<fakecloud_lambda::FunctionCapacityProviderConfig>,
    /// `PublishToLatestPublished`: publish the `$LATEST.PUBLISHED` version
    /// of a Lambda Managed Instances function.
    publish_to_latest_published: bool,
}

/// Parse the `Properties` value of an `AWS::Lambda::Function` resource
/// into a `LambdaFunctionProps`. Defaults match the AWS Lambda
/// CreateFunction API: `python3.12` runtime, `index.handler` handler,
/// `Zip` package type, `x86_64` architecture, 3s timeout, 128MB memory.
fn parse_lambda_function_props(
    props: &serde_json::Value,
    region: &str,
) -> Result<LambdaFunctionProps, String> {
    let runtime = props
        .get("Runtime")
        .and_then(|v| v.as_str())
        .unwrap_or("python3.12")
        .to_string();
    let role = props
        .get("Role")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let handler = props
        .get("Handler")
        .and_then(|v| v.as_str())
        .unwrap_or("index.handler")
        .to_string();
    let description = props
        .get("Description")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let timeout = props.get("Timeout").and_then(|v| v.as_i64()).unwrap_or(3);
    let capacity_provider_config = fakecloud_lambda::capacity::parse_config(props, region)
        .map_err(|e| format!("{}: {}", e.code(), e.message()))?;
    // A Lambda Managed Instances function defaults to 2048 MB, the smallest
    // size it can run with.
    let memory_size = props.get("MemorySize").and_then(|v| v.as_i64()).unwrap_or(
        if capacity_provider_config.is_some() {
            2048
        } else {
            128
        },
    );
    let publish_to_latest_published = match props.get("PublishToLatestPublished") {
        Some(serde_json::Value::Bool(b)) => *b,
        Some(serde_json::Value::String(s)) => s.eq_ignore_ascii_case("true"),
        _ => false,
    };
    let architectures = props
        .get("Architectures")
        .and_then(|v| v.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect::<Vec<_>>()
        })
        .unwrap_or_else(|| vec!["x86_64".to_string()]);
    let package_type = props
        .get("PackageType")
        .and_then(|v| v.as_str())
        .unwrap_or("Zip")
        .to_string();
    let environment = props
        .get("Environment")
        .and_then(|v| v.get("Variables"))
        .and_then(|v| v.as_object())
        .map(|o| {
            o.iter()
                .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                .collect::<BTreeMap<String, String>>()
        })
        .unwrap_or_default();
    if let Some(message) =
        fakecloud_lambda::runtime::environment::reserved_keys_message(&environment)
    {
        // Same `<code>: <message>` shape as the execution-role failures.
        return Err(format!("InvalidParameterValueException: {message}"));
    }

    // CFN tags ride as `[{Key, Value}, ...]`; flatten to the map shape
    // the lambda crate stores tags in.
    let tags: BTreeMap<String, String> = props
        .get("Tags")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|t| {
                    let k = t.get("Key").and_then(|v| v.as_str())?.to_string();
                    let v = t.get("Value").and_then(|v| v.as_str())?.to_string();
                    Some((k, v))
                })
                .collect()
        })
        .unwrap_or_default();

    let code = props.get("Code");
    // CFN's `Code.ZipFile` is the raw source code inline (per the
    // CloudFormation user guide), not base64 like the Lambda
    // CreateFunction API. We store it as the raw bytes — fakecloud's
    // Lambda runtime is content-agnostic and just needs *some* deployable
    // payload to execute.
    let code_zip = code
        .and_then(|c| c.get("ZipFile"))
        .and_then(|v| v.as_str())
        .map(|s| s.as_bytes().to_vec());
    let s3_bucket = code
        .and_then(|c| c.get("S3Bucket"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let s3_key = code
        .and_then(|c| c.get("S3Key"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    // ImageUri is only meaningful for `PackageType=Image`. Mirroring the
    // lambda service path, drop it on Zip functions so GetFunction
    // doesn't return ECR metadata for a ZIP-based function.
    let image_uri = if package_type == "Image" {
        code.and_then(|c| c.get("ImageUri"))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
    } else {
        None
    };
    if package_type == "Image" && image_uri.is_none() {
        return Err("Code.ImageUri is required when PackageType is Image".to_string());
    }

    let layers: Vec<String> = props
        .get("Layers")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(String::from))
                .collect()
        })
        .unwrap_or_default();

    let tracing_mode = props
        .get("TracingConfig")
        .and_then(|v| v.get("Mode"))
        .and_then(|v| v.as_str())
        .map(String::from);
    let kms_key_arn = props
        .get("KmsKeyArn")
        .and_then(|v| v.as_str())
        .map(String::from);
    let ephemeral_storage_size = props
        .get("EphemeralStorage")
        .and_then(|v| v.get("Size"))
        .and_then(|v| v.as_i64());
    let vpc_config = props.get("VpcConfig").filter(|v| v.is_object()).cloned();
    let snap_start = props.get("SnapStart").filter(|v| v.is_object()).cloned();
    let dead_letter_config_arn = props
        .get("DeadLetterConfig")
        .and_then(|v| v.get("TargetArn"))
        .and_then(|v| v.as_str())
        .map(String::from);
    let file_system_configs = props
        .get("FileSystemConfigs")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let logging_config = props
        .get("LoggingConfig")
        .filter(|v| v.is_object())
        .cloned();
    let image_config = props.get("ImageConfig").filter(|v| v.is_object()).cloned();
    let reserved_concurrent_executions = match props.get("ReservedConcurrentExecutions") {
        None | Some(serde_json::Value::Null) => None,
        Some(v) => Some(
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                .filter(|n| *n >= 0)
                .ok_or_else(|| {
                    format!(
                        "InvalidParameterValueException: ReservedConcurrentExecutions must be a non-negative integer, got {v}"
                    )
                })?,
        ),
    };

    Ok(LambdaFunctionProps {
        runtime,
        role,
        handler,
        description,
        timeout,
        memory_size,
        package_type,
        tags,
        environment,
        architectures,
        code_zip,
        s3_bucket,
        s3_key,
        image_uri,
        layers,
        tracing_mode,
        kms_key_arn,
        ephemeral_storage_size,
        vpc_config,
        snap_start,
        dead_letter_config_arn,
        file_system_configs,
        logging_config,
        image_config,
        reserved_concurrent_executions,
        capacity_provider_config,
        publish_to_latest_published,
    })
}

/// Properties for `AWS::Lambda::EventSourceMapping` shared between the
/// create and update provisioners. Mirrors the lambda crate
/// `EventSourceMapping` shape one-for-one — every CFN-mutable field
/// lands here so update can rewrite without re-parsing.
struct LambdaEventSourceMappingProps {
    event_source_arn: String,
    batch_size: i64,
    enabled: bool,
    starting_position: Option<String>,
    starting_position_timestamp: Option<f64>,
    parallelization_factor: Option<i64>,
    maximum_batching_window_in_seconds: Option<i64>,
    function_response_types: Vec<String>,
    filter_patterns: Vec<String>,
    kms_key_arn: Option<String>,
    metrics_config: Option<serde_json::Value>,
    destination_config: Option<serde_json::Value>,
    maximum_retry_attempts: Option<i64>,
    maximum_record_age_in_seconds: Option<i64>,
    bisect_batch_on_function_error: Option<bool>,
    tumbling_window_in_seconds: Option<i64>,
    topics: Vec<String>,
    queues: Vec<String>,
    source_access_configurations: Vec<serde_json::Value>,
    self_managed_event_source: Option<serde_json::Value>,
    document_db_event_source_config: Option<serde_json::Value>,
}

/// Parse the `Properties` value of an `AWS::Lambda::EventSourceMapping`
/// resource. `EventSourceArn` is required on create; updates re-parse but
/// the value is ignored since the field is immutable.
/// CloudFormation spells a self-managed Kafka source's endpoint key
/// `KafkaBootstrapServers`; the Lambda API (and so Get/List) uses
/// `KAFKA_BOOTSTRAP_SERVERS`. Translate so the mapping reads back in the
/// API's shape.
fn self_managed_event_source_to_api(mut source: serde_json::Value) -> serde_json::Value {
    if let Some(endpoints) = source.get_mut("Endpoints").and_then(|e| e.as_object_mut()) {
        if let Some(servers) = endpoints.remove("KafkaBootstrapServers") {
            endpoints.insert("KAFKA_BOOTSTRAP_SERVERS".to_string(), servers);
        }
    }
    source
}

fn parse_lambda_event_source_mapping_props(
    props: &serde_json::Value,
) -> Result<LambdaEventSourceMappingProps, String> {
    let event_source_arn = props
        .get("EventSourceArn")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    let batch_size = props
        .get("BatchSize")
        .and_then(|v| v.as_i64())
        .unwrap_or_else(|| {
            fakecloud_lambda::esm_config::default_batch_size(
                &event_source_arn,
                props
                    .get("SelfManagedEventSource")
                    .is_some_and(|v| v.is_object()),
            )
        });
    let enabled = props
        .get("Enabled")
        .and_then(|v| v.as_bool())
        .unwrap_or(true);
    let starting_position = props
        .get("StartingPosition")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let starting_position_timestamp = props
        .get("StartingPositionTimestamp")
        .and_then(|v| v.as_f64());
    let parallelization_factor = props.get("ParallelizationFactor").and_then(|v| v.as_i64());
    let maximum_batching_window_in_seconds = props
        .get("MaximumBatchingWindowInSeconds")
        .and_then(|v| v.as_i64());
    let function_response_types: Vec<String> = props
        .get("FunctionResponseTypes")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();
    let filter_patterns: Vec<String> = props
        .get("FilterCriteria")
        .and_then(|v| v.get("Filters"))
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|f| {
                    f.get("Pattern")
                        .and_then(|p| p.as_str())
                        .map(|s| s.to_string())
                })
                .collect()
        })
        .unwrap_or_default();
    let kms_key_arn = props
        .get("KmsKeyArn")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());
    let metrics_config = props
        .get("MetricsConfig")
        .filter(|v| v.is_object())
        .cloned();
    let destination_config = props
        .get("DestinationConfig")
        .filter(|v| v.is_object())
        .cloned();
    let maximum_retry_attempts = props.get("MaximumRetryAttempts").and_then(|v| v.as_i64());
    let maximum_record_age_in_seconds = props
        .get("MaximumRecordAgeInSeconds")
        .and_then(|v| v.as_i64());
    let bisect_batch_on_function_error = props
        .get("BisectBatchOnFunctionError")
        .and_then(|v| v.as_bool());
    let tumbling_window_in_seconds = props
        .get("TumblingWindowInSeconds")
        .and_then(|v| v.as_i64());
    let topics: Vec<String> = props
        .get("Topics")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();
    let queues: Vec<String> = props
        .get("Queues")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();

    let source_access_configurations = props
        .get("SourceAccessConfigurations")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    let object = |key: &str| props.get(key).filter(|v| v.is_object()).cloned();
    let self_managed_event_source =
        object("SelfManagedEventSource").map(self_managed_event_source_to_api);
    let document_db_event_source_config = object("DocumentDBEventSourceConfig");

    Ok(LambdaEventSourceMappingProps {
        event_source_arn,
        batch_size,
        enabled,
        starting_position,
        starting_position_timestamp,
        parallelization_factor,
        maximum_batching_window_in_seconds,
        function_response_types,
        filter_patterns,
        kms_key_arn,
        metrics_config,
        destination_config,
        maximum_retry_attempts,
        maximum_record_age_in_seconds,
        bisect_batch_on_function_error,
        tumbling_window_in_seconds,
        topics,
        queues,
        source_access_configurations,
        self_managed_event_source,
        document_db_event_source_config,
    })
}

/// Compute base64-encoded SHA-256 of code bytes — matches what the
/// lambda service stores in `LambdaFunction.code_sha256`.
fn sha256_b64(bytes: &[u8]) -> String {
    use sha2::Digest;
    let hash = sha2::Sha256::digest(bytes);
    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, hash)
}

/// What a resource provisioner returns. The physical id is what `Ref` resolves
/// to; `attributes` is what `Fn::GetAtt` resolves to (per-resource-type).
pub struct ProvisionResult {
    pub physical_id: String,
    pub attributes: BTreeMap<String, String>,
}

impl ProvisionResult {
    pub fn new(physical_id: impl Into<String>) -> Self {
        Self {
            physical_id: physical_id.into(),
            attributes: BTreeMap::new(),
        }
    }

    pub fn with(mut self, key: &str, value: impl Into<String>) -> Self {
        self.attributes.insert(key.to_string(), value.into());
        self
    }

    /// Merge another attribute map into this result. Used by update
    /// handlers that delegate to a create handler but need to keep the
    /// existing physical id while inheriting the freshly computed
    /// attributes.
    pub fn merge_attributes(mut self, other: BTreeMap<String, String>) -> Self {
        for (k, v) in other {
            self.attributes.insert(k, v);
        }
        self
    }
}

/// Lowercase the first ASCII character of a key. `RoleArn` -> `roleArn`.
pub(super) fn lower_first_char(s: &str) -> String {
    let mut chars = s.chars();
    match chars.next() {
        Some(c) => c.to_ascii_lowercase().to_string() + chars.as_str(),
        None => String::new(),
    }
}

/// Recursively convert a CloudFormation PascalCase property tree into the
/// camelCase API shape the AWS services store internally, so a CFN-provisioned
/// resource reads back through `Describe*`/`Get*` identically to a direct-API
/// one. Lowercases the first character of every object key and recurses into
/// arrays and objects.
///
/// Keys listed in `opaque` carry their VALUE through verbatim (the value's own
/// keys are not transformed): these are provider-defined free-form maps such as
/// a CodePipeline action's `Configuration`, whose inner keys AWS preserves
/// exactly as written.
pub(super) fn cfn_props_to_camel(value: &serde_json::Value, opaque: &[&str]) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, v) in map {
                let key = lower_first_char(k);
                let converted = if opaque.contains(&k.as_str()) {
                    v.clone()
                } else {
                    cfn_props_to_camel(v, opaque)
                };
                out.insert(key, converted);
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.iter().map(|v| cfn_props_to_camel(v, opaque)).collect())
        }
        other => other.clone(),
    }
}

/// Extract a resource policy's `PolicyDocument` property as a JSON string,
/// accepting either an inline object or an already-serialized string. Shared by
/// the SQS/SNS/S3 resource-policy provisioners.
fn policy_document_string(props: &serde_json::Value) -> Result<String, String> {
    match props.get("PolicyDocument") {
        Some(serde_json::Value::String(s)) => Ok(s.clone()),
        Some(other) => Ok(other.to_string()),
        None => Err("PolicyDocument is required".to_string()),
    }
}

/// Render custom-resource properties the way CloudFormation delivers them.
///
/// CloudFormation stringifies every scalar in `ResourceProperties` before it
/// reaches the handler: `true` arrives as `"true"`, `3` as `"3"`. Handlers rely
/// on it -- CDK's bucket deployment does `props.get('Prune', 'true').lower()`,
/// which raises `'bool' object has no attribute 'lower'` against a real JSON
/// boolean. Lists and maps keep their shape; only the leaves change.
fn stringify_resource_properties(value: &serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    match value {
        Value::Bool(b) => Value::String(b.to_string()),
        Value::Number(n) => Value::String(n.to_string()),
        Value::Array(items) => {
            Value::Array(items.iter().map(stringify_resource_properties).collect())
        }
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), stringify_resource_properties(v)))
                .collect(),
        ),
        // Strings pass through; null has no string form CloudFormation invents.
        other => other.clone(),
    }
}

/// Holds references to all service states so CloudFormation can provision resources.
pub struct ResourceProvisioner {
    pub sqs_state: SharedSqsState,
    pub sns_state: SharedSnsState,
    pub ssm_state: SharedSsmState,
    pub iam_state: SharedIamState,
    pub s3_state: SharedS3State,
    pub eventbridge_state: SharedEventBridgeState,
    pub dynamodb_state: SharedDynamoDbState,
    pub logs_state: SharedLogsState,
    pub lambda_state: SharedLambdaState,
    pub secretsmanager_state: SharedSecretsManagerState,
    pub kinesis_state: SharedKinesisState,
    pub kms_state: SharedKmsState,
    pub ecr_state: SharedEcrState,
    pub cloudwatch_state: SharedCloudWatchState,
    pub elbv2_state: SharedElbv2State,
    pub organizations_state: SharedOrganizationsState,
    pub cognito_state: SharedCognitoState,
    pub rds_state: SharedRdsState,
    pub ec2_state: fakecloud_ec2::SharedEc2State,
    pub autoscaling_state: fakecloud_autoscaling::SharedAutoScalingState,
    pub batch_state: fakecloud_batch::SharedBatchState,
    pub pipes_state: fakecloud_pipes::SharedPipesState,
    pub ecs_state: SharedEcsState,
    pub acm_state: SharedAcmState,
    pub acmpca_state: SharedAcmPcaState,
    pub config_state: fakecloud_config::SharedConfigState,
    pub route53resolver_state: fakecloud_route53resolver::SharedRoute53ResolverState,
    pub elasticache_state: SharedElastiCacheState,
    pub route53_state: SharedRoute53State,
    pub cloudfront_state: SharedCloudFrontState,
    pub stepfunctions_state: SharedStepFunctionsState,
    pub wafv2_state: SharedWafv2State,
    pub apigateway_state: SharedApiGatewayState,
    pub apigatewayv2_state: SharedApiGatewayV2State,
    pub ses_state: SharedSesState,
    pub app_autoscaling_state: AppasState,
    pub athena_state: SharedAthenaState,
    pub firehose_state: fakecloud_firehose::SharedFirehoseState,
    /// See `CloudFormationDeps::firehose_engine`.
    pub firehose_engine: Option<Arc<fakecloud_firehose::FirehoseEngine>>,
    pub glue_state: fakecloud_glue::SharedGlueState,
    pub eks_state: SharedEksState,
    pub servicediscovery_state: SharedServiceDiscoveryState,
    pub codeartifact_state: fakecloud_codeartifact::SharedCodeArtifactState,
    pub codecommit_state: fakecloud_codecommit::SharedCodeCommitState,
    pub efs_state: fakecloud_efs::SharedEfsState,
    pub elasticbeanstalk_state: fakecloud_elasticbeanstalk::SharedEbState,
    pub mq_state: fakecloud_mq::SharedMqState,
    pub kafka_state: fakecloud_kafka::SharedKafkaState,
    pub ka2_state: fakecloud_kinesisanalyticsv2::SharedKa2State,
    pub redshift_state: fakecloud_redshift::SharedRedshiftState,
    pub docdb_state: fakecloud_docdb::SharedDocDbState,
    pub neptune_state: fakecloud_neptune::SharedNeptuneState,
    pub codepipeline_state: fakecloud_codepipeline::SharedCodePipelineState,
    pub codebuild_state: fakecloud_codebuild::SharedCodeBuildState,
    pub codedeploy_state: fakecloud_codedeploy::SharedCodeDeployState,
    pub opensearch_state: fakecloud_opensearch::SharedOpenSearchState,
    pub emr_state: fakecloud_emr::SharedEmrState,
    pub sagemaker_state: fakecloud_sagemaker::SharedSageMakerState,
    pub backup_state: fakecloud_backup::SharedBackupState,
    pub appsync_state: fakecloud_appsync::SharedAppSyncState,
    pub timestream_state: fakecloud_timestream::SharedTimestreamState,
    pub mwaa_state: fakecloud_mwaa::SharedMwaaState,
    pub amplify_state: fakecloud_amplify::SharedAmplifyState,
    pub iot_state: fakecloud_iot::SharedIotState,
    pub appconfig_state: fakecloud_appconfig::SharedAppConfigState,
    pub scheduler_state: fakecloud_scheduler::SharedSchedulerState,
    pub cloudformation_state: SharedCloudFormationState,
    pub delivery: Arc<DeliveryBus>,
    /// Lambda container runtime for pre-pulling CFN-provisioned function
    /// images (see `CloudFormationDeps::lambda_runtime`). `None` outside a
    /// configured runtime (e.g. unit tests).
    pub lambda_runtime: Option<Arc<fakecloud_lambda::runtime::ContainerRuntime>>,
    /// IAM enforcement mode (see `CloudFormationDeps::iam_mode`).
    pub iam_mode: fakecloud_core::auth::IamMode,
    /// Container runtimes for stateful services whose CFN-provisioned resources
    /// must be backed by REAL containers. See `CloudFormationDeps`. `None`
    /// (no Docker/Podman, e.g. CI/unit tests) keeps metadata-only provisioning.
    pub rds_runtime: Option<Arc<fakecloud_rds::runtime::RdsRuntime>>,
    pub ec2_runtime: Option<Arc<fakecloud_ec2::runtime::Ec2Runtime>>,
    pub ecs_runtime: Option<Arc<fakecloud_ecs::runtime::EcsRuntime>>,
    pub elasticache_runtime: Option<Arc<fakecloud_elasticache::runtime::ElastiCacheRuntime>>,
    pub mq_runtime: Option<Arc<fakecloud_mq::MqRuntime>>,
    pub kafka_runtime: Option<Arc<fakecloud_kafka::KafkaRuntime>>,
    pub opensearch_runtime: Option<Arc<fakecloud_opensearch::OpenSearchRuntime>>,
    /// Intents queued by container-backed provisioners during the synchronous
    /// provisioning pass. After provisioning, `CreateStack` drains these and
    /// backs each freshly-inserted record with a real container in the
    /// background (so `CreateStack` returns without blocking on a container
    /// boot — the #1539/#1730 timeout lesson). Shared via `Arc` so the drain
    /// can read it after the provisioner is moved into `spawn_blocking`.
    pub pending_container_spawns: Arc<parking_lot::Mutex<Vec<ContainerSpawnIntent>>>,
    /// Teardown intents queued by container-backed delete provisioners during a
    /// synchronous delete pass (stack delete, or a stack update that removes a
    /// resource). The in-memory record is removed synchronously (so
    /// `DescribeStacks` reflects the deletion at once); the REAL backing
    /// container is reaped in the background by the CloudFormation delete drain,
    /// mirroring `pending_container_spawns` for teardown. Without this drain a
    /// stack delete would leak the running RDS / ElastiCache / ECS / EC2
    /// containers (the create-side #2031-#2034 hardening never reached delete).
    pub pending_container_teardowns: Arc<parking_lot::Mutex<Vec<ContainerTeardownIntent>>>,
    /// Custom-resource (`Custom::*`) Lambda invoke intents queued during a
    /// changeset/update provision when `defer_custom_invokes` is set. Invoking
    /// the Lambda synchronously (`invoke_lambda_sync`) can cold-pull a container
    /// image for minutes -- far past the client's 60s read timeout -- and, on
    /// the changeset/update path, it ran while holding the CloudFormation state
    /// write lock, stalling every other CFN op behind it. Queueing here lets the
    /// caller drain + `tokio::spawn` the invokes off the request path after the
    /// lock is dropped, mirroring how `CreateStack` provisions custom resources
    /// off the request path.
    pub pending_custom_invokes: Arc<parking_lot::Mutex<Vec<CustomInvokeIntent>>>,
    /// When `true`, `create_custom_resource` / `delete_custom_resource` queue
    /// their Lambda invoke onto `pending_custom_invokes` instead of running it
    /// synchronously. Set on the changeset/update/delete provisioners; left
    /// `false` for `CreateStack` (which already provisions off the request path
    /// in a detached task, so its synchronous invoke never blocks the client or
    /// the state lock).
    pub defer_custom_invokes: bool,
    /// Fine-grained S3 disk store. Bucket create/delete (and bucket-policy
    /// updates) write through this so a CFN-provisioned bucket lands on disk,
    /// matching the real `CreateBucket`/`DeleteBucket` handlers. A
    /// `MemoryS3Store` (memory mode) makes the writes no-ops.
    pub s3_store: Arc<dyn S3Store>,
    /// The server's KMS hook, which mints (and persists) AWS-managed keys on
    /// first use. `None` outside the server wiring, where default-encrypted
    /// resources then report no key.
    pub kms_hook: Option<Arc<dyn fakecloud_core::delivery::KmsHook>>,
    /// Service Quotas, for the applied values of the quotas EC2 enforces.
    /// `None` outside the server wiring, where the AWS defaults apply.
    pub quota_provider: Option<Arc<dyn fakecloud_core::quota::QuotaProvider>>,
    /// Whether a Lambda event source exists. `None` outside the server
    /// wiring, where a mapping's source is not looked up.
    pub event_source_lookup: Option<Arc<dyn fakecloud_lambda::event_source::EventSourceLookup>>,
    pub account_id: String,
    pub region: String,
    pub stack_id: String,
    /// When `true`, `create_resource`'s fallback arm for unmodeled resource
    /// types returns an error instead of recording a phantom resource with no
    /// backing state. Cloud Control API sets this so `CreateResource` rejects a
    /// `TypeName` fakecloud has no provisioner for, rather than reporting
    /// success for a resource `Get`/`List` would then surface with no owning
    /// service state. `CreateStack` leaves it `false` to keep accepting full
    /// templates (SAM/CDK output routinely includes types fakecloud does not
    /// model).
    pub strict_unknown_types: bool,
    /// Names to give resources re-created in place of an existing one, keyed
    /// by logical id (see `ResourceProvisioner::with_existing_name`).
    pub reused_names: Arc<parking_lot::Mutex<BTreeMap<String, String>>>,
    /// Logical ids whose re-provision stand-in deleted the resource and then
    /// failed to create it again. The update engine reads this to know that a
    /// failed update, which otherwise changes nothing, needs its undo re-applied.
    pub reprovision_losses: Arc<parking_lot::Mutex<std::collections::BTreeSet<String>>>,
    /// Where a custom-resource handler's `ResponseURL` puts land.
    pub custom_responses: Arc<CustomResponses>,
    /// Physical ids a handler named while reporting `FAILED`, by logical id: a
    /// create that failed that way still has something to delete.
    pub custom_failures: Arc<parking_lot::Mutex<BTreeMap<String, String>>>,
    /// The stack (the root one, for a nested provisioner) this provisioner
    /// works for. Every create, update and delete first checks it still
    /// exists: an operation outliving a reset, or its stack, would otherwise
    /// act on resources that now belong to something else. `None` for Cloud
    /// Control, which has no stack.
    pub guard_stack_id: Option<String>,
}

/// What a custom-resource handler sent to its `ResponseURL`.
#[derive(Debug, Clone, Default, serde::Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct CustomResponse {
    pub status: String,
    pub reason: Option<String>,
    pub physical_resource_id: Option<String>,
    pub data: BTreeMap<String, serde_json::Value>,
}

/// The responses being waited on, by request id. A put for a request nobody waits
/// on (a queued `Delete` of a stack delete) is accepted and dropped.
#[derive(Debug, Default)]
pub struct CustomResponses {
    waiting: parking_lot::Mutex<BTreeMap<String, Option<CustomResponse>>>,
    /// Why Lambda could not run the handler for a request being waited on.
    unrunnable: parking_lot::Mutex<BTreeMap<String, String>>,
}

impl CustomResponses {
    pub(crate) fn expect(&self, request_id: &str) {
        self.waiting.lock().insert(request_id.to_string(), None);
        self.unrunnable.lock().remove(request_id);
    }

    /// Lambda discarded the handler's event for `request_id` without running
    /// it (it can never run, or it never started before the event aged out):
    /// the wait ends with that error rather than running out the
    /// ServiceTimeout.
    pub(crate) fn could_not_run(&self, request_id: &str, error: String) {
        if self.waiting.lock().contains_key(request_id) {
            self.unrunnable.lock().insert(request_id.to_string(), error);
        }
    }

    pub(crate) fn take_unrunnable(&self, request_id: &str) -> Option<String> {
        self.unrunnable.lock().remove(request_id)
    }

    pub fn accept(&self, request_id: &str, body: &[u8]) {
        let Ok(response) = serde_json::from_slice::<CustomResponse>(body) else {
            tracing::warn!(%request_id, "ignoring an unreadable custom resource response");
            return;
        };
        if let Some(slot) = self.waiting.lock().get_mut(request_id) {
            *slot = Some(response);
        }
    }

    pub(crate) fn take(&self, request_id: &str) -> Option<CustomResponse> {
        self.unrunnable.lock().remove(request_id);
        self.waiting.lock().remove(request_id).flatten()
    }

    /// Whether the handler has answered `request_id` yet.
    pub(crate) fn answered(&self, request_id: &str) -> bool {
        self.waiting
            .lock()
            .get(request_id)
            .is_some_and(Option::is_some)
    }
}

/// How long CloudFormation waits for a custom resource's answer: the
/// resource's `ServiceTimeout` (1-3600 seconds), else an hour.
fn custom_service_timeout(event: &serde_json::Value) -> std::time::Duration {
    let secs = event["ResourceProperties"]["ServiceTimeout"]
        .as_u64()
        .or_else(|| {
            event["ResourceProperties"]["ServiceTimeout"]
                .as_str()
                .and_then(|s| s.parse().ok())
        })
        .filter(|s| (1..=3600).contains(s))
        .unwrap_or(3600);
    std::time::Duration::from_secs(secs)
}

/// CloudFormation's failure when a custom resource never answered, as
/// recorded on AWS (fakecloud-lambda/tests/fixtures/function-errors/
/// aws-recordings.json, `cloudformation.custom_resource_no_response`).
pub(crate) fn custom_no_response_reason(request_id: &str) -> String {
    format!(
        "CloudFormation did not receive a response from your Custom Resource. Please check your logs for requestId [{request_id}]. If you are using the Python cfn-response module, you may need to update your Lambda function code so that CloudFormation can attach the updated version."
    )
}

/// A container-backed resource the synchronous provisioning pass inserted as a
/// "creating" record that now needs a real backing container. Drained by
/// `CreateStack` after provisioning and backgrounded so the stack create call
/// never blocks on a container boot/pull.
#[derive(Debug, Clone)]
pub enum ContainerSpawnIntent {
    /// `AWS::RDS::DBInstance` — back the inserted DbInstance with a real
    /// Postgres/MySQL container via the RDS runtime.
    RdsInstance { identifier: String },
    /// `AWS::AutoScaling::AutoScalingGroup` — reconcile the inserted group to
    /// its desired capacity by launching real container-backed EC2 instances
    /// via the EC2 runtime, matching the direct `CreateAutoScalingGroup` path.
    AsgInstances { group_name: String },
    /// `AWS::EC2::Instance` — back the inserted (control-plane `pending`)
    /// instance with a real container via the EC2 runtime, matching the direct
    /// `RunInstances` path.
    Ec2Instance { instance_id: String },
    /// `AWS::ElastiCache::CacheCluster` — back the inserted CacheCluster with a
    /// real Redis/Memcached container via the ElastiCache runtime, matching the
    /// direct `CreateCacheCluster` path.
    ElastiCacheCluster { cache_cluster_id: String },
    /// `AWS::ElastiCache::ReplicationGroup` — back the inserted ReplicationGroup
    /// with a real Redis container via the ElastiCache runtime, matching the
    /// direct `CreateReplicationGroup` path.
    ElastiCacheReplicationGroup { replication_group_id: String },
    /// `AWS::ECS::Service` — launch the REAL tasks (containers) the inserted
    /// service needs to reach its `desiredCount` via the ECS runtime, matching
    /// the direct `CreateService` path. The cluster + service name locate the
    /// inserted record (and its desired count) when the drain runs.
    EcsServiceTasks {
        cluster_name: String,
        service_name: String,
    },
    /// `AWS::AmazonMQ::Broker` — back the inserted broker with a real
    /// ActiveMQ/RabbitMQ container via the MQ runtime, matching the direct
    /// `CreateBroker` path.
    MqBroker { broker_id: String },
    /// `AWS::MSK::Cluster` — back the inserted PROVISIONED cluster with a real
    /// Apache Kafka container via the Kafka runtime, matching the direct
    /// `CreateCluster` path.
    MskCluster { cluster_arn: String },
    /// `AWS::OpenSearchService::Domain` / `AWS::Elasticsearch::Domain` --
    /// bring the inserted (or updated) domain's backing search cluster in
    /// line with its configuration, matching the direct `CreateDomain` /
    /// `UpdateDomainConfig` path.
    OpenSearchDomain { domain_name: String },
}

impl ContainerSpawnIntent {
    /// Whether a rollback must keep this intent although it was queued by the
    /// forward pass it undoes. True for an intent that converges the backing
    /// cluster on the resource's state as it is when the intent runs (and does
    /// nothing once the resource is gone): the forward pass already marked the
    /// resource as changing, and the rollback's own update of it relies on
    /// that pending bring-up to settle it again. Dropping it would leave the
    /// resource changing forever.
    pub(crate) fn survives_rollback(&self) -> bool {
        matches!(self, Self::OpenSearchDomain { .. })
    }
}

/// A container-backed resource the synchronous delete pass removed from memory
/// that still has a REAL backing container to reap. Drained by the
/// CloudFormation delete path (stack delete / update-removed) and backgrounded
/// so the stack op never blocks on a container stop. Mirrors
/// [`ContainerSpawnIntent`] for teardown.
#[derive(Debug, Clone)]
pub enum ContainerTeardownIntent {
    /// `AWS::RDS::DBInstance` -- stop + remove the Postgres/MySQL container
    /// (keyed by the deleted row's incarnation) and its persisted data volume
    /// (named from the deleted row).
    RdsInstance {
        /// The removed row's `DbiResourceId`.
        incarnation: String,
        data_volume: Option<String>,
    },
    /// `AWS::ElastiCache::CacheCluster` -- stop + remove the Redis/Memcached
    /// container and its data volume.
    ElastiCacheCluster {
        /// The removed row's incarnation id and data volume.
        incarnation: String,
        volume: Option<String>,
    },
    /// `AWS::ElastiCache::ReplicationGroup` -- stop + remove the Redis container
    /// and its data volume.
    ElastiCacheReplicationGroup {
        incarnation: String,
        volume: Option<String>,
    },
    /// `AWS::ECS::Service` / `AWS::ECS::Cluster` -- stop the REAL tasks
    /// (containers) the service or cluster was running, captured (and their
    /// stop begun) before the service / cluster record was removed.
    EcsTasks { task_ids: Vec<String> },
    /// `AWS::AutoScaling::AutoScalingGroup` -- terminate the REAL EC2 instances
    /// the group launched (captured before the group record was removed).
    AsgInstances { instance_ids: Vec<String> },
    /// `AWS::EC2::Instance` -- terminate the REAL EC2 instance + reap its
    /// backing container when the stack is deleted.
    Ec2Instance { instance_id: String },
    /// `AWS::AmazonMQ::Broker` -- stop + remove the ActiveMQ/RabbitMQ container.
    MqBroker { broker_id: String },
    /// `AWS::MSK::Cluster` -- stop + remove the backing Apache Kafka container.
    MskCluster { cluster_arn: String },
    /// `AWS::OpenSearchService::Domain` / `AWS::Elasticsearch::Domain` --
    /// remove the backing search cluster container (already untracked when
    /// the row was removed, so a same-named recreate never reuses it) and its
    /// data volume.
    OpenSearchDomain {
        container_id: Option<String>,
        volume: Option<String>,
    },
}

/// A queued custom-resource (`Custom::*`) Lambda invocation. Built by
/// `create_custom_resource` / `delete_custom_resource` when
/// `defer_custom_invokes` is set, drained and `tokio::spawn`ed off the request
/// path so a cold image pull never blocks the client or the CFN state lock.
#[derive(Debug, Clone)]
pub struct CustomInvokeIntent {
    pub service_token: String,
    pub payload: String,
}

mod acm;
mod acmpca;
mod amplify;
mod apigw;
mod apigwv2;
mod appautoscaling;
mod appconfig;
mod appsync;
mod athena;
mod autoscaling;
mod backup;
mod batch;
mod cloudformation;
mod cloudfront;
mod cloudwatch;
mod codeartifact;
mod codebuild;
mod codecommit;
mod codedeploy;
mod codepipeline;
mod cognito;
mod config;
mod cwlogs;
mod dynamodb;
mod ec2;
mod ec2_network;
mod ecr;
mod ecs;
mod efs;
mod eks;
mod elasticache;
mod elasticbeanstalk;
mod elbv2;
mod emr;
mod eventbridge;
#[cfg(test)]
mod fidelity2_tests;
#[cfg(test)]
mod fidelity_tests;
mod firehose;
mod glue;
mod iam;
mod iot;
mod kafka;
mod kinesis;
mod kinesisanalyticsv2;
mod kms;
mod lambda;
mod logs;
mod mq;
mod mwaa;
pub(crate) mod naming;
mod opensearch;
mod organizations;
mod pipes;
mod quota;
mod rds;
mod redshiftlike;
mod route;
mod route53resolver;
mod s3;
mod sagemaker;
mod scheduler;
mod secrets;
mod servicediscovery;
mod ses;
mod sns;
mod sqs;
mod ssm;
mod stepfunctions;
mod timestream;
mod wafv2;

impl ResourceProvisioner {
    /// An ARN for `service` in the stack's account and region, in that
    /// region's partition.
    pub(crate) fn regional_arn(&self, service: &str, resource: &str) -> String {
        Arn::regional(service, &self.region, &self.account_id, resource).to_string()
    }

    /// The ARN of the AWS-managed KMS key for `service` (the key behind
    /// `alias/aws/<service>`) in the stack's account and region, resolved
    /// through the server's KMS hook exactly as the service's own API path
    /// does (minted and persisted on first use), so a stack resource encrypted
    /// by default reports the same real key as its direct-API equivalent.
    pub(crate) fn aws_managed_kms_key_arn(&self, service: &str) -> Option<String> {
        self.kms_key_or_aws_managed(None, service)
    }

    /// The template's `named` key (ignored when empty) or, without one, the
    /// AWS-managed key for `service` (see [`Self::aws_managed_kms_key_arn`]).
    pub(crate) fn kms_key_or_aws_managed(
        &self,
        named: Option<&str>,
        service: &str,
    ) -> Option<String> {
        fakecloud_core::delivery::kms_key_or_aws_managed(
            self.kms_hook.as_deref(),
            named,
            &self.account_id,
            &self.region,
            service,
        )
    }

    /// [`Self::kms_key_or_aws_managed`] for services that report a named key
    /// as the ARN of the key it names (RDS, DocumentDB, Neptune, EBS), as
    /// their own API paths do.
    pub(crate) fn kms_key_arn_or_aws_managed(
        &self,
        named: Option<&str>,
        service: &str,
    ) -> Option<String> {
        fakecloud_core::delivery::kms_key_arn_or_aws_managed(
            self.kms_hook.as_deref(),
            named,
            &self.account_id,
            &self.region,
            service,
        )
    }

    /// Create a resource and return the StackResource with physical ID.
    /// `Err` when the stack this provisioner works for is gone (deleted, or
    /// wiped by a reset since the operation started).
    fn ensure_stack_alive(&self) -> Result<(), String> {
        let Some(stack_id) = &self.guard_stack_id else {
            return Ok(());
        };
        use crate::state::RegionalAccounts;
        let accounts = self.cloudformation_state.read();
        let alive = accounts
            .regional(&self.account_id, &self.region)
            .is_some_and(|state| {
                state
                    .stacks
                    .values()
                    .any(|s| &s.stack_id == stack_id && s.status != "DELETE_COMPLETE")
            });
        if alive {
            Ok(())
        } else {
            Err(format!("Stack [{stack_id}] does not exist"))
        }
    }

    pub fn create_resource(&self, resource: &ResourceDefinition) -> Result<StackResource, String> {
        self.ensure_stack_alive()?;
        let result = match resource.resource_type.as_str() {
            "AWS::SQS::Queue" => self.create_sqs_queue(resource),
            "AWS::SQS::QueuePolicy" => self.create_sqs_queue_policy(resource),
            "AWS::SNS::Topic" => self.create_sns_topic(resource),
            "AWS::SNS::TopicPolicy" => self.create_sns_topic_policy(resource),
            "AWS::SNS::Subscription" => self.create_sns_subscription(resource),
            "AWS::SSM::Parameter" => self.create_ssm_parameter(resource),
            "AWS::IAM::Role" => self.create_iam_role(resource),
            "AWS::IAM::Policy" => self.create_iam_policy(resource),
            "AWS::IAM::RolePolicy" => self.create_iam_role_policy(resource),
            "AWS::IAM::User" => self.create_iam_user(resource),
            "AWS::IAM::Group" => self.create_iam_group(resource),
            "AWS::IAM::ManagedPolicy" => self.create_iam_managed_policy(resource),
            "AWS::IAM::UserToGroupAddition" => self.create_iam_user_to_group_addition(resource),
            "AWS::IAM::AccessKey" => self.create_iam_access_key(resource),
            "AWS::IAM::InstanceProfile" => self.create_iam_instance_profile(resource),
            "AWS::IAM::OIDCProvider" => self.create_iam_oidc_provider(resource),
            "AWS::IAM::SAMLProvider" => self.create_iam_saml_provider(resource),
            "AWS::IAM::ServiceLinkedRole" => self.create_iam_service_linked_role(resource),
            "AWS::IAM::VirtualMFADevice" => self.create_iam_virtual_mfa_device(resource),
            "AWS::S3::Bucket" => self.create_s3_bucket(resource),
            "AWS::S3::BucketPolicy" => self.create_s3_bucket_policy(resource),
            "AWS::Events::Rule" => self.create_eventbridge_rule(resource),
            "AWS::Events::Connection" => self.create_eventbridge_connection(resource),
            "AWS::Events::ApiDestination" => self.create_eventbridge_api_destination(resource),
            "AWS::Events::Archive" => self.create_eventbridge_archive(resource),
            "AWS::Events::EventBus" => self.create_eventbridge_event_bus(resource),
            "AWS::Events::EventBusPolicy" => self.create_eventbridge_event_bus_policy(resource),
            "AWS::Events::Endpoint" => self.create_eventbridge_endpoint(resource),
            "AWS::DynamoDB::Table" => self.create_dynamodb_table(resource),
            "AWS::DynamoDB::GlobalTable" => self.create_dynamodb_global_table(resource),
            "AWS::Logs::LogGroup" => self.create_log_group(resource),
            "AWS::Logs::LogStream" => self.create_log_stream(resource),
            "AWS::Logs::MetricFilter" => self.create_metric_filter(resource),
            "AWS::Logs::SubscriptionFilter" => self.create_subscription_filter(resource),
            "AWS::Logs::Destination" => self.create_logs_destination(resource),
            "AWS::Logs::ResourcePolicy" => self.create_logs_resource_policy(resource),
            "AWS::Logs::QueryDefinition" => self.create_logs_query_definition(resource),
            "AWS::Logs::Delivery" => self.create_logs_delivery(resource),
            "AWS::Logs::DeliveryDestination" => self.create_logs_delivery_destination(resource),
            "AWS::Logs::DeliverySource" => self.create_logs_delivery_source(resource),
            "AWS::Lambda::Function" => self.create_lambda_function(resource),
            "AWS::Lambda::Permission" => self.create_lambda_permission(resource),
            "AWS::Lambda::EventSourceMapping" => self.create_lambda_event_source_mapping(resource),
            "AWS::Lambda::LayerVersion" => self.create_lambda_layer_version(resource),
            "AWS::Lambda::Url" => self.create_lambda_url(resource),
            "AWS::Lambda::EventInvokeConfig" => self.create_lambda_event_invoke_config(resource),
            "AWS::Scheduler::Schedule" => self.create_scheduler_schedule(resource),
            "AWS::Scheduler::ScheduleGroup" => self.create_scheduler_schedule_group(resource),
            "AWS::IoT::TopicRule" => self.create_iot_topic_rule(resource),
            "AWS::Lambda::Alias" => self.create_lambda_alias(resource),
            "AWS::Lambda::Version" => self.create_lambda_version(resource),
            "AWS::Lambda::CapacityProvider" => self.create_lambda_capacity_provider(resource),
            "AWS::SecretsManager::Secret" => self.create_secrets_manager_secret(resource),
            "AWS::Kinesis::Stream" => self.create_kinesis_stream(resource),
            "AWS::Kinesis::StreamConsumer" => self.create_kinesis_stream_consumer(resource),
            "AWS::KMS::Key" => self.create_kms_key(resource),
            "AWS::KMS::Alias" => self.create_kms_alias(resource),
            "AWS::KMS::ReplicaKey" => self.create_kms_replica_key(resource),
            "AWS::ECR::Repository" => self.create_ecr_repository(resource),
            "AWS::ECR::RepositoryPolicy" => self.create_ecr_repository_policy(resource),
            "AWS::ECR::LifecyclePolicy" => self.create_ecr_lifecycle_policy(resource),
            "AWS::ECR::RegistryPolicy" => self.create_ecr_registry_policy(resource),
            "AWS::ECR::ReplicationConfiguration" => {
                self.create_ecr_replication_configuration(resource)
            }
            "AWS::ECR::RegistryScanningConfiguration" => {
                self.create_ecr_registry_scanning_configuration(resource)
            }
            "AWS::ECR::PullThroughCacheRule" => self.create_ecr_pull_through_cache_rule(resource),
            "AWS::CloudWatch::Alarm" => self.create_cloudwatch_alarm(resource),
            "AWS::CloudWatch::Dashboard" => self.create_cloudwatch_dashboard(resource),
            "AWS::ElasticLoadBalancingV2::LoadBalancer" => {
                self.create_elbv2_load_balancer(resource)
            }
            "AWS::ElasticLoadBalancingV2::TargetGroup" => self.create_elbv2_target_group(resource),
            "AWS::ElasticLoadBalancingV2::Listener" => self.create_elbv2_listener(resource),
            "AWS::ElasticLoadBalancingV2::ListenerRule" => {
                self.create_elbv2_listener_rule(resource)
            }
            "AWS::ElasticLoadBalancingV2::ListenerCertificate" => {
                self.create_elbv2_listener_certificate(resource)
            }
            "AWS::ElasticLoadBalancingV2::TrustStore" => self.create_elbv2_trust_store(resource),
            "AWS::Organizations::Organization" => self.create_organization(resource),
            "AWS::Organizations::OrganizationalUnit" => self.create_organization_unit(resource),
            "AWS::Organizations::Account" => self.create_organization_account(resource),
            "AWS::Organizations::Policy" => self.create_organization_policy(resource),
            "AWS::Organizations::ResourcePolicy" => {
                self.create_organization_resource_policy(resource)
            }
            "AWS::Cognito::UserPool" => self.create_cognito_user_pool(resource),
            "AWS::Cognito::UserPoolClient" => self.create_cognito_user_pool_client(resource),
            "AWS::Cognito::UserPoolDomain" => self.create_cognito_user_pool_domain(resource),
            "AWS::Cognito::IdentityPool" => self.create_cognito_identity_pool(resource),
            "AWS::Cognito::IdentityPoolRoleAttachment" => {
                self.create_cognito_identity_pool_role_attachment(resource)
            }
            "AWS::RDS::DBSubnetGroup" => self.create_rds_subnet_group(resource),
            "AWS::RDS::DBParameterGroup" => self.create_rds_parameter_group(resource),
            "AWS::RDS::DBClusterParameterGroup" => {
                self.create_rds_cluster_parameter_group(resource)
            }
            "AWS::RDS::OptionGroup" => self.create_rds_option_group(resource),
            "AWS::RDS::EventSubscription" => self.create_rds_event_subscription(resource),
            "AWS::RDS::DBSecurityGroup" => self.create_rds_security_group(resource),
            "AWS::RDS::DBProxy" => self.create_rds_db_proxy(resource),
            "AWS::RDS::DBInstance" => self.create_rds_db_instance(resource),
            "AWS::RDS::DBCluster" => self.create_rds_db_cluster(resource),
            "AWS::Redshift::Cluster" => self.create_redshift_cluster(resource),
            "AWS::DocDB::DBCluster" => self.create_docdb_cluster(resource),
            "AWS::Neptune::DBCluster" => self.create_neptune_cluster(resource),
            "AWS::AutoScaling::LaunchConfiguration" => {
                self.create_autoscaling_launch_configuration(resource)
            }
            "AWS::AutoScaling::AutoScalingGroup" => self.create_autoscaling_group(resource),
            "AWS::Batch::ComputeEnvironment" => self.create_batch_compute_environment(resource),
            "AWS::Batch::JobQueue" => self.create_batch_job_queue(resource),
            "AWS::Batch::JobDefinition" => self.create_batch_job_definition(resource),
            "AWS::Batch::SchedulingPolicy" => self.create_batch_scheduling_policy(resource),
            "AWS::Batch::ConsumableResource"
            | "AWS::Batch::ServiceEnvironment"
            | "AWS::Batch::QuotaShare" => self.create_batch_api_resource(resource),
            "AWS::Pipes::Pipe" => self.create_pipes_pipe(resource),
            "AWS::CodeArtifact::Domain" => self.create_codeartifact_domain(resource),
            "AWS::CodeArtifact::Repository" => self.create_codeartifact_repository(resource),
            "AWS::AmazonMQ::Broker" => self.create_mq_broker(resource),
            "AWS::AmazonMQ::Configuration" => self.create_mq_configuration(resource),
            "AWS::AmazonMQ::ConfigurationAssociation" => {
                self.create_mq_configuration_association(resource)
            }
            "AWS::MSK::Cluster" => self.create_msk_cluster(resource),
            "AWS::MSK::ServerlessCluster" => self.create_msk_serverless_cluster(resource),
            "AWS::MSK::Configuration" => self.create_msk_configuration(resource),
            "AWS::MSK::ClusterPolicy" => self.create_msk_cluster_policy(resource),
            "AWS::MSK::BatchScramSecret" => self.create_msk_batch_scram_secret(resource),
            "AWS::MSK::VpcConnection" => self.create_msk_vpc_connection(resource),
            "AWS::MSK::Replicator" => self.create_msk_replicator(resource),
            "AWS::KinesisAnalyticsV2::Application" => self.create_ka2_application(resource),
            "AWS::KinesisAnalyticsV2::ApplicationOutput" => {
                self.create_ka2_application_output(resource)
            }
            "AWS::KinesisAnalyticsV2::ApplicationReferenceDataSource" => {
                self.create_ka2_reference_data_source(resource)
            }
            "AWS::KinesisAnalyticsV2::ApplicationCloudWatchLoggingOption" => {
                self.create_ka2_cloudwatch_logging_option(resource)
            }
            "AWS::CodeCommit::Repository" => self.create_codecommit_repository(resource),
            "AWS::EFS::FileSystem" => self.create_efs_file_system(resource),
            "AWS::EFS::MountTarget" => self.create_efs_mount_target(resource),
            "AWS::EFS::AccessPoint" => self.create_efs_access_point(resource),
            "AWS::ElasticBeanstalk::Application" => self.create_eb_application(resource),
            "AWS::ElasticBeanstalk::ApplicationVersion" => {
                self.create_eb_application_version(resource)
            }
            "AWS::ElasticBeanstalk::Environment" => self.create_eb_environment(resource),
            "AWS::ElasticBeanstalk::ConfigurationTemplate" => {
                self.create_eb_configuration_template(resource)
            }
            "AWS::EC2::VPC" => self.create_ec2_vpc(resource),
            "AWS::EC2::Instance" => self.create_ec2_instance(resource),
            "AWS::EC2::Subnet" => self.create_ec2_subnet(resource),
            "AWS::EC2::SecurityGroup" => self.create_ec2_security_group(resource),
            "AWS::EC2::InternetGateway" => self.create_ec2_internet_gateway(resource),
            "AWS::EC2::RouteTable" => self.create_ec2_route_table(resource),
            "AWS::EC2::Volume" => self.create_ec2_volume(resource),
            "AWS::EC2::LaunchTemplate" => self.create_ec2_launch_template(resource),
            "AWS::EC2::SecurityGroupIngress" => self.create_ec2_sg_rule(resource, false),
            "AWS::EC2::SecurityGroupEgress" => self.create_ec2_sg_rule(resource, true),
            "AWS::EC2::VPCGatewayAttachment" => self.create_ec2_vpc_gateway_attachment(resource),
            "AWS::EC2::Route" => self.create_ec2_route(resource),
            "AWS::EC2::EIP" => self.create_ec2_eip(resource),
            "AWS::EC2::NatGateway" => self.create_ec2_nat_gateway(resource),
            "AWS::ECS::Cluster" => self.create_ecs_cluster(resource),
            "AWS::ECS::TaskDefinition" => self.create_ecs_task_definition(resource),
            "AWS::ECS::Service" => self.create_ecs_service(resource),
            "AWS::ECS::CapacityProvider" => self.create_ecs_capacity_provider(resource),
            "AWS::CertificateManager::Certificate" => self.create_acm_certificate(resource),
            "AWS::CertificateManager::Account" => self.create_acm_account(resource),
            "AWS::ACMPCA::CertificateAuthority" => {
                self.create_acmpca_certificate_authority(resource)
            }
            "AWS::ACMPCA::Certificate" => self.create_acmpca_certificate(resource),
            "AWS::ACMPCA::CertificateAuthorityActivation" => {
                self.create_acmpca_certificate_authority_activation(resource)
            }
            "AWS::ACMPCA::Permission" => self.create_acmpca_permission(resource),
            "AWS::Route53Resolver::ResolverEndpoint" => {
                self.create_r53r_resolver_endpoint(resource)
            }
            "AWS::Route53Resolver::ResolverRule" => self.create_r53r_resolver_rule(resource),
            "AWS::Route53Resolver::ResolverRuleAssociation" => {
                self.create_r53r_rule_association(resource)
            }
            "AWS::Route53Resolver::ResolverQueryLoggingConfig" => {
                self.create_r53r_query_log_config(resource)
            }
            "AWS::Route53Resolver::ResolverQueryLoggingConfigAssociation" => {
                self.create_r53r_query_log_association(resource)
            }
            "AWS::Route53Resolver::FirewallDomainList" => {
                self.create_r53r_firewall_domain_list(resource)
            }
            "AWS::Route53Resolver::FirewallRuleGroup" => {
                self.create_r53r_firewall_rule_group(resource)
            }
            "AWS::Route53Resolver::FirewallRuleGroupAssociation" => {
                self.create_r53r_firewall_rule_group_association(resource)
            }
            "AWS::Route53Resolver::FirewallConfig" => self.create_r53r_firewall_config(resource),
            "AWS::Route53Resolver::ResolverConfig" => self.create_r53r_resolver_config(resource),
            "AWS::Route53Resolver::ResolverDNSSECConfig" => {
                self.create_r53r_dnssec_config(resource)
            }
            "AWS::Config::ConfigurationRecorder"
            | "AWS::Config::DeliveryChannel"
            | "AWS::Config::ConfigRule"
            | "AWS::Config::ConfigurationAggregator"
            | "AWS::Config::AggregationAuthorization"
            | "AWS::Config::ConformancePack"
            | "AWS::Config::OrganizationConfigRule" => self.create_config_resource(resource),
            "AWS::ElastiCache::ParameterGroup" => self.create_ec_parameter_group(resource),
            "AWS::ElastiCache::SubnetGroup" => self.create_ec_subnet_group(resource),
            "AWS::ElastiCache::SecurityGroup" => self.create_ec_security_group(resource),
            "AWS::ElastiCache::User" => self.create_ec_user(resource),
            "AWS::ElastiCache::UserGroup" => self.create_ec_user_group(resource),
            "AWS::ElastiCache::CacheCluster" => self.create_ec_cache_cluster(resource),
            "AWS::ElastiCache::ReplicationGroup" => self.create_ec_replication_group(resource),
            "AWS::Route53::HostedZone" => self.create_route53_hosted_zone(resource),
            "AWS::Route53::RecordSet" => self.create_route53_record_set(resource),
            "AWS::Route53::HealthCheck" => self.create_route53_health_check(resource),
            "AWS::Route53::DNSSEC" => self.create_route53_dnssec(resource),
            "AWS::Route53::KeySigningKey" => self.create_route53_key_signing_key(resource),
            "AWS::CloudFront::CloudFrontOriginAccessIdentity" => {
                self.create_cf_origin_access_identity(resource)
            }
            "AWS::CloudFront::Distribution" => self.create_cf_distribution(resource),
            "AWS::CloudFront::OriginAccessControl" => {
                self.create_cf_origin_access_control(resource)
            }
            "AWS::CloudFront::PublicKey" => self.create_cf_public_key(resource),
            "AWS::CloudFront::KeyGroup" => self.create_cf_key_group(resource),
            "AWS::CloudFront::Function" => self.create_cf_function(resource),
            "AWS::CloudFront::CachePolicy" => self.create_cf_cache_policy(resource),
            "AWS::CloudFront::OriginRequestPolicy" => {
                self.create_cf_origin_request_policy(resource)
            }
            "AWS::CloudFront::ResponseHeadersPolicy" => {
                self.create_cf_response_headers_policy(resource)
            }
            "AWS::StepFunctions::StateMachine" => self.create_sfn_state_machine(resource),
            "AWS::StepFunctions::Activity" => self.create_sfn_activity(resource),
            "AWS::StepFunctions::StateMachineVersion" => self.create_sfn_version(resource),
            "AWS::StepFunctions::StateMachineAlias" => self.create_sfn_alias(resource),
            "AWS::WAFv2::WebACL" => self.create_wafv2_web_acl(resource),
            "AWS::WAFv2::IPSet" => self.create_wafv2_ip_set(resource),
            "AWS::WAFv2::RegexPatternSet" => self.create_wafv2_regex_pattern_set(resource),
            "AWS::WAFv2::RuleGroup" => self.create_wafv2_rule_group(resource),
            "AWS::WAFv2::LoggingConfiguration" => self.create_wafv2_logging_configuration(resource),
            "AWS::WAFv2::WebACLAssociation" => self.create_wafv2_web_acl_association(resource),
            "AWS::ApiGateway::RestApi" => self.create_apigw_rest_api(resource),
            "AWS::ApiGateway::Resource" => self.create_apigw_resource(resource),
            "AWS::ApiGateway::Method" => self.create_apigw_method(resource),
            "AWS::ApiGateway::Deployment" => self.create_apigw_deployment(resource),
            "AWS::ApiGateway::Stage" => self.create_apigw_stage(resource),
            "AWS::ApiGateway::Authorizer" => self.create_apigw_authorizer(resource),
            "AWS::ApiGateway::RequestValidator" => self.create_apigw_request_validator(resource),
            "AWS::ApiGateway::Model" => self.create_apigw_model(resource),
            "AWS::ApiGateway::GatewayResponse" => self.create_apigw_gateway_response(resource),
            "AWS::ApiGateway::UsagePlan" => self.create_apigw_usage_plan(resource),
            "AWS::ApiGateway::ApiKey" => self.create_apigw_api_key(resource),
            "AWS::ApiGateway::UsagePlanKey" => self.create_apigw_usage_plan_key(resource),
            "AWS::ApiGateway::DomainName" => self.create_apigw_domain_name(resource),
            "AWS::ApiGateway::BasePathMapping" => self.create_apigw_base_path_mapping(resource),
            "AWS::ApiGatewayV2::Api" => self.create_apigwv2_api(resource),
            "AWS::ApiGatewayV2::Route" => self.create_apigwv2_route(resource),
            "AWS::ApiGatewayV2::Integration" => self.create_apigwv2_integration(resource),
            "AWS::ApiGatewayV2::IntegrationResponse" => {
                self.create_apigwv2_integration_response(resource)
            }
            "AWS::ApiGatewayV2::RouteResponse" => self.create_apigwv2_route_response(resource),
            "AWS::ApiGatewayV2::Stage" => self.create_apigwv2_stage(resource),
            "AWS::ApiGatewayV2::Deployment" => self.create_apigwv2_deployment(resource),
            "AWS::ApiGatewayV2::Authorizer" => self.create_apigwv2_authorizer(resource),
            "AWS::ApiGatewayV2::DomainName" => self.create_apigwv2_domain_name(resource),
            "AWS::ApiGatewayV2::ApiMapping" => self.create_apigwv2_api_mapping(resource),
            "AWS::ApiGatewayV2::VpcLink" => self.create_apigwv2_vpc_link(resource),
            "AWS::ApiGatewayV2::Model" => self.create_apigwv2_model(resource),
            "AWS::SES::ConfigurationSet" => self.create_ses_configuration_set(resource),
            "AWS::SES::ConfigurationSetEventDestination" => {
                self.create_ses_event_destination(resource)
            }
            "AWS::SES::EmailIdentity" => self.create_ses_email_identity(resource),
            "AWS::SES::Template" => self.create_ses_template(resource),
            "AWS::SES::ContactList" => self.create_ses_contact_list(resource),
            "AWS::SES::DedicatedIpPool" => self.create_ses_dedicated_ip_pool(resource),
            "AWS::SES::ReceiptRule" => self.create_ses_receipt_rule(resource),
            "AWS::SES::ReceiptRuleSet" => self.create_ses_receipt_rule_set(resource),
            "AWS::SES::ReceiptFilter" => self.create_ses_receipt_filter(resource),
            "AWS::SES::VdmAttributes" => self.create_ses_vdm_attributes(resource),
            "AWS::SecretsManager::RotationSchedule" => {
                self.create_secrets_manager_rotation_schedule(resource)
            }
            "AWS::SecretsManager::ResourcePolicy" => {
                self.create_secrets_manager_resource_policy(resource)
            }
            "AWS::SecretsManager::SecretTargetAttachment" => {
                self.create_secrets_manager_target_attachment(resource)
            }
            "AWS::ApplicationAutoScaling::ScalableTarget" => {
                self.create_application_autoscaling_scalable_target(resource)
            }
            "AWS::ApplicationAutoScaling::ScalingPolicy" => {
                self.create_application_autoscaling_scaling_policy(resource)
            }
            "AWS::Athena::DataCatalog" => self.create_athena_data_catalog(resource),
            "AWS::Athena::NamedQuery" => self.create_athena_named_query(resource),
            "AWS::Athena::WorkGroup" => self.create_athena_work_group(resource),
            "AWS::Athena::PreparedStatement" => self.create_athena_prepared_statement(resource),
            "AWS::KinesisFirehose::DeliveryStream" => {
                self.create_firehose_delivery_stream(resource)
            }
            "AWS::Glue::Database" => self.create_glue_database(resource),
            "AWS::EKS::Cluster" => self.create_eks_cluster(resource),
            "AWS::EKS::Nodegroup" => self.create_eks_nodegroup(resource),
            "AWS::EKS::FargateProfile" => self.create_eks_fargate_profile(resource),
            "AWS::EKS::Addon" => self.create_eks_addon(resource),
            "AWS::EKS::AccessEntry" => self.create_eks_access_entry(resource),
            "AWS::EKS::IdentityProviderConfig" => {
                self.create_eks_identity_provider_config(resource)
            }
            "AWS::EKS::PodIdentityAssociation" => {
                self.create_eks_pod_identity_association(resource)
            }
            "AWS::ServiceDiscovery::HttpNamespace" => self.create_sd_http_namespace(resource),
            "AWS::ServiceDiscovery::PublicDnsNamespace" => {
                self.create_sd_public_dns_namespace(resource)
            }
            "AWS::ServiceDiscovery::PrivateDnsNamespace" => {
                self.create_sd_private_dns_namespace(resource)
            }
            "AWS::ServiceDiscovery::Service" => self.create_sd_service(resource),
            "AWS::ServiceDiscovery::Instance" => self.create_sd_instance(resource),
            "AWS::CloudFormation::Stack" => self.create_cloudformation_stack(resource),
            "AWS::Glue::Table" => self.create_glue_table(resource),
            "AWS::Glue::Partition" => self.create_glue_partition(resource),
            "AWS::CodePipeline::Pipeline" => self.create_codepipeline_pipeline(resource),
            "AWS::CodeBuild::Project" => self.create_codebuild_project(resource),
            "AWS::CodeDeploy::Application" => self.create_codedeploy_application(resource),
            "AWS::CodeDeploy::DeploymentGroup" => self.create_codedeploy_deployment_group(resource),
            "AWS::OpenSearchService::Domain" => self.create_opensearch_domain(resource),
            "AWS::Elasticsearch::Domain" => self.create_elasticsearch_domain(resource),
            "AWS::EMR::Cluster" => self.create_emr_cluster(resource),
            "AWS::SageMaker::Model" => self.create_sagemaker_model(resource),
            "AWS::SageMaker::EndpointConfig" => self.create_sagemaker_endpoint_config(resource),
            "AWS::SageMaker::Endpoint" => self.create_sagemaker_endpoint(resource),
            "AWS::SageMaker::NotebookInstance" => self.create_sagemaker_notebook_instance(resource),
            "AWS::Backup::BackupVault" => self.create_backup_vault(resource),
            "AWS::Backup::BackupPlan" => self.create_backup_plan(resource),
            "AWS::AppSync::GraphQLApi" => self.create_appsync_graphql_api(resource),
            "AWS::AppSync::DataSource" => self.create_appsync_data_source(resource),
            "AWS::AppSync::Resolver" => self.create_appsync_resolver(resource),
            "AWS::Timestream::Database" => self.create_timestream_database(resource),
            "AWS::Timestream::Table" => self.create_timestream_table(resource),
            "AWS::MWAA::Environment" => self.create_mwaa_environment(resource),
            "AWS::Amplify::App" => self.create_amplify_app(resource),
            "AWS::AppConfig::Application" => self.create_appconfig_application(resource),
            "AWS::AppConfig::Environment" => self.create_appconfig_environment(resource),
            "AWS::AppConfig::ConfigurationProfile" => {
                self.create_appconfig_configuration_profile(resource)
            }
            t if t.starts_with("Custom::") || t == "AWS::CloudFormation::CustomResource" => {
                self.create_custom_resource(resource)
            }
            other if self.strict_unknown_types => {
                // Cloud Control API path: reject a resource type fakecloud has
                // no provisioner for instead of recording a phantom resource.
                // Otherwise `GetResource`/`ListResources` would report a
                // resource whose owning service never created any backing state.
                return Err(format!(
                    "Resource type '{other}' is not supported by Cloud Control API on fakecloud."
                ));
            }
            other => {
                // No provisioner for this type. Real CloudFormation provisions
                // many resource types fakecloud doesn't model, and SAM/CDK
                // output routinely includes ones like
                // `AWS::CloudFormation::WaitConditionHandle`; failing the whole
                // stack on each would block otherwise-valid templates. Match the
                // documented contract (docs/services/cloudformation.md): accept
                // and record the resource as provisioned with no backing state.
                // Dependent operations that need real state may still fail —
                // that is the honest outcome. The physical id is the logical id
                // so `Ref` on the resource resolves to a stable value.
                tracing::warn!(
                    resource_type = %other,
                    logical_id = %resource.logical_id,
                    "CloudFormation: no provisioner for resource type; recording it as provisioned with no backing state"
                );
                Ok(ProvisionResult::new(resource.logical_id.clone()))
            }
        };

        let is_custom = resource.resource_type.starts_with("Custom::")
            || resource.resource_type == "AWS::CloudFormation::CustomResource";
        let service_token = if is_custom {
            resource
                .properties
                .get("ServiceToken")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        } else {
            None
        };

        result.map(|res| StackResource {
            logical_id: resource.logical_id.clone(),
            physical_id: res.physical_id,
            resource_type: resource.resource_type.clone(),
            status: "CREATE_COMPLETE".to_string(),
            custom_properties: service_token.is_some().then(|| resource.properties.clone()),
            service_token,
            attributes: res.attributes,
            deletion_policy: resource.deletion_policy.clone(),
            update_replace_policy: resource.update_replace_policy.clone(),
        })
    }

    /// Apply a property update to an existing stack resource. Returns
    /// `Ok(Some(updated))` when the resource type supports in-place updates
    /// (the caller swaps the resulting `StackResource` for the old one) or
    /// `Ok(None)` when the type has no update path defined (the caller
    /// leaves the existing resource alone). `Err` propagates a
    /// resource-level failure up to the stack-level UPDATE_FAILED status.
    pub fn update_resource(
        &self,
        existing: &StackResource,
        new_def: &ResourceDefinition,
    ) -> Result<Option<StackResource>, String> {
        self.ensure_stack_alive()?;
        let result = match new_def.resource_type.as_str() {
            "AWS::Lambda::Function" => Some(self.update_lambda_function(existing, new_def)?),
            "AWS::Lambda::Permission" => Some(self.update_lambda_permission(existing, new_def)?),
            "AWS::Lambda::EventSourceMapping" => {
                Some(self.update_lambda_event_source_mapping(existing, new_def)?)
            }
            "AWS::Lambda::LayerVersion" => {
                Some(self.update_lambda_layer_version(existing, new_def)?)
            }
            "AWS::Lambda::Url" => Some(self.update_lambda_url(existing, new_def)?),
            "AWS::Lambda::EventInvokeConfig" => {
                Some(self.update_lambda_event_invoke_config(existing, new_def)?)
            }
            "AWS::Batch::ConsumableResource"
            | "AWS::Batch::ServiceEnvironment"
            | "AWS::Batch::QuotaShare" => Some(self.update_batch_api_resource(existing, new_def)?),
            "AWS::Scheduler::Schedule" => Some(self.update_scheduler_schedule(existing, new_def)?),
            "AWS::Scheduler::ScheduleGroup" => {
                Some(self.update_scheduler_schedule_group(existing, new_def)?)
            }
            "AWS::IoT::TopicRule" => Some(self.update_iot_topic_rule(existing, new_def)?),
            "AWS::Lambda::Alias" => Some(self.update_lambda_alias(existing, new_def)?),
            "AWS::Lambda::Version" => Some(self.update_lambda_version(existing, new_def)?),
            "AWS::Lambda::CapacityProvider"
                if self.lambda_capacity_provider_requires_replacement(existing, new_def) =>
            {
                self.reprovision_resource(existing, new_def)?
            }
            "AWS::Lambda::CapacityProvider" => {
                Some(self.update_lambda_capacity_provider(existing, new_def)?)
            }
            "AWS::IAM::Role" => Some(self.update_iam_role(existing, new_def)?),
            "AWS::IAM::Policy" => Some(self.update_iam_inline_policy(existing, new_def)?),
            "AWS::IAM::ManagedPolicy" => Some(self.update_iam_policy(existing, new_def)?),
            // In-place update: the reprovision fallback (delete + create) would
            // wipe the user's access keys / churn the user id (User) or drop
            // out-of-band group memberships (Group). See `update_iam_user` /
            // `update_iam_group`.
            "AWS::IAM::User" => Some(self.update_iam_user(existing, new_def)?),
            "AWS::IAM::Group" => Some(self.update_iam_group(existing, new_def)?),
            // In-place update: only a new Url / Name is a different provider,
            // which the update engine classifies before getting here.
            "AWS::IAM::OIDCProvider" => Some(self.update_iam_oidc_provider(existing, new_def)?),
            "AWS::IAM::SAMLProvider" => Some(self.update_iam_saml_provider(existing, new_def)?),
            "AWS::ApiGateway::RestApi" => Some(self.update_apigw_rest_api(existing, new_def)?),
            "AWS::ApiGateway::Resource" => Some(self.update_apigw_resource(existing, new_def)?),
            "AWS::ApiGateway::Method" => Some(self.update_apigw_method(existing, new_def)?),
            "AWS::ApiGateway::Deployment" => Some(self.update_apigw_deployment(existing, new_def)?),
            "AWS::ApiGateway::Stage" => Some(self.update_apigw_stage(existing, new_def)?),
            "AWS::ApiGateway::Authorizer" => Some(self.update_apigw_authorizer(existing, new_def)?),
            "AWS::ApiGateway::RequestValidator" => {
                Some(self.update_apigw_request_validator(existing, new_def)?)
            }
            "AWS::ApiGateway::Model" => Some(self.update_apigw_model(existing, new_def)?),
            "AWS::ApiGateway::GatewayResponse" => {
                Some(self.update_apigw_gateway_response(existing, new_def)?)
            }
            "AWS::ApiGateway::UsagePlan" => Some(self.update_apigw_usage_plan(existing, new_def)?),
            "AWS::ApiGateway::ApiKey" => Some(self.update_apigw_api_key(existing, new_def)?),
            "AWS::ApiGateway::UsagePlanKey" => {
                Some(self.update_apigw_usage_plan_key(existing, new_def)?)
            }
            "AWS::ApiGateway::DomainName" => {
                Some(self.update_apigw_domain_name(existing, new_def)?)
            }
            "AWS::ApiGateway::BasePathMapping" => {
                Some(self.update_apigw_base_path_mapping(existing, new_def)?)
            }
            "AWS::ApiGatewayV2::Api" => Some(self.update_apigwv2_api(existing, new_def)?),
            "AWS::ApiGatewayV2::Route" => Some(self.update_apigwv2_route(existing, new_def)?),
            "AWS::ApiGatewayV2::Integration" => {
                Some(self.update_apigwv2_integration(existing, new_def)?)
            }
            "AWS::ApiGatewayV2::IntegrationResponse" => {
                Some(self.update_apigwv2_integration_response(existing, new_def)?)
            }
            "AWS::ApiGatewayV2::RouteResponse" => {
                Some(self.update_apigwv2_route_response(existing, new_def)?)
            }
            "AWS::ApiGatewayV2::Stage" => Some(self.update_apigwv2_stage(existing, new_def)?),
            "AWS::ApiGatewayV2::Deployment" => {
                Some(self.update_apigwv2_deployment(existing, new_def)?)
            }
            "AWS::ApiGatewayV2::Authorizer" => {
                Some(self.update_apigwv2_authorizer(existing, new_def)?)
            }
            "AWS::ApiGatewayV2::DomainName" => {
                Some(self.update_apigwv2_domain_name(existing, new_def)?)
            }
            "AWS::ApiGatewayV2::ApiMapping" => {
                Some(self.update_apigwv2_api_mapping(existing, new_def)?)
            }
            "AWS::ApiGatewayV2::VpcLink" => Some(self.update_apigwv2_vpc_link(existing, new_def)?),
            "AWS::ApiGatewayV2::Model" => Some(self.update_apigwv2_model(existing, new_def)?),
            "AWS::ECS::Cluster" => Some(self.update_ecs_cluster(existing, new_def)?),
            "AWS::ECS::Service" => Some(self.update_ecs_service(existing, new_def)?),
            "AWS::ECS::TaskDefinition" => Some(self.update_ecs_task_definition(existing, new_def)?),
            "AWS::ECS::CapacityProvider" => {
                Some(self.update_ecs_capacity_provider(existing, new_def)?)
            }
            "AWS::ECR::Repository" => Some(self.update_ecr_repository(existing, new_def)?),
            "AWS::ECR::RepositoryPolicy" => {
                Some(self.update_ecr_repository_policy(existing, new_def)?)
            }
            "AWS::ECR::LifecyclePolicy" => {
                Some(self.update_ecr_lifecycle_policy(existing, new_def)?)
            }
            "AWS::ECR::RegistryPolicy" => Some(self.update_ecr_registry_policy(existing, new_def)?),
            "AWS::ECR::ReplicationConfiguration" => {
                Some(self.update_ecr_replication_configuration(existing, new_def)?)
            }
            "AWS::ECR::RegistryScanningConfiguration" => {
                Some(self.update_ecr_registry_scanning_configuration(existing, new_def)?)
            }
            "AWS::ECR::PullThroughCacheRule" => {
                Some(self.update_ecr_pull_through_cache_rule(existing, new_def)?)
            }
            "AWS::KMS::Key" => Some(self.update_kms_key(existing, new_def)?),
            "AWS::KMS::ReplicaKey" => Some(self.update_kms_replica_key(existing, new_def)?),
            "AWS::KMS::Alias" => Some(self.update_kms_alias(existing, new_def)?),
            "AWS::ElasticLoadBalancingV2::LoadBalancer" => {
                Some(self.update_elbv2_load_balancer(existing, new_def)?)
            }
            "AWS::ElasticLoadBalancingV2::TargetGroup" => {
                Some(self.update_elbv2_target_group(existing, new_def)?)
            }
            "AWS::ElasticLoadBalancingV2::Listener" => {
                Some(self.update_elbv2_listener(existing, new_def)?)
            }
            "AWS::ElasticLoadBalancingV2::ListenerRule" => {
                Some(self.update_elbv2_listener_rule(existing, new_def)?)
            }
            "AWS::ElasticLoadBalancingV2::ListenerCertificate" => {
                Some(self.update_elbv2_listener_certificate(existing, new_def)?)
            }
            "AWS::ElasticLoadBalancingV2::TrustStore" => {
                Some(self.update_elbv2_trust_store(existing, new_def)?)
            }
            "AWS::CloudWatch::Alarm" => Some(self.update_cloudwatch_alarm(existing, new_def)?),
            "AWS::CloudWatch::Dashboard" => {
                Some(self.update_cloudwatch_dashboard(existing, new_def)?)
            }
            "AWS::StepFunctions::StateMachine" => {
                Some(self.update_sfn_state_machine(existing, new_def)?)
            }
            "AWS::SQS::Queue" => Some(self.update_sqs_queue(existing, new_def)?),
            "AWS::SQS::QueuePolicy" => Some(self.update_sqs_queue_policy(existing, new_def)?),
            "AWS::SNS::Topic" => Some(self.update_sns_topic(existing, new_def)?),
            "AWS::SNS::TopicPolicy" => Some(self.update_sns_topic_policy(existing, new_def)?),
            "AWS::SNS::Subscription" => Some(self.update_sns_subscription(existing, new_def)?),
            "AWS::SSM::Parameter" => Some(self.update_ssm_parameter(existing, new_def)?),
            "AWS::Logs::LogGroup" => Some(self.update_log_group(existing, new_def)?),
            "AWS::Kinesis::Stream" => Some(self.update_kinesis_stream(existing, new_def)?),
            "AWS::Events::Rule" => Some(self.update_eventbridge_rule(existing, new_def)?),
            "AWS::DynamoDB::Table" => Some(self.update_dynamodb_table(existing, new_def)?),
            "AWS::DynamoDB::GlobalTable" => {
                Some(self.update_dynamodb_global_table(existing, new_def)?)
            }
            "AWS::SecretsManager::Secret" => {
                Some(self.update_secrets_manager_secret(existing, new_def)?)
            }
            "AWS::Cognito::UserPool" => Some(self.update_cognito_user_pool(existing, new_def)?),
            "AWS::Cognito::UserPoolClient" => {
                Some(self.update_cognito_user_pool_client(existing, new_def)?)
            }
            // In-place update: reprovision would mint a new `<region>:<uuid>`
            // pool id and cascade-drop the pool's role attachment.
            "AWS::Cognito::IdentityPool" => {
                Some(self.update_cognito_identity_pool(existing, new_def)?)
            }
            "AWS::RDS::DBInstance" => Some(self.update_rds_db_instance(existing, new_def)?),
            "AWS::S3::Bucket" => Some(self.update_s3_bucket(existing, new_def)?),
            "AWS::S3::BucketPolicy" => Some(self.update_s3_bucket_policy(existing, new_def)?),
            "AWS::Pipes::Pipe" => Some(self.update_pipes_pipe(existing, new_def)?),
            "AWS::CodeArtifact::Domain" => {
                Some(self.update_codeartifact_domain(existing, new_def)?)
            }
            "AWS::CodeArtifact::Repository" => {
                Some(self.update_codeartifact_repository(existing, new_def)?)
            }
            "AWS::AmazonMQ::Broker" => Some(self.update_mq_broker(existing, new_def)?),
            "AWS::AmazonMQ::Configuration" => {
                Some(self.update_mq_configuration(existing, new_def)?)
            }
            "AWS::AmazonMQ::ConfigurationAssociation" => {
                Some(self.create_mq_configuration_association(new_def)?)
            }
            "AWS::MSK::Cluster" => Some(self.update_msk_cluster(existing, new_def)?),
            "AWS::MSK::ServerlessCluster" => Some(self.update_msk_cluster(existing, new_def)?),
            "AWS::MSK::Configuration" => Some(self.update_msk_configuration(existing, new_def)?),
            "AWS::MSK::ClusterPolicy" => Some(self.update_msk_cluster_policy(existing, new_def)?),
            "AWS::MSK::BatchScramSecret" => {
                Some(self.update_msk_batch_scram_secret(existing, new_def)?)
            }
            "AWS::MSK::VpcConnection" => Some(self.update_msk_vpc_connection(existing, new_def)?),
            "AWS::MSK::Replicator" => Some(self.update_msk_replicator(existing, new_def)?),
            "AWS::KinesisAnalyticsV2::Application" => {
                Some(self.update_ka2_application(existing, new_def)?)
            }
            "AWS::KinesisAnalyticsV2::ApplicationOutput" => {
                Some(self.update_ka2_application_output(existing, new_def)?)
            }
            "AWS::KinesisAnalyticsV2::ApplicationReferenceDataSource" => {
                Some(self.update_ka2_reference_data_source(existing, new_def)?)
            }
            "AWS::KinesisAnalyticsV2::ApplicationCloudWatchLoggingOption" => {
                Some(self.update_ka2_cloudwatch_logging_option(existing, new_def)?)
            }
            "AWS::CodeCommit::Repository" => {
                Some(self.update_codecommit_repository(existing, new_def)?)
            }
            "AWS::EFS::FileSystem" => Some(self.update_efs_file_system(existing, new_def)?),
            "AWS::EFS::MountTarget" => Some(self.update_efs_mount_target(existing, new_def)?),
            "AWS::EFS::AccessPoint" => Some(self.update_efs_access_point(existing, new_def)?),
            "AWS::ElasticBeanstalk::Application" => {
                Some(self.update_eb_application(existing, new_def)?)
            }
            "AWS::ElasticBeanstalk::ApplicationVersion" => {
                Some(self.update_eb_application_version(existing, new_def)?)
            }
            "AWS::ElasticBeanstalk::Environment" => {
                Some(self.update_eb_environment(existing, new_def)?)
            }
            "AWS::ElasticBeanstalk::ConfigurationTemplate" => {
                Some(self.update_eb_configuration_template(existing, new_def)?)
            }
            // Stateful / container-backed types. These MUST update in place:
            // the reprovision fallback (delete + create) would tear down the
            // backing Redis/Aurora/Redshift/OpenSearch/DocDB/Neptune/EC2
            // resource and wipe its data on an otherwise-benign property or tag
            // change. Each arm applies the mutable properties through the
            // owning service's real modify path and preserves the physical id.
            "AWS::ElastiCache::CacheCluster" => {
                Some(self.update_ec_cache_cluster(existing, new_def)?)
            }
            "AWS::ElastiCache::ReplicationGroup" => {
                Some(self.update_ec_replication_group(existing, new_def)?)
            }
            "AWS::RDS::DBCluster" => Some(self.update_rds_db_cluster(existing, new_def)?),
            "AWS::Redshift::Cluster" => Some(self.update_redshift_cluster(existing, new_def)?),
            "AWS::OpenSearchService::Domain" => {
                Some(self.update_opensearch_domain(existing, new_def)?)
            }
            "AWS::Elasticsearch::Domain" => {
                Some(self.update_elasticsearch_domain(existing, new_def)?)
            }
            "AWS::DocDB::DBCluster" => Some(self.update_docdb_cluster(existing, new_def)?),
            "AWS::Neptune::DBCluster" => Some(self.update_neptune_cluster(existing, new_def)?),
            "AWS::EC2::Instance" => Some(self.update_ec2_instance(existing, new_def)?),
            // A new template version, made the default, keeps the template id
            // every launch references.
            "AWS::EC2::LaunchTemplate" => Some(self.update_ec2_launch_template(existing, new_def)?),
            // Stateful catalog/timeseries types: an in-place update preserves
            // the contained data (Glue tables/partitions, Timestream records)
            // that a reprovision (delete+create) would silently wipe.
            "AWS::Glue::Database" => Some(self.update_glue_database(existing, new_def)?),
            "AWS::Glue::Table" => Some(self.update_glue_table(existing, new_def)?),
            "AWS::Timestream::Database" => {
                Some(self.update_timestream_database(existing, new_def)?)
            }
            "AWS::Timestream::Table" => Some(self.update_timestream_table(existing, new_def)?),
            // In-place updates: reprovision cascade-drops the app's deployment
            // groups / churns the deploymentGroupId / resets the ElastiCache
            // user membership + user-group back-references.
            "AWS::CodeDeploy::Application" => {
                Some(self.update_codedeploy_application(existing, new_def)?)
            }
            "AWS::CodeDeploy::DeploymentGroup" => {
                Some(self.update_codedeploy_deployment_group(existing, new_def)?)
            }
            "AWS::ElastiCache::User" => Some(self.update_ec_user(existing, new_def)?),
            "AWS::ElastiCache::UserGroup" => Some(self.update_ec_user_group(existing, new_def)?),
            // Auto Scaling Group: mutate the stored group in place and reconcile
            // instances BY DELTA (see `update_autoscaling_group`) so a benign
            // capacity/tag/health-check change does not terminate + relaunch
            // every instance (churning ids/IPs, breaking ELB registrations).
            "AWS::AutoScaling::AutoScalingGroup" => {
                Some(self.update_autoscaling_group(existing, new_def)?)
            }
            // Control-plane records. The reprovision fallback (delete + create)
            // would mint a new physical id / ARN and, for the container-scoped
            // deletes, drop contained state (Backup vault recovery points, an
            // EMR cluster's steps, an Amplify app's branches). Each arm mutates
            // the owning service's stored record in place and keeps the physical
            // id + contained data.
            "AWS::EMR::Cluster" => Some(self.update_emr_cluster(existing, new_def)?),
            "AWS::EKS::Cluster" => Some(self.update_eks_cluster(existing, new_def)?),
            "AWS::EKS::Nodegroup" => Some(self.update_eks_nodegroup(existing, new_def)?),
            "AWS::EKS::FargateProfile" => Some(self.update_eks_fargate_profile(existing, new_def)?),
            "AWS::EKS::Addon" => Some(self.update_eks_addon(existing, new_def)?),
            "AWS::EKS::AccessEntry" => Some(self.update_eks_access_entry(existing, new_def)?),
            "AWS::EKS::IdentityProviderConfig" => {
                Some(self.update_eks_identity_provider_config(existing, new_def)?)
            }
            "AWS::EKS::PodIdentityAssociation" => {
                Some(self.update_eks_pod_identity_association(existing, new_def)?)
            }
            "AWS::SageMaker::Model" => Some(self.update_sagemaker_model(existing, new_def)?),
            "AWS::SageMaker::EndpointConfig" => {
                Some(self.update_sagemaker_endpoint_config(existing, new_def)?)
            }
            "AWS::SageMaker::Endpoint" => Some(self.update_sagemaker_endpoint(existing, new_def)?),
            "AWS::SageMaker::NotebookInstance" => {
                Some(self.update_sagemaker_notebook_instance(existing, new_def)?)
            }
            "AWS::AppSync::GraphQLApi" => Some(self.update_appsync_graphql_api(existing, new_def)?),
            "AWS::AppSync::DataSource" => Some(self.update_appsync_data_source(existing, new_def)?),
            "AWS::AppSync::Resolver" => Some(self.update_appsync_resolver(existing, new_def)?),
            "AWS::Athena::DataCatalog" => Some(self.update_athena_data_catalog(existing, new_def)?),
            "AWS::Athena::NamedQuery" => Some(self.update_athena_named_query(existing, new_def)?),
            "AWS::Athena::WorkGroup" => Some(self.update_athena_work_group(existing, new_def)?),
            "AWS::Athena::PreparedStatement" => {
                Some(self.update_athena_prepared_statement(existing, new_def)?)
            }
            "AWS::MWAA::Environment" => Some(self.update_mwaa_environment(existing, new_def)?),
            "AWS::Amplify::App" => Some(self.update_amplify_app(existing, new_def)?),
            "AWS::KinesisFirehose::DeliveryStream" => {
                Some(self.update_firehose_delivery_stream(existing, new_def)?)
            }
            "AWS::Backup::BackupVault" => Some(self.update_backup_vault(existing, new_def)?),
            // In-place update: reprovision would mint a new BackupPlanId and
            // drop the plan's version history + selections.
            "AWS::Backup::BackupPlan" => Some(self.update_backup_plan(existing, new_def)?),
            // In-place update: reprovision would churn the CA arn, regenerate the
            // key + CSR, drop the installed cert + issued certs, and revert an
            // activated CA to PENDING_CERTIFICATE (catastrophic data loss).
            "AWS::ACMPCA::CertificateAuthority" => {
                Some(self.update_acmpca_certificate_authority(existing, new_def)?)
            }
            // In-place updates: reprovision would churn the random app/env/
            // profile id and cascade-drop the nested environments, profiles,
            // hosted configuration versions and deployment history.
            "AWS::AppConfig::Application" => {
                Some(self.update_appconfig_application(existing, new_def)?)
            }
            "AWS::AppConfig::Environment" => {
                Some(self.update_appconfig_environment(existing, new_def)?)
            }
            "AWS::AppConfig::ConfigurationProfile" => {
                Some(self.update_appconfig_configuration_profile(existing, new_def)?)
            }
            // In-place comment update: reprovision would churn the zone id + name
            // servers and wipe every record set stored inside the zone. Name is
            // immutable, so a name change still falls back to replacement.
            "AWS::Route53::HostedZone" => Some(self.update_route53_hosted_zone(existing, new_def)?),
            // In-place update: reprovision would churn the random HealthCheckId,
            // dangling every RecordSet that references it for failover routing.
            "AWS::Route53::HealthCheck" => {
                Some(self.update_route53_health_check(existing, new_def)?)
            }
            // In-place updates: reprovision would churn the random rslvr-* id,
            // dangling sibling associations / rules that reference it.
            "AWS::Route53Resolver::ResolverEndpoint" => {
                Some(self.update_r53r_resolver_endpoint(existing, new_def)?)
            }
            "AWS::Route53Resolver::ResolverRule" => {
                Some(self.update_r53r_resolver_rule(existing, new_def)?)
            }
            "AWS::Route53Resolver::FirewallDomainList" => {
                Some(self.update_r53r_firewall_domain_list(existing, new_def)?)
            }
            "AWS::Route53Resolver::ResolverQueryLoggingConfig" => {
                Some(self.update_r53r_query_log_config(existing, new_def)?)
            }
            "AWS::Route53Resolver::FirewallRuleGroup" => {
                Some(self.update_r53r_firewall_rule_group(existing, new_def)?)
            }
            // In-place updates: reprovision would churn the ns-/srv- id and drop
            // a namespace's services / a service's registered instances.
            "AWS::ServiceDiscovery::HttpNamespace"
            | "AWS::ServiceDiscovery::PublicDnsNamespace"
            | "AWS::ServiceDiscovery::PrivateDnsNamespace" => {
                Some(self.update_sd_namespace(existing, new_def)?)
            }
            "AWS::ServiceDiscovery::Service" => Some(self.update_sd_service(existing, new_def)?),
            // In-place updates: reprovision would mint a new ARN/Id, dangling
            // WebACL rules, WebACLAssociation and CloudFront WebACLId references.
            "AWS::WAFv2::WebACL" => Some(self.update_wafv2_web_acl(existing, new_def)?),
            "AWS::WAFv2::IPSet" => Some(self.update_wafv2_ip_set(existing, new_def)?),
            "AWS::WAFv2::RegexPatternSet" => {
                Some(self.update_wafv2_regex_pattern_set(existing, new_def)?)
            }
            "AWS::WAFv2::RuleGroup" => Some(self.update_wafv2_rule_group(existing, new_def)?),
            // In-place updates: reprovision churns the random org id (breaking
            // every Ref/attachment) and, for Account, mints a whole new member
            // account while closing the old one.
            "AWS::Organizations::OrganizationalUnit" => {
                Some(self.update_organization_unit(existing, new_def)?)
            }
            "AWS::Organizations::Account" => {
                Some(self.update_organization_account(existing, new_def)?)
            }
            "AWS::Organizations::Policy" => {
                Some(self.update_organization_policy(existing, new_def)?)
            }
            // In-place update: reprovision would mint a new distribution id +
            // domain + ARN, breaking Ref/GetAtt DomainName and Route53 aliases.
            "AWS::CloudFront::Distribution" => {
                Some(self.update_cf_distribution(existing, new_def)?)
            }
            // In-place updates: reprovision would churn the random policy id that
            // a Distribution stores as DefaultCacheBehavior.*PolicyId.
            "AWS::CloudFront::CachePolicy" => Some(self.update_cf_cache_policy(existing, new_def)?),
            "AWS::CloudFront::OriginRequestPolicy" => {
                Some(self.update_cf_origin_request_policy(existing, new_def)?)
            }
            "AWS::CloudFront::ResponseHeadersPolicy" => {
                Some(self.update_cf_response_headers_policy(existing, new_def)?)
            }
            // In-place updates: reprovision would churn the random id these
            // types mint, dangling a Distribution's TrustedKeyGroups /
            // FunctionAssociations / OAC reference or a KeyGroup's key-id list.
            "AWS::CloudFront::OriginAccessControl" => {
                Some(self.update_cf_origin_access_control(existing, new_def)?)
            }
            "AWS::CloudFront::PublicKey" => Some(self.update_cf_public_key(existing, new_def)?),
            "AWS::CloudFront::KeyGroup" => Some(self.update_cf_key_group(existing, new_def)?),
            "AWS::CloudFront::Function" => Some(self.update_cf_function(existing, new_def)?),
            // In-place updates: reprovision would churn the vpc-/subnet-/rtb- id
            // and orphan every child/sibling that references it (subnets, SGs,
            // route tables, routes, associations, instances, ENIs).
            "AWS::EC2::EIP" => Some(self.update_ec2_eip(existing, new_def)?),
            "AWS::EC2::NatGateway" => Some(self.update_ec2_nat_gateway(existing, new_def)?),
            "AWS::EC2::VPC" => Some(self.update_ec2_vpc(existing, new_def)?),
            "AWS::EC2::Subnet" => Some(self.update_ec2_subnet(existing, new_def)?),
            "AWS::EC2::RouteTable" => Some(self.update_ec2_route_table(existing, new_def)?),
            "AWS::EC2::SecurityGroup" => Some(self.update_ec2_security_group(existing, new_def)?),
            "AWS::EC2::InternetGateway" => {
                Some(self.update_ec2_internet_gateway(existing, new_def)?)
            }
            // No dedicated in-place arm for this type, and the change is not a
            // replacement (those never get here): re-provision under the same
            // name so the stored resource reflects the update. See
            // `reprovision_resource`.
            _ => self.reprovision_resource(existing, new_def)?,
        };

        Ok(result.map(|res| StackResource {
            logical_id: existing.logical_id.clone(),
            physical_id: res.physical_id,
            resource_type: existing.resource_type.clone(),
            status: "UPDATE_COMPLETE".to_string(),
            service_token: existing.service_token.clone(),
            attributes: res.attributes,
            // Carry the new template's policies onto the updated record.
            deletion_policy: new_def.deletion_policy.clone(),
            update_replace_policy: new_def.update_replace_policy.clone(),
            custom_properties: existing.custom_properties.clone(),
        }))
    }

    /// Stand-in for an in-place update of a type with no `update_*` arm, or of a
    /// resource that has gone missing: delete the backing record and create it
    /// again from the new definition, through the same write-through path
    /// `create_resource` uses. An emulator detail, not CloudFormation's
    /// replacement: changes of create-only properties are classified by
    /// `replacement` and never get here, the old resource's name is kept, and
    /// `UpdateReplacePolicy` does not apply since nothing is being replaced.
    ///
    /// Genuinely-unmodeled types (no backing state) have a no-op delete and a
    /// create that records `physical_id == logical_id`, and still yield
    /// `Some(..)` so the update is recorded rather than a silent no-op.
    fn reprovision_resource(
        &self,
        existing: &StackResource,
        new_def: &ResourceDefinition,
    ) -> Result<Option<ProvisionResult>, String> {
        self.delete_resource(existing)?;
        let created = self
            .with_existing_name(existing, || self.create_resource(new_def))
            .inspect_err(|_| {
                self.reprovision_losses
                    .lock()
                    .insert(existing.logical_id.clone());
            })?;
        Ok(Some(ProvisionResult {
            physical_id: created.physical_id,
            attributes: created.attributes,
        }))
    }

    /// Whether the last failed update of `logical_id` was a re-provision that
    /// deleted the resource before failing. Clears the mark.
    pub(crate) fn take_reprovision_loss(&self, logical_id: &str) -> bool {
        self.reprovision_losses.lock().remove(logical_id)
    }

    /// Resolve a `Fn::GetAtt` against a previously provisioned resource.
    /// Returns the attribute value as a string, or `None` if the resource
    /// type doesn't expose that attribute (caller falls back to a placeholder
    /// so multi-pass provisioning can retry).
    ///
    /// The lookup first checks attributes captured at create time on the
    /// `StackResource`, then falls back to live service-state queries for
    /// the well-known attribute names of each resource type. This means
    /// attributes that change after creation (e.g. Lambda `FunctionUrl`)
    /// resolve correctly even when the URL was added in a separate pass.
    pub fn get_att(&self, resource: &StackResource, attribute: &str) -> Option<String> {
        // Amazon MQ broker endpoint / IP attributes are the ONE captured set that
        // legitimately goes stale: at create time the backing container is not up
        // yet, so they are the cosmetic `*.amazonaws.com` synthesis, but they
        // become the REAL bound `tcp://127.0.0.1:<port>` once the container
        // settles. Resolve them LIVE so CFN GetAtt / outputs match what the direct
        // DescribeBroker returns rather than serving the frozen cosmetic values.
        const MQ_BROKER_LIVE_ATTRS: &[&str] = &[
            "IpAddresses",
            "OpenWireEndpoints",
            "AmqpEndpoints",
            "StompEndpoints",
            "MqttEndpoints",
            "WssEndpoints",
        ];
        if resource.resource_type == "AWS::AmazonMQ::Broker"
            && MQ_BROKER_LIVE_ATTRS.contains(&attribute)
        {
            if let Some(v) = self.get_att_mq_broker(&resource.physical_id, attribute) {
                return Some(v);
            }
        }
        // Same for RDS endpoints: a container-backed instance's address and
        // port are only known once the container is up, and a stack update
        // can move a cluster's port.
        match resource.resource_type.as_str() {
            "AWS::RDS::DBInstance" => {
                if let Some(v) = self.get_att_rds_db_instance(&resource.physical_id, attribute) {
                    return Some(v);
                }
            }
            "AWS::RDS::DBCluster" => {
                if let Some(v) = self.get_att_rds_db_cluster(&resource.physical_id, attribute) {
                    return Some(v);
                }
            }
            _ => {}
        }
        // Captured attributes are the source of truth — they were computed
        // at create time and never go stale for the resources we ship today.
        if let Some(v) = resource.attributes.get(attribute) {
            return Some(v.clone());
        }
        // Live-state fallback for attributes that aren't pre-captured. This
        // is the extension point for future provisioners.
        match resource.resource_type.as_str() {
            "AWS::S3::Bucket" => self.get_att_s3_bucket(&resource.physical_id, attribute),
            "AWS::Lambda::Function" => {
                self.get_att_lambda_function(&resource.physical_id, attribute)
            }
            "AWS::Lambda::CapacityProvider" => {
                self.get_att_lambda_capacity_provider(&resource.physical_id, attribute)
            }
            "AWS::IAM::Role" => self.get_att_iam_role(&resource.physical_id, attribute),
            "AWS::SQS::Queue" => self.get_att_sqs_queue(&resource.physical_id, attribute),
            "AWS::SNS::Topic" => self.get_att_sns_topic(&resource.physical_id, attribute),
            "AWS::DynamoDB::Table" | "AWS::DynamoDB::GlobalTable" => {
                self.get_att_dynamodb_table(&resource.physical_id, attribute)
            }
            "AWS::KMS::Key" => self.get_att_kms_key(&resource.physical_id, attribute),
            "AWS::SecretsManager::Secret" => {
                self.get_att_secrets_manager_secret(&resource.physical_id, attribute)
            }
            "AWS::CloudFront::Distribution" => {
                self.get_att_cf_distribution(&resource.physical_id, attribute)
            }
            "AWS::ECS::Cluster" => self.get_att_ecs_cluster(&resource.physical_id, attribute),
            "AWS::ECS::Service" => self.get_att_ecs_service(&resource.physical_id, attribute),
            "AWS::EC2::VPC"
            | "AWS::EC2::Subnet"
            | "AWS::EC2::SecurityGroup"
            | "AWS::EC2::InternetGateway"
            | "AWS::EC2::Instance"
            | "AWS::EC2::RouteTable"
            | "AWS::EC2::Volume"
            | "AWS::EC2::LaunchTemplate" => self.get_att_ec2(resource, attribute),
            "AWS::ECS::CapacityProvider" => {
                self.get_att_ecs_capacity_provider(&resource.physical_id, attribute)
            }
            "AWS::ECR::Repository" => self.get_att_ecr_repository(&resource.physical_id, attribute),
            "AWS::Redshift::Cluster" => {
                self.get_att_redshift_cluster(&resource.physical_id, attribute)
            }
            "AWS::DocDB::DBCluster" => self.get_att_docdb_cluster(&resource.physical_id, attribute),
            "AWS::Neptune::DBCluster" => {
                self.get_att_neptune_cluster(&resource.physical_id, attribute)
            }
            "AWS::ElasticLoadBalancingV2::LoadBalancer" => {
                self.get_att_elbv2_load_balancer(&resource.physical_id, attribute)
            }
            "AWS::ElasticLoadBalancingV2::TargetGroup" => {
                self.get_att_elbv2_target_group(&resource.physical_id, attribute)
            }
            "AWS::ElasticLoadBalancingV2::Listener" => {
                self.get_att_elbv2_listener(&resource.physical_id, attribute)
            }
            "AWS::ElasticLoadBalancingV2::ListenerRule" => {
                self.get_att_elbv2_listener_rule(&resource.physical_id, attribute)
            }
            "AWS::ElasticLoadBalancingV2::TrustStore" => {
                self.get_att_elbv2_trust_store(&resource.physical_id, attribute)
            }
            "AWS::WAFv2::WebACL" => self.get_att_wafv2_web_acl(&resource.physical_id, attribute),
            "AWS::WAFv2::IPSet" => self.get_att_wafv2_ip_set(&resource.physical_id, attribute),
            "AWS::WAFv2::RegexPatternSet" => {
                self.get_att_wafv2_regex_pattern_set(&resource.physical_id, attribute)
            }
            "AWS::WAFv2::RuleGroup" => {
                self.get_att_wafv2_rule_group(&resource.physical_id, attribute)
            }
            "AWS::SES::ConfigurationSet" => {
                self.get_att_ses_configuration_set(&resource.physical_id, attribute)
            }
            "AWS::SES::EmailIdentity" => {
                self.get_att_ses_email_identity(&resource.physical_id, attribute)
            }
            "AWS::SES::Template" => self.get_att_ses_template(&resource.physical_id, attribute),
            "AWS::SES::ContactList" => {
                self.get_att_ses_contact_list(&resource.physical_id, attribute)
            }
            "AWS::SES::DedicatedIpPool" => {
                self.get_att_ses_dedicated_ip_pool(&resource.physical_id, attribute)
            }
            "AWS::SES::ReceiptRuleSet" => {
                self.get_att_ses_receipt_rule_set(&resource.physical_id, attribute)
            }
            "AWS::Athena::DataCatalog" => {
                self.get_att_athena_data_catalog(&resource.physical_id, attribute)
            }
            "AWS::Athena::NamedQuery" => {
                self.get_att_athena_named_query(&resource.physical_id, attribute)
            }
            "AWS::Athena::WorkGroup" => {
                self.get_att_athena_work_group(&resource.physical_id, attribute)
            }
            "AWS::Athena::PreparedStatement" => {
                self.get_att_athena_prepared_statement(&resource.physical_id, attribute)
            }
            "AWS::CloudFormation::Stack" => {
                self.get_att_cloudformation_stack(&resource.physical_id, attribute)
            }
            "AWS::Pipes::Pipe" => self.get_att_pipes_pipe(&resource.physical_id, attribute),
            "AWS::CodeArtifact::Domain" => {
                self.get_att_codeartifact_domain(&resource.physical_id, attribute)
            }
            "AWS::CodeArtifact::Repository" => {
                self.get_att_codeartifact_repository(&resource.physical_id, attribute)
            }
            "AWS::AmazonMQ::Broker" => self.get_att_mq_broker(&resource.physical_id, attribute),
            "AWS::AmazonMQ::Configuration" => {
                self.get_att_mq_configuration(&resource.physical_id, attribute)
            }
            "AWS::MSK::Cluster" | "AWS::MSK::ServerlessCluster" => {
                self.get_att_msk_cluster(&resource.physical_id, attribute)
            }
            "AWS::MSK::Configuration" => {
                self.get_att_msk_configuration(&resource.physical_id, attribute)
            }
            "AWS::MSK::ClusterPolicy" => {
                self.get_att_msk_cluster_policy(&resource.physical_id, attribute)
            }
            "AWS::MSK::VpcConnection" => {
                self.get_att_msk_vpc_connection(&resource.physical_id, attribute)
            }
            "AWS::MSK::Replicator" => self.get_att_msk_replicator(&resource.physical_id, attribute),
            "AWS::CodeCommit::Repository" => {
                self.get_att_codecommit_repository(&resource.physical_id, attribute)
            }
            "AWS::EFS::FileSystem" => {
                self.get_att_efs_file_system(&resource.physical_id, attribute)
            }
            "AWS::EFS::MountTarget" => {
                self.get_att_efs_mount_target(&resource.physical_id, attribute)
            }
            "AWS::EFS::AccessPoint" => {
                self.get_att_efs_access_point(&resource.physical_id, attribute)
            }
            "AWS::ElasticBeanstalk::Environment" => {
                self.get_att_eb_environment(&resource.physical_id, attribute)
            }
            "AWS::EKS::Cluster" => self.get_att_eks_cluster(&resource.physical_id, attribute),
            "AWS::EKS::Nodegroup" => self.get_att_eks_nodegroup(&resource.physical_id, attribute),
            "AWS::EKS::FargateProfile" => {
                self.get_att_eks_fargate_profile(&resource.physical_id, attribute)
            }
            "AWS::EKS::Addon" => self.get_att_eks_addon(&resource.physical_id, attribute),
            "AWS::EKS::AccessEntry" => {
                self.get_att_eks_access_entry(&resource.physical_id, attribute)
            }
            "AWS::EKS::IdentityProviderConfig" => {
                self.get_att_eks_identity_provider_config(&resource.physical_id, attribute)
            }
            "AWS::EKS::PodIdentityAssociation" => {
                self.get_att_eks_pod_identity_association(&resource.physical_id, attribute)
            }
            "AWS::ServiceDiscovery::HttpNamespace"
            | "AWS::ServiceDiscovery::PublicDnsNamespace"
            | "AWS::ServiceDiscovery::PrivateDnsNamespace" => {
                self.get_att_sd_namespace(&resource.physical_id, attribute)
            }
            "AWS::ServiceDiscovery::Service" => {
                self.get_att_sd_service(&resource.physical_id, attribute)
            }
            "AWS::CodePipeline::Pipeline" => {
                self.get_att_codepipeline_pipeline(&resource.physical_id, attribute)
            }
            "AWS::CodeBuild::Project" => {
                self.get_att_codebuild_project(&resource.physical_id, attribute)
            }
            "AWS::CodeDeploy::DeploymentGroup" => {
                self.get_att_codedeploy_deployment_group(&resource.physical_id, attribute)
            }
            "AWS::OpenSearchService::Domain" | "AWS::Elasticsearch::Domain" => {
                self.get_att_opensearch_domain(&resource.physical_id, attribute)
            }
            "AWS::EMR::Cluster" => self.get_att_emr_cluster(&resource.physical_id, attribute),
            "AWS::SageMaker::Model" => {
                self.get_att_sagemaker_resource("Model", &resource.physical_id, attribute)
            }
            "AWS::SageMaker::EndpointConfig" => {
                self.get_att_sagemaker_resource("EndpointConfig", &resource.physical_id, attribute)
            }
            "AWS::SageMaker::Endpoint" => {
                self.get_att_sagemaker_resource("Endpoint", &resource.physical_id, attribute)
            }
            "AWS::SageMaker::NotebookInstance" => self.get_att_sagemaker_resource(
                "NotebookInstance",
                &resource.physical_id,
                attribute,
            ),
            "AWS::Backup::BackupVault" => {
                self.get_att_backup_vault(&resource.physical_id, attribute)
            }
            "AWS::Backup::BackupPlan" => self.get_att_backup_plan(&resource.physical_id, attribute),
            "AWS::AppSync::GraphQLApi" => {
                self.get_att_appsync_graphql_api(&resource.physical_id, attribute)
            }
            "AWS::AppSync::DataSource" => {
                self.get_att_appsync_data_source(&resource.physical_id, attribute)
            }
            "AWS::AppSync::Resolver" => {
                self.get_att_appsync_resolver(&resource.physical_id, attribute)
            }
            "AWS::Timestream::Database" => {
                self.get_att_timestream_database(&resource.physical_id, attribute)
            }
            "AWS::Timestream::Table" => {
                self.get_att_timestream_table(&resource.physical_id, attribute)
            }
            "AWS::MWAA::Environment" => {
                self.get_att_mwaa_environment(&resource.physical_id, attribute)
            }
            "AWS::Amplify::App" => self.get_att_amplify_app(&resource.physical_id, attribute),
            "AWS::AppConfig::Environment" => {
                self.get_att_appconfig_environment(&resource.physical_id, attribute)
            }
            "AWS::AppConfig::ConfigurationProfile" => {
                self.get_att_appconfig_configuration_profile(&resource.physical_id, attribute)
            }
            t if t.starts_with("AWS::Route53Resolver::") => {
                self.get_att_route53resolver(resource, attribute)
            }
            _ => None,
        }
    }

    fn get_att_cf_distribution(&self, physical_id: &str, attribute: &str) -> Option<String> {
        let accounts = self.cloudfront_state.read();
        let state = accounts.get(&self.account_id)?;
        let dist = state.distributions.get(physical_id)?;
        match attribute {
            "DomainName" => Some(dist.domain_name.clone()),
            "Id" => Some(dist.id.clone()),
            _ => None,
        }
    }

    /// Delete a resource, honoring its `DeletionPolicy`. `Retain`, `Snapshot`,
    /// and `RetainExceptOnCreate` all leave the backing physical resource in
    /// place (the stack stops managing it); every other value — including the
    /// default `None`/`Delete` — tears it down via [`Self::delete_resource`].
    /// This is the gate that stops `DeleteStack` from destroying data a user
    /// explicitly protected with `DeletionPolicy: Retain`.
    ///
    /// NOTE: `Snapshot` is treated as retain (the resource is preserved rather
    /// than snapshot-then-deleted). Materializing a real per-service snapshot
    /// is deliberately out of scope here; preserving the resource is the
    /// no-data-loss direction and never destroys the protected data.
    pub fn delete_resource_respecting_policy(
        &self,
        resource: &StackResource,
    ) -> Result<(), String> {
        if policy_retains_physical(resource.deletion_policy.as_deref()) {
            tracing::info!(
                logical_id = %resource.logical_id,
                resource_type = %resource.resource_type,
                policy = resource.deletion_policy.as_deref().unwrap_or(""),
                "CloudFormation: DeletionPolicy retains the physical resource; not deleting it"
            );
            return Ok(());
        }
        self.delete_resource(resource)
    }

    /// Delete a previously created resource. One that is already gone counts as
    /// deleted, as on AWS: a resource removed out of band never fails a stack's
    /// delete.
    pub fn delete_resource(&self, resource: &StackResource) -> Result<(), String> {
        self.ensure_stack_alive()?;
        self.keeping_teardowns_on_failure(|| {
            self.delete_resource_unchecked(resource).or_else(|e| {
                if is_not_found_error(&e, &resource.physical_id) {
                    Ok(())
                } else {
                    Err(e)
                }
            })
        })
    }

    /// Run a delete, dropping any container teardown it queued if it then failed:
    /// a resource whose delete failed stays on the stack, so its backing
    /// containers must not be reaped.
    fn keeping_teardowns_on_failure(
        &self,
        delete: impl FnOnce() -> Result<(), String>,
    ) -> Result<(), String> {
        let queued = self.pending_container_teardowns.lock().len();
        let result = delete();
        if result.is_err() {
            self.pending_container_teardowns.lock().truncate(queued);
        }
        result
    }

    fn delete_resource_unchecked(&self, resource: &StackResource) -> Result<(), String> {
        match resource.resource_type.as_str() {
            "AWS::SQS::Queue" => self.delete_sqs_queue(&resource.physical_id),
            "AWS::SQS::QueuePolicy" => self.delete_sqs_queue_policy(&resource.physical_id),
            "AWS::SNS::Topic" => self.delete_sns_topic(&resource.physical_id),
            "AWS::SNS::TopicPolicy" => self.delete_sns_topic_policy(&resource.physical_id),
            "AWS::SNS::Subscription" => self.delete_sns_subscription(&resource.physical_id),
            "AWS::SSM::Parameter" => self.delete_ssm_parameter(&resource.physical_id),
            "AWS::IAM::Role" => self.delete_iam_role(&resource.physical_id),
            "AWS::IAM::Policy" => self.delete_iam_policy(resource),
            "AWS::IAM::RolePolicy" => self.delete_iam_role_policy(resource),
            "AWS::IAM::User" => self.delete_iam_user(&resource.physical_id),
            "AWS::IAM::Group" => self.delete_iam_group(&resource.physical_id),
            "AWS::IAM::ManagedPolicy" => self.delete_iam_managed_policy(&resource.physical_id),
            "AWS::IAM::UserToGroupAddition" => {
                self.delete_iam_user_to_group_addition(&resource.physical_id)
            }
            "AWS::IAM::AccessKey" => self.delete_iam_access_key(&resource.physical_id),
            "AWS::IAM::InstanceProfile" => self.delete_iam_instance_profile(&resource.physical_id),
            "AWS::IAM::OIDCProvider" => self.delete_iam_oidc_provider(&resource.physical_id),
            "AWS::IAM::SAMLProvider" => self.delete_iam_saml_provider(&resource.physical_id),
            "AWS::IAM::ServiceLinkedRole" => {
                self.delete_iam_service_linked_role(&resource.physical_id)
            }
            "AWS::IAM::VirtualMFADevice" => {
                self.delete_iam_virtual_mfa_device(&resource.physical_id)
            }
            "AWS::S3::Bucket" => self.delete_s3_bucket(&resource.physical_id),
            "AWS::S3::BucketPolicy" => self.delete_s3_bucket_policy(&resource.physical_id),
            "AWS::Events::Rule" => self.delete_eventbridge_rule(&resource.physical_id),
            "AWS::Events::Connection" => self.delete_eventbridge_connection(&resource.physical_id),
            "AWS::Events::EventBus" => self.delete_eventbridge_event_bus(&resource.physical_id),
            "AWS::Events::EventBusPolicy" => {
                self.delete_eventbridge_event_bus_policy(&resource.physical_id)
            }
            "AWS::Events::Endpoint" => self.delete_eventbridge_endpoint(&resource.physical_id),
            "AWS::Events::ApiDestination" => {
                self.delete_eventbridge_api_destination(&resource.physical_id)
            }
            "AWS::Events::Archive" => self.delete_eventbridge_archive(&resource.physical_id),
            "AWS::DynamoDB::Table" => self.delete_dynamodb_table(&resource.physical_id),
            "AWS::DynamoDB::GlobalTable" => {
                self.delete_dynamodb_global_table(&resource.physical_id)
            }
            "AWS::Logs::LogGroup" => self.delete_log_group(&resource.physical_id),
            "AWS::Logs::LogStream" => self.delete_log_stream(&resource.physical_id),
            "AWS::Logs::MetricFilter" => self.delete_metric_filter(&resource.physical_id),
            "AWS::Logs::SubscriptionFilter" => {
                self.delete_subscription_filter(&resource.physical_id)
            }
            "AWS::Logs::Destination" => self.delete_logs_destination(&resource.physical_id),
            "AWS::Logs::ResourcePolicy" => self.delete_logs_resource_policy(&resource.physical_id),
            "AWS::Logs::QueryDefinition" => {
                self.delete_logs_query_definition(&resource.physical_id)
            }
            "AWS::Logs::Delivery" => self.delete_logs_delivery(&resource.physical_id),
            "AWS::Logs::DeliveryDestination" => {
                self.delete_logs_delivery_destination(&resource.physical_id)
            }
            "AWS::Logs::DeliverySource" => self.delete_logs_delivery_source(&resource.physical_id),
            "AWS::Lambda::Function" => self.delete_lambda_function(&resource.physical_id),
            "AWS::Lambda::CapacityProvider" => {
                self.delete_lambda_capacity_provider(&resource.physical_id)
            }
            "AWS::Lambda::Permission" => self.delete_lambda_permission(&resource.physical_id),
            "AWS::Lambda::EventInvokeConfig" => {
                self.delete_lambda_event_invoke_config(&resource.physical_id)
            }
            "AWS::Batch::ConsumableResource"
            | "AWS::Batch::ServiceEnvironment"
            | "AWS::Batch::QuotaShare" => self.delete_batch_api_resource(resource),
            "AWS::Scheduler::Schedule" => self.delete_scheduler_schedule(resource),
            "AWS::Scheduler::ScheduleGroup" => {
                self.delete_scheduler_schedule_group(&resource.physical_id)
            }
            "AWS::Lambda::EventSourceMapping" => {
                self.delete_lambda_event_source_mapping(&resource.physical_id)
            }
            "AWS::Lambda::LayerVersion" => self.delete_lambda_layer_version(&resource.physical_id),
            "AWS::Lambda::Url" => self.delete_lambda_url(&resource.physical_id),
            "AWS::IoT::TopicRule" => self.delete_iot_topic_rule(&resource.physical_id),
            "AWS::Lambda::Alias" => self.delete_lambda_alias(&resource.physical_id),
            "AWS::Lambda::Version" => self.delete_lambda_version(&resource.physical_id),
            "AWS::SecretsManager::Secret" => {
                self.delete_secrets_manager_secret(&resource.physical_id)
            }
            "AWS::Kinesis::Stream" => self.delete_kinesis_stream(&resource.physical_id),
            "AWS::Kinesis::StreamConsumer" => {
                self.delete_kinesis_stream_consumer(&resource.physical_id)
            }
            "AWS::KMS::Key" => self.delete_kms_key(&resource.physical_id),
            "AWS::KMS::ReplicaKey" => self.delete_kms_replica_key(&resource.physical_id),
            "AWS::KMS::Alias" => self.delete_kms_alias(&resource.physical_id),
            "AWS::ECR::Repository" => self.delete_ecr_repository(&resource.physical_id),
            "AWS::ECR::RepositoryPolicy" => {
                self.delete_ecr_repository_policy(&resource.physical_id)
            }
            "AWS::ECR::LifecyclePolicy" => self.delete_ecr_lifecycle_policy(&resource.physical_id),
            "AWS::ECR::RegistryPolicy" => self.delete_ecr_registry_policy(),
            "AWS::ECR::ReplicationConfiguration" => self.delete_ecr_replication_configuration(),
            "AWS::ECR::RegistryScanningConfiguration" => {
                self.delete_ecr_registry_scanning_configuration()
            }
            "AWS::ECR::PullThroughCacheRule" => {
                self.delete_ecr_pull_through_cache_rule(&resource.physical_id)
            }
            "AWS::CloudWatch::Alarm" => self.delete_cloudwatch_alarm(&resource.physical_id),
            "AWS::CloudWatch::Dashboard" => self.delete_cloudwatch_dashboard(&resource.physical_id),
            "AWS::ElasticLoadBalancingV2::LoadBalancer" => {
                self.delete_elbv2_load_balancer(&resource.physical_id)
            }
            "AWS::ElasticLoadBalancingV2::TargetGroup" => {
                self.delete_elbv2_target_group(&resource.physical_id)
            }
            "AWS::ElasticLoadBalancingV2::Listener" => {
                self.delete_elbv2_listener(&resource.physical_id)
            }
            "AWS::ElasticLoadBalancingV2::ListenerRule" => {
                self.delete_elbv2_listener_rule(&resource.physical_id)
            }
            "AWS::ElasticLoadBalancingV2::ListenerCertificate" => {
                self.delete_elbv2_listener_certificate(&resource.physical_id)
            }
            "AWS::ElasticLoadBalancingV2::TrustStore" => {
                self.delete_elbv2_trust_store(&resource.physical_id)
            }
            "AWS::Organizations::Organization" => self.delete_organization(&resource.physical_id),
            "AWS::Organizations::OrganizationalUnit" => {
                self.delete_organization_unit(&resource.physical_id)
            }
            "AWS::Organizations::Account" => {
                self.delete_organization_account(&resource.physical_id)
            }
            "AWS::Organizations::Policy" => self.delete_organization_policy(&resource.physical_id),
            "AWS::Organizations::ResourcePolicy" => {
                self.delete_organization_resource_policy(&resource.physical_id)
            }
            "AWS::Cognito::UserPool" => self.delete_cognito_user_pool(&resource.physical_id),
            "AWS::Cognito::UserPoolClient" => {
                self.delete_cognito_user_pool_client(&resource.physical_id)
            }
            "AWS::Cognito::UserPoolDomain" => {
                self.delete_cognito_user_pool_domain(&resource.physical_id)
            }
            "AWS::Cognito::IdentityPool" => {
                self.delete_cognito_identity_pool(&resource.physical_id)
            }
            "AWS::Cognito::IdentityPoolRoleAttachment" => {
                self.delete_cognito_identity_pool_role_attachment(&resource.physical_id)
            }
            "AWS::RDS::DBSubnetGroup" => self.delete_rds_subnet_group(&resource.physical_id),
            "AWS::RDS::DBParameterGroup" => self.delete_rds_parameter_group(&resource.physical_id),
            "AWS::RDS::DBClusterParameterGroup" => {
                self.delete_rds_cluster_parameter_group(&resource.physical_id)
            }
            "AWS::RDS::OptionGroup" => self.delete_rds_option_group(&resource.physical_id),
            "AWS::RDS::EventSubscription" => {
                self.delete_rds_event_subscription(&resource.physical_id)
            }
            "AWS::RDS::DBSecurityGroup" => self.delete_rds_security_group(&resource.physical_id),
            "AWS::RDS::DBProxy" => self.delete_rds_db_proxy(&resource.physical_id),
            "AWS::RDS::DBInstance" => self.delete_rds_db_instance(&resource.physical_id),
            "AWS::RDS::DBCluster" => self.delete_rds_db_cluster(&resource.physical_id),
            "AWS::Redshift::Cluster" => self.delete_redshift_cluster(&resource.physical_id),
            "AWS::DocDB::DBCluster" => self.delete_docdb_cluster(&resource.physical_id),
            "AWS::Neptune::DBCluster" => self.delete_neptune_cluster(&resource.physical_id),
            "AWS::EC2::Instance" => {
                // Queue terminating the REAL instance + reaping its backing
                // container so the stack delete drain doesn't leak an EC2
                // container.
                self.pending_container_teardowns.lock().push(
                    ContainerTeardownIntent::Ec2Instance {
                        instance_id: resource.physical_id.clone(),
                    },
                );
                Ok(())
            }
            "AWS::EC2::VPC"
            | "AWS::EC2::Subnet"
            | "AWS::EC2::SecurityGroup"
            | "AWS::EC2::InternetGateway"
            | "AWS::EC2::RouteTable"
            | "AWS::EC2::Volume"
            | "AWS::EC2::LaunchTemplate" => {
                self.delete_ec2_resource(&resource.resource_type, &resource.physical_id)
            }
            "AWS::EC2::SecurityGroupIngress"
            | "AWS::EC2::SecurityGroupEgress"
            | "AWS::EC2::VPCGatewayAttachment"
            | "AWS::EC2::Route"
            | "AWS::EC2::EIP"
            | "AWS::EC2::NatGateway" => self.delete_ec2_network_resource(resource),
            "AWS::AutoScaling::LaunchConfiguration" | "AWS::AutoScaling::AutoScalingGroup" => {
                self.delete_autoscaling(&resource.resource_type, &resource.physical_id);
                Ok(())
            }
            "AWS::Batch::ComputeEnvironment"
            | "AWS::Batch::JobQueue"
            | "AWS::Batch::JobDefinition"
            | "AWS::Batch::SchedulingPolicy" => {
                self.delete_batch(&resource.resource_type, &resource.physical_id);
                Ok(())
            }
            "AWS::Pipes::Pipe" => {
                self.delete_pipes_pipe(&resource.physical_id);
                Ok(())
            }
            "AWS::CodeArtifact::Domain" => {
                self.delete_codeartifact_domain(&resource.physical_id);
                Ok(())
            }
            "AWS::CodeArtifact::Repository" => {
                self.delete_codeartifact_repository(&resource.physical_id);
                Ok(())
            }
            "AWS::AmazonMQ::Broker" => {
                self.delete_mq_broker(&resource.physical_id);
                Ok(())
            }
            "AWS::AmazonMQ::Configuration" => {
                self.delete_mq_configuration(&resource.physical_id);
                Ok(())
            }
            "AWS::AmazonMQ::ConfigurationAssociation" => Ok(()),
            "AWS::MSK::Cluster" | "AWS::MSK::ServerlessCluster" => {
                self.delete_msk_cluster(&resource.physical_id);
                Ok(())
            }
            "AWS::MSK::Configuration" => {
                self.delete_msk_configuration(&resource.physical_id);
                Ok(())
            }
            "AWS::MSK::ClusterPolicy" => {
                self.delete_msk_cluster_policy(&resource.physical_id);
                Ok(())
            }
            "AWS::MSK::BatchScramSecret" => {
                self.delete_msk_batch_scram_secret(&resource.physical_id);
                Ok(())
            }
            "AWS::MSK::VpcConnection" => {
                self.delete_msk_vpc_connection(&resource.physical_id);
                Ok(())
            }
            "AWS::MSK::Replicator" => {
                self.delete_msk_replicator(&resource.physical_id);
                Ok(())
            }
            "AWS::KinesisAnalyticsV2::Application" => {
                self.delete_ka2_application(&resource.physical_id);
                Ok(())
            }
            "AWS::KinesisAnalyticsV2::ApplicationOutput" => {
                self.delete_ka2_application_output(resource);
                Ok(())
            }
            "AWS::KinesisAnalyticsV2::ApplicationReferenceDataSource" => {
                self.delete_ka2_reference_data_source(resource);
                Ok(())
            }
            "AWS::KinesisAnalyticsV2::ApplicationCloudWatchLoggingOption" => {
                self.delete_ka2_cloudwatch_logging_option(resource);
                Ok(())
            }
            "AWS::CodeCommit::Repository" => {
                self.delete_codecommit_repository(&resource.physical_id);
                Ok(())
            }
            "AWS::EFS::FileSystem" => {
                self.delete_efs_file_system(&resource.physical_id);
                Ok(())
            }
            "AWS::EFS::MountTarget" => {
                self.delete_efs_mount_target(&resource.physical_id);
                Ok(())
            }
            "AWS::EFS::AccessPoint" => {
                self.delete_efs_access_point(&resource.physical_id);
                Ok(())
            }
            "AWS::ElasticBeanstalk::Application" => {
                self.delete_eb_application(&resource.physical_id);
                Ok(())
            }
            "AWS::ElasticBeanstalk::ApplicationVersion" => {
                self.delete_eb_application_version(resource);
                Ok(())
            }
            "AWS::ElasticBeanstalk::Environment" => {
                self.delete_eb_environment(resource);
                Ok(())
            }
            "AWS::ElasticBeanstalk::ConfigurationTemplate" => {
                self.delete_eb_configuration_template(resource);
                Ok(())
            }
            "AWS::ECS::Cluster" => self.delete_ecs_cluster(&resource.physical_id),
            "AWS::ECS::TaskDefinition" => self.delete_ecs_task_definition(&resource.physical_id),
            "AWS::ECS::Service" => self.delete_ecs_service(&resource.physical_id),
            "AWS::ECS::CapacityProvider" => {
                self.delete_ecs_capacity_provider(&resource.physical_id)
            }
            "AWS::CertificateManager::Certificate" => {
                self.delete_acm_certificate(&resource.physical_id)
            }
            "AWS::CertificateManager::Account" => self.delete_acm_account(),
            "AWS::ACMPCA::CertificateAuthority" => {
                self.delete_acmpca_certificate_authority(&resource.physical_id)
            }
            "AWS::ACMPCA::Certificate" => Ok(()),
            "AWS::ACMPCA::CertificateAuthorityActivation" => Ok(()),
            "AWS::ACMPCA::Permission" => self.delete_acmpca_permission(&resource.physical_id),
            "AWS::Route53Resolver::ResolverEndpoint" => {
                self.delete_r53r_resolver_endpoint(&resource.physical_id)
            }
            "AWS::Route53Resolver::ResolverRule" => {
                self.delete_r53r_resolver_rule(&resource.physical_id)
            }
            "AWS::Route53Resolver::ResolverRuleAssociation" => {
                self.delete_r53r_rule_association(&resource.physical_id)
            }
            "AWS::Route53Resolver::ResolverQueryLoggingConfig" => {
                self.delete_r53r_query_log_config(&resource.physical_id)
            }
            "AWS::Route53Resolver::ResolverQueryLoggingConfigAssociation" => {
                self.delete_r53r_query_log_association(&resource.physical_id)
            }
            "AWS::Route53Resolver::FirewallDomainList" => {
                self.delete_r53r_firewall_domain_list(&resource.physical_id)
            }
            "AWS::Route53Resolver::FirewallRuleGroup" => {
                self.delete_r53r_firewall_rule_group(&resource.physical_id)
            }
            "AWS::Route53Resolver::FirewallRuleGroupAssociation" => {
                self.delete_r53r_firewall_rule_group_association(&resource.physical_id)
            }
            "AWS::Route53Resolver::FirewallConfig" => {
                self.delete_r53r_firewall_config(&resource.physical_id)
            }
            "AWS::Route53Resolver::ResolverConfig" => {
                self.delete_r53r_resolver_config(&resource.physical_id)
            }
            "AWS::Route53Resolver::ResolverDNSSECConfig" => {
                self.delete_r53r_dnssec_config(&resource.physical_id)
            }
            "AWS::Config::ConfigurationRecorder"
            | "AWS::Config::DeliveryChannel"
            | "AWS::Config::ConfigRule"
            | "AWS::Config::ConfigurationAggregator"
            | "AWS::Config::AggregationAuthorization"
            | "AWS::Config::ConformancePack"
            | "AWS::Config::OrganizationConfigRule" => {
                self.delete_config_resource(&resource.resource_type, &resource.physical_id)
            }
            "AWS::ElastiCache::ParameterGroup" => {
                self.delete_ec_parameter_group(&resource.physical_id)
            }
            "AWS::ElastiCache::SubnetGroup" => self.delete_ec_subnet_group(&resource.physical_id),
            "AWS::ElastiCache::SecurityGroup" => {
                self.delete_ec_security_group(&resource.physical_id)
            }
            "AWS::ElastiCache::User" => self.delete_ec_user(&resource.physical_id),
            "AWS::ElastiCache::UserGroup" => self.delete_ec_user_group(&resource.physical_id),
            "AWS::ElastiCache::CacheCluster" => self.delete_ec_cache_cluster(&resource.physical_id),
            "AWS::ElastiCache::ReplicationGroup" => {
                self.delete_ec_replication_group(&resource.physical_id)
            }
            "AWS::Route53::HostedZone" => self.delete_route53_hosted_zone(&resource.physical_id),
            "AWS::Route53::RecordSet" => {
                self.delete_route53_record_set(&resource.physical_id, &resource.attributes)
            }
            "AWS::Route53::HealthCheck" => self.delete_route53_health_check(&resource.physical_id),
            "AWS::Route53::DNSSEC" => self.delete_route53_dnssec(&resource.physical_id),
            "AWS::Route53::KeySigningKey" => {
                self.delete_route53_key_signing_key(&resource.physical_id)
            }
            "AWS::CloudFront::CloudFrontOriginAccessIdentity" => {
                self.delete_cf_origin_access_identity(&resource.physical_id)
            }
            "AWS::CloudFront::Distribution" => self.delete_cf_distribution(&resource.physical_id),
            "AWS::CloudFront::OriginAccessControl" => {
                self.delete_cf_origin_access_control(&resource.physical_id)
            }
            "AWS::CloudFront::PublicKey" => self.delete_cf_public_key(&resource.physical_id),
            "AWS::CloudFront::KeyGroup" => self.delete_cf_key_group(&resource.physical_id),
            "AWS::CloudFront::Function" => self.delete_cf_function(&resource.physical_id),
            "AWS::CloudFront::CachePolicy" => self.delete_cf_cache_policy(&resource.physical_id),
            "AWS::CloudFront::OriginRequestPolicy" => {
                self.delete_cf_origin_request_policy(&resource.physical_id)
            }
            "AWS::CloudFront::ResponseHeadersPolicy" => {
                self.delete_cf_response_headers_policy(&resource.physical_id)
            }
            "AWS::StepFunctions::StateMachine" => {
                self.delete_sfn_state_machine(&resource.physical_id)
            }
            "AWS::StepFunctions::Activity" => self.delete_sfn_activity(&resource.physical_id),
            "AWS::StepFunctions::StateMachineVersion" => {
                self.delete_sfn_version(&resource.physical_id)
            }
            "AWS::StepFunctions::StateMachineAlias" => self.delete_sfn_alias(&resource.physical_id),
            "AWS::WAFv2::WebACL" => self.delete_wafv2_web_acl(&resource.physical_id),
            "AWS::WAFv2::IPSet" => self.delete_wafv2_ip_set(&resource.physical_id),
            "AWS::WAFv2::RegexPatternSet" => {
                self.delete_wafv2_regex_pattern_set(&resource.physical_id)
            }
            "AWS::WAFv2::RuleGroup" => self.delete_wafv2_rule_group(&resource.physical_id),
            "AWS::WAFv2::LoggingConfiguration" => {
                self.delete_wafv2_logging_configuration(&resource.physical_id)
            }
            "AWS::WAFv2::WebACLAssociation" => {
                self.delete_wafv2_web_acl_association(&resource.physical_id)
            }
            "AWS::ApiGateway::RestApi" => self.delete_apigw_rest_api(&resource.physical_id),
            "AWS::ApiGateway::Resource" => {
                self.delete_apigw_resource(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGateway::Method" => self.delete_apigw_method(&resource.physical_id),
            "AWS::ApiGateway::Deployment" => {
                self.delete_apigw_deployment(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGateway::Stage" => {
                self.delete_apigw_stage(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGateway::Authorizer" => {
                self.delete_apigw_authorizer(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGateway::RequestValidator" => {
                self.delete_apigw_request_validator(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGateway::Model" => {
                self.delete_apigw_model(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGateway::GatewayResponse" => {
                self.delete_apigw_gateway_response(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGateway::UsagePlan" => self.delete_apigw_usage_plan(&resource.physical_id),
            "AWS::ApiGateway::ApiKey" => self.delete_apigw_api_key(&resource.physical_id),
            "AWS::ApiGateway::UsagePlanKey" => {
                self.delete_apigw_usage_plan_key(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGateway::DomainName" => self.delete_apigw_domain_name(&resource.physical_id),
            "AWS::ApiGateway::BasePathMapping" => {
                self.delete_apigw_base_path_mapping(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGatewayV2::Api" => self.delete_apigwv2_api(&resource.physical_id),
            "AWS::ApiGatewayV2::Route" => {
                self.delete_apigwv2_route(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGatewayV2::Integration" => {
                self.delete_apigwv2_integration(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGatewayV2::IntegrationResponse" => self
                .delete_apigwv2_integration_response(&resource.physical_id, &resource.attributes),
            "AWS::ApiGatewayV2::RouteResponse" => {
                self.delete_apigwv2_route_response(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGatewayV2::Stage" => {
                self.delete_apigwv2_stage(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGatewayV2::Deployment" => {
                self.delete_apigwv2_deployment(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGatewayV2::Authorizer" => {
                self.delete_apigwv2_authorizer(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGatewayV2::DomainName" => {
                self.delete_apigwv2_domain_name(&resource.physical_id)
            }
            "AWS::ApiGatewayV2::ApiMapping" => {
                self.delete_apigwv2_api_mapping(&resource.physical_id, &resource.attributes)
            }
            "AWS::ApiGatewayV2::VpcLink" => self.delete_apigwv2_vpc_link(&resource.physical_id),
            "AWS::ApiGatewayV2::Model" => {
                self.delete_apigwv2_model(&resource.physical_id, &resource.attributes)
            }
            "AWS::SES::ConfigurationSet" => {
                self.delete_ses_configuration_set(&resource.physical_id)
            }
            "AWS::SES::ConfigurationSetEventDestination" => {
                self.delete_ses_event_destination(&resource.physical_id, &resource.attributes)
            }
            "AWS::SES::EmailIdentity" => self.delete_ses_email_identity(&resource.physical_id),
            "AWS::SES::Template" => self.delete_ses_template(&resource.physical_id),
            "AWS::SES::ContactList" => self.delete_ses_contact_list(&resource.physical_id),
            "AWS::SES::DedicatedIpPool" => self.delete_ses_dedicated_ip_pool(&resource.physical_id),
            "AWS::SES::ReceiptRule" => {
                self.delete_ses_receipt_rule(&resource.physical_id, &resource.attributes)
            }
            "AWS::SES::ReceiptRuleSet" => self.delete_ses_receipt_rule_set(&resource.physical_id),
            "AWS::SES::ReceiptFilter" => self.delete_ses_receipt_filter(&resource.physical_id),
            "AWS::SES::VdmAttributes" => Ok(()),
            "AWS::SecretsManager::RotationSchedule" => {
                self.delete_secrets_manager_rotation_schedule(&resource.physical_id)
            }
            "AWS::SecretsManager::ResourcePolicy" => {
                self.delete_secrets_manager_resource_policy(&resource.physical_id)
            }
            "AWS::SecretsManager::SecretTargetAttachment" => Ok(()),
            "AWS::ApplicationAutoScaling::ScalableTarget" => self
                .delete_application_autoscaling_scalable_target(
                    &resource.physical_id,
                    &resource.attributes,
                ),
            "AWS::ApplicationAutoScaling::ScalingPolicy" => self
                .delete_application_autoscaling_scaling_policy(
                    &resource.physical_id,
                    &resource.attributes,
                ),
            "AWS::Athena::DataCatalog" => self.delete_athena_data_catalog(&resource.physical_id),
            "AWS::Athena::NamedQuery" => self.delete_athena_named_query(&resource.physical_id),
            "AWS::Athena::WorkGroup" => self.delete_athena_work_group(&resource.physical_id),
            "AWS::Athena::PreparedStatement" => {
                self.delete_athena_prepared_statement(&resource.physical_id, &resource.attributes)
            }
            "AWS::KinesisFirehose::DeliveryStream" => {
                self.delete_firehose_delivery_stream(&resource.physical_id)
            }
            "AWS::Glue::Database" => self.delete_glue_database(&resource.physical_id),
            "AWS::CloudFormation::Stack" => self.delete_cloudformation_stack(&resource.physical_id),
            "AWS::Glue::Table" => self.delete_glue_table(&resource.physical_id),
            "AWS::Glue::Partition" => {
                self.delete_glue_partition(&resource.physical_id, &resource.attributes)
            }
            "AWS::EKS::Cluster" => self.delete_eks_cluster(&resource.physical_id),
            "AWS::EKS::Nodegroup" => self.delete_eks_nodegroup(&resource.physical_id),
            "AWS::EKS::FargateProfile" => self.delete_eks_fargate_profile(&resource.physical_id),
            "AWS::EKS::Addon" => self.delete_eks_addon(&resource.physical_id),
            "AWS::EKS::AccessEntry" => self.delete_eks_access_entry(&resource.physical_id),
            "AWS::EKS::IdentityProviderConfig" => {
                self.delete_eks_identity_provider_config(&resource.physical_id)
            }
            "AWS::EKS::PodIdentityAssociation" => {
                self.delete_eks_pod_identity_association(&resource.physical_id)
            }
            "AWS::ServiceDiscovery::HttpNamespace"
            | "AWS::ServiceDiscovery::PublicDnsNamespace"
            | "AWS::ServiceDiscovery::PrivateDnsNamespace" => {
                self.delete_sd_namespace(&resource.physical_id)
            }
            "AWS::ServiceDiscovery::Service" => self.delete_sd_service(&resource.physical_id),
            "AWS::ServiceDiscovery::Instance" => {
                self.delete_sd_instance(&resource.physical_id, &resource.attributes)
            }
            "AWS::CodePipeline::Pipeline" => {
                self.delete_codepipeline_pipeline(&resource.physical_id)
            }
            "AWS::CodeBuild::Project" => self.delete_codebuild_project(&resource.physical_id),
            "AWS::CodeDeploy::Application" => {
                self.delete_codedeploy_application(&resource.physical_id)
            }
            "AWS::CodeDeploy::DeploymentGroup" => {
                self.delete_codedeploy_deployment_group(&resource.physical_id)
            }
            "AWS::OpenSearchService::Domain" | "AWS::Elasticsearch::Domain" => {
                self.delete_opensearch_domain(&resource.physical_id)
            }
            "AWS::EMR::Cluster" => self.delete_emr_cluster(&resource.physical_id),
            "AWS::SageMaker::Model" => {
                self.delete_sagemaker_resource("Model", &resource.physical_id)
            }
            "AWS::SageMaker::EndpointConfig" => {
                self.delete_sagemaker_resource("EndpointConfig", &resource.physical_id)
            }
            "AWS::SageMaker::Endpoint" => {
                self.delete_sagemaker_resource("Endpoint", &resource.physical_id)
            }
            "AWS::SageMaker::NotebookInstance" => {
                self.delete_sagemaker_resource("NotebookInstance", &resource.physical_id)
            }
            "AWS::Backup::BackupVault" => self.delete_backup_vault(&resource.physical_id),
            "AWS::Backup::BackupPlan" => self.delete_backup_plan(&resource.physical_id),
            "AWS::AppSync::GraphQLApi" => self.delete_appsync_graphql_api(&resource.physical_id),
            "AWS::AppSync::DataSource" => self.delete_appsync_data_source(&resource.physical_id),
            "AWS::AppSync::Resolver" => self.delete_appsync_resolver(&resource.physical_id),
            "AWS::Timestream::Database" => self.delete_timestream_database(&resource.physical_id),
            "AWS::Timestream::Table" => self.delete_timestream_table(&resource.physical_id),
            "AWS::MWAA::Environment" => self.delete_mwaa_environment(&resource.physical_id),
            "AWS::Amplify::App" => self.delete_amplify_app(&resource.physical_id),
            "AWS::AppConfig::Application" => {
                self.delete_appconfig_application(&resource.physical_id)
            }
            "AWS::AppConfig::Environment" => {
                self.delete_appconfig_environment(&resource.physical_id)
            }
            "AWS::AppConfig::ConfigurationProfile" => {
                self.delete_appconfig_configuration_profile(&resource.physical_id)
            }
            t if t.starts_with("Custom::") || t == "AWS::CloudFormation::CustomResource" => {
                self.delete_custom_resource(resource)
            }
            // No provisioner for this type — it was recorded with no backing
            // state at create time (see `create_resource`), so there is nothing
            // to delete. Succeed so stack teardown isn't blocked.
            _ => Ok(()),
        }
    }

    // --- CloudWatch Logs ---

    fn read_s3_object_bytes(&self, bucket: &str, key: &str) -> Result<Vec<u8>, String> {
        self.read_s3_object(bucket, key, None)
    }

    /// Read a specific object version's bytes. Used when a CFN property
    /// pins an S3 object `Version` (e.g.
    /// `DefinitionS3Location.Version`), so the exact referenced body is
    /// loaded rather than whatever is current. Falls through the current
    /// object and the version history.
    fn read_s3_object_version_bytes(
        &self,
        bucket: &str,
        key: &str,
        version_id: &str,
    ) -> Result<Vec<u8>, String> {
        self.read_s3_object(bucket, key, Some(version_id))
    }

    /// Read an object (or one version of it) as S3's GetObject returns it --
    /// an SSE-KMS body is decrypted -- through S3's shared object reader.
    fn read_s3_object(
        &self,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> Result<Vec<u8>, String> {
        match fakecloud_s3::body_io::read_object_version(
            &self.s3_state,
            &self.account_id,
            bucket,
            key,
            version_id,
        ) {
            Some(Ok(bytes)) => Ok(bytes.to_vec()),
            Some(Err(e)) => Err(format!("S3 read failed: {e}")),
            None => {
                let bucket_exists = self
                    .s3_state
                    .read()
                    .get(&self.account_id)
                    .is_some_and(|s| s.buckets.contains_key(bucket));
                Err(match (bucket_exists, version_id) {
                    (false, _) => format!("S3 bucket {bucket} does not exist"),
                    (true, None) => format!("S3 object s3://{bucket}/{key} does not exist"),
                    (true, Some(v)) => {
                        format!("S3 object s3://{bucket}/{key} version {v} does not exist")
                    }
                })
            }
        }
    }

    /// Build a canonical Lambda resource-policy statement from a CFN
    /// `AWS::Lambda::Permission` `Properties` map and append it to the
    /// function's stored policy. Shared by create + update so the same
    /// property→condition mapping applies on both paths. Returns the
    /// function ARN of the target so callers can echo it back if needed.
    /// Append the permission's statement to the policy of `function_ref`
    /// (`name` or `name:qualifier`, see [`lambda_permission_target`]): an
    /// alias or version has a policy of its own, as on AWS.
    fn append_lambda_permission_statement(
        &self,
        function_ref: &str,
        statement_id: &str,
        props: &serde_json::Value,
    ) -> Result<String, String> {
        let action = props
            .get("Action")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "Action is required".to_string())?
            .to_string();
        let principal = props
            .get("Principal")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "Principal is required".to_string())?
            .to_string();
        let source_arn = props
            .get("SourceArn")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let source_account = props
            .get("SourceAccount")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let event_source_token = props
            .get("EventSourceToken")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let function_url_auth_type = props
            .get("FunctionUrlAuthType")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let principal_org_id = props
            .get("PrincipalOrgID")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());

        let mut accounts = self.lambda_state.write();
        let state = accounts.regional_mut(&self.account_id, &self.region);
        let (function_name, qualifier) = split_lambda_permission_target(function_ref);
        let slot = fakecloud_lambda::resource_policy::policy_slot_mut(
            state,
            function_name,
            fakecloud_lambda::resource_policy::PolicyQualifier::of(qualifier),
        )
        .ok_or_else(|| {
            format!(
                "Function {function_ref} does not exist yet — retry once it has been provisioned"
            )
        })?;

        let mut doc: serde_json::Value = slot
            .policy
            .as_deref()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
            .filter(|v| v.is_object())
            .unwrap_or_else(|| serde_json::json!({"Version": "2012-10-17", "Statement": []}));
        if !doc.get("Statement").map(|s| s.is_array()).unwrap_or(false) {
            doc["Statement"] = serde_json::json!([]);
        }
        let principal_value =
            if principal.ends_with(".amazonaws.com") || principal.contains(".amazon") {
                serde_json::json!({ "Service": principal })
            } else {
                serde_json::json!({ "AWS": principal })
            };
        let mut arn_like = serde_json::Map::new();
        let mut string_equals = serde_json::Map::new();
        if let Some(src) = source_arn {
            arn_like.insert("AWS:SourceArn".to_string(), serde_json::Value::String(src));
        }
        if let Some(acct) = source_account {
            string_equals.insert(
                "AWS:SourceAccount".to_string(),
                serde_json::Value::String(acct),
            );
        }
        if let Some(token) = event_source_token {
            string_equals.insert(
                "lambda:EventSourceToken".to_string(),
                serde_json::Value::String(token),
            );
        }
        if let Some(auth) = function_url_auth_type {
            string_equals.insert(
                "lambda:FunctionUrlAuthType".to_string(),
                serde_json::Value::String(auth),
            );
        }
        if let Some(org) = principal_org_id {
            string_equals.insert(
                "aws:PrincipalOrgID".to_string(),
                serde_json::Value::String(org),
            );
        }
        let mut conditions = serde_json::Map::new();
        if !arn_like.is_empty() {
            conditions.insert("ArnLike".to_string(), serde_json::Value::Object(arn_like));
        }
        if !string_equals.is_empty() {
            conditions.insert(
                "StringEquals".to_string(),
                serde_json::Value::Object(string_equals),
            );
        }

        let mut statement = serde_json::Map::new();
        statement.insert(
            "Sid".to_string(),
            serde_json::Value::String(statement_id.to_string()),
        );
        statement.insert(
            "Effect".to_string(),
            serde_json::Value::String("Allow".to_string()),
        );
        statement.insert("Principal".to_string(), principal_value);
        statement.insert("Action".to_string(), serde_json::Value::String(action));
        statement.insert(
            "Resource".to_string(),
            serde_json::Value::String(slot.arn.clone()),
        );
        if !conditions.is_empty() {
            statement.insert(
                "Condition".to_string(),
                serde_json::Value::Object(conditions),
            );
        }
        doc["Statement"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::Value::Object(statement));
        *slot.policy = Some(doc.to_string());
        Ok(slot.arn)
    }

    // --- ELBv2 ---

    fn get_att_elbv2_load_balancer(&self, physical_id: &str, attribute: &str) -> Option<String> {
        let mut accounts = self.elbv2_state.write();
        let state = accounts.get_or_create(&self.account_id);
        let lb = state.load_balancers.get(physical_id)?;
        let lb_full = lb
            .arn
            .rsplit("loadbalancer/")
            .next()
            .unwrap_or("")
            .to_string();
        match attribute {
            "Arn" | "LoadBalancerArn" => Some(lb.arn.clone()),
            "DNSName" => Some(lb.dns_name.clone()),
            "CanonicalHostedZoneID" => Some(lb.canonical_hosted_zone_id.clone()),
            "LoadBalancerFullName" => Some(lb_full),
            "LoadBalancerName" => Some(lb.name.clone()),
            "SecurityGroups" => Some(lb.security_groups.join(",")),
            _ => None,
        }
    }

    /// Live-state GetAtt fallback for AWS::ElasticLoadBalancingV2::TargetGroup.
    fn get_att_elbv2_target_group(&self, physical_id: &str, attribute: &str) -> Option<String> {
        let mut accounts = self.elbv2_state.write();
        let state = accounts.get_or_create(&self.account_id);
        let tg = state.target_groups.get(physical_id)?;
        let tg_full = tg
            .arn
            .rsplit("targetgroup/")
            .next()
            .map(|s| format!("targetgroup/{s}"))
            .unwrap_or_default();
        match attribute {
            "TargetGroupArn" => Some(tg.arn.clone()),
            "TargetGroupName" => Some(tg.name.clone()),
            "TargetGroupFullName" => Some(tg_full),
            "LoadBalancerArns" => Some(tg.load_balancer_arns.join(",")),
            _ => None,
        }
    }

    /// Live-state GetAtt fallback for AWS::ElasticLoadBalancingV2::Listener.
    fn get_att_elbv2_listener(&self, physical_id: &str, attribute: &str) -> Option<String> {
        let mut accounts = self.elbv2_state.write();
        let state = accounts.get_or_create(&self.account_id);
        let listener = state.listeners.get(physical_id)?;
        match attribute {
            "Arn" | "ListenerArn" => Some(listener.arn.clone()),
            _ => None,
        }
    }

    /// Live-state GetAtt fallback for AWS::ElasticLoadBalancingV2::ListenerRule.
    fn get_att_elbv2_listener_rule(&self, physical_id: &str, attribute: &str) -> Option<String> {
        let mut accounts = self.elbv2_state.write();
        let state = accounts.get_or_create(&self.account_id);
        let rule = state.rules.get(physical_id)?;
        match attribute {
            "RuleArn" => Some(rule.arn.clone()),
            "IsDefault" => Some(rule.is_default.to_string()),
            _ => None,
        }
    }

    /// Live-state GetAtt fallback for AWS::ElasticLoadBalancingV2::TrustStore.
    fn get_att_elbv2_trust_store(&self, physical_id: &str, attribute: &str) -> Option<String> {
        let mut accounts = self.elbv2_state.write();
        let state = accounts.get_or_create(&self.account_id);
        let ts = state.trust_stores.get(physical_id)?;
        match attribute {
            "TrustStoreArn" => Some(ts.arn.clone()),
            "Name" => Some(ts.name.clone()),
            "Status" => Some(ts.status.clone()),
            "NumberOfCaCertificates" => Some(ts.number_of_ca_certificates.to_string()),
            "TotalRevokedEntries" => Some(ts.total_revoked_entries.to_string()),
            _ => None,
        }
    }

    // --- Organizations ---

    /// The URL a handler answers a request at.
    fn custom_response_url(&self, request_id: &str) -> String {
        let base = self
            .lambda_runtime
            .as_ref()
            .and_then(|runtime| runtime.callback_endpoint())
            .unwrap_or_else(|| "http://localhost:4566".to_string());
        format!("{base}/_fakecloud/cloudformation/custom-resource-response/{request_id}")
    }

    /// Send a custom resource's request. CloudFormation invokes the handler
    /// asynchronously (Lambda's async error handling retries a function
    /// error) and waits for its answer at the `ResponseURL` until the
    /// resource's `ServiceTimeout`; a handler that never answers fails the
    /// operation (`custom_no_response_reason`). The queued form
    /// (`defer_custom_invokes`) has no answer to read.
    fn send_custom_request(
        &self,
        service_token: &str,
        request_id: &str,
        event: serde_json::Value,
    ) -> Result<Option<CustomResponse>, String> {
        let payload = serde_json::to_string(&event).map_err(|e| e.to_string())?;
        if self.defer_custom_invokes {
            self.pending_custom_invokes.lock().push(CustomInvokeIntent {
                service_token: service_token.to_string(),
                payload,
            });
            return Ok(None);
        }
        self.custom_responses.expect(request_id);
        // The invocation runs on the server's runtime while this provisioning
        // pass waits for the answer.
        let handle = tokio::runtime::Handle::try_current().ok();
        let queued = {
            let _entered = handle.as_ref().map(tokio::runtime::Handle::enter);
            let responses = self.custom_responses.clone();
            let id = request_id.to_string();
            self.delivery.invoke_lambda_async_observed(
                service_token,
                &payload,
                Box::new(move |error| responses.could_not_run(&id, error)),
            )
        };
        match queued {
            None => {
                tracing::warn!(
                    "No Lambda delivery configured; skipping custom resource invocation for {}",
                    service_token
                );
                return Ok(self.custom_responses.take(request_id));
            }
            Some(Err(e)) => {
                self.custom_responses.take(request_id);
                return Err(format!("Lambda invocation failed: {e}"));
            }
            Some(Ok(())) => {}
        }
        let deadline = std::time::Instant::now() + custom_service_timeout(&event);
        while !self.custom_responses.answered(request_id) {
            if let Some(error) = self.custom_responses.take_unrunnable(request_id) {
                self.custom_responses.take(request_id);
                return Err(format!("Lambda invocation failed: {error}"));
            }
            if std::time::Instant::now() >= deadline {
                self.custom_responses.take(request_id);
                return Err(custom_no_response_reason(request_id));
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        Ok(self.custom_responses.take(request_id))
    }

    fn custom_failure_reason(response: &CustomResponse, request_id: &str) -> String {
        format!(
            "Received response status [FAILED] from custom resource. Message returned: {} (RequestId: {request_id})",
            response.reason.as_deref().unwrap_or_default()
        )
    }

    fn custom_data(response: &CustomResponse) -> BTreeMap<String, String> {
        response
            .data
            .iter()
            .map(|(key, value)| {
                let text = match value {
                    serde_json::Value::String(text) => text.clone(),
                    other => other.to_string(),
                };
                (key.clone(), text)
            })
            .collect()
    }

    fn create_custom_resource(
        &self,
        resource: &ResourceDefinition,
    ) -> Result<ProvisionResult, String> {
        let props = &resource.properties;
        let service_token = props
            .get("ServiceToken")
            .and_then(|v| v.as_str())
            .ok_or("Custom resource requires ServiceToken property")?;

        let request_id = Uuid::new_v4().to_string();

        // Build the CloudFormation custom resource event
        let event = serde_json::json!({
            "RequestType": "Create",
            "ServiceToken": service_token,
            "ResponseURL": self.custom_response_url(&request_id),
            "StackId": self.stack_id,
            "RequestId": request_id,
            "ResourceType": resource.resource_type,
            "LogicalResourceId": resource.logical_id,
            "ResourceProperties": stringify_resource_properties(props),
        });

        let response = self.send_custom_request(service_token, &request_id, event)?;
        let generated = format!("{}-{}", resource.logical_id, &request_id[..8]);
        let Some(response) = response else {
            return Ok(ProvisionResult::new(generated));
        };
        if response.status.eq_ignore_ascii_case("FAILED") {
            if let Some(physical_id) = &response.physical_resource_id {
                self.custom_failures
                    .lock()
                    .insert(resource.logical_id.clone(), physical_id.clone());
            }
            return Err(Self::custom_failure_reason(&response, &request_id));
        }
        let mut result =
            ProvisionResult::new(response.physical_resource_id.clone().unwrap_or(generated));
        result.attributes = Self::custom_data(&response);
        Ok(result)
    }

    /// The physical id a handler named while failing the create of `logical_id`.
    pub(crate) fn take_custom_failure(&self, logical_id: &str) -> Option<String> {
        self.custom_failures.lock().remove(logical_id)
    }

    /// An in-place update of a custom resource: the handler gets an `Update`
    /// request with both property sets. A handler answering with another physical
    /// id has made a new resource, and the caller treats it as a replacement. A
    /// different `ServiceToken` is refused, as recorded.
    pub(crate) fn update_custom_resource(
        &self,
        existing: &StackResource,
        resource: &ResourceDefinition,
        old_properties: Option<&serde_json::Value>,
    ) -> Result<StackResource, String> {
        let props = &resource.properties;
        let service_token = props
            .get("ServiceToken")
            .and_then(|v| v.as_str())
            .ok_or("Custom resource requires ServiceToken property")?;
        if existing
            .service_token
            .as_deref()
            .is_some_and(|token| token != service_token)
        {
            return Err("Modifying service token is not allowed.".to_string());
        }
        let request_id = Uuid::new_v4().to_string();
        let event = serde_json::json!({
            "RequestType": "Update",
            "ServiceToken": service_token,
            "ResponseURL": self.custom_response_url(&request_id),
            "StackId": self.stack_id,
            "RequestId": request_id,
            "ResourceType": resource.resource_type,
            "LogicalResourceId": resource.logical_id,
            "PhysicalResourceId": existing.physical_id,
            "ResourceProperties": stringify_resource_properties(props),
            "OldResourceProperties": old_properties.map(stringify_resource_properties),
        });
        let response = self.send_custom_request(service_token, &request_id, event)?;
        let mut updated = StackResource {
            logical_id: existing.logical_id.clone(),
            physical_id: existing.physical_id.clone(),
            resource_type: existing.resource_type.clone(),
            status: "UPDATE_COMPLETE".to_string(),
            service_token: existing.service_token.clone(),
            attributes: existing.attributes.clone(),
            deletion_policy: resource.deletion_policy.clone(),
            update_replace_policy: resource.update_replace_policy.clone(),
            custom_properties: Some(props.clone()),
        };
        if let Some(response) = response {
            if response.status.eq_ignore_ascii_case("FAILED") {
                return Err(Self::custom_failure_reason(&response, &request_id));
            }
            if let Some(physical_id) = response.physical_resource_id.clone() {
                updated.physical_id = physical_id;
            }
            updated.attributes.extend(Self::custom_data(&response));
        }
        Ok(updated)
    }

    fn delete_custom_resource(&self, resource: &StackResource) -> Result<(), String> {
        let service_token = match &resource.service_token {
            Some(token) => token.clone(),
            None => {
                // No ServiceToken stored — nothing to invoke
                return Ok(());
            }
        };

        let request_id = Uuid::new_v4().to_string();

        let event = serde_json::json!({
            "RequestType": "Delete",
            "ServiceToken": service_token,
            "ResponseURL": self.custom_response_url(&request_id),
            "StackId": self.stack_id,
            "RequestId": request_id,
            "ResourceType": resource.resource_type,
            "LogicalResourceId": resource.logical_id,
            "PhysicalResourceId": resource.physical_id,
            "ResourceProperties": resource
                .custom_properties
                .as_ref()
                .map(stringify_resource_properties)
                .unwrap_or_else(|| serde_json::json!({ "ServiceToken": service_token })),
        });

        // A handler that cannot be invoked, or never answers, fails the
        // delete (DELETE_FAILED with the same reason as a create), as
        // recorded.
        match self.send_custom_request(&service_token, &request_id, event)? {
            Some(response) if response.status.eq_ignore_ascii_case("FAILED") => {
                Err(Self::custom_failure_reason(&response, &request_id))
            }
            _ => Ok(()),
        }
    }

    /// Why an update of this definition is refused before it starts, as
    /// CloudFormation refuses it with no in-progress event.
    pub(crate) fn update_refusal(&self, resource: &ResourceDefinition) -> Option<String> {
        (resource.resource_type == "AWS::AutoScaling::AutoScalingGroup")
            .then(|| autoscaling::refuse_floating_launch_template_versions(&resource.properties))
            .and_then(Result::err)
    }

    // --- Application Auto Scaling ---

    fn parse_athena_tags(value: Option<&serde_json::Value>) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        let Some(arr) = value.and_then(|v| v.as_array()) else {
            return out;
        };
        for tag in arr {
            if let (Some(k), Some(v)) = (
                tag.get("Key").and_then(|v| v.as_str()),
                tag.get("Value").and_then(|v| v.as_str()),
            ) {
                out.insert(k.to_string(), v.to_string());
            }
        }
        out
    }

    pub(crate) fn fetch_template_from_url(&self, url: &str) -> Result<String, String> {
        if let Some(rest) = url.strip_prefix("s3://") {
            let parts: Vec<&str> = rest.splitn(2, '/').collect();
            if parts.len() != 2 {
                return Err("Invalid s3:// URL".to_string());
            }
            return self.fetch_s3_template(parts[0], parts[1]);
        }

        if let Some(rest) = url.strip_prefix("https://s3.amazonaws.com/") {
            let parts: Vec<&str> = rest.splitn(2, '/').collect();
            if parts.len() != 2 {
                return Err("Invalid S3 HTTPS URL".to_string());
            }
            return self.fetch_s3_template(parts[0], parts[1]);
        }

        if let Some(host_rest) = url.strip_prefix("https://") {
            if let Some(slash_pos) = host_rest.find('/') {
                let host = &host_rest[..slash_pos];
                let key = &host_rest[slash_pos + 1..];
                if let Some(bucket) = host.strip_suffix(".s3.amazonaws.com") {
                    return self.fetch_s3_template(bucket, key);
                }
                if host.contains(".s3.") && host.ends_with(".amazonaws.com") {
                    let bucket = host.split(".s3.").next().unwrap_or("");
                    if !bucket.is_empty() {
                        return self.fetch_s3_template(bucket, key);
                    }
                }
            }
        }

        Err(format!("Unsupported TemplateURL: {url}"))
    }

    fn fetch_s3_template(&self, bucket: &str, key: &str) -> Result<String, String> {
        let bytes =
            match fakecloud_s3::body_io::read_object(&self.s3_state, &self.account_id, bucket, key)
            {
                Some(Ok(bytes)) => bytes,
                Some(Err(e)) => return Err(format!("Failed to read S3 object body: {e}")),
                None => {
                    let bucket_exists = self
                        .s3_state
                        .read()
                        .get(&self.account_id)
                        .is_some_and(|s| s.buckets.contains_key(bucket));
                    return Err(if bucket_exists {
                        format!("S3 object not found: {bucket}/{key}")
                    } else {
                        format!("S3 bucket not found: {bucket}")
                    });
                }
            };
        String::from_utf8(bytes.to_vec()).map_err(|e| format!("S3 object is not valid UTF-8: {e}"))
    }
}

/// Implements the CloudFormation `GenerateSecretString` shape on
/// `AWS::SecretsManager::Secret`. Produces the plaintext payload that
/// will become the AWSCURRENT version of the secret.
///
/// When `SecretStringTemplate` is set together with `GenerateStringKey`,
/// the generated password is inserted under `GenerateStringKey` in the
/// JSON template (this is the standard "DB credential" pattern).
/// Without those two, the bare generated password is returned.
fn generate_secret_string_payload(gen: &serde_json::Value) -> Result<String, String> {
    // AWS bounds PasswordLength to 1..=4096 (default 32). Clamp into range so a
    // negative value (`-1 as usize` == usize::MAX -> `with_capacity` abort) or a
    // huge one (OOM in the fill loop) can't crash the server.
    let length = gen
        .get("PasswordLength")
        .and_then(|v| v.as_i64())
        .unwrap_or(32)
        .clamp(1, 4096) as usize;
    let exclude_lowercase = gen
        .get("ExcludeLowercase")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let exclude_uppercase = gen
        .get("ExcludeUppercase")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let exclude_numbers = gen
        .get("ExcludeNumbers")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let exclude_punctuation = gen
        .get("ExcludePunctuation")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let include_space = gen
        .get("IncludeSpace")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let exclude_chars = gen
        .get("ExcludeCharacters")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    let lowercase = "abcdefghijklmnopqrstuvwxyz";
    let uppercase = "ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let digits = "0123456789";
    let punctuation = "!\"#$%&'()*+,-./:;<=>?@[\\]^_`{|}~";

    let mut pool = String::new();
    if !exclude_lowercase {
        pool.extend(lowercase.chars().filter(|c| !exclude_chars.contains(*c)));
    }
    if !exclude_uppercase {
        pool.extend(uppercase.chars().filter(|c| !exclude_chars.contains(*c)));
    }
    if !exclude_numbers {
        pool.extend(digits.chars().filter(|c| !exclude_chars.contains(*c)));
    }
    if !exclude_punctuation {
        pool.extend(punctuation.chars().filter(|c| !exclude_chars.contains(*c)));
    }
    if include_space && !exclude_chars.contains(' ') {
        pool.push(' ');
    }
    if pool.is_empty() {
        return Err("GenerateSecretString character pool is empty".to_string());
    }

    let pool_chars: Vec<char> = pool.chars().collect();
    let mut password = String::with_capacity(length);
    let mut counter: u64 = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    while password.len() < length {
        // Splitmix64 — deterministic, no_std-friendly, good enough for
        // fake-cloud password generation. Real entropy isn't a goal here.
        counter = counter.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = counter;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        z ^= z >> 31;
        let idx = (z as usize) % pool_chars.len();
        password.push(pool_chars[idx]);
    }

    let template = gen.get("SecretStringTemplate").and_then(|v| v.as_str());
    let key = gen.get("GenerateStringKey").and_then(|v| v.as_str());
    match (template, key) {
        (Some(tmpl), Some(k)) => {
            let mut value: serde_json::Value = serde_json::from_str(tmpl)
                .map_err(|e| format!("SecretStringTemplate is not valid JSON: {e}"))?;
            if let Some(obj) = value.as_object_mut() {
                obj.insert(k.to_string(), serde_json::Value::String(password));
                Ok(value.to_string())
            } else {
                Err("SecretStringTemplate must be a JSON object".to_string())
            }
        }
        _ => Ok(password),
    }
}

fn parse_ses_receipt_action(value: &serde_json::Value) -> Option<SesReceiptAction> {
    let obj = value.as_object()?;
    if let Some(s3) = obj.get("S3Action").and_then(|v| v.as_object()) {
        let bucket_name = s3.get("BucketName").and_then(|v| v.as_str())?.to_string();
        return Some(SesReceiptAction::S3 {
            bucket_name,
            object_key_prefix: s3
                .get("ObjectKeyPrefix")
                .and_then(|v| v.as_str())
                .map(String::from),
            topic_arn: s3
                .get("TopicArn")
                .and_then(|v| v.as_str())
                .map(String::from),
            kms_key_arn: s3
                .get("KmsKeyArn")
                .and_then(|v| v.as_str())
                .map(String::from),
        });
    }
    if let Some(sns) = obj.get("SNSAction").and_then(|v| v.as_object()) {
        return Some(SesReceiptAction::Sns {
            topic_arn: sns.get("TopicArn").and_then(|v| v.as_str())?.to_string(),
            encoding: sns
                .get("Encoding")
                .and_then(|v| v.as_str())
                .map(String::from),
        });
    }
    if let Some(la) = obj.get("LambdaAction").and_then(|v| v.as_object()) {
        return Some(SesReceiptAction::Lambda {
            function_arn: la.get("FunctionArn").and_then(|v| v.as_str())?.to_string(),
            invocation_type: la
                .get("InvocationType")
                .and_then(|v| v.as_str())
                .map(String::from),
            topic_arn: la
                .get("TopicArn")
                .and_then(|v| v.as_str())
                .map(String::from),
        });
    }
    if let Some(b) = obj.get("BounceAction").and_then(|v| v.as_object()) {
        return Some(SesReceiptAction::Bounce {
            smtp_reply_code: b
                .get("SmtpReplyCode")
                .and_then(|v| v.as_str())
                .unwrap_or("550")
                .to_string(),
            message: b
                .get("Message")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            sender: b
                .get("Sender")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string(),
            status_code: b
                .get("StatusCode")
                .and_then(|v| v.as_str())
                .map(String::from),
            topic_arn: b.get("TopicArn").and_then(|v| v.as_str()).map(String::from),
        });
    }
    if let Some(ah) = obj.get("AddHeaderAction").and_then(|v| v.as_object()) {
        return Some(SesReceiptAction::AddHeader {
            header_name: ah.get("HeaderName").and_then(|v| v.as_str())?.to_string(),
            header_value: ah.get("HeaderValue").and_then(|v| v.as_str())?.to_string(),
        });
    }
    if let Some(s) = obj.get("StopAction").and_then(|v| v.as_object()) {
        return Some(SesReceiptAction::Stop {
            scope: s
                .get("Scope")
                .and_then(|v| v.as_str())
                .unwrap_or("RuleSet")
                .to_string(),
            topic_arn: s.get("TopicArn").and_then(|v| v.as_str()).map(String::from),
        });
    }
    None
}

/// Generate an N-character alphanumeric id for API Gateway v2 resources.
/// AWS HTTP API ids are 10 chars; routes/integrations/etc are similarly
/// short. This mirrors the runtime crate's id shape.
fn make_apigwv2_id(n: usize) -> String {
    let s = uuid::Uuid::new_v4().simple().to_string();
    s[..n.min(s.len())].to_string()
}

/// Lowercase the first letter of each key in a JSON object, recursively.
/// CloudFormation property names are PascalCase (`BurstLimit`,
/// `RateLimit`); the runtime API Gateway service stores values keyed in
/// camelCase (`burstLimit`, `rateLimit`). Used at the CFN/service
/// boundary so JSON pulled from the template can flow into the runtime
/// state without renaming each leaf by hand.
/// Coerce a CFN-resolved Number/String parameter into i64. CFN
/// parameters surface here as `Value::String` after `Ref` substitution,
/// even when the parameter `Type` is `Number`, so we need both paths.
fn cfn_as_i64(v: &serde_json::Value) -> Option<i64> {
    if let Some(n) = v.as_i64() {
        return Some(n);
    }
    v.as_str().and_then(|s| s.parse::<i64>().ok())
}

fn lowercase_first_keys(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, v) in map {
                let new_key = if let Some(first) = k.chars().next() {
                    let mut s = String::with_capacity(k.len());
                    s.extend(first.to_lowercase());
                    s.push_str(&k[first.len_utf8()..]);
                    s
                } else {
                    k
                };
                out.insert(new_key, lowercase_first_keys(v));
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.into_iter().map(lowercase_first_keys).collect())
        }
        other => other,
    }
}

/// Synthesize the per-domain DNS validation record list for a
/// CFN-provisioned cert. Mirrors the runtime ACM path: each name gets
/// a SUCCESS record (since CFN-issued certs are auto-validated above)
/// and an `_amzn-validations.<domain>.` resource record so callers
/// that read DescribeCertificate see the same shape they'd expect
/// from a real ACM-issued cert.
///
/// EMAIL validation addresses its challenge to the entry's `ValidationDomain`
/// from `DomainValidationOptions`, falling back to the domain itself. An entry
/// that sets `ValidationDomain` must name a domain on the certificate and a
/// validation domain equal to it or a superdomain of it, as ACM requires.
fn synth_acm_domain_validation(
    domain_name: &str,
    sans: &[String],
    validation_method: &str,
    domain_validation_options: Option<&serde_json::Value>,
) -> Result<Vec<AcmDomainValidation>, String> {
    let mut all = vec![domain_name.to_string()];
    for s in sans {
        if !all.contains(s) {
            all.push(s.clone());
        }
    }
    for opt in domain_validation_options
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
    {
        let Some(vd) = opt.get("ValidationDomain") else {
            continue;
        };
        let domain = opt
            .get("DomainName")
            .and_then(|d| d.as_str())
            .filter(|d| all.iter().any(|n| n == d))
            .ok_or_else(|| {
                "DomainValidationOptions entry must name a domain on the certificate".to_string()
            })?;
        let vd = vd.as_str().unwrap_or_default();
        if !fakecloud_acm::validation_domain_covers(domain, vd) {
            return Err(format!(
                "ValidationDomain {vd:?} must be {domain} or a superdomain of it"
            ));
        }
    }
    Ok(all
        .into_iter()
        .map(|name| AcmDomainValidation {
            validation_status: "SUCCESS".to_string(),
            validation_method: validation_method.to_string(),
            resource_record_name: Some(format!("_amzn-validations.{name}.")),
            resource_record_type: Some("CNAME".to_string()),
            resource_record_value: Some(format!("{}.acm-validations.aws.", Uuid::new_v4())),
            http_redirect_from: None,
            http_redirect_to: None,
            validation_domain: (validation_method == "EMAIL").then(|| {
                domain_validation_options
                    .and_then(|v| v.as_array())
                    .and_then(|opts| {
                        opts.iter().find(|o| {
                            o.get("DomainName").and_then(|d| d.as_str()) == Some(name.as_str())
                        })
                    })
                    .and_then(|o| o.get("ValidationDomain").and_then(|d| d.as_str()))
                    .unwrap_or(&name)
                    .to_string()
            }),
            domain_name: name,
        })
        .collect())
}

/// Convert CFN `Tags` array into the ACM crate's tag map form.
fn parse_acm_tags(value: Option<&serde_json::Value>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    if let Some(arr) = value.and_then(|v| v.as_array()) {
        for t in arr {
            if let (Some(k), Some(v)) = (
                t.get("Key").and_then(|v| v.as_str()),
                t.get("Value").and_then(|v| v.as_str()),
            ) {
                out.insert(k.to_string(), v.to_string());
            }
        }
    }
    out
}

/// Convert CFN `Tags` array into the ECS `TagEntry` form.
fn parse_ecs_tags(value: Option<&serde_json::Value>) -> Vec<EcsTagEntry> {
    let Some(arr) = value.and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|t| {
            let key = t.get("Key").and_then(|v| v.as_str())?.to_string();
            let value = t.get("Value").and_then(|v| v.as_str())?.to_string();
            Some(EcsTagEntry { key, value })
        })
        .collect()
}

/// Strip the cluster ARN prefix when CFN passes a Ref-resolved name or
/// a GetAtt-resolved ARN; ECS internal state keys clusters by name.
fn parse_ecs_cluster_name(input: &str) -> String {
    if let Some(after) = input.split(":cluster/").nth(1) {
        return after.to_string();
    }
    input.to_string()
}

/// Pull `(family, revision)` out of a task definition ARN tail like
/// `task-definition/web:3`. Returns `(family, revision)` or
/// `(input, 1)` for unrecognised shapes.
fn parse_td_arn(input: &str) -> (String, i32) {
    let suffix = input.rsplit('/').next().unwrap_or(input);
    if let Some((family, rev)) = suffix.split_once(':') {
        if let Ok(revision) = rev.parse::<i32>() {
            return (family.to_string(), revision);
        }
    }
    (input.to_string(), 1)
}

/// Pull `(cluster, service)` out of a service ARN like
/// `arn:aws:ecs:us-east-1:000000000000:service/<cluster>/<service>`.
fn parse_service_arn(input: &str) -> Option<(String, String)> {
    let after = input.split(":service/").nth(1)?;
    let mut parts = after.splitn(2, '/');
    let cluster = parts.next()?.to_string();
    let service = parts.next()?.to_string();
    Some((cluster, service))
}

/// Parse CFN-shape Tags array into the RDS crate's tag form.
fn parse_rds_tags(value: Option<&serde_json::Value>) -> Vec<RdsTag> {
    let Some(arr) = value.and_then(|v| v.as_array()) else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|t| {
            let key = t.get("Key").and_then(|v| v.as_str())?.to_string();
            let value = t.get("Value").and_then(|v| v.as_str())?.to_string();
            Some(RdsTag { key, value })
        })
        .collect()
}

/// Lazy-create an entry in the RDS `extras` bucket so the provisioner
/// doesn't have to re-implement the `BTreeMap::entry` boilerplate per
/// resource type.
fn rds_extras_mut<'a>(
    state: &'a mut fakecloud_rds::RdsState,
    category: &str,
) -> &'a mut BTreeMap<String, serde_json::Value> {
    state.extras.entry(category.to_string()).or_default()
}

/// Parse a JSON array-of-strings property. Returns empty Vec when the
/// value is missing or shaped wrong; matches the tolerant input handling
/// used by the runtime Cognito service.
fn parse_cognito_string_array(value: Option<&serde_json::Value>) -> Vec<String> {
    value
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default()
}

fn parse_cognito_password_policy(value: Option<&serde_json::Value>) -> PasswordPolicy {
    let Some(inner) = value
        .and_then(|v| v.get("PasswordPolicy"))
        .and_then(|v| v.as_object())
    else {
        return PasswordPolicy::default();
    };
    let mut p = PasswordPolicy::default();
    if let Some(n) = inner.get("MinimumLength").and_then(|v| v.as_i64()) {
        p.minimum_length = n;
    }
    if let Some(b) = inner.get("RequireUppercase").and_then(|v| v.as_bool()) {
        p.require_uppercase = b;
    }
    if let Some(b) = inner.get("RequireLowercase").and_then(|v| v.as_bool()) {
        p.require_lowercase = b;
    }
    if let Some(b) = inner.get("RequireNumbers").and_then(|v| v.as_bool()) {
        p.require_numbers = b;
    }
    if let Some(b) = inner.get("RequireSymbols").and_then(|v| v.as_bool()) {
        p.require_symbols = b;
    }
    if let Some(n) = inner
        .get("TemporaryPasswordValidityDays")
        .and_then(|v| v.as_i64())
    {
        p.temporary_password_validity_days = n;
    }
    p
}

fn parse_cognito_schema_attribute(value: &serde_json::Value) -> Option<SchemaAttribute> {
    let name = value.get("Name").and_then(|v| v.as_str())?.to_string();
    Some(SchemaAttribute {
        name,
        attribute_data_type: value
            .get("AttributeDataType")
            .and_then(|v| v.as_str())
            .unwrap_or("String")
            .to_string(),
        developer_only_attribute: value
            .get("DeveloperOnlyAttribute")
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
        mutable: value
            .get("Mutable")
            .and_then(|v| v.as_bool())
            .unwrap_or(true),
        required: value
            .get("Required")
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
        string_attribute_constraints: None,
        number_attribute_constraints: None,
    })
}

fn parse_cognito_tags(value: Option<&serde_json::Value>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    if let Some(obj) = value.and_then(|v| v.as_object()) {
        for (k, v) in obj {
            if let Some(s) = v.as_str() {
                out.insert(k.clone(), s.to_string());
            }
        }
    }
    out
}

fn parse_cognito_email_configuration(
    value: Option<&serde_json::Value>,
) -> Option<EmailConfiguration> {
    let inner = value?.as_object()?;
    Some(EmailConfiguration {
        source_arn: inner
            .get("SourceArn")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        reply_to_email_address: inner
            .get("ReplyToEmailAddress")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        email_sending_account: inner
            .get("EmailSendingAccount")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        from_email_address: inner
            .get("From")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        configuration_set: inner
            .get("ConfigurationSet")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
    })
}

fn parse_cognito_sms_configuration(value: Option<&serde_json::Value>) -> Option<SmsConfiguration> {
    let inner = value?.as_object()?;
    Some(SmsConfiguration {
        sns_caller_arn: inner
            .get("SnsCallerArn")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        external_id: inner
            .get("ExternalId")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
        sns_region: inner
            .get("SnsRegion")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string()),
    })
}

fn parse_cognito_admin_create_user_config(
    value: Option<&serde_json::Value>,
) -> Option<AdminCreateUserConfig> {
    let inner = value?.as_object()?;
    Some(AdminCreateUserConfig {
        allow_admin_create_user_only: inner
            .get("AllowAdminCreateUserOnly")
            .and_then(|v| v.as_bool()),
        invite_message_template: None,
        unused_account_validity_days: inner
            .get("UnusedAccountValidityDays")
            .and_then(|v| v.as_i64()),
    })
}

fn parse_cognito_account_recovery(
    value: Option<&serde_json::Value>,
) -> Option<AccountRecoverySetting> {
    let arr = value?.get("RecoveryMechanisms")?.as_array()?;
    Some(AccountRecoverySetting {
        recovery_mechanisms: arr
            .iter()
            .filter_map(|m| {
                let name = m.get("Name").and_then(|v| v.as_str())?.to_string();
                let priority = m.get("Priority").and_then(|v| v.as_i64()).unwrap_or(1);
                Some(RecoveryOption { name, priority })
            })
            .collect(),
    })
}

/// `property` is the top-level property `value` came from
/// (`S3DestinationConfiguration` or `ExtendedS3DestinationConfiguration`).
fn parse_firehose_s3_destination(
    value: &serde_json::Value,
    property: &str,
) -> Result<S3Destination, String> {
    // Template values (a `Ref` to a parameter, say) arrive as strings; give
    // every modeled boolean / number its API type before parsing, so nested
    // blocks echoed by DescribeDeliveryStream match the Firehose model.
    let value = firehose::coerce_firehose_scalars(value.clone(), property)?;
    let destination = fakecloud_firehose::config::parse_s3_destination(&value)
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "S3 destination requires RoleARN and BucketARN".to_string())?;
    Ok(destination)
}

/// Whether a delete failed only because the resource is already gone, which AWS
/// treats as deleted. Either the error's AWS code says not found (`*.NotFound`,
/// `NoSuch*`, `ResourceNotFoundException`, `EntityNotFound`,
/// `EntityNotFoundException`), or its message names `physical_id` itself as not
/// found. A message about some other missing resource (a dependency) is a real
/// failure.
pub(crate) fn is_not_found_error(error: &str, physical_id: &str) -> bool {
    if error_code(error).is_some_and(|code| {
        code.ends_with(".NotFound")
            || code.starts_with("NoSuch")
            || matches!(
                code,
                "ResourceNotFoundException" | "EntityNotFound" | "EntityNotFoundException"
            )
    }) {
        return true;
    }
    const PHRASES: &[&str] = &["not found", "does not exist", "doesn't exist"];
    !physical_id.is_empty()
        && error.contains(physical_id)
        && PHRASES.iter().any(|p| error.contains(p))
}

/// The AWS error code a provisioner error carries: `EC2 <Action> failed (<Code>):
/// ...` from `ec2_dispatch`, or a leading `<Code>: ...` from the other service
/// dispatchers.
fn error_code(error: &str) -> Option<&str> {
    let code = if let Some(rest) = error.strip_prefix("EC2 ") {
        rest.split_once(" failed (")?.1.split_once("):")?.0
    } else {
        error.split_once(": ")?.0
    };
    (!code.is_empty() && code.chars().all(|c| c.is_ascii_alphanumeric() || c == '.'))
        .then_some(code)
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::RwLock;

    pub(super) fn make_provisioner() -> ResourceProvisioner {
        let mut prov = ResourceProvisioner {
            sqs_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "http://localhost:4566",
                ),
            )),
            sns_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "http://localhost:4566",
                ),
            )),
            ssm_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "http://localhost:4566",
                ),
            )),
            iam_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", "http://localhost:4566"),
            )),
            s3_state: Arc::new(RwLock::new(fakecloud_core::multi_account::MultiAccountState::new(
                "123456789012",
                "us-east-1", "",
            ))),
            eventbridge_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            dynamodb_state: Arc::new(RwLock::new(fakecloud_core::multi_account::MultiAccountState::new(
                "123456789012",
                "us-east-1", "",
            ))),
            logs_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            lambda_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            secretsmanager_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            kinesis_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            kms_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            ecr_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            cloudwatch_state: Arc::new(RwLock::new(fakecloud_cloudwatch::CloudWatchAccounts::new())),
            elbv2_state: Arc::new(RwLock::new(fakecloud_elbv2::Elbv2Accounts::new())),
            organizations_state: Arc::new(RwLock::new(fakecloud_organizations::OrganizationsRegistry::default())),
            cognito_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            rds_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            ec2_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            autoscaling_state: Arc::new(RwLock::new(
                fakecloud_autoscaling::AutoScalingAccounts::new(),
            )),
            batch_state: Arc::new(RwLock::new(fakecloud_batch::BatchAccounts::new())),
            pipes_state: Arc::new(RwLock::new(fakecloud_pipes::PipesAccounts::new())),
            ecs_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            acm_state: Arc::new(RwLock::new(fakecloud_acm::AcmAccounts::new())),
            acmpca_state: Arc::new(RwLock::new(fakecloud_acmpca::AcmPcaAccounts::new())),
            config_state: Arc::new(RwLock::new(fakecloud_config::ConfigAccounts::new())),
            route53resolver_state: Arc::new(RwLock::new(
                fakecloud_route53resolver::Route53ResolverAccounts::new(),
            )),
            elasticache_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            route53_state: Arc::new(RwLock::new(fakecloud_route53::Route53Accounts::new())),
            cloudfront_state: Arc::new(RwLock::new(
                fakecloud_cloudfront::CloudFrontAccounts::new(),
            )),
            cloudformation_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            stepfunctions_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            wafv2_state: Arc::new(RwLock::new(fakecloud_wafv2::Wafv2Accounts::default())),
            apigateway_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            apigatewayv2_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            ses_state: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            app_autoscaling_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_application_autoscaling::ApplicationAutoScalingAccounts::new(),
            )),
            athena_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_athena::AthenaAccounts::new(),
            )),
            firehose_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_firehose::FirehoseAccounts::new(),
            )),
            firehose_engine: None,
            glue_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_glue::GlueAccounts::new(),
            )),
            eks_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            servicediscovery_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            codeartifact_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            codecommit_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            efs_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            elasticbeanstalk_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_elasticbeanstalk::EbAccounts::new(),
            )),
            mq_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            kafka_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            ka2_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            redshift_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_redshift::RedshiftAccounts::new(),
            )),
            docdb_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            neptune_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            codepipeline_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            codebuild_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            codedeploy_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            opensearch_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            emr_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            sagemaker_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            backup_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            appsync_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            timestream_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            mwaa_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            amplify_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            iot_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            appconfig_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            scheduler_state: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
            )),
            delivery: Arc::new(DeliveryBus::new()),
            lambda_runtime: None,
            iam_mode: Default::default(),
            rds_runtime: None,
            ec2_runtime: None,
            ecs_runtime: None,
            elasticache_runtime: None,
            mq_runtime: None,
            kafka_runtime: None,
            opensearch_runtime: None,
            pending_container_spawns: Arc::new(parking_lot::Mutex::new(Vec::new())),
            pending_container_teardowns: Arc::new(parking_lot::Mutex::new(Vec::new())),
            pending_custom_invokes: Arc::new(parking_lot::Mutex::new(Vec::new())),
            defer_custom_invokes: false,
            s3_store: Arc::new(fakecloud_persistence::s3::MemoryS3Store::new()),
            kms_hook: None,
            quota_provider: None,
            event_source_lookup: None,
            account_id: "123456789012".to_string(),
            region: "us-east-1".to_string(),
            stack_id: "arn:aws:cloudformation:us-east-1:123456789012:stack/test/00000000-0000-0000-0000-000000000000".to_string(),
            strict_unknown_types: false,
            reused_names: Default::default(),
            reprovision_losses: Default::default(),
            custom_responses: Default::default(),
            custom_failures: Default::default(),
            guard_stack_id: None,
        };
        // Wire KMS like the server does, over the provisioner's own KMS state.
        prov.kms_hook = Some(Arc::new(fakecloud_kms::hook::KmsServiceHook::new(
            prov.kms_state.clone(),
            Default::default(),
        )));
        // Seed EC2 region state so default resources (VPC, subnets, etc.) exist.
        prov.ec2_state
            .write()
            .regional_mut("123456789012", "us-east-1");
        prov
    }

    pub(super) fn make_resource(
        resource_type: &str,
        logical_id: &str,
        props: serde_json::Value,
    ) -> ResourceDefinition {
        ResourceDefinition {
            logical_id: logical_id.to_string(),
            resource_type: resource_type.to_string(),
            properties: props,
            deletion_policy: None,
            update_replace_policy: None,
        }
    }

    #[test]
    fn cloudwatch_alarm_provisions_and_updates_metrics() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::CloudWatch::Alarm",
                "A",
                serde_json::json!({
                    "AlarmName": "math-alarm",
                    "ComparisonOperator": "GreaterThanUpperThreshold",
                    "EvaluationPeriods": 1,
                    "ThresholdMetricId": "ad1",
                    "Metrics": [
                        {"Id": "e1", "Expression": "m1", "Label": "expr", "ReturnData": true},
                        {"Id": "m1", "ReturnData": false, "MetricStat": {
                            "Metric": {
                                "Namespace": "AWS/EC2",
                                "MetricName": "CPUUtilization",
                                "Dimensions": [{"Name": "InstanceId", "Value": "i-123"}]
                            },
                            "Period": 300,
                            "Stat": "Average"
                        }}
                    ]
                }),
            ))
            .expect("alarm provisions");

        {
            let cw = prov.cloudwatch_state.read();
            let acct = cw.get("123456789012").unwrap();
            let alarm = acct
                .alarms_in("us-east-1")
                .unwrap()
                .get("math-alarm")
                .unwrap();
            assert_eq!(alarm.metrics.len(), 2, "Metrics parsed on create");
            assert_eq!(alarm.metrics[0].id, "e1");
            assert_eq!(alarm.metrics[0].expression.as_deref(), Some("m1"));
            assert_eq!(alarm.metrics[0].return_data, Some(true));
            assert_eq!(alarm.threshold_metric_id.as_deref(), Some("ad1"));
            let stat = alarm.metrics[1].metric_stat.as_ref().unwrap();
            assert_eq!(stat.metric_name.as_deref(), Some("CPUUtilization"));
            assert_eq!(
                stat.dimensions.get("InstanceId").map(String::as_str),
                Some("i-123")
            );
            assert_eq!(stat.stat.as_deref(), Some("Average"));
            assert_eq!(stat.period, Some(300));
        }

        // Update replaces the Metrics list AND refreshes ThresholdMetricId.
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::CloudWatch::Alarm",
                "A",
                serde_json::json!({
                    "AlarmName": "math-alarm",
                    "ComparisonOperator": "GreaterThanUpperThreshold",
                    "EvaluationPeriods": 1,
                    "ThresholdMetricId": "ad2",
                    "Metrics": [{"Id": "e2", "Expression": "m1*2", "ReturnData": true}]
                }),
            ),
        )
        .expect("update succeeds")
        .expect("AWS::CloudWatch::Alarm is updatable");

        let cw = prov.cloudwatch_state.read();
        let acct = cw.get("123456789012").unwrap();
        let alarm = acct
            .alarms_in("us-east-1")
            .unwrap()
            .get("math-alarm")
            .unwrap();
        assert_eq!(alarm.metrics.len(), 1, "Metrics re-parsed on update");
        assert_eq!(alarm.metrics[0].id, "e2");
        assert_eq!(alarm.metrics[0].expression.as_deref(), Some("m1*2"));
        // ThresholdMetricId reflects the updated definition, not the stale one.
        assert_eq!(
            alarm.threshold_metric_id.as_deref(),
            Some("ad2"),
            "ThresholdMetricId refreshed on update"
        );
    }

    #[test]
    fn appconfig_application_update_preserves_children_and_id() {
        // bug-audit 2026-07-27 (cycle 5): without an in-place update arm an
        // AppConfig application fell through to reprovision (delete + create) on
        // any property or tag edit, churning the random app id and dropping the
        // nested environments/profiles. The update arm must mutate in place.
        let prov = make_provisioner();
        let app = prov
            .create_resource(&make_resource(
                "AWS::AppConfig::Application",
                "App",
                serde_json::json!({
                    "Name": "my-app",
                    "Description": "v1",
                    "Tags": [{"Key": "env", "Value": "dev"}]
                }),
            ))
            .expect("app provisions");
        let app_id = app.physical_id.clone();

        let env = prov
            .create_resource(&make_resource(
                "AWS::AppConfig::Environment",
                "Env",
                serde_json::json!({"ApplicationId": app_id, "Name": "prod"}),
            ))
            .expect("env provisions");
        assert!(env.physical_id.starts_with(&format!("{app_id}|")));

        let updated = prov
            .update_resource(
                &app,
                &make_resource(
                    "AWS::AppConfig::Application",
                    "App",
                    serde_json::json!({
                        "Name": "my-app",
                        "Description": "v2",
                        "Tags": [{"Key": "env", "Value": "prod"}]
                    }),
                ),
            )
            .expect("update succeeds")
            .expect("AWS::AppConfig::Application is updatable");
        assert_eq!(
            updated.physical_id, app_id,
            "application id preserved (not churned by reprovision)"
        );

        let g = prov.appconfig_state.read();
        let st = g.get("123456789012").unwrap();
        let record = st
            .applications
            .get(&app_id)
            .expect("application still exists under its original id");
        assert_eq!(record.description.as_deref(), Some("v2"));
        assert_eq!(
            record.environments.len(),
            1,
            "child environment preserved across the in-place update"
        );
    }

    #[test]
    fn route53_hosted_zone_comment_update_is_in_place_but_name_change_replaces() {
        // bug-audit 2026-07-27 (cycle 5): reprovision on a comment/tag edit would
        // churn the zone id + name servers and wipe every record set. A comment
        // change must be in-place (id preserved); a Name change (immutable) must
        // still replace.
        let prov = make_provisioner();
        let zone = prov
            .create_resource(&make_resource(
                "AWS::Route53::HostedZone",
                "Z",
                serde_json::json!({"Name": "example.com", "HostedZoneConfig": {"Comment": "v1"}}),
            ))
            .expect("zone provisions");
        let zid = zone.physical_id.clone();

        // Comment-only change: in place, same id.
        let after_comment = prov
            .update_resource(
                &zone,
                &make_resource(
                    "AWS::Route53::HostedZone",
                    "Z",
                    serde_json::json!({"Name": "example.com", "HostedZoneConfig": {"Comment": "v2"}}),
                ),
            )
            .expect("update succeeds")
            .expect("updatable");
        assert_eq!(
            after_comment.physical_id, zid,
            "comment update keeps zone id"
        );
        {
            let accounts = prov.route53_state.read();
            let state = accounts.get(&prov.account_id).unwrap();
            let z = state.hosted_zones.get(&zid).expect("zone preserved");
            assert_eq!(z.comment.as_deref(), Some("v2"));
        }

        // Name change: immutable -> replacement mints a new id.
        let after_name = prov
            .update_resource(
                &after_comment,
                &make_resource(
                    "AWS::Route53::HostedZone",
                    "Z",
                    serde_json::json!({"Name": "renamed.com", "HostedZoneConfig": {"Comment": "v2"}}),
                ),
            )
            .expect("update succeeds")
            .expect("updatable");
        assert_ne!(
            after_name.physical_id, zid,
            "a Name change replaces the zone (new id)"
        );
    }

    #[test]
    fn servicediscovery_updates_preserve_instances_and_ids() {
        // bug-audit 2026-07-27 (cycle 5): without update arms a namespace/service
        // fell through to reprovision on a Description edit, churning the ns-/srv-
        // id and dropping the namespace's services / the service's registered
        // instances.
        let prov = make_provisioner();
        let ns = prov
            .create_resource(&make_resource(
                "AWS::ServiceDiscovery::HttpNamespace",
                "NS",
                serde_json::json!({"Name": "myns", "Description": "v1"}),
            ))
            .expect("namespace provisions");
        let ns_id = ns.physical_id.clone();
        let svc = prov
            .create_resource(&make_resource(
                "AWS::ServiceDiscovery::Service",
                "Svc",
                serde_json::json!({"Name": "mysvc", "NamespaceId": ns_id, "Description": "v1"}),
            ))
            .expect("service provisions");
        let svc_id = svc.physical_id.clone();

        // Simulate registered instances on the service.
        {
            let mut accounts = prov.servicediscovery_state.write();
            let state = accounts.get_or_create("123456789012");
            state.services.get_mut(&svc_id).unwrap().instance_count = 3;
        }

        let svc_up = prov
            .update_resource(
                &svc,
                &make_resource(
                    "AWS::ServiceDiscovery::Service",
                    "Svc",
                    serde_json::json!({"Name": "mysvc", "NamespaceId": ns_id, "Description": "v2"}),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(svc_up.physical_id, svc_id, "service id preserved");

        let ns_up = prov
            .update_resource(
                &ns,
                &make_resource(
                    "AWS::ServiceDiscovery::HttpNamespace",
                    "NS",
                    serde_json::json!({"Name": "myns", "Description": "v2"}),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(ns_up.physical_id, ns_id, "namespace id preserved");

        let accounts = prov.servicediscovery_state.read();
        let state = accounts.get("123456789012").unwrap();
        let s = state.services.get(&svc_id).expect("service still exists");
        assert_eq!(s.description.as_deref(), Some("v2"));
        assert_eq!(
            s.instance_count, 3,
            "registered instances preserved across the in-place update"
        );
        let n = state
            .namespaces
            .get(&ns_id)
            .expect("namespace still exists");
        assert_eq!(n.description.as_deref(), Some("v2"));
        assert_eq!(
            n.service_count, 1,
            "service_count preserved (service not orphaned by reprovision)"
        );
    }

    #[test]
    fn wafv2_updates_preserve_arn_and_id() {
        // bug-audit 2026-07-27 (cycle 5): without update arms a WebACL/IPSet/etc
        // fell through to reprovision on a rules/addresses edit, minting a new
        // ARN/Id and dangling WebACL rules / WebACLAssociation / CloudFront
        // WebACLId references. Updates must be in place.
        let prov = make_provisioner();
        let acl = prov
            .create_resource(&make_resource(
                "AWS::WAFv2::WebACL",
                "Acl",
                serde_json::json!({
                    "Name": "a", "Scope": "REGIONAL",
                    "DefaultAction": {"Allow": {}}, "Rules": [], "VisibilityConfig": {}
                }),
            ))
            .expect("web acl provisions");
        let acl_arn = acl.physical_id.clone();

        let ipset = prov
            .create_resource(&make_resource(
                "AWS::WAFv2::IPSet",
                "Ip",
                serde_json::json!({
                    "Name": "ip", "Scope": "REGIONAL",
                    "IPAddressVersion": "IPV4", "Addresses": ["1.2.3.4/32"]
                }),
            ))
            .expect("ip set provisions");
        let ip_arn = ipset.physical_id.clone();

        let acl_up = prov
            .update_resource(
                &acl,
                &make_resource(
                    "AWS::WAFv2::WebACL",
                    "Acl",
                    serde_json::json!({
                        "Name": "a", "Scope": "REGIONAL",
                        "DefaultAction": {"Block": {}},
                        "Rules": [{"Name": "r1"}], "VisibilityConfig": {}
                    }),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(acl_up.physical_id, acl_arn, "WebACL ARN preserved");

        let ip_up = prov
            .update_resource(
                &ipset,
                &make_resource(
                    "AWS::WAFv2::IPSet",
                    "Ip",
                    serde_json::json!({
                        "Name": "ip", "Scope": "REGIONAL", "IPAddressVersion": "IPV4",
                        "Addresses": ["5.6.7.8/32", "9.10.11.12/32"]
                    }),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(ip_up.physical_id, ip_arn, "IPSet ARN preserved");

        let accounts = prov.wafv2_state.read();
        let state = accounts.region("123456789012", "us-east-1").unwrap();
        let a = state
            .web_acls
            .get(&("REGIONAL".to_string(), "a".to_string()))
            .unwrap();
        assert_eq!(a.arn, acl_arn);
        assert_eq!(a.rules.len(), 1, "WebACL rules updated in place");
        let ip = state
            .ip_sets
            .get(&("REGIONAL".to_string(), "ip".to_string()))
            .unwrap();
        assert_eq!(ip.arn, ip_arn);
        assert_eq!(ip.addresses.len(), 2, "IPSet addresses updated in place");
    }

    #[test]
    fn organizations_updates_are_in_place_not_reprovisioned() {
        // bug-audit 2026-07-27 (cycle 5): without update arms these fell through
        // to reprovision, churning the OU/policy id (dangling attachments) and
        // minting a brand-new member account. Updates must be in place.
        let prov = make_provisioner();
        prov.create_resource(&make_resource(
            "AWS::Organizations::Organization",
            "Org",
            serde_json::json!({"FeatureSet": "ALL"}),
        ))
        .expect("org provisions");
        let root_id = {
            let g = prov.organizations_state.read();
            g.sole().unwrap().root_id.clone()
        };

        let ou = prov
            .create_resource(&make_resource(
                "AWS::Organizations::OrganizationalUnit",
                "OU",
                serde_json::json!({"Name": "team", "ParentId": root_id}),
            ))
            .expect("ou provisions");
        let ou_id = ou.physical_id.clone();

        let policy = prov
            .create_resource(&make_resource(
                "AWS::Organizations::Policy",
                "Pol",
                serde_json::json!({"Name": "p1", "Content": "{}", "TargetIds": [ou_id]}),
            ))
            .expect("policy provisions");
        let pol_id = policy.physical_id.clone();

        let acct = prov
            .create_resource(&make_resource(
                "AWS::Organizations::Account",
                "Acc",
                serde_json::json!({"AccountName": "dev", "Email": "dev@example.com"}),
            ))
            .expect("account provisions");
        let acct_id = acct.physical_id.clone();

        // OU rename: id preserved.
        let ou_up = prov
            .update_resource(
                &ou,
                &make_resource(
                    "AWS::Organizations::OrganizationalUnit",
                    "OU",
                    serde_json::json!({"Name": "team-renamed", "ParentId": root_id}),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(ou_up.physical_id, ou_id, "OU id preserved");

        // Policy content change: id preserved, still attached to the OU.
        let pol_up = prov
            .update_resource(
                &policy,
                &make_resource(
                    "AWS::Organizations::Policy",
                    "Pol",
                    serde_json::json!({"Name": "p1", "Content": "{\"v\":2}", "TargetIds": [ou_id]}),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(pol_up.physical_id, pol_id, "policy id preserved");

        // Account tag edit: must NOT mint a new member account.
        let acct_up = prov
            .update_resource(
                &acct,
                &make_resource(
                    "AWS::Organizations::Account",
                    "Acc",
                    serde_json::json!({
                        "AccountName": "dev",
                        "Email": "dev@example.com",
                        "Tags": [{"Key": "env", "Value": "dev"}]
                    }),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(
            acct_up.physical_id, acct_id,
            "account id preserved (not a new member account)"
        );

        let g = prov.organizations_state.read();
        let org = g.sole().unwrap();
        assert_eq!(org.ous.get(&ou_id).unwrap().name, "team-renamed");
        assert_eq!(org.policies.get(&pol_id).unwrap().content, "{\"v\":2}");
        assert!(
            org.attachments
                .get(&ou_id)
                .map(|s| s.contains(&pol_id))
                .unwrap_or(false),
            "policy still attached to the OU after the in-place update"
        );
        assert!(org.accounts.contains_key(&acct_id), "same account persists");
    }

    #[test]
    fn cloudfront_distribution_update_is_in_place() {
        // bug-audit 2026-07-27 (cycle 5): without an update arm a Distribution
        // fell through to reprovision on any config edit, minting a new id +
        // *.cloudfront.net domain + ARN and breaking Ref/GetAtt DomainName and
        // Route53 aliases. The update must mutate the config in place.
        let prov = make_provisioner();
        let cfg = |comment: &str, enabled: bool| {
            serde_json::json!({"DistributionConfig": {
                "Comment": comment, "Enabled": enabled,
                "Origins": [{
                    "Id": "o1", "DomainName": "ex.com",
                    "CustomOriginConfig": {
                        "HTTPPort": 80, "HTTPSPort": 443,
                        "OriginProtocolPolicy": "http-only"
                    }
                }],
                "DefaultCacheBehavior": {
                    "TargetOriginId": "o1", "ViewerProtocolPolicy": "allow-all",
                    "ForwardedValues": {"QueryString": false}
                }
            }})
        };
        let dist = prov
            .create_resource(&make_resource(
                "AWS::CloudFront::Distribution",
                "D",
                cfg("v1", true),
            ))
            .expect("distribution provisions");
        let id = dist.physical_id.clone();

        let up = prov
            .update_resource(
                &dist,
                &make_resource("AWS::CloudFront::Distribution", "D", cfg("v2", false)),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(
            up.physical_id, id,
            "distribution id preserved (not reprovisioned)"
        );

        let accounts = prov.cloudfront_state.read();
        let state = accounts.get(&prov.account_id).unwrap();
        let d = state
            .distributions
            .get(&id)
            .expect("distribution still exists");
        assert_eq!(d.config.comment, "v2", "config mutated in place");
        assert!(!d.config.enabled);
    }

    #[test]
    fn cloudfront_distribution_persists_aliases_and_extras() {
        // bug-audit 2026-07-28 (cycle 7) C4: create/update read only a subset of
        // DistributionConfig and dropped Aliases / CacheBehaviors /
        // CustomErrorResponses / Logging / Restrictions -> custom-domain aliases
        // + error/geo config silently vanished. They must round-trip.
        let prov = make_provisioner();
        let dist = prov
            .create_resource(&make_resource(
                "AWS::CloudFront::Distribution",
                "D",
                serde_json::json!({"DistributionConfig": {
                    "Comment": "c", "Enabled": true,
                    "Aliases": ["cdn.example.com", "www.example.com"],
                    "Origins": [{"Id": "o1", "DomainName": "ex.com",
                        "CustomOriginConfig": {"HTTPPort": 80, "HTTPSPort": 443,
                            "OriginProtocolPolicy": "http-only"}}],
                    "DefaultCacheBehavior": {"TargetOriginId": "o1", "ViewerProtocolPolicy": "allow-all",
                                             "ForwardedValues": {"QueryString": false}},
                    "CustomErrorResponses": [{"ErrorCode": 404, "ResponseCode": "200",
                        "ResponsePagePath": "/index.html"}],
                    "Logging": {"Bucket": "logs.s3.amazonaws.com", "IncludeCookies": true, "Prefix": "cf/"},
                    "Restrictions": {"GeoRestriction": {"RestrictionType": "whitelist",
                        "Locations": ["US", "CA"]}}
                }}),
            ))
            .expect("distribution provisions");
        let accounts = prov.cloudfront_state.read();
        let d = &accounts.get(&prov.account_id).unwrap().distributions[&dist.physical_id];
        let aliases = d.config.aliases.as_ref().expect("aliases persisted");
        assert_eq!(aliases.quantity, 2);
        assert_eq!(
            aliases.items.as_ref().unwrap().cname,
            vec!["cdn.example.com", "www.example.com"]
        );
        assert_eq!(
            d.config.custom_error_responses.as_ref().unwrap().quantity,
            1
        );
        assert_eq!(
            d.config.logging.as_ref().unwrap().bucket,
            "logs.s3.amazonaws.com"
        );
        let geo = &d.config.restrictions.as_ref().unwrap().geo_restriction;
        assert_eq!(geo.restriction_type, "whitelist");
        assert_eq!(geo.items.as_ref().unwrap().location, vec!["US", "CA"]);
    }

    #[test]
    fn glue_table_persists_storage_descriptor_and_partition_keys() {
        // bug-audit 2026-07-28 (cycle 7) C3: create/update hardcoded
        // storage_descriptor=None / partition_keys=[] / parameters={} and never
        // read TableInput.* -> a CFN-provisioned Glue table had no columns or
        // partitions; GetTable returned an empty schema.
        let prov = make_provisioner();
        prov.create_resource(&make_resource(
            "AWS::Glue::Database",
            "DB",
            serde_json::json!({"DatabaseInput": {"Name": "db1"}}),
        ))
        .expect("database provisions");
        prov.create_resource(&make_resource(
            "AWS::Glue::Table",
            "T",
            serde_json::json!({"DatabaseName": "db1", "TableInput": {
                "Name": "t1",
                "StorageDescriptor": {"Columns": [{"Name": "id", "Type": "int"},
                    {"Name": "name", "Type": "string"}], "Location": "s3://b/t1/"},
                "PartitionKeys": [{"Name": "dt", "Type": "string"}],
                "Parameters": {"classification": "parquet"}
            }}),
        ))
        .expect("table provisions");

        let accounts = prov.glue_state.read();
        let db = &accounts
            .get(&prov.account_id)
            .unwrap()
            .dbs_in(&prov.region)
            .unwrap()["db1"];
        let table = &db.tables["t1"];
        let sd = table
            .storage_descriptor
            .as_ref()
            .expect("storage descriptor persisted");
        assert_eq!(sd.columns.len(), 2);
        assert_eq!(sd.columns[0].name, "id");
        assert_eq!(sd.location.as_deref(), Some("s3://b/t1/"));
        assert_eq!(table.partition_keys.len(), 1);
        assert_eq!(table.partition_keys[0].name, "dt");
        assert_eq!(
            table.parameters.get("classification").map(String::as_str),
            Some("parquet")
        );
    }

    #[test]
    fn sfn_state_machine_revision_id_getatt_is_real() {
        // bug-audit 2026-07-28 (cycle 7) C5: the StateMachineRevisionId GetAtt
        // attribute was hardcoded "INITIAL"/"UPDATED" instead of the stored
        // revision UUID, so a StateMachineVersion wired via
        // !GetAtt Machine.StateMachineRevisionId stored the placeholder.
        let prov = make_provisioner();
        let sm = prov
            .create_resource(&make_resource(
                "AWS::StepFunctions::StateMachine",
                "M",
                serde_json::json!({
                    "StateMachineName": "m1",
                    "RoleArn": "arn:aws:iam::000000000000:role/r",
                    "DefinitionString": "{\"StartAt\":\"A\",\"States\":{\"A\":{\"Type\":\"Pass\",\"End\":true}}}"
                }),
            ))
            .expect("state machine provisions");
        let rev = sm
            .attributes
            .get("StateMachineRevisionId")
            .expect("revision id attribute present");
        assert_ne!(rev, "INITIAL", "must expose the real revision id");
        assert_eq!(rev.len(), 36, "revision id is a UUID: {rev}");
    }

    #[test]
    fn codedeploy_updates_preserve_dg_id_and_deployment_groups() {
        // bug-audit 2026-07-27 (cycle 5): reprovision on a CodeDeploy resource
        // churned the DeploymentGroup id (GetAtt Id) and, for the Application,
        // cascade-dropped every deployment group under it. Updates must be in
        // place.
        let prov = make_provisioner();
        let app = prov
            .create_resource(&make_resource(
                "AWS::CodeDeploy::Application",
                "App",
                serde_json::json!({"ApplicationName": "myapp", "ComputePlatform": "Server"}),
            ))
            .expect("app provisions");
        let dg = prov
            .create_resource(&make_resource(
                "AWS::CodeDeploy::DeploymentGroup",
                "Dg",
                serde_json::json!({
                    "ApplicationName": "myapp", "DeploymentGroupName": "dg1",
                    "ServiceRoleArn": "arn:aws:iam::123456789012:role/r1"
                }),
            ))
            .expect("deployment group provisions");
        let dg_id = prov.get_att(&dg, "Id").expect("dg id");

        // Update the DG service role -> deploymentGroupId (GetAtt Id) preserved.
        prov.update_resource(
            &dg,
            &make_resource(
                "AWS::CodeDeploy::DeploymentGroup",
                "Dg",
                serde_json::json!({
                    "ApplicationName": "myapp", "DeploymentGroupName": "dg1",
                    "ServiceRoleArn": "arn:aws:iam::123456789012:role/r2"
                }),
            ),
        )
        .expect("update ok")
        .expect("updatable");
        assert_eq!(
            prov.get_att(&dg, "Id"),
            Some(dg_id),
            "deploymentGroupId preserved across update"
        );

        // Update the application (tag edit) -> the deployment group is NOT
        // cascade-dropped.
        prov.update_resource(
            &app,
            &make_resource(
                "AWS::CodeDeploy::Application",
                "App",
                serde_json::json!({
                    "ApplicationName": "myapp", "ComputePlatform": "Server",
                    "Tags": [{"Key": "env", "Value": "prod"}]
                }),
            ),
        )
        .expect("update ok")
        .expect("updatable");
        let mut guard = prov.codedeploy_state.write();
        let st = guard.get_or_create("123456789012");
        assert!(
            st.deployment_groups
                .get("myapp")
                .and_then(|g| g.get("dg1"))
                .is_some(),
            "deployment group preserved across application update"
        );
    }

    #[test]
    fn elasticache_user_updates_preserve_backrefs() {
        // bug-audit 2026-07-27 (cycle 5): reprovision reset an ElastiCache
        // user's membership/password back-refs and a user group's
        // replication-group back-ref. Updates must be in place.
        let prov = make_provisioner();
        let user = prov
            .create_resource(&make_resource(
                "AWS::ElastiCache::User",
                "U",
                serde_json::json!({
                    "UserId": "u1", "UserName": "user1",
                    "AccessString": "on ~* +@all", "Engine": "redis"
                }),
            ))
            .expect("user provisions");
        let ug = prov
            .create_resource(&make_resource(
                "AWS::ElastiCache::UserGroup",
                "Ug",
                serde_json::json!({"UserGroupId": "ug1", "Engine": "redis", "UserIds": ["u1"]}),
            ))
            .expect("user group provisions");

        // Back-references a running replication group / group membership sets.
        {
            let mut accounts = prov.elasticache_state.write();
            let st = accounts.get_or_create("123456789012");
            let u = st.users.get_mut("u1").unwrap();
            u.password_count = 2;
            u.user_group_ids = vec!["ug1".to_string()];
            st.user_groups.get_mut("ug1").unwrap().replication_groups = vec!["rg1".to_string()];
        }

        prov.update_resource(
            &user,
            &make_resource(
                "AWS::ElastiCache::User",
                "U",
                serde_json::json!({
                    "UserId": "u1", "UserName": "user1", "AccessString": "off", "Engine": "redis"
                }),
            ),
        )
        .expect("update ok")
        .expect("updatable");
        prov.update_resource(
            &ug,
            &make_resource(
                "AWS::ElastiCache::UserGroup",
                "Ug",
                serde_json::json!({
                    "UserGroupId": "ug1", "Engine": "redis", "UserIds": ["u1", "u2"]
                }),
            ),
        )
        .expect("update ok")
        .expect("updatable");

        let mut accounts = prov.elasticache_state.write();
        let st = accounts.get_or_create("123456789012");
        let u = st.users.get("u1").unwrap();
        assert_eq!(u.access_string, "off", "AccessString updated in place");
        assert_eq!(u.password_count, 2, "password_count preserved");
        assert_eq!(
            u.user_group_ids,
            vec!["ug1".to_string()],
            "membership preserved"
        );
        let g = st.user_groups.get("ug1").unwrap();
        assert_eq!(
            g.user_ids,
            vec!["u1".to_string(), "u2".to_string()],
            "UserIds updated"
        );
        assert_eq!(
            g.replication_groups,
            vec!["rg1".to_string()],
            "replication_groups back-ref preserved"
        );
    }

    #[test]
    fn acm_email_validation_domain_comes_from_domain_validation_options() {
        let opts = serde_json::json!([
            { "DomainName": "shop.example.com", "ValidationDomain": "example.com" }
        ]);
        let dvs = synth_acm_domain_validation(
            "shop.example.com",
            &["api.example.com".to_string()],
            "EMAIL",
            Some(&opts),
        )
        .unwrap();
        assert_eq!(dvs[0].validation_domain.as_deref(), Some("example.com"));
        // A name without an entry is validated against itself.
        assert_eq!(dvs[1].validation_domain.as_deref(), Some("api.example.com"));

        let dns = synth_acm_domain_validation("shop.example.com", &[], "DNS", Some(&opts)).unwrap();
        assert!(dns[0].validation_domain.is_none());

        // An empty, unrelated or off-certificate override is rejected.
        for bad in [
            serde_json::json!([{ "DomainName": "shop.example.com", "ValidationDomain": "" }]),
            serde_json::json!([{ "DomainName": "shop.example.com", "ValidationDomain": "attacker.net" }]),
            serde_json::json!([{ "DomainName": "other.example.com", "ValidationDomain": "example.com" }]),
        ] {
            assert!(
                synth_acm_domain_validation("shop.example.com", &[], "EMAIL", Some(&bad)).is_err(),
                "{bad}"
            );
        }
        // A DNS-only entry (HostedZoneId, no ValidationDomain) is left alone.
        let dns_opts =
            serde_json::json!([{ "DomainName": "shop.example.com", "HostedZoneId": "Z1" }]);
        assert!(
            synth_acm_domain_validation("shop.example.com", &[], "DNS", Some(&dns_opts)).is_ok()
        );
    }

    #[test]
    fn acmpca_ca_update_preserves_key_and_activation() {
        // bug-audit 2026-07-27 (cycle 6): reprovision on a RevocationConfiguration
        // edit regenerated the CA key + CSR, dropped the installed cert, and
        // reverted an activated CA to PENDING_CERTIFICATE. The update must be in
        // place.
        let prov = make_provisioner();
        let ca = prov
            .create_resource(&make_resource(
                "AWS::ACMPCA::CertificateAuthority",
                "CA",
                serde_json::json!({
                    "Type": "ROOT", "KeyAlgorithm": "RSA_2048",
                    "SigningAlgorithm": "SHA256WITHRSA",
                    "Subject": {"CommonName": "my-ca"}
                }),
            ))
            .expect("CA provisions");
        let arn = ca.physical_id.clone();

        // Simulate activation: mark ACTIVE and capture the key/CSR.
        let (orig_key, orig_csr) = {
            let mut acc = prov.acmpca_state.write();
            let a = acc.accounts.get_mut("123456789012").unwrap();
            let rec = a.authorities.get_mut(&arn).unwrap();
            rec.status = "ACTIVE".to_string();
            (rec.ca_key_pem.clone(), rec.csr_pem.clone())
        };

        prov.update_resource(
            &ca,
            &make_resource(
                "AWS::ACMPCA::CertificateAuthority",
                "CA",
                serde_json::json!({
                    "Type": "ROOT", "KeyAlgorithm": "RSA_2048",
                    "SigningAlgorithm": "SHA256WITHRSA",
                    "Subject": {"CommonName": "my-ca"},
                    "RevocationConfiguration": {"CrlConfiguration": {"Enabled": false}}
                }),
            ),
        )
        .expect("update ok")
        .expect("updatable");

        let acc = prov.acmpca_state.read();
        let a = acc.accounts.get("123456789012").unwrap();
        let rec = a
            .authorities
            .get(&arn)
            .expect("CA still exists under its arn");
        assert_eq!(
            rec.status, "ACTIVE",
            "activation preserved (not reverted to PENDING)"
        );
        assert_eq!(
            rec.ca_key_pem, orig_key,
            "key material preserved (not regenerated)"
        );
        assert_eq!(rec.csr_pem, orig_csr, "CSR preserved");
    }

    #[test]
    fn ec2_internet_gateway_update_preserves_id() {
        // bug-audit 2026-07-27 (cycle 6): a tag-only edit reprovisioned the IGW,
        // churning the igw-id and orphaning VPCGatewayAttachment + routes.
        let prov = make_provisioner();
        let igw = prov
            .create_resource(&make_resource(
                "AWS::EC2::InternetGateway",
                "IGW",
                serde_json::json!({}),
            ))
            .expect("igw provisions");
        let id = igw.physical_id.clone();
        let up = prov
            .update_resource(
                &igw,
                &make_resource(
                    "AWS::EC2::InternetGateway",
                    "IGW",
                    serde_json::json!({"Tags": [{"Key": "env", "Value": "prod"}]}),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(up.physical_id, id, "internet gateway id preserved");
    }

    #[test]
    fn route53_health_check_update_preserves_id() {
        // bug-audit 2026-07-27 (cycle 6): a HealthCheckConfig edit reprovisioned
        // the health check, churning the HealthCheckId that RecordSets store for
        // failover routing.
        let prov = make_provisioner();
        let hc = prov
            .create_resource(&make_resource(
                "AWS::Route53::HealthCheck",
                "HC",
                serde_json::json!({"HealthCheckConfig": {
                    "Type": "HTTP", "ResourcePath": "/a",
                    "FullyQualifiedDomainName": "ex.com", "Port": 80
                }}),
            ))
            .expect("health check provisions");
        let id = hc.physical_id.clone();
        prov.update_resource(
            &hc,
            &make_resource(
                "AWS::Route53::HealthCheck",
                "HC",
                serde_json::json!({"HealthCheckConfig": {
                    "Type": "HTTP", "ResourcePath": "/b",
                    "FullyQualifiedDomainName": "ex.com", "Port": 80
                }}),
            ),
        )
        .expect("update ok")
        .expect("updatable");
        let accounts = prov.route53_state.read();
        let state = accounts.get(&prov.account_id).unwrap();
        let rec = state
            .health_checks
            .get(&id)
            .expect("health check preserved");
        assert_eq!(
            rec.config.resource_path.as_deref(),
            Some("/b"),
            "config updated in place"
        );
        assert_eq!(rec.version, 2, "version bumped");
    }

    #[test]
    fn route53resolver_updates_preserve_ids() {
        // bug-audit 2026-07-27 (cycle 6): reprovision churned the random rslvr-*
        // id, dangling sibling associations/rules. Updates must be in place.
        let prov = make_provisioner();
        let rule = prov
            .create_resource(&make_resource(
                "AWS::Route53Resolver::ResolverRule",
                "RR",
                serde_json::json!({
                    "RuleType": "FORWARD", "DomainName": "ex.com.", "Name": "r1",
                    "TargetIps": [{"Ip": "10.0.0.2", "Port": 53}]
                }),
            ))
            .expect("resolver rule provisions");
        let rule_id = rule.physical_id.clone();
        let rule_up = prov
            .update_resource(
                &rule,
                &make_resource(
                    "AWS::Route53Resolver::ResolverRule",
                    "RR",
                    serde_json::json!({
                        "RuleType": "FORWARD", "DomainName": "ex.com.", "Name": "r1-renamed",
                        "TargetIps": [{"Ip": "10.0.0.3", "Port": 53}, {"Ip": "10.0.0.4", "Port": 53}]
                    }),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(rule_up.physical_id, rule_id, "resolver rule id preserved");

        let fdl = prov
            .create_resource(&make_resource(
                "AWS::Route53Resolver::FirewallDomainList",
                "FDL",
                serde_json::json!({"Name": "dl", "Domains": ["a.com."]}),
            ))
            .expect("firewall domain list provisions");
        let fdl_id = fdl.physical_id.clone();
        let fdl_up = prov
            .update_resource(
                &fdl,
                &make_resource(
                    "AWS::Route53Resolver::FirewallDomainList",
                    "FDL",
                    serde_json::json!({"Name": "dl", "Domains": ["b.com.", "c.com."]}),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(
            fdl_up.physical_id, fdl_id,
            "firewall domain list id preserved"
        );

        let mut st = prov.route53resolver_state.write();
        let acc = st.region_mut("123456789012", &prov.region);
        let r = acc.rules.get(&rule_id).expect("rule preserved");
        assert_eq!(
            r.name.as_deref(),
            Some("r1-renamed"),
            "name updated in place"
        );
        assert_eq!(r.target_ips.len(), 2, "target ips updated in place");
        assert_eq!(
            acc.firewall_domains.get(&fdl_id).map(|d| d.len()),
            Some(2),
            "domains updated in place"
        );
    }

    #[test]
    fn route53resolver_rulegroup_and_querylog_updates_preserve_ids() {
        // bug-audit 2026-07-27 (cycle 6): reprovision churned the rslvr-frg-/
        // rslvr-qlc- id (dangling associations) and dropped the rule group's
        // inline rules / the query-log config's association_count.
        let prov = make_provisioner();
        let frg = prov
            .create_resource(&make_resource(
                "AWS::Route53Resolver::FirewallRuleGroup",
                "FRG",
                serde_json::json!({
                    "Name": "g1",
                    "FirewallRules": [{"Priority": 10, "Action": "ALLOW", "FirewallDomainListId": "rslvr-fdl-x"}]
                }),
            ))
            .expect("firewall rule group provisions");
        let frg_id = frg.physical_id.clone();
        let frg_up = prov
            .update_resource(
                &frg,
                &make_resource(
                    "AWS::Route53Resolver::FirewallRuleGroup",
                    "FRG",
                    serde_json::json!({
                        "Name": "g1-renamed",
                        "FirewallRules": [
                            {"Priority": 10, "Action": "ALLOW", "FirewallDomainListId": "rslvr-fdl-x"},
                            {"Priority": 20, "Action": "BLOCK", "FirewallDomainListId": "rslvr-fdl-y"}
                        ]
                    }),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(
            frg_up.physical_id, frg_id,
            "firewall rule group id preserved"
        );

        let qlc = prov
            .create_resource(&make_resource(
                "AWS::Route53Resolver::ResolverQueryLoggingConfig",
                "QLC",
                serde_json::json!({"Name": "q1", "DestinationArn": "arn:aws:s3:::b"}),
            ))
            .expect("query log config provisions");
        let qlc_id = qlc.physical_id.clone();
        {
            let mut st = prov.route53resolver_state.write();
            let acc = st.region_mut("123456789012", &prov.region);
            acc.query_log_configs
                .get_mut(&qlc_id)
                .unwrap()
                .association_count = 3;
        }
        let qlc_up = prov
            .update_resource(
                &qlc,
                &make_resource(
                    "AWS::Route53Resolver::ResolverQueryLoggingConfig",
                    "QLC",
                    serde_json::json!({"Name": "q1", "DestinationArn": "arn:aws:s3:::b",
                        "Tags": [{"Key": "env", "Value": "prod"}]}),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(qlc_up.physical_id, qlc_id, "query log config id preserved");

        let mut st = prov.route53resolver_state.write();
        let acc = st.region_mut("123456789012", &prov.region);
        assert_eq!(
            acc.firewall_rules.get(&frg_id).map(|r| r.len()),
            Some(2),
            "rule group inline rules updated in place"
        );
        assert_eq!(
            acc.firewall_rule_groups.get(&frg_id).map(|g| g.rule_count),
            Some(2)
        );
        assert_eq!(
            acc.query_log_configs
                .get(&qlc_id)
                .map(|c| c.association_count),
            Some(3),
            "association_count preserved (not reset by reprovision)"
        );
    }

    #[test]
    fn cloudfront_policy_updates_preserve_ids() {
        // bug-audit 2026-07-27 (cycle 6): reprovision churned the random policy id
        // that a Distribution stores as DefaultCacheBehavior.*PolicyId. Updates
        // must be in place.
        let prov = make_provisioner();
        let cp = prov
            .create_resource(&make_resource(
                "AWS::CloudFront::CachePolicy",
                "CP",
                serde_json::json!({"CachePolicyConfig": {"Name": "cp", "MinTTL": 100}}),
            ))
            .expect("cache policy provisions");
        let cp_id = cp.physical_id.clone();
        let cp_up = prov
            .update_resource(
                &cp,
                &make_resource(
                    "AWS::CloudFront::CachePolicy",
                    "CP",
                    serde_json::json!({"CachePolicyConfig": {"Name": "cp", "MinTTL": 200}}),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(cp_up.physical_id, cp_id, "cache policy id preserved");

        let orp = prov
            .create_resource(&make_resource(
                "AWS::CloudFront::OriginRequestPolicy",
                "ORP",
                serde_json::json!({"OriginRequestPolicyConfig": {"Name": "orp",
                    "HeadersConfig": {"HeaderBehavior": "none"},
                    "CookiesConfig": {"CookieBehavior": "none"},
                    "QueryStringsConfig": {"QueryStringBehavior": "none"}}}),
            ))
            .expect("origin request policy provisions");
        let orp_id = orp.physical_id.clone();
        let orp_up = prov
            .update_resource(
                &orp,
                &make_resource(
                    "AWS::CloudFront::OriginRequestPolicy",
                    "ORP",
                    serde_json::json!({"OriginRequestPolicyConfig": {"Name": "orp",
                        "HeadersConfig": {"HeaderBehavior": "allViewer"},
                        "CookiesConfig": {"CookieBehavior": "none"},
                        "QueryStringsConfig": {"QueryStringBehavior": "none"}}}),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(
            orp_up.physical_id, orp_id,
            "origin request policy id preserved"
        );

        let accounts = prov.cloudfront_state.read();
        let state = accounts.get(&prov.account_id).unwrap();
        assert_eq!(
            state.cache_policies.get(&cp_id).map(|p| p.config.min_ttl),
            Some(200),
            "cache policy config updated in place"
        );
        assert_eq!(
            state.origin_request_policies.get(&orp_id).map(|p| p
                .config
                .headers_config
                .header_behavior
                .clone()),
            Some("allViewer".to_string()),
            "origin request policy config updated in place"
        );
    }

    /// A resource already gone counts as deleted, whichever service reports it:
    /// an EC2 `*.NotFound` code, a `NoSuch*` code, or a not-found message.
    #[test]
    fn deleting_a_resource_already_gone_succeeds() {
        for (gone, id) in [
            (
                "EC2 DeleteNatGateway failed (InvalidNatGatewayID.NotFound): no such gateway",
                "nat-1",
            ),
            ("NoSuchBucket: The specified bucket does not exist", "b"),
            (
                "ResourceNotFoundException: Requested resource not found",
                "t",
            ),
            ("EntityNotFoundException: Database db not found", "db|t"),
            // Batch reports its own resource missing under a generic code.
            ("ClientException: Job queue q1 does not exist", "q1"),
        ] {
            assert!(is_not_found_error(gone, id), "{gone}");
        }
        for (real, id) in [
            // A dependency missing is a real failure, not the resource gone.
            (
                "ClientException: Compute environment ce-other does not exist",
                "q1",
            ),
            (
                "DependencyViolation: subnet-9 not found in the VPC",
                "vpc-1",
            ),
            (
                "Resource handler returned message: \"The specified public key is in use.\"",
                "K1",
            ),
            (
                "The user pool cannot be deleted because deletion protection is activated.",
                "p",
            ),
            ("Invalid Glue table physical id: x", "x"),
        ] {
            assert!(!is_not_found_error(real, id), "{real}");
        }

        let prov = make_provisioner();
        let table = StackResource {
            logical_id: "Table".into(),
            physical_id: "removed-out-of-band|t".into(),
            resource_type: "AWS::Glue::Table".into(),
            status: "CREATE_COMPLETE".into(),
            service_token: None,
            attributes: Default::default(),
            deletion_policy: None,
            update_replace_policy: None,
            custom_properties: None,
        };
        prov.delete_resource(&table)
            .expect("a table whose database is gone is already deleted");
    }

    /// A delete that fails leaves its resource on the stack, so the container
    /// teardown it queued is dropped rather than reaped; one that succeeds keeps it.
    #[test]
    fn a_failed_delete_does_not_reap_its_containers() {
        let prov = make_provisioner();
        let queue = |prov: &ResourceProvisioner, ok: bool| {
            prov.keeping_teardowns_on_failure(|| {
                prov.pending_container_teardowns.lock().push(
                    ContainerTeardownIntent::Ec2Instance {
                        instance_id: "i-1".into(),
                    },
                );
                if ok {
                    Ok(())
                } else {
                    Err("DependencyViolation: in use".into())
                }
            })
        };
        assert!(queue(&prov, false).is_err());
        assert!(prov.pending_container_teardowns.lock().is_empty());
        queue(&prov, true).unwrap();
        assert_eq!(prov.pending_container_teardowns.lock().len(), 1);
    }

    /// A CloudFront resource something still names fails to delete with
    /// CloudFront's in-use error, as on AWS, and deletes once nothing does.
    #[test]
    fn cloudfront_delete_of_a_named_resource_fails() {
        let prov = make_provisioner();
        let pk = prov
            .create_resource(&make_resource(
                "AWS::CloudFront::PublicKey",
                "PK",
                serde_json::json!({"PublicKeyConfig": {"Name": "pk", "EncodedKey": "-----KEY-----",
                    "CallerReference": "cr-in-use"}}),
            ))
            .expect("public key provisions");
        let kg = prov
            .create_resource(&make_resource(
                "AWS::CloudFront::KeyGroup",
                "KG",
                serde_json::json!({"KeyGroupConfig": {"Name": "kg", "Items": [pk.physical_id.clone()]}}),
            ))
            .expect("key group provisions");
        let err = prov
            .delete_resource(&pk)
            .expect_err("named by the key group");
        assert!(
            err.contains("The specified public key is in use.")
                && err.contains("Status Code: 409")
                && err.contains("HandlerErrorCode: ResourceConflict"),
            "{err}"
        );
        assert!(prov
            .cloudfront_state
            .read()
            .get(&prov.account_id)
            .unwrap()
            .public_keys
            .contains_key(&pk.physical_id));
        prov.delete_resource(&kg).expect("key group deletes");
        prov.delete_resource(&pk).expect("public key deletes");
    }

    #[test]
    fn cloudfront_keygroup_family_updates_preserve_ids() {
        // bug-audit 2026-07-27 (cycle 6) tail: KeyGroup / PublicKey / Function /
        // OriginAccessControl mint a random id referenced by a Distribution's
        // TrustedKeyGroups / FunctionAssociations / OAC. A config edit must
        // update in place, not churn the id.
        let prov = make_provisioner();

        let pk = prov
            .create_resource(&make_resource(
                "AWS::CloudFront::PublicKey",
                "PK",
                serde_json::json!({"PublicKeyConfig": {"Name": "pk", "EncodedKey": "-----KEY-----",
                    "CallerReference": "cr-1", "Comment": "v1"}}),
            ))
            .expect("public key provisions");
        let pk_id = pk.physical_id.clone();
        let pk_up = prov
            .update_resource(
                &pk,
                &make_resource(
                    "AWS::CloudFront::PublicKey",
                    "PK",
                    serde_json::json!({"PublicKeyConfig": {"Name": "pk", "EncodedKey": "-----KEY-----",
                        "CallerReference": "cr-1", "Comment": "v2"}}),
                ),
            )
            .expect("pk update ok")
            .expect("updatable");
        assert_eq!(pk_up.physical_id, pk_id, "public key id preserved");

        let kg = prov
            .create_resource(&make_resource(
                "AWS::CloudFront::KeyGroup",
                "KG",
                serde_json::json!({"KeyGroupConfig": {"Name": "kg", "Items": [pk_id.clone()]}}),
            ))
            .expect("key group provisions");
        let kg_id = kg.physical_id.clone();
        let kg_up = prov
            .update_resource(
                &kg,
                &make_resource(
                    "AWS::CloudFront::KeyGroup",
                    "KG",
                    serde_json::json!({"KeyGroupConfig": {"Name": "kg2", "Items": [pk_id.clone()]}}),
                ),
            )
            .expect("kg update ok")
            .expect("updatable");
        assert_eq!(kg_up.physical_id, kg_id, "key group id preserved");

        let oac = prov
            .create_resource(&make_resource(
                "AWS::CloudFront::OriginAccessControl",
                "OAC",
                serde_json::json!({"OriginAccessControlConfig": {"Name": "oac",
                    "OriginAccessControlOriginType": "s3", "SigningBehavior": "always",
                    "SigningProtocol": "sigv4"}}),
            ))
            .expect("oac provisions");
        let oac_id = oac.physical_id.clone();
        let oac_up = prov
            .update_resource(
                &oac,
                &make_resource(
                    "AWS::CloudFront::OriginAccessControl",
                    "OAC",
                    serde_json::json!({"OriginAccessControlConfig": {"Name": "oac",
                        "OriginAccessControlOriginType": "s3", "SigningBehavior": "never",
                        "SigningProtocol": "sigv4"}}),
                ),
            )
            .expect("oac update ok")
            .expect("updatable");
        assert_eq!(oac_up.physical_id, oac_id, "oac id preserved");

        let func = prov
            .create_resource(&make_resource(
                "AWS::CloudFront::Function",
                "FN",
                serde_json::json!({"Name": "fn1", "FunctionCode": "function handler(){}",
                    "FunctionConfig": {"Runtime": "cloudfront-js-2.0", "Comment": "v1"}}),
            ))
            .expect("function provisions");
        let fn_id = func.physical_id.clone();
        let fn_up = prov
            .update_resource(
                &func,
                &make_resource(
                    "AWS::CloudFront::Function",
                    "FN",
                    serde_json::json!({"Name": "fn1", "FunctionCode": "function handler(){return 2;}",
                        "FunctionConfig": {"Runtime": "cloudfront-js-2.0", "Comment": "v2"}}),
                ),
            )
            .expect("fn update ok")
            .expect("updatable");
        assert_eq!(fn_up.physical_id, fn_id, "function id preserved");

        let accounts = prov.cloudfront_state.read();
        let state = accounts.get(&prov.account_id).unwrap();
        assert_eq!(
            state
                .public_keys
                .get(&pk_id)
                .and_then(|p| p.config.comment.clone()),
            Some("v2".to_string()),
            "public key comment updated in place"
        );
        assert_eq!(
            state.key_groups.get(&kg_id).map(|g| g.config.name.clone()),
            Some("kg2".to_string()),
            "key group name updated in place"
        );
        assert_eq!(
            state
                .origin_access_controls
                .get(&oac_id)
                .map(|o| o.config.signing_behavior.clone()),
            Some("never".to_string()),
            "oac signing behavior updated in place"
        );
        assert_eq!(
            state.functions.get(&fn_id).map(|f| f.function_code.clone()),
            Some("function handler(){return 2;}".to_string()),
            "function code updated in place"
        );
    }

    #[test]
    fn route53resolver_endpoint_update_preserves_id() {
        // bug-audit 2026-07-27 (cycle 6) tail: reprovision churned the
        // rslvr-*-id that sibling ResolverRule.ResolverEndpointId references.
        // Name/Protocols edits must apply in place.
        let prov = make_provisioner();
        let ep = prov
            .create_resource(&make_resource(
                "AWS::Route53Resolver::ResolverEndpoint",
                "EP",
                serde_json::json!({"Direction": "OUTBOUND", "Name": "ep1",
                    "SecurityGroupIds": ["sg-1"],
                    "IpAddresses": [{"SubnetId": "subnet-1", "Ip": "10.0.0.5"}]}),
            ))
            .expect("endpoint provisions");
        let ep_id = ep.physical_id.clone();
        let ep_up = prov
            .update_resource(
                &ep,
                &make_resource(
                    "AWS::Route53Resolver::ResolverEndpoint",
                    "EP",
                    serde_json::json!({"Direction": "OUTBOUND", "Name": "ep2",
                        "SecurityGroupIds": ["sg-1"],
                        "Protocols": ["Do53", "DoH"],
                        "IpAddresses": [{"SubnetId": "subnet-1", "Ip": "10.0.0.5"}]}),
                ),
            )
            .expect("endpoint update ok")
            .expect("updatable");
        assert_eq!(ep_up.physical_id, ep_id, "resolver endpoint id preserved");

        let st = prov.route53resolver_state.read();
        let acc = st.region(&prov.account_id, &prov.region).unwrap();
        let rec = acc.endpoints.get(&ep_id).unwrap();
        assert_eq!(rec.endpoint.name.as_deref(), Some("ep2"), "name updated");
        assert_eq!(
            rec.endpoint.protocols,
            vec!["Do53".to_string(), "DoH".to_string()],
            "protocols updated in place"
        );
    }

    #[test]
    fn update_stack_reconciles_iam_role_policies() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::IAM::Role",
                "R",
                serde_json::json!({
                    "RoleName": "r1",
                    "AssumeRolePolicyDocument": {"Version": "2012-10-17"},
                    "ManagedPolicyArns": ["arn:aws:iam::aws:policy/ReadOnlyAccess"],
                }),
            ))
            .expect("role provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::IAM::Role",
                "R",
                serde_json::json!({
                    "RoleName": "r1",
                    "AssumeRolePolicyDocument": {"Version": "2012-10-17", "Statement": []},
                    "Description": "updated",
                    "ManagedPolicyArns": ["arn:aws:iam::aws:policy/AdministratorAccess"],
                    "Policies": [{"PolicyName": "inline1", "PolicyDocument": {"k": "v"}}],
                }),
            ),
        )
        .expect("update succeeds")
        .expect("IAM::Role is updatable");
        let iam = prov.iam_state.read();
        let acct = iam.get("123456789012").unwrap();
        let role = acct.roles.get("r1").unwrap();
        assert_eq!(role.description.as_deref(), Some("updated"));
        assert!(role.assume_role_policy_document.contains("Statement"));
        // Attached managed policies replaced, not appended.
        let attached = acct.role_policies.get("r1").unwrap();
        assert_eq!(
            attached,
            &vec!["arn:aws:iam::aws:policy/AdministratorAccess".to_string()]
        );
        assert!(acct
            .role_inline_policies
            .get("r1")
            .unwrap()
            .contains_key("inline1"));
    }

    #[test]
    fn update_stack_bumps_managed_policy_version() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::IAM::ManagedPolicy",
                "P",
                serde_json::json!({
                    "ManagedPolicyName": "p1",
                    "PolicyDocument": {"Version": "2012-10-17", "Statement": [{"Effect": "Allow"}]},
                }),
            ))
            .expect("managed policy provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::IAM::ManagedPolicy",
                "P",
                serde_json::json!({
                    "ManagedPolicyName": "p1",
                    "PolicyDocument": {"Version": "2012-10-17", "Statement": [{"Effect": "Deny"}]},
                }),
            ),
        )
        .expect("update succeeds")
        .expect("IAM::ManagedPolicy is updatable");
        let iam = prov.iam_state.read();
        let acct = iam.get("123456789012").unwrap();
        let policy = acct.policies.get(&created.physical_id).unwrap();
        assert_eq!(policy.versions.len(), 2);
        assert_eq!(policy.default_version_id, "v2");
        let default = policy.versions.iter().find(|v| v.is_default).unwrap();
        assert!(default.document.contains("Deny"));
    }

    fn pipe_props(name: &str, target: &str, description: Option<&str>) -> serde_json::Value {
        let mut m = serde_json::json!({
            "Name": name,
            "Source": "arn:aws:sqs:us-east-1:123456789012:src",
            "Target": target,
            "RoleArn": "arn:aws:iam::123456789012:role/pipe",
        });
        if let Some(d) = description {
            m["Description"] = serde_json::json!(d);
        }
        m
    }

    #[test]
    fn update_stack_applies_pipes_pipe_change() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::Pipes::Pipe",
                "P",
                pipe_props(
                    "my-pipe",
                    "arn:aws:sqs:us-east-1:123456789012:dst",
                    Some("v1"),
                ),
            ))
            .expect("pipe provisions");

        // UpdateStack on a Pipes resource previously fell through to `_ => None`,
        // so CFN reported UPDATE_COMPLETE while discarding the change.
        let updated = prov
            .update_resource(
                &created,
                &make_resource(
                    "AWS::Pipes::Pipe",
                    "P",
                    pipe_props(
                        "my-pipe",
                        "arn:aws:sqs:us-east-1:123456789012:dst2",
                        Some("v2"),
                    ),
                ),
            )
            .expect("update succeeds")
            .expect("Pipes::Pipe is updatable (not a silent no-op)");
        assert_eq!(updated.status, "UPDATE_COMPLETE");

        // The change is actually applied to the pipes service state.
        let pipes = prov.pipes_state.read();
        let pipe = pipes
            .get("123456789012", "us-east-1")
            .unwrap()
            .pipes
            .get("my-pipe")
            .unwrap();
        assert_eq!(pipe["Description"], "v2");
        assert_eq!(pipe["Target"], "arn:aws:sqs:us-east-1:123456789012:dst2");
        // CFN provisioning is synchronous, so the pipe stays settled.
        assert_eq!(pipe["CurrentState"], "RUNNING");
    }

    #[test]
    fn update_stack_replaces_pipe_on_source_change() {
        // Source is replacement-required on AWS::Pipes::Pipe: a changed Source
        // must actually take effect (via delete+recreate), not be silently
        // dropped by an in-place update that only touches the mutable fields.
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::Pipes::Pipe",
                "P",
                serde_json::json!({
                    "Name": "src-pipe",
                    "Source": "arn:aws:sqs:us-east-1:123456789012:src-old",
                    "Target": "arn:aws:sqs:us-east-1:123456789012:dst",
                    "RoleArn": "arn:aws:iam::123456789012:role/pipe",
                }),
            ))
            .expect("pipe provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::Pipes::Pipe",
                "P",
                serde_json::json!({
                    "Name": "src-pipe",
                    "Source": "arn:aws:sqs:us-east-1:123456789012:src-new",
                    "Target": "arn:aws:sqs:us-east-1:123456789012:dst",
                    "RoleArn": "arn:aws:iam::123456789012:role/pipe",
                }),
            ),
        )
        .expect("update succeeds")
        .expect("Pipes::Pipe is updatable");
        let pipes = prov.pipes_state.read();
        let acct = pipes.get("123456789012", "us-east-1").unwrap();
        // Exactly one pipe (the recreate reused the same Name after deleting).
        assert_eq!(acct.pipes.len(), 1);
        let pipe = acct.pipes.get("src-pipe").unwrap();
        assert_eq!(
            pipe["Source"], "arn:aws:sqs:us-east-1:123456789012:src-new",
            "changed Source is applied via replacement, not silently dropped"
        );
    }

    #[test]
    fn update_stack_clears_omitted_pipe_field() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::Pipes::Pipe",
                "P",
                pipe_props(
                    "p2",
                    "arn:aws:sqs:us-east-1:123456789012:dst",
                    Some("drop-me"),
                ),
            ))
            .expect("pipe provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::Pipes::Pipe",
                "P",
                pipe_props("p2", "arn:aws:sqs:us-east-1:123456789012:dst", None),
            ),
        )
        .expect("update succeeds")
        .expect("updatable");
        let pipes = prov.pipes_state.read();
        let pipe = pipes
            .get("123456789012", "us-east-1")
            .unwrap()
            .pipes
            .get("p2")
            .unwrap();
        assert!(
            pipe.get("Description").is_none(),
            "an omitted updatable field is cleared (full-replace semantics)"
        );
    }

    #[test]
    fn create_pipe_rejects_empty_required_field() {
        let prov = make_provisioner();
        let err = prov
            .create_resource(&make_resource(
                "AWS::Pipes::Pipe",
                "P",
                serde_json::json!({
                    "Name": "p3",
                    "Source": "",
                    "Target": "arn:aws:sqs:us-east-1:123456789012:dst",
                    "RoleArn": "arn:aws:iam::123456789012:role/pipe",
                }),
            ))
            .unwrap_err();
        assert!(err.contains("Source"), "empty Source rejected: {err}");
    }

    #[test]
    fn create_pipe_rejects_duplicate_name() {
        let prov = make_provisioner();
        let props = pipe_props("dup", "arn:aws:sqs:us-east-1:123456789012:dst", None);
        prov.create_resource(&make_resource("AWS::Pipes::Pipe", "P", props.clone()))
            .expect("first create ok");
        // A second resource with the same Name must conflict, not overwrite.
        let err = prov
            .create_resource(&make_resource("AWS::Pipes::Pipe", "P2", props))
            .unwrap_err();
        assert!(err.contains("already exists"), "duplicate rejected: {err}");
    }

    #[test]
    fn update_stack_applies_sqs_queue_property_change() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::SQS::Queue",
                "Q",
                serde_json::json!({ "QueueName": "q1", "VisibilityTimeout": "30" }),
            ))
            .expect("queue provisions");
        // UpdateStack changes a property; previously a no-op (`_ => None`).
        let updated = prov
            .update_resource(
                &created,
                &make_resource(
                    "AWS::SQS::Queue",
                    "Q",
                    serde_json::json!({ "QueueName": "q1", "VisibilityTimeout": "120" }),
                ),
            )
            .expect("update succeeds")
            .expect("SQS::Queue is an updatable type");
        assert_eq!(updated.physical_id, created.physical_id);
        let sqs = prov.sqs_state.read();
        let acct = sqs.regional("123456789012", "us-east-1").unwrap();
        let queue = acct.queues.get(&created.physical_id).unwrap();
        assert_eq!(
            queue
                .attributes
                .get("VisibilityTimeout")
                .map(String::as_str),
            Some("120")
        );
    }

    #[test]
    fn update_stack_applies_sns_topic_property_change() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::SNS::Topic",
                "T",
                serde_json::json!({ "TopicName": "t1", "DisplayName": "before" }),
            ))
            .expect("topic provisions");
        let updated = prov
            .update_resource(
                &created,
                &make_resource(
                    "AWS::SNS::Topic",
                    "T",
                    serde_json::json!({ "TopicName": "t1", "DisplayName": "after" }),
                ),
            )
            .expect("update succeeds")
            .expect("SNS::Topic is an updatable type");
        assert_eq!(updated.physical_id, created.physical_id);
        let sns = prov.sns_state.read();
        let acct = sns.regional("123456789012", "us-east-1").unwrap();
        let topic = acct.topics.get(&created.physical_id).unwrap();
        assert_eq!(
            topic.attributes.get("DisplayName").map(String::as_str),
            Some("after")
        );
    }

    #[test]
    fn ec2_vpc_subnet_provision_through_real_handlers() {
        let prov = make_provisioner();
        let vpc = prov
            .create_resource(&make_resource(
                "AWS::EC2::VPC",
                "Vpc",
                serde_json::json!({ "CidrBlock": "10.1.0.0/16" }),
            ))
            .expect("VPC provisions");
        assert!(
            vpc.physical_id.starts_with("vpc-"),
            "got {}",
            vpc.physical_id
        );
        // The real VPC handler ran: a VPC exists in EC2 state (with the default
        // SG/route-table/NACL the handler creates), not a recorded no-op.
        {
            let ec2 = prov.ec2_state.read();
            let acct = ec2.regional("123456789012", "us-east-1").unwrap();
            assert!(acct.vpcs.contains_key(&vpc.physical_id));
        }
        // GetAtt VpcId/CidrBlock resolve; Ref is the vpc id.
        assert_eq!(
            prov.get_att(&vpc, "VpcId").as_deref(),
            Some(vpc.physical_id.as_str())
        );
        assert_eq!(
            prov.get_att(&vpc, "CidrBlock").as_deref(),
            Some("10.1.0.0/16")
        );

        // A subnet referencing the VPC (Ref already resolved to the physical id).
        let subnet = prov
            .create_resource(&make_resource(
                "AWS::EC2::Subnet",
                "Subnet",
                serde_json::json!({ "VpcId": vpc.physical_id, "CidrBlock": "10.1.1.0/24" }),
            ))
            .expect("subnet provisions");
        assert!(subnet.physical_id.starts_with("subnet-"));
        {
            let ec2 = prov.ec2_state.read();
            let acct = ec2.regional("123456789012", "us-east-1").unwrap();
            assert!(acct.subnets.contains_key(&subnet.physical_id));
        }

        // Delete routes through the real handler.
        prov.delete_resource(&subnet).expect("subnet deletes");
        prov.delete_resource(&vpc).expect("vpc deletes");
    }

    #[test]
    fn ec2_networking_updates_preserve_ids() {
        // bug-audit 2026-07-27 (cycle 5): without update arms a VPC/Subnet/
        // RouteTable fell through to reprovision on a mutable-attribute or tag
        // edit, churning the id and orphaning every child/sibling that
        // referenced it. Updates must be in place (same id).
        let prov = make_provisioner();
        let vpc = prov
            .create_resource(&make_resource(
                "AWS::EC2::VPC",
                "Vpc",
                serde_json::json!({ "CidrBlock": "10.2.0.0/16" }),
            ))
            .expect("VPC provisions");
        let vpc_id = vpc.physical_id.clone();

        let subnet = prov
            .create_resource(&make_resource(
                "AWS::EC2::Subnet",
                "Subnet",
                serde_json::json!({ "VpcId": vpc_id, "CidrBlock": "10.2.1.0/24" }),
            ))
            .expect("subnet provisions");
        let subnet_id = subnet.physical_id.clone();

        let rtb = prov
            .create_resource(&make_resource(
                "AWS::EC2::RouteTable",
                "Rtb",
                serde_json::json!({ "VpcId": vpc_id }),
            ))
            .expect("route table provisions");
        let rtb_id = rtb.physical_id.clone();

        // VPC: enable DNS hostnames in place -> same vpc id.
        let vpc_up = prov
            .update_resource(
                &vpc,
                &make_resource(
                    "AWS::EC2::VPC",
                    "Vpc",
                    serde_json::json!({ "CidrBlock": "10.2.0.0/16", "EnableDnsHostnames": true }),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(vpc_up.physical_id, vpc_id, "VPC id preserved");

        // Subnet: flip MapPublicIpOnLaunch in place -> same subnet id.
        let subnet_up = prov
            .update_resource(
                &subnet,
                &make_resource(
                    "AWS::EC2::Subnet",
                    "Subnet",
                    serde_json::json!({
                        "VpcId": vpc_id, "CidrBlock": "10.2.1.0/24",
                        "MapPublicIpOnLaunch": true
                    }),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(subnet_up.physical_id, subnet_id, "subnet id preserved");

        // RouteTable: a tag edit must not reprovision (would orphan routes) ->
        // same rtb id.
        let rtb_up = prov
            .update_resource(
                &rtb,
                &make_resource(
                    "AWS::EC2::RouteTable",
                    "Rtb",
                    serde_json::json!({
                        "VpcId": vpc_id, "Tags": [{"Key": "env", "Value": "prod"}]
                    }),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(rtb_up.physical_id, rtb_id, "route table id preserved");

        // All three still exist under their original ids in EC2 state.
        let ec2 = prov.ec2_state.read();
        let acct = ec2.regional("123456789012", "us-east-1").unwrap();
        assert!(acct.vpcs.contains_key(&vpc_id));
        assert!(acct.subnets.contains_key(&subnet_id));
        assert!(acct.route_tables.contains_key(&rtb_id));
    }

    #[test]
    fn ec2_security_group_update_reconciles_rules_in_place() {
        // bug-audit 2026-07-27 (cycle 5): without an update arm a SecurityGroup
        // fell through to reprovision on a rule edit, churning the sg id
        // (breaking Ref/SourceSecurityGroupId references) and dropping rules.
        // The update must keep the id and reconcile the inline rules in place.
        let prov = make_provisioner();
        let vpc = prov
            .create_resource(&make_resource(
                "AWS::EC2::VPC",
                "Vpc",
                serde_json::json!({ "CidrBlock": "10.3.0.0/16" }),
            ))
            .expect("VPC provisions");
        let sg = prov
            .create_resource(&make_resource(
                "AWS::EC2::SecurityGroup",
                "Sg",
                serde_json::json!({
                    "GroupDescription": "test", "VpcId": vpc.physical_id,
                    "SecurityGroupIngress": [
                        {"IpProtocol": "tcp", "FromPort": 22, "ToPort": 22, "CidrIp": "0.0.0.0/0"}
                    ]
                }),
            ))
            .expect("SG provisions");
        let sg_id = sg.physical_id.clone();

        // Replace the ingress rule (port 22 -> 443).
        let up = prov
            .update_resource(
                &sg,
                &make_resource(
                    "AWS::EC2::SecurityGroup",
                    "Sg",
                    serde_json::json!({
                        "GroupDescription": "test", "VpcId": vpc.physical_id,
                        "SecurityGroupIngress": [
                            {"IpProtocol": "tcp", "FromPort": 443, "ToPort": 443, "CidrIp": "0.0.0.0/0"}
                        ]
                    }),
                ),
            )
            .expect("update ok")
            .expect("updatable");
        assert_eq!(up.physical_id, sg_id, "security group id preserved");

        let ec2 = prov.ec2_state.read();
        let acct = ec2.regional("123456789012", "us-east-1").unwrap();
        let g = acct.security_groups.get(&sg_id).expect("SG still exists");
        let ingress: Vec<_> = g.rules.iter().filter(|r| !r.is_egress).collect();
        assert!(
            ingress.iter().any(|r| r.from_port == 443),
            "new rule authorized in place"
        );
        assert!(
            !ingress.iter().any(|r| r.from_port == 22),
            "old rule revoked in place"
        );
    }

    #[test]
    fn ec2_security_group_egress_replaces_the_default_rule() {
        // AWS CloudFormation drops the default allow-all egress rule when the
        // template gives SecurityGroupEgress, so 60 template rules fit the
        // default 60 rules-per-group quota.
        let egress: Vec<serde_json::Value> = (0..60)
            .map(|i| {
                serde_json::json!({"IpProtocol": "tcp", "FromPort": 2000 + i,
                    "ToPort": 2000 + i, "CidrIp": "10.0.0.0/8"})
            })
            .collect();
        let mut prov = make_provisioner();
        prov.quota_provider = Some(Arc::new(
            fakecloud_core::quota::FixedQuotas::security_group_defaults(),
        ));
        let vpc = prov
            .create_resource(&make_resource(
                "AWS::EC2::VPC",
                "Vpc",
                serde_json::json!({ "CidrBlock": "10.5.0.0/16" }),
            ))
            .expect("VPC provisions");
        let sg = prov
            .create_resource(&make_resource(
                "AWS::EC2::SecurityGroup",
                "Sg",
                serde_json::json!({
                    "GroupDescription": "test", "VpcId": vpc.physical_id,
                    "SecurityGroupEgress": egress
                }),
            ))
            .expect("60 egress rules fit the quota");
        let ec2 = prov.ec2_state.read();
        let g = &ec2
            .regional("123456789012", "us-east-1")
            .unwrap()
            .security_groups[&sg.physical_id];
        let out: Vec<_> = g.rules.iter().filter(|r| r.is_egress).collect();
        assert_eq!(out.len(), 60);
        assert!(
            !out.iter().any(|r| r.ip_protocol == "-1"),
            "default rule removed"
        );
    }

    #[test]
    fn ec2_count_quotas_apply_to_stack_resources() {
        // Stack resources create through the EC2 handlers, so an enforced
        // count quota refuses them as it refuses a direct call.
        let mut prov = make_provisioner();
        let vpcs = prov
            .ec2_state
            .write()
            .regional_mut("123456789012", "us-east-1")
            .vpcs
            .len();
        prov.quota_provider = Some(Arc::new(
            fakecloud_core::quota::FixedQuotas::default()
                .with("vpc", "L-F678F1CE", (vpcs + 1) as f64)
                .with("vpc", "L-407747CB", 1.0)
                .with("ec2", "L-0263D0A3", 0.0)
                .with("ec2", "L-1216C47A", 0.0),
        ));
        let vpc = prov
            .create_resource(&make_resource(
                "AWS::EC2::VPC",
                "Vpc",
                serde_json::json!({ "CidrBlock": "10.6.0.0/16" }),
            ))
            .expect("VPC provisions");
        let err = prov
            .create_resource(&make_resource(
                "AWS::EC2::VPC",
                "Vpc2",
                serde_json::json!({ "CidrBlock": "10.7.0.0/16" }),
            ))
            .expect_err("over the VPC quota");
        assert!(err.contains("maximum number of VPCs"), "{err}");
        let subnet = |name: &str| {
            prov.create_resource(&make_resource(
                "AWS::EC2::Subnet",
                name,
                serde_json::json!({ "VpcId": vpc.physical_id, "CidrBlock": "10.6.1.0/24" }),
            ))
        };
        subnet("A").expect("first subnet fits");
        let err = subnet("B").expect_err("over the subnet quota");
        assert!(err.contains("maximum number of subnets"), "{err}");
        let err = prov
            .create_resource(&make_resource(
                "AWS::EC2::EIP",
                "Eip",
                serde_json::json!({ "Domain": "vpc" }),
            ))
            .expect_err("over the Elastic IP quota");
        assert!(err.contains("maximum number of addresses"), "{err}");
        let err = prov
            .create_resource(&make_resource(
                "AWS::EC2::Instance",
                "Box",
                serde_json::json!({ "ImageId": "ami-12345678", "InstanceType": "t3.micro" }),
            ))
            .expect_err("over the vCPU quota");
        assert!(err.contains("vCPU limit of 0"), "{err}");
    }

    #[test]
    fn ec2_security_group_over_the_rule_quota_leaves_no_partial_state() {
        // 61 inline ingress rules exceed the default 60 rules-per-group quota.
        let over: Vec<serde_json::Value> = (0..61)
            .map(|i| {
                serde_json::json!({"IpProtocol": "tcp", "FromPort": 1000 + i,
                    "ToPort": 1000 + i, "CidrIp": "10.0.0.0/8"})
            })
            .collect();
        let mut prov = make_provisioner();
        prov.quota_provider = Some(Arc::new(
            fakecloud_core::quota::FixedQuotas::security_group_defaults(),
        ));
        let vpc = prov
            .create_resource(&make_resource(
                "AWS::EC2::VPC",
                "Vpc",
                serde_json::json!({ "CidrBlock": "10.4.0.0/16" }),
            ))
            .expect("VPC provisions");
        let groups_before = prov
            .ec2_state
            .read()
            .regional("123456789012", "us-east-1")
            .unwrap()
            .security_groups
            .len();
        let err = prov
            .create_resource(&make_resource(
                "AWS::EC2::SecurityGroup",
                "Big",
                serde_json::json!({
                    "GroupDescription": "test", "VpcId": vpc.physical_id,
                    "SecurityGroupIngress": over.clone()
                }),
            ))
            .expect_err("over the rules quota");
        assert!(err.contains("rules per security group"), "{err}");
        assert_eq!(
            prov.ec2_state
                .read()
                .regional("123456789012", "us-east-1")
                .unwrap()
                .security_groups
                .len(),
            groups_before,
            "the rejected group is not orphaned"
        );

        // An update over the quota keeps the group's current rules.
        let sg = prov
            .create_resource(&make_resource(
                "AWS::EC2::SecurityGroup",
                "Sg",
                serde_json::json!({
                    "GroupDescription": "test", "VpcId": vpc.physical_id,
                    "SecurityGroupIngress": [
                        {"IpProtocol": "tcp", "FromPort": 22, "ToPort": 22, "CidrIp": "0.0.0.0/0"}
                    ]
                }),
            ))
            .expect("SG provisions");
        assert!(prov
            .update_resource(
                &sg,
                &make_resource(
                    "AWS::EC2::SecurityGroup",
                    "Sg",
                    serde_json::json!({
                        "GroupDescription": "test", "VpcId": vpc.physical_id,
                        "SecurityGroupIngress": over
                    }),
                ),
            )
            .is_err());
        let ec2 = prov.ec2_state.read();
        let g = &ec2
            .regional("123456789012", "us-east-1")
            .unwrap()
            .security_groups[&sg.physical_id];
        let ingress: Vec<_> = g.rules.iter().filter(|r| !r.is_egress).collect();
        assert_eq!(ingress.len(), 1);
        assert_eq!(ingress[0].from_port, 22);
    }

    #[test]
    fn unknown_resource_type_records_instead_of_failing() {
        let prov = make_provisioner();
        // A real AWS type fakecloud has no provisioner for. It must NOT fail
        // the stack — it's recorded as provisioned with no backing state, and
        // `Ref` (its physical id) resolves to a stable value (the logical id).
        let sr = prov
            .create_resource(&make_resource(
                "AWS::CloudFormation::WaitConditionHandle",
                "Handle",
                serde_json::json!({}),
            ))
            .expect("unknown resource type should record, not fail");
        assert_eq!(sr.physical_id, "Handle");
        assert_eq!(sr.status, "CREATE_COMPLETE");
        // Teardown of a recorded no-op resource also succeeds.
        prov.delete_resource(&sr)
            .expect("delete no-op should succeed");
    }

    #[test]
    fn ecr_repository_uri_uses_bound_endpoint_not_public_dns() {
        // A CFN-provisioned RepositoryUri must point at fakecloud's own registry
        // endpoint, not the public AWS DNS, so `docker push` against the GetAtt
        // RepositoryUri reaches it (bug-audit 2026-06-20, 1.4).
        let prov = make_provisioner();
        let sr = prov
            .create_resource(&make_resource(
                "AWS::ECR::Repository",
                "Repo",
                serde_json::json!({ "RepositoryName": "my-repo" }),
            ))
            .expect("ECR repo provisions");
        let uri = sr
            .attributes
            .get("RepositoryUri")
            .expect("RepositoryUri attribute");
        assert!(
            !uri.contains("amazonaws.com"),
            "RepositoryUri must not use the public ECR DNS, got {uri}"
        );
        assert!(uri.contains("my-repo"), "uri should name the repo: {uri}");
    }

    #[test]
    fn sns_subscription_rejects_nonexistent_topic() {
        let prov = make_provisioner();
        let resource = make_resource(
            "AWS::SNS::Subscription",
            "MySub",
            serde_json::json!({
                "TopicArn": "arn:aws:sns:us-east-1:123456789012:NonExistent",
                "Protocol": "sqs",
                "Endpoint": "arn:aws:sqs:us-east-1:123456789012:my-queue"
            }),
        );
        let result = prov.create_resource(&resource);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("does not exist"));
    }

    #[test]
    fn sns_subscription_succeeds_when_topic_exists() {
        let prov = make_provisioner();
        // First create the topic
        let topic = make_resource(
            "AWS::SNS::Topic",
            "MyTopic",
            serde_json::json!({ "TopicName": "my-topic" }),
        );
        let topic_result = prov.create_resource(&topic);
        assert!(topic_result.is_ok());
        let topic_arn = topic_result.unwrap().physical_id;

        // Now create subscription referencing that topic
        let sub = make_resource(
            "AWS::SNS::Subscription",
            "MySub",
            serde_json::json!({
                "TopicArn": topic_arn,
                "Protocol": "sqs",
                "Endpoint": "arn:aws:sqs:us-east-1:123456789012:my-queue"
            }),
        );
        let result = prov.create_resource(&sub);
        assert!(result.is_ok());
    }

    #[test]
    fn sns_subscription_create_persists_filter_and_raw_delivery() {
        // bug-audit 2026-07-29 (cycle 8) CF2-1: create hardcoded empty
        // attributes, so a CFN-created subscription ignored FilterPolicy /
        // RawMessageDelivery until an unrelated update happened to run.
        let prov = make_provisioner();
        let topic_arn = prov
            .create_resource(&make_resource(
                "AWS::SNS::Topic",
                "T",
                serde_json::json!({ "TopicName": "t" }),
            ))
            .unwrap()
            .physical_id;
        let sub = prov
            .create_resource(&make_resource(
                "AWS::SNS::Subscription",
                "S",
                serde_json::json!({
                    "TopicArn": topic_arn,
                    "Protocol": "sqs",
                    "Endpoint": "arn:aws:sqs:us-east-1:123456789012:q",
                    "RawMessageDelivery": true,
                    "FilterPolicy": { "eventType": ["order_placed"] }
                }),
            ))
            .unwrap();
        let sns = prov.sns_state.read();
        let s = sns
            .regional("123456789012", "us-east-1")
            .unwrap()
            .subscriptions
            .get(&sub.physical_id)
            .unwrap();
        assert_eq!(
            s.attributes.get("RawMessageDelivery").map(String::as_str),
            Some("true")
        );
        assert!(
            s.attributes
                .get("FilterPolicy")
                .is_some_and(|f| f.contains("order_placed")),
            "{:?}",
            s.attributes
        );
    }

    #[test]
    fn eventbridge_rule_arn_default_bus_omits_bus_name() {
        let prov = make_provisioner();
        let resource = make_resource(
            "AWS::Events::Rule",
            "MyRule",
            serde_json::json!({
                "Name": "my-rule",
                "ScheduleExpression": "rate(1 hour)"
            }),
        );
        let result = prov.create_resource(&resource).unwrap();
        // Ref is the rule name on the default bus; the ARN omits the bus.
        assert_eq!(result.physical_id, "my-rule");
        assert_eq!(
            result.attributes["Arn"],
            "arn:aws:events:us-east-1:123456789012:rule/my-rule"
        );
    }

    #[test]
    fn eventbridge_rule_arn_custom_bus_includes_bus_name() {
        let prov = make_provisioner();
        // Create a custom bus first
        {
            let mut eb_accounts = prov.eventbridge_state.write();
            let state = eb_accounts.default_mut();
            state.buses.insert(
                "custom-bus".to_string(),
                fakecloud_eventbridge::EventBus {
                    name: "custom-bus".to_string(),
                    arn: "arn:aws:events:us-east-1:123456789012:event-bus/custom-bus".to_string(),
                    policy: None,
                    creation_time: Utc::now(),
                    last_modified_time: Utc::now(),
                    description: None,
                    kms_key_identifier: None,
                    dead_letter_config: None,
                    tags: std::collections::BTreeMap::new(),
                },
            );
        }
        let resource = make_resource(
            "AWS::Events::Rule",
            "MyRule",
            serde_json::json!({
                "Name": "my-rule",
                "EventBusName": "custom-bus",
                "ScheduleExpression": "rate(1 hour)"
            }),
        );
        let result = prov.create_resource(&resource).unwrap();
        // Ref is `<bus>|<rule>` off the default bus.
        assert_eq!(result.physical_id, "custom-bus|my-rule");
        assert_eq!(
            result.attributes["Arn"],
            "arn:aws:events:us-east-1:123456789012:rule/custom-bus/my-rule"
        );
    }

    #[test]
    fn eventbridge_rule_rejects_nonexistent_bus() {
        let prov = make_provisioner();
        let resource = make_resource(
            "AWS::Events::Rule",
            "MyRule",
            serde_json::json!({
                "Name": "my-rule",
                "EventBusName": "nonexistent-bus",
                "ScheduleExpression": "rate(1 hour)"
            }),
        );
        let result = prov.create_resource(&resource);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("does not exist"));
    }

    #[test]
    fn custom_resource_requires_service_token() {
        let prov = make_provisioner();
        let resource = make_resource(
            "Custom::MyResource",
            "MyCustom",
            serde_json::json!({
                "Foo": "bar"
            }),
        );
        let result = prov.create_resource(&resource);
        assert!(result.is_err());
        assert!(
            result.unwrap_err().contains("ServiceToken"),
            "Should require ServiceToken property"
        );
    }

    #[test]
    fn custom_resource_succeeds_without_lambda_delivery() {
        // When no Lambda delivery is configured, custom resource creation
        // should still succeed (the invocation is silently skipped).
        let prov = make_provisioner();
        let resource = make_resource(
            "Custom::MyResource",
            "MyCustom",
            serde_json::json!({
                "ServiceToken": "arn:aws:lambda:us-east-1:123456789012:function:my-func",
                "Foo": "bar"
            }),
        );
        let result = prov.create_resource(&resource);
        assert!(result.is_ok());
        let sr = result.unwrap();
        assert_eq!(sr.logical_id, "MyCustom");
        assert_eq!(sr.resource_type, "Custom::MyResource");
        assert!(sr.physical_id.starts_with("MyCustom-"));
    }

    #[test]
    fn cloudformation_custom_resource_type_succeeds() {
        let prov = make_provisioner();
        let resource = make_resource(
            "AWS::CloudFormation::CustomResource",
            "MyCustom2",
            serde_json::json!({
                "ServiceToken": "arn:aws:lambda:us-east-1:123456789012:function:my-func",
                "Key": "value"
            }),
        );
        let result = prov.create_resource(&resource);
        assert!(result.is_ok());
        let sr = result.unwrap();
        assert_eq!(sr.resource_type, "AWS::CloudFormation::CustomResource");
    }

    // ── Resource create/delete lifecycle tests ──

    #[test]
    fn sqs_queue_create_and_delete() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SQS::Queue",
            "MyQ",
            serde_json::json!({"QueueName": "my-q"}),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.contains("my-q"));
        assert_eq!(sr.resource_type, "AWS::SQS::Queue");
        prov.delete_resource(&sr).unwrap();
    }

    #[test]
    fn sqs_queue_fifo_with_suffix() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SQS::Queue",
            "FifoQ",
            serde_json::json!({"QueueName": "my-fifo.fifo", "FifoQueue": true}),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.contains(".fifo"));
    }

    #[test]
    fn sns_topic_create_and_delete() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SNS::Topic",
            "MyTopic",
            serde_json::json!({"TopicName": "t1"}),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.contains("t1"));
        prov.delete_resource(&sr).unwrap();
    }

    #[test]
    fn ssm_parameter_create_and_delete() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SSM::Parameter",
            "MyParam",
            serde_json::json!({
                "Name": "/my/param",
                "Type": "String",
                "Value": "v1"
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "/my/param");
        prov.delete_resource(&sr).unwrap();
    }

    #[test]
    fn iam_role_create_and_delete() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::IAM::Role",
            "MyRole",
            serde_json::json!({
                "RoleName": "my-role",
                "AssumeRolePolicyDocument": {"Version": "2012-10-17", "Statement": []}
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.contains("my-role"));
        prov.delete_resource(&sr).unwrap();
    }

    #[test]
    fn iam_policy_create_and_delete() {
        let prov = make_provisioner();
        prov.create_resource(&make_resource(
            "AWS::IAM::Role",
            "R",
            serde_json::json!({
                "RoleName": "attached-role",
                "AssumeRolePolicyDocument": {"Version": "2012-10-17", "Statement": []}
            }),
        ))
        .unwrap();
        let doc = serde_json::json!({"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "s3:GetObject", "Resource": "*"}
        ]});
        let res = make_resource(
            "AWS::IAM::Policy",
            "MyPolicy",
            serde_json::json!({
                "PolicyName": "my-policy",
                "PolicyDocument": doc,
                "Roles": ["attached-role"]
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        // An inline policy on the role, not a managed policy.
        {
            let iam = prov.iam_state.read();
            let st = iam.get("123456789012").unwrap();
            assert!(st.role_inline_policies["attached-role"].contains_key("my-policy"));
            assert!(st.policies.values().all(|p| p.policy_name != "my-policy"));
        }
        prov.delete_resource(&sr).unwrap();
        let iam = prov.iam_state.read();
        let st = iam.get("123456789012").unwrap();
        assert!(!st
            .role_inline_policies
            .get("attached-role")
            .is_some_and(|p| p.contains_key("my-policy")));
    }

    #[test]
    fn s3_bucket_create_and_delete() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::S3::Bucket",
            "MyBucket",
            serde_json::json!({"BucketName": "my-bucket"}),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "my-bucket");
        prov.delete_resource(&sr).unwrap();
    }

    #[test]
    fn sqs_queue_policy_stored_on_queue_and_cleared_on_delete() {
        let prov = make_provisioner();
        let queue = prov
            .create_resource(&make_resource(
                "AWS::SQS::Queue",
                "Q",
                serde_json::json!({"QueueName": "q1"}),
            ))
            .unwrap();
        // `Queues` carries the queue URL — what `Ref` resolves to.
        let policy = make_resource(
            "AWS::SQS::QueuePolicy",
            "QP",
            serde_json::json!({
                "Queues": [queue.physical_id.clone()],
                "PolicyDocument": {"Version": "2012-10-17", "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"Service": "sns.amazonaws.com"},
                    "Action": "sqs:SendMessage",
                    "Resource": "*"
                }]}
            }),
        );
        let sr = prov.create_resource(&policy).unwrap();

        {
            let mut accounts = prov.sqs_state.write();
            let state = accounts.regional_mut(&prov.account_id, &prov.region);
            let stored = state.queues[&queue.physical_id]
                .attributes
                .get("Policy")
                .expect("policy stored on queue");
            assert!(stored.contains("sqs:SendMessage"));
        }

        prov.delete_resource(&sr).unwrap();
        {
            let mut accounts = prov.sqs_state.write();
            let state = accounts.regional_mut(&prov.account_id, &prov.region);
            assert!(!state.queues[&queue.physical_id]
                .attributes
                .contains_key("Policy"));
        }
    }

    #[test]
    fn sns_topic_policy_stored_on_topic_and_cleared_on_delete() {
        let prov = make_provisioner();
        let topic = prov
            .create_resource(&make_resource(
                "AWS::SNS::Topic",
                "T",
                serde_json::json!({"TopicName": "t1"}),
            ))
            .unwrap();
        let policy = make_resource(
            "AWS::SNS::TopicPolicy",
            "TP",
            serde_json::json!({
                "Topics": [topic.physical_id.clone()],
                "PolicyDocument": {"Version": "2012-10-17", "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"Service": "events.amazonaws.com"},
                    "Action": "sns:Publish",
                    "Resource": "*"
                }]}
            }),
        );
        let sr = prov.create_resource(&policy).unwrap();

        {
            let mut accounts = prov.sns_state.write();
            let state = accounts.regional_mut(&prov.account_id, &prov.region);
            let stored = state.topics[&topic.physical_id]
                .attributes
                .get("Policy")
                .expect("policy stored on topic");
            assert!(stored.contains("sns:Publish"));
        }

        prov.delete_resource(&sr).unwrap();
        {
            let mut accounts = prov.sns_state.write();
            let state = accounts.regional_mut(&prov.account_id, &prov.region);
            assert!(!state.topics[&topic.physical_id]
                .attributes
                .contains_key("Policy"));
        }
    }

    #[test]
    fn s3_public_bucket_policy_needs_block_public_policy_off() {
        let prov = make_provisioner();
        let public_policy = |bucket: &str| {
            serde_json::json!({
                "Bucket": bucket,
                "PolicyDocument": {"Version": "2012-10-17", "Statement": [{
                    "Effect": "Allow",
                    "Principal": "*",
                    "Action": "s3:GetObject",
                    "Resource": format!("arn:aws:s3:::{bucket}/*")
                }]}
            })
        };
        prov.create_resource(&make_resource(
            "AWS::S3::Bucket",
            "B",
            serde_json::json!({"BucketName": "pub-default"}),
        ))
        .unwrap();
        let err = prov
            .create_resource(&make_resource(
                "AWS::S3::BucketPolicy",
                "BP",
                public_policy("pub-default"),
            ))
            .unwrap_err();
        assert!(err.contains("BlockPublicPolicy"), "{err}");

        prov.create_resource(&make_resource(
            "AWS::S3::Bucket",
            "B2",
            serde_json::json!({
                "BucketName": "pub-open",
                "PublicAccessBlockConfiguration": {"BlockPublicPolicy": false}
            }),
        ))
        .unwrap();
        prov.create_resource(&make_resource(
            "AWS::S3::BucketPolicy",
            "BP2",
            public_policy("pub-open"),
        ))
        .unwrap();
    }

    #[test]
    fn s3_bucket_policy_stored_on_bucket_and_cleared_on_delete() {
        let prov = make_provisioner();
        let bucket = prov
            .create_resource(&make_resource(
                "AWS::S3::Bucket",
                "B",
                serde_json::json!({"BucketName": "b1"}),
            ))
            .unwrap();
        let policy = make_resource(
            "AWS::S3::BucketPolicy",
            "BP",
            serde_json::json!({
                "Bucket": bucket.physical_id.clone(),
                // A principal-scoped grant: a `Principal:"*"` one is refused
                // by the new bucket's default BlockPublicPolicy (see
                // `s3_public_bucket_policy_needs_block_public_policy_off`).
                "PolicyDocument": {"Version": "2012-10-17", "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"AWS": "arn:aws:iam::123456789012:root"},
                    "Action": "s3:GetObject",
                    "Resource": "arn:aws:s3:::b1/*"
                }]}
            }),
        );
        let sr = prov.create_resource(&policy).unwrap();
        assert_eq!(sr.physical_id, "b1-policy");

        {
            let mut accounts = prov.s3_state.write();
            let state = accounts.get_or_create(&prov.account_id);
            let stored = state.buckets[&bucket.physical_id]
                .policy
                .as_ref()
                .expect("policy stored on bucket");
            assert!(stored.contains("s3:GetObject"));
        }

        prov.delete_resource(&sr).unwrap();
        {
            let mut accounts = prov.s3_state.write();
            let state = accounts.get_or_create(&prov.account_id);
            assert!(state.buckets[&bucket.physical_id].policy.is_none());
        }
    }

    #[test]
    fn dynamodb_table_create_and_delete() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::DynamoDB::Table",
            "MyTable",
            serde_json::json!({
                "TableName": "my-table",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST"
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.contains("my-table"));
        prov.delete_resource(&sr).unwrap();
    }

    #[test]
    fn log_group_create_and_delete() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::Logs::LogGroup",
            "MyLogs",
            serde_json::json!({"LogGroupName": "/app/logs"}),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.contains("/app/logs"));
        prov.delete_resource(&sr).unwrap();
    }

    #[test]
    fn lambda_function_create_and_delete() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::Lambda::Function",
            "MyFn",
            serde_json::json!({
                "FunctionName": "my-fn",
                "Runtime": "nodejs20.x",
                "Role": "arn:aws:iam::123456789012:role/lambda-role",
                "Handler": "index.handler",
                "MemorySize": 256,
                "Timeout": 10,
                "Environment": {"Variables": {"FOO": "bar"}}
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "my-fn");
        assert_eq!(
            sr.attributes.get("Arn").map(String::as_str),
            Some("arn:aws:lambda:us-east-1:123456789012:function:my-fn")
        );
        // Verify it landed in lambda state
        {
            let lam = prov.lambda_state.read();
            let st = lam.regional("123456789012", "us-east-1").unwrap();
            let f = st.functions.get("my-fn").unwrap();
            assert_eq!(f.runtime, "nodejs20.x");
            assert_eq!(f.memory_size, 256);
            assert_eq!(f.environment.get("FOO").unwrap(), "bar");
        }
        prov.delete_resource(&sr).unwrap();
        let lam = prov.lambda_state.read();
        let st = lam.regional("123456789012", "us-east-1").unwrap();
        assert!(!st.functions.contains_key("my-fn"));
    }

    #[test]
    fn unsupported_resource_type_is_recorded_not_failed() {
        // An unmodelled type is recorded as provisioned (no backing state)
        // rather than failing the stack — see
        // `unknown_resource_type_records_instead_of_failing`.
        let prov = make_provisioner();
        let res = make_resource("AWS::NonExistent::Thing", "X", serde_json::json!({}));
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "X");
    }

    #[test]
    fn iam_role_with_inline_policies() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::IAM::Role",
            "MyRole",
            serde_json::json!({
                "RoleName": "role-inline",
                "AssumeRolePolicyDocument": {"Version": "2012-10-17", "Statement": []},
                "Policies": [
                    {
                        "PolicyName": "inline-1",
                        "PolicyDocument": {"Version": "2012-10-17", "Statement": []}
                    }
                ]
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.contains("role-inline"));
    }

    #[test]
    fn sqs_queue_auto_name() {
        let prov = make_provisioner();
        let res = make_resource("AWS::SQS::Queue", "AutoQ", serde_json::json!({}));
        let sr = prov.create_resource(&res).unwrap();
        // Generated queue name should exist
        assert!(!sr.physical_id.is_empty());
    }

    #[test]
    fn sns_topic_auto_name() {
        let prov = make_provisioner();
        let res = make_resource("AWS::SNS::Topic", "AutoT", serde_json::json!({}));
        let sr = prov.create_resource(&res).unwrap();
        assert!(!sr.physical_id.is_empty());
    }

    // ── additional resource types ──

    #[test]
    fn unsupported_resource_type_recorded_with_logical_id() {
        // Recorded, not failed; physical id is the logical id so `Ref` resolves.
        let prov = make_provisioner();
        let res = make_resource("AWS::FooBar::Thing", "X", serde_json::json!({}));
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "X");
        assert_eq!(sr.status, "CREATE_COMPLETE");
    }

    #[test]
    fn sqs_queue_with_redrive_policy() {
        let prov = make_provisioner();
        // Create DLQ first
        let dlq = make_resource(
            "AWS::SQS::Queue",
            "DLQ",
            serde_json::json!({"QueueName": "dlq1"}),
        );
        let dlq_resource = prov.create_resource(&dlq).unwrap();
        let _ = dlq_resource.physical_id;

        // Create source queue with redrive policy
        let src = make_resource(
            "AWS::SQS::Queue",
            "Src",
            serde_json::json!({
                "QueueName": "src1",
                "RedrivePolicy": {
                    "deadLetterTargetArn": "arn:aws:sqs:us-east-1:123456789012:dlq1",
                    "maxReceiveCount": 3
                }
            }),
        );
        let sr = prov.create_resource(&src).unwrap();
        assert!(!sr.physical_id.is_empty());
    }

    #[test]
    fn sns_topic_with_display_name() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SNS::Topic",
            "WithName",
            serde_json::json!({"TopicName": "named-topic", "DisplayName": "Named"}),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.contains("named-topic"));
    }

    #[test]
    fn ssm_parameter_with_explicit_name() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SSM::Parameter",
            "Param",
            serde_json::json!({"Name": "/my/param", "Value": "v", "Type": "String"}),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.contains("/my/param"));
    }

    #[test]
    fn ssm_parameter_missing_name_errors() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SSM::Parameter",
            "AutoP",
            serde_json::json!({"Value": "v", "Type": "String"}),
        );
        assert!(prov.create_resource(&res).is_err());
    }

    #[test]
    fn iam_policy_requires_an_identity_and_gets_a_generated_id() {
        let prov = make_provisioner();
        let props = |users: serde_json::Value| {
            serde_json::json!({
                "PolicyName": "inline-pol",
                "PolicyDocument": {"Version": "2012-10-17", "Statement": [
                    {"Effect": "Allow", "Action": "sqs:*", "Resource": "*"}
                ]},
                "Users": users
            })
        };
        let err = prov
            .create_resource(&make_resource(
                "AWS::IAM::Policy",
                "AutoPol",
                props(serde_json::json!([])),
            ))
            .unwrap_err();
        assert!(err.contains("at least one"), "{err}");
        prov.create_resource(&make_resource(
            "AWS::IAM::User",
            "U",
            serde_json::json!({"UserName": "u1"}),
        ))
        .unwrap();
        let sr = prov
            .create_resource(&make_resource(
                "AWS::IAM::Policy",
                "AutoPol",
                props(serde_json::json!(["u1"])),
            ))
            .unwrap();
        assert!(!sr.physical_id.is_empty());
        assert!(prov
            .iam_state
            .read()
            .get("123456789012")
            .unwrap()
            .user_inline_policies["u1"]
            .contains_key("inline-pol"));
    }

    /// A provisioner acting for a stack in a non-default account.
    fn make_second_account_provisioner() -> ResourceProvisioner {
        let mut prov = make_provisioner();
        prov.account_id = "222222222222".to_string();
        prov
    }

    #[test]
    fn route53_resources_land_in_the_stacks_account() {
        let prov = make_second_account_provisioner();
        let zone = prov
            .create_resource(&make_resource(
                "AWS::Route53::HostedZone",
                "Zone",
                serde_json::json!({"Name": "example.com"}),
            ))
            .unwrap();
        let zid = zone.physical_id.clone();
        let rec = prov
            .create_resource(&make_resource(
                "AWS::Route53::RecordSet",
                "Www",
                serde_json::json!({
                    "HostedZoneId": zid, "Name": "www.example.com", "Type": "A",
                    "TTL": "60", "ResourceRecords": ["192.0.2.10"]
                }),
            ))
            .unwrap();
        let hc = prov
            .create_resource(&make_resource(
                "AWS::Route53::HealthCheck",
                "HC",
                serde_json::json!({"HealthCheckConfig": {
                    "Type": "HTTP", "FullyQualifiedDomainName": "example.com", "Port": 80
                }}),
            ))
            .unwrap();
        {
            let accounts = prov.route53_state.read();
            assert_eq!(accounts.zone_owner(&zid), Some("222222222222"));
            assert!(
                accounts.get("000000000000").is_none(),
                "nothing in the legacy bucket"
            );
            let state = accounts.get("222222222222").unwrap();
            let stored = &state.hosted_zones[&zid];
            // Same shape CreateHostedZone stores: default SOA + NS records
            // and the synthesized name servers, plus the stack's record.
            let api_shape = fakecloud_route53::build_hosted_zone(
                &zid,
                "example.com",
                stored.caller_reference.clone(),
                None,
                false,
                vec![],
                None,
            );
            assert_eq!(stored.name, api_shape.name);
            assert_eq!(stored.name_servers, api_shape.name_servers);
            assert_eq!(stored.features.is_none(), api_shape.features.is_none());
            let types: Vec<&str> = stored
                .resource_record_sets
                .iter()
                .map(|r| r.record_type.as_str())
                .collect();
            assert_eq!(types, ["SOA", "NS", "A"]);
            assert!(state.health_checks.contains_key(&hc.physical_id));
        }

        // Update + delete act on the stack's account too.
        let updated = prov
            .update_resource(
                &zone,
                &make_resource(
                    "AWS::Route53::HostedZone",
                    "Zone",
                    serde_json::json!({"Name": "example.com", "HostedZoneConfig": {"Comment": "c"}}),
                ),
            )
            .unwrap()
            .unwrap();
        assert_eq!(updated.physical_id, zid, "comment update is in place");
        prov.delete_resource(&rec).unwrap();
        prov.delete_resource(&hc).unwrap();
        {
            let accounts = prov.route53_state.read();
            let state = accounts.get("222222222222").unwrap();
            let stored = &state.hosted_zones[&zid];
            assert_eq!(stored.comment.as_deref(), Some("c"));
            assert!(stored
                .resource_record_sets
                .iter()
                .all(|r| r.record_type != "A"));
            assert!(state.health_checks.is_empty());
        }
        prov.delete_resource(&zone).unwrap();
        assert!(prov.route53_state.read().zone_owner(&zid).is_none());
    }

    #[test]
    fn route53_resources_refuse_a_zone_in_another_account() {
        // Account A's zone; a stack in account B references it.
        let owner = make_provisioner();
        let zone = owner
            .create_resource(&make_resource(
                "AWS::Route53::HostedZone",
                "Zone",
                serde_json::json!({"Name": "example.com"}),
            ))
            .unwrap();
        let zid = zone.physical_id.clone();
        let mut other = make_second_account_provisioner();
        other.route53_state = owner.route53_state.clone();

        let err = other
            .create_resource(&make_resource(
                "AWS::Route53::RecordSet",
                "Www",
                serde_json::json!({
                    "HostedZoneId": zid, "Name": "www.example.com", "Type": "A",
                    "TTL": "60", "ResourceRecords": ["192.0.2.10"]
                }),
            ))
            .unwrap_err();
        assert!(
            err.contains("No hosted zone found") && !err.contains("will retry"),
            "{err}"
        );
        for (rtype, props) in [
            (
                "AWS::Route53::DNSSEC",
                serde_json::json!({"HostedZoneId": zid}),
            ),
            (
                "AWS::Route53::KeySigningKey",
                serde_json::json!({
                    "HostedZoneId": zid, "Name": "k",
                    "KeyManagementServiceArn": "arn:aws:kms:us-east-1:222222222222:key/x",
                    "Status": "ACTIVE"
                }),
            ),
        ] {
            let err = other
                .create_resource(&make_resource(rtype, "R", props))
                .unwrap_err();
            assert!(err.contains("No hosted zone found"), "{rtype}: {err}");
        }

        // A record a pre-scoping stack in the other account put in the zone
        // (legacy shared bucket): deleting that stack removes it from the
        // zone's owner instead of skipping it or failing forever.
        let rec = owner
            .create_resource(&make_resource(
                "AWS::Route53::RecordSet",
                "Www",
                serde_json::json!({
                    "HostedZoneId": zid, "Name": "www.example.com", "Type": "A",
                    "TTL": "60", "ResourceRecords": ["192.0.2.10"]
                }),
            ))
            .unwrap();
        other.delete_resource(&rec).unwrap();
        let accounts = owner.route53_state.read();
        assert!(accounts.get(&owner.account_id).unwrap().hosted_zones[&zid]
            .resource_record_sets
            .iter()
            .all(|r| r.record_type != "A"));
    }

    #[test]
    fn route53_private_zone_refuses_another_accounts_vpc() {
        let owner = make_provisioner();
        let vpc = owner
            .create_resource(&make_resource(
                "AWS::EC2::VPC",
                "Vpc",
                serde_json::json!({"CidrBlock": "10.9.0.0/16"}),
            ))
            .unwrap();
        let mut other = make_second_account_provisioner();
        other.ec2_state = owner.ec2_state.clone();
        let props = serde_json::json!({
            "Name": "internal.example.com",
            "VPCs": [{"VPCId": vpc.physical_id, "VPCRegion": "us-east-1"}]
        });
        let err = other
            .create_resource(&make_resource(
                "AWS::Route53::HostedZone",
                "Z",
                props.clone(),
            ))
            .unwrap_err();
        assert!(err.contains("InvalidVPCId"), "{err}");
        // The VPC's owner may.
        owner
            .create_resource(&make_resource("AWS::Route53::HostedZone", "Z", props))
            .unwrap();
    }

    #[test]
    fn deleting_a_stack_resource_acts_on_the_stacks_account() {
        let prov = make_second_account_provisioner();
        let group = prov
            .create_resource(&make_resource(
                "AWS::Logs::LogGroup",
                "Logs",
                serde_json::json!({"LogGroupName": "/app/logs"}),
            ))
            .unwrap();
        let rule = prov
            .create_resource(&make_resource(
                "AWS::Events::Rule",
                "Rule",
                serde_json::json!({"Name": "r", "ScheduleExpression": "rate(1 hour)"}),
            ))
            .unwrap();
        let func = prov
            .create_resource(&make_resource(
                "AWS::Lambda::Function",
                "Fn",
                serde_json::json!({
                    "FunctionName": "fn-b",
                    "Runtime": "nodejs20.x",
                    "Role": "arn:aws:iam::222222222222:role/lambda-role",
                    "Handler": "index.handler"
                }),
            ))
            .unwrap();
        assert!(prov
            .logs_state
            .read()
            .regional("222222222222", &prov.region)
            .is_some_and(|s| s.log_groups.contains_key("/app/logs")));
        assert!(prov
            .lambda_state
            .read()
            .regional("222222222222", "us-east-1")
            .is_some_and(|s| s.functions.contains_key("fn-b")));
        assert!(prov
            .eventbridge_state
            .read()
            .get("222222222222")
            .is_some_and(|s| s.rules.values().any(|r| r.arn == rule.attributes["Arn"])));

        prov.delete_resource(&group).unwrap();
        prov.delete_resource(&rule).unwrap();
        prov.delete_resource(&func).unwrap();

        assert!(!prov
            .logs_state
            .read()
            .regional("222222222222", &prov.region)
            .unwrap()
            .log_groups
            .contains_key("/app/logs"));
        assert!(prov
            .eventbridge_state
            .read()
            .get("222222222222")
            .unwrap()
            .rules
            .values()
            .all(|r| r.arn != rule.physical_id));
        assert!(!prov
            .lambda_state
            .read()
            .regional("222222222222", "us-east-1")
            .unwrap()
            .functions
            .contains_key("fn-b"));
    }

    #[test]
    fn delete_resource_works_for_queue() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SQS::Queue",
            "ToDel",
            serde_json::json!({"QueueName": "todel"}),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(prov.delete_resource(&sr).is_ok());
    }

    #[test]
    fn delete_resource_works_for_topic() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SNS::Topic",
            "DelT",
            serde_json::json!({"TopicName": "delt"}),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(prov.delete_resource(&sr).is_ok());
    }

    #[test]
    fn iam_entities_provisioned_in_china_region_use_aws_cn_partition() {
        let mut prov = make_provisioner();
        prov.region = "cn-north-1".to_string();
        let metadata = format!("<EntityDescriptor>{}</EntityDescriptor>", "x".repeat(1000));

        let saml = prov
            .create_resource(&make_resource(
                "AWS::IAM::SAMLProvider",
                "Idp",
                serde_json::json!({"Name": "idp", "SamlMetadataDocument": metadata}),
            ))
            .unwrap();
        assert_eq!(
            saml.physical_id,
            "arn:aws-cn:iam::123456789012:saml-provider/idp"
        );

        let slr = prov
            .create_resource(&make_resource(
                "AWS::IAM::ServiceLinkedRole",
                "Slr",
                serde_json::json!({"AWSServiceName": "elasticbeanstalk.amazonaws.com"}),
            ))
            .unwrap();
        assert!(
            slr.attributes.get("Arn").is_some_and(
                |a| a.starts_with("arn:aws-cn:iam::123456789012:role/aws-service-role/")
            ),
            "service-linked role ARN: {:?}",
            slr.attributes
        );

        let mfa = prov
            .create_resource(&make_resource(
                "AWS::IAM::VirtualMFADevice",
                "Mfa",
                serde_json::json!({"VirtualMfaDeviceName": "dev"}),
            ))
            .unwrap();
        assert_eq!(mfa.physical_id, "arn:aws-cn:iam::123456789012:mfa/dev");

        // A second SAML provider with the same name fails like CreateSAMLProvider.
        let err = prov
            .create_resource(&make_resource(
                "AWS::IAM::SAMLProvider",
                "Idp2",
                serde_json::json!({"Name": "idp", "SamlMetadataDocument": metadata}),
            ))
            .unwrap_err();
        assert!(err.contains("already exists"), "{err}");
    }

    /// Changing an OIDC provider's thumbprints or client ids, or a SAML
    /// provider's metadata, updates the provider in place. A new Url / Name is a
    /// different provider, however it is reached.
    #[test]
    fn iam_oidc_and_saml_providers_update_in_place() {
        let prov = make_provisioner();
        let oidc_def = |thumbprint: &str, url: &str| {
            let mut def = make_resource(
                "AWS::IAM::OIDCProvider",
                "Gh",
                serde_json::json!({
                    "Url": url,
                    "ClientIdList": ["sts.amazonaws.com"],
                    "ThumbprintList": [thumbprint],
                    "Tags": [{"Key": "team", "Value": "ci"}],
                }),
            );
            def.update_replace_policy = Some("Retain".to_string());
            def
        };
        let gh = "https://token.actions.githubusercontent.com";
        let mut existing = prov
            .create_resource(&oidc_def("1111111111111111111111111111111111111111", gh))
            .unwrap();
        existing.update_replace_policy = Some("Retain".to_string());
        let updated = prov
            .update_resource(
                &existing,
                &oidc_def("2222222222222222222222222222222222222222", gh),
            )
            .unwrap()
            .unwrap();
        assert_eq!(updated.physical_id, existing.physical_id);
        {
            let accounts = prov.iam_state.read();
            let state = accounts.get("123456789012").unwrap();
            assert_eq!(state.oidc_providers.len(), 1);
            let p = &state.oidc_providers[&existing.physical_id];
            assert_eq!(
                p.thumbprint_list,
                vec!["2222222222222222222222222222222222222222".to_string()]
            );
            assert_eq!(p.tags.len(), 1);
        }
        // A new Url is a different provider.
        let replaced = prov
            .update_resource(
                &existing,
                &oidc_def(
                    "2222222222222222222222222222222222222222",
                    "https://other.example.com",
                ),
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            replaced.physical_id,
            "arn:aws:iam::123456789012:oidc-provider/other.example.com"
        );

        let metadata = |c: char| {
            format!(
                "<EntityDescriptor>{}</EntityDescriptor>",
                c.to_string().repeat(1000)
            )
        };
        let saml_def = |name: &str, c: char| {
            let mut def = make_resource(
                "AWS::IAM::SAMLProvider",
                "Idp",
                serde_json::json!({"Name": name, "SamlMetadataDocument": metadata(c)}),
            );
            def.update_replace_policy = Some("Retain".to_string());
            def
        };
        let mut saml = prov.create_resource(&saml_def("corp-idp", 'a')).unwrap();
        saml.update_replace_policy = Some("Retain".to_string());
        let updated = prov
            .update_resource(&saml, &saml_def("corp-idp", 'b'))
            .unwrap()
            .unwrap();
        assert_eq!(updated.physical_id, saml.physical_id);
        let accounts = prov.iam_state.read();
        let state = accounts.get("123456789012").unwrap();
        assert_eq!(state.saml_providers.len(), 1);
        assert_eq!(
            state.saml_providers[&saml.physical_id].saml_metadata_document,
            metadata('b')
        );
        drop(accounts);

        // Dropping Name from a named provider is a rename: replaced with a
        // generated name.
        let mut unnamed = make_resource(
            "AWS::IAM::SAMLProvider",
            "Idp",
            serde_json::json!({"SamlMetadataDocument": metadata('c')}),
        );
        unnamed.update_replace_policy = Some("Retain".to_string());
        let renamed = prov.update_resource(&saml, &unnamed).unwrap().unwrap();
        assert_ne!(renamed.physical_id, saml.physical_id);

        // An unnamed provider keeps its generated name across an update.
        let generated = StackResource {
            physical_id: renamed.physical_id.clone(),
            ..saml.clone()
        };
        let mut unnamed_again = unnamed.clone();
        unnamed_again.properties = serde_json::json!({"SamlMetadataDocument": metadata('d')});
        let kept = prov
            .update_resource(&generated, &unnamed_again)
            .unwrap()
            .unwrap();
        assert_eq!(kept.physical_id, renamed.physical_id);

        // A query string change on an OIDC URL updates the stored URL in place.
        let with_query = prov
            .update_resource(
                &replaced,
                &oidc_def(
                    "2222222222222222222222222222222222222222",
                    "https://other.example.com?aud=x",
                ),
            )
            .unwrap()
            .unwrap();
        assert_eq!(with_query.physical_id, replaced.physical_id);
        let accounts = prov.iam_state.read();
        assert_eq!(
            accounts.get("123456789012").unwrap().oidc_providers[&replaced.physical_id].url,
            "other.example.com?aud=x"
        );
    }

    #[test]
    fn iam_oidc_provider_matches_api_shape_and_is_unique_per_url() {
        let prov = make_provisioner();
        let oidc = prov
            .create_resource(&make_resource(
                "AWS::IAM::OIDCProvider",
                "Gh",
                serde_json::json!({
                    "Url": "https://token.actions.githubusercontent.com",
                    "ClientIdList": ["sts.amazonaws.com"],
                    "ThumbprintList": ["abcdef1234567890abcdef1234567890abcdef12"],
                }),
            ))
            .unwrap();
        assert_eq!(
            oidc.physical_id,
            "arn:aws:iam::123456789012:oidc-provider/token.actions.githubusercontent.com"
        );
        {
            let accounts = prov.iam_state.read();
            let stored = &accounts.get("123456789012").unwrap().oidc_providers[&oidc.physical_id];
            assert_eq!(stored.url, "token.actions.githubusercontent.com");
        }

        // Another stack declaring the same URL fails instead of taking over
        // the existing provider.
        let err = prov
            .create_resource(&make_resource(
                "AWS::IAM::OIDCProvider",
                "Gh2",
                serde_json::json!({
                    "Url": "https://token.actions.githubusercontent.com",
                    "ClientIdList": ["other"],
                    "ThumbprintList": ["0000000000000000000000000000000000000000"],
                }),
            ))
            .unwrap_err();
        assert!(err.contains("already exists"), "{err}");
        let accounts = prov.iam_state.read();
        let stored = &accounts.get("123456789012").unwrap().oidc_providers[&oidc.physical_id];
        assert_eq!(stored.client_id_list, vec!["sts.amazonaws.com".to_string()]);
    }

    #[test]
    fn application_autoscaling_scalable_target_round_trip() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::ApplicationAutoScaling::ScalableTarget",
            "Target",
            serde_json::json!({
                "ServiceNamespace": "ecs",
                "ResourceId": "service/my-cluster/my-service",
                "ScalableDimension": "ecs:service:DesiredCount",
                "MinCapacity": 1,
                "MaxCapacity": 10,
                "RoleARN": "arn:aws:iam::123456789012:role/my-role",
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "service/my-cluster/my-service");
        assert!(sr.attributes.contains_key("ScalableTargetARN"));
        assert!(prov.delete_resource(&sr).is_ok());
    }

    fn cn_provisioner() -> ResourceProvisioner {
        let mut prov = make_provisioner();
        prov.region = "cn-north-1".to_string();
        prov
    }

    #[test]
    fn arns_take_the_stack_region_partition() {
        let prov = cn_provisioner();
        let queue = prov
            .create_resource(&make_resource(
                "AWS::SQS::Queue",
                "Q",
                serde_json::json!({"QueueName": "cn-queue"}),
            ))
            .unwrap();
        assert_eq!(
            queue.attributes["Arn"],
            "arn:aws-cn:sqs:cn-north-1:123456789012:cn-queue"
        );
        let bucket = prov
            .create_resource(&make_resource(
                "AWS::S3::Bucket",
                "B",
                serde_json::json!({"BucketName": "cn-bucket"}),
            ))
            .unwrap();
        assert_eq!(bucket.attributes["Arn"], "arn:aws-cn:s3:::cn-bucket");
        assert_eq!(
            prov.get_att(&bucket, "Arn").as_deref(),
            Some("arn:aws-cn:s3:::cn-bucket")
        );
        let dashboard = prov
            .create_resource(&make_resource(
                "AWS::CloudWatch::Dashboard",
                "D",
                serde_json::json!({"DashboardName": "cn-dash", "DashboardBody": "{}"}),
            ))
            .unwrap();
        assert_eq!(
            dashboard.attributes["Arn"],
            "arn:aws-cn:cloudwatch::123456789012:dashboard/cn-dash"
        );
    }

    #[test]
    fn lambda_alias_in_china_round_trips_through_its_arn() {
        let prov = cn_provisioner();
        let function = prov
            .create_resource(&make_resource(
                "AWS::Lambda::Function",
                "Fn",
                serde_json::json!({
                    "FunctionName": "cn-fn",
                    "Runtime": "nodejs20.x",
                    "Role": "arn:aws-cn:iam::123456789012:role/lambda-role",
                    "Handler": "index.handler",
                }),
            ))
            .unwrap();
        let function_arn = function.attributes["Arn"].clone();
        assert_eq!(
            function_arn,
            "arn:aws-cn:lambda:cn-north-1:123456789012:function:cn-fn"
        );
        let alias = prov
            .create_resource(&make_resource(
                "AWS::Lambda::Alias",
                "Live",
                serde_json::json!({"FunctionName": function_arn, "Name": "live"}),
            ))
            .unwrap();
        assert_eq!(
            alias.physical_id,
            "arn:aws-cn:lambda:cn-north-1:123456789012:function:cn-fn:live"
        );
        assert!(prov
            .lambda_state
            .read()
            .regional("123456789012", "cn-north-1")
            .unwrap()
            .aliases
            .contains_key("cn-fn:live"));
        prov.delete_resource(&alias).unwrap();
        assert!(!prov
            .lambda_state
            .read()
            .regional("123456789012", "cn-north-1")
            .unwrap()
            .aliases
            .contains_key("cn-fn:live"));
    }

    #[test]
    fn arn_parsers_accept_any_partition() {
        assert_eq!(
            parse_log_group_name("arn:aws-cn:logs:cn-north-1:123456789012:log-group:/app/logs:*"),
            "/app/logs"
        );
        assert_eq!(
            alias_state_key("arn:aws-us-gov:lambda:us-gov-west-1:123456789012:function:f:live"),
            "f:live"
        );
    }

    #[test]
    fn web_acl_arns_in_china_follow_the_wafv2_scope_rules() {
        let prov = cn_provisioner();
        let cloudfront = serde_json::json!({
            "Name": "cn-acl",
            "Scope": "CLOUDFRONT",
            "DefaultAction": {"Allow": {}},
            "VisibilityConfig": {},
        });
        // CLOUDFRONT scope is only accepted in the partition's global region.
        let err = prov
            .create_resource(&make_resource("AWS::WAFv2::WebACL", "Acl", cloudfront))
            .unwrap_err();
        assert!(err.contains("SCOPE_VALUE"), "{err}");
        let mut global_prov = cn_provisioner();
        global_prov.region = "cn-northwest-1".to_string();
        global_prov.wafv2_state = prov.wafv2_state.clone();
        let acl = global_prov
            .create_resource(&make_resource(
                "AWS::WAFv2::WebACL",
                "Acl",
                serde_json::json!({
                    "Name": "cn-acl",
                    "Scope": "CLOUDFRONT",
                    "DefaultAction": {"Allow": {}},
                    "VisibilityConfig": {},
                }),
            ))
            .unwrap();
        assert!(
            acl.attributes["Arn"]
                .starts_with("arn:aws-cn:wafv2:cn-northwest-1:123456789012:global/webacl/cn-acl/"),
            "{}",
            acl.attributes["Arn"]
        );
        let regional = prov
            .create_resource(&make_resource(
                "AWS::WAFv2::WebACL",
                "RegionalAcl",
                serde_json::json!({
                    "Name": "cn-regional-acl",
                    "Scope": "REGIONAL",
                    "DefaultAction": {"Allow": {}},
                    "VisibilityConfig": {},
                }),
            ))
            .unwrap();
        assert!(
            regional.attributes["Arn"].starts_with(
                "arn:aws-cn:wafv2:cn-north-1:123456789012:regional/webacl/cn-regional-acl/"
            ),
            "{}",
            regional.attributes["Arn"]
        );
        // Each web ACL lives in the region its ARN names.
        let waf = prov.wafv2_state.read();
        let names = |region: &str| -> Vec<String> {
            waf.region("123456789012", region)
                .map(|s| s.web_acls.values().map(|a| a.name.clone()).collect())
                .unwrap_or_default()
        };
        assert_eq!(names("cn-northwest-1"), ["cn-acl"]);
        assert_eq!(names("cn-north-1"), ["cn-regional-acl"]);
    }

    #[test]
    fn acm_certificates_live_in_the_stack_region() {
        let mut prov = make_provisioner();
        prov.region = "eu-west-1".to_string();
        let cert = prov
            .create_resource(&make_resource(
                "AWS::CertificateManager::Certificate",
                "Cert",
                serde_json::json!({ "DomainName": "regional.example.com" }),
            ))
            .unwrap();
        assert!(
            cert.physical_id
                .starts_with("arn:aws:acm:eu-west-1:123456789012:certificate/"),
            "{}",
            cert.physical_id
        );
        {
            let acm = prov.acm_state.read();
            assert!(acm
                .region("123456789012", "eu-west-1")
                .is_some_and(|s| s.certificates.contains_key(&cert.physical_id)));
            assert!(acm.region("123456789012", "us-east-1").is_none());
        }
        prov.delete_acm_certificate(&cert.physical_id).unwrap();
        assert!(prov
            .acm_state
            .read()
            .region("123456789012", "eu-west-1")
            .is_some_and(|s| s.certificates.is_empty()));
    }

    #[test]
    fn organization_created_in_china_mints_aws_cn_arns() {
        let prov = cn_provisioner();
        prov.create_resource(&make_resource(
            "AWS::Organizations::Organization",
            "Org",
            serde_json::json!({"FeatureSet": "ALL"}),
        ))
        .unwrap();
        let (root_id, root_arn) = {
            let g = prov.organizations_state.read();
            let org = g.sole().unwrap();
            (org.root_id.clone(), org.root_arn.clone())
        };
        let ou = prov
            .create_resource(&make_resource(
                "AWS::Organizations::OrganizationalUnit",
                "OU",
                serde_json::json!({"Name": "team", "ParentId": root_id}),
            ))
            .unwrap();
        assert!(root_arn.starts_with("arn:aws-cn:organizations::123456789012:root/"));
        let ou_arn = &ou.attributes["Arn"];
        assert!(
            ou_arn.starts_with("arn:aws-cn:organizations::123456789012:ou/"),
            "{ou_arn}"
        );
        let policy = prov
            .create_resource(&make_resource(
                "AWS::Organizations::Policy",
                "Pol",
                serde_json::json!({"Name": "p1", "Content": "{}", "TargetIds": [ou.physical_id]}),
            ))
            .unwrap();
        assert!(
            policy.attributes["Arn"].starts_with("arn:aws-cn:organizations::123456789012:policy/"),
            "{}",
            policy.attributes["Arn"]
        );
    }

    fn json_request(
        service: &str,
        path: &str,
        body: serde_json::Value,
    ) -> fakecloud_core::service::AwsRequest {
        fakecloud_core::service::AwsRequest {
            service: service.to_string(),
            action: String::new(),
            region: "us-east-1".to_string(),
            account_id: "123456789012".to_string(),
            request_id: "t".to_string(),
            headers: http::HeaderMap::new(),
            query_params: std::collections::HashMap::new(),
            body: bytes::Bytes::from(serde_json::to_vec(&body).unwrap()),
            body_stream: parking_lot::Mutex::new(None),
            path_segments: path
                .split('/')
                .filter(|s| !s.is_empty())
                .map(String::from)
                .collect(),
            raw_path: path.to_string(),
            raw_query: String::new(),
            method: http::Method::POST,
            is_query_protocol: false,
            access_key_id: None,
            principal: None,
        }
    }

    fn json_body(resp: &fakecloud_core::service::AwsResponse) -> serde_json::Value {
        serde_json::from_slice(resp.body.expect_bytes()).unwrap()
    }

    #[tokio::test]
    async fn batch_job_queue_is_addressable_by_its_ref_arn() {
        use fakecloud_core::service::AwsService;
        let prov = make_provisioner();
        let queue = prov
            .create_resource(&make_resource(
                "AWS::Batch::JobQueue",
                "Q",
                serde_json::json!({"JobQueueName": "jq", "Priority": 1}),
            ))
            .unwrap();
        assert_eq!(
            queue.physical_id,
            "arn:aws:batch:us-east-1:123456789012:job-queue/jq"
        );
        let batch = fakecloud_batch::BatchService::new(prov.batch_state.clone());
        let described = batch
            .handle(json_request(
                "batch",
                "/v1/describejobqueues",
                serde_json::json!({"jobQueues": [queue.physical_id]}),
            ))
            .await
            .unwrap();
        assert_eq!(
            json_body(&described)["jobQueues"].as_array().unwrap().len(),
            1
        );
        batch
            .handle(json_request(
                "batch",
                "/v1/updatejobqueue",
                serde_json::json!({"jobQueue": queue.physical_id, "priority": 7}),
            ))
            .await
            .expect("UpdateJobQueue by the stack's ARN");
        let st = prov.batch_state.read();
        assert_eq!(
            st.get("123456789012").unwrap().job_queues["jq"]["priority"],
            7
        );
    }

    fn cn_organization(prov: &ResourceProvisioner) -> String {
        prov.create_resource(&make_resource(
            "AWS::Organizations::Organization",
            "Org",
            serde_json::json!({"FeatureSet": "ALL"}),
        ))
        .unwrap();
        prov.organizations_state
            .read()
            .sole()
            .unwrap()
            .root_id
            .clone()
    }

    #[test]
    fn ou_arn_follows_the_organization_partition_not_the_stack_region() {
        let mut prov = cn_provisioner();
        let root_id = cn_organization(&prov);
        prov.region = "us-east-1".to_string();
        let ou = prov
            .create_resource(&make_resource(
                "AWS::Organizations::OrganizationalUnit",
                "OU",
                serde_json::json!({"Name": "team", "ParentId": root_id}),
            ))
            .unwrap();
        assert!(
            ou.attributes["Arn"].starts_with("arn:aws-cn:organizations::123456789012:ou/"),
            "{}",
            ou.attributes["Arn"]
        );
    }

    #[test]
    fn organization_policy_failures_carry_the_service_errors() {
        let prov = make_provisioner();
        prov.create_resource(&make_resource(
            "AWS::Organizations::Organization",
            "Org",
            serde_json::json!({"FeatureSet": "ALL"}),
        ))
        .unwrap();
        let policy = |logical: &str, props: serde_json::Value| {
            prov.create_resource(&make_resource("AWS::Organizations::Policy", logical, props))
        };
        let first = policy("P1", serde_json::json!({"Name": "dup", "Content": "{}"})).unwrap();
        assert!(
            first.attributes["Arn"].contains("/service_control_policy/"),
            "{}",
            first.attributes["Arn"]
        );
        let err = policy("P2", serde_json::json!({"Name": "dup", "Content": "{}"})).unwrap_err();
        assert!(err.starts_with("DuplicatePolicyException"), "{err}");
        let err = policy(
            "P3",
            serde_json::json!({"Name": "bad", "Content": "{not json"}),
        )
        .unwrap_err();
        assert!(err.starts_with("MalformedPolicyDocumentException"), "{err}");
        let err = policy(
            "P4",
            serde_json::json!({"Name": "t1", "Content": "{}", "Type": "NOT_A_TYPE"}),
        )
        .unwrap_err();
        assert!(err.starts_with("InvalidInputException"), "{err}");
        let err = policy(
            "P5",
            serde_json::json!({"Name": "t2", "Content": "{}", "Type": "CHATBOT_POLICY"}),
        )
        .unwrap_err();
        assert!(
            err.starts_with("PolicyTypeNotAvailableForOrganizationException"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn organization_resource_policy_arn_matches_the_api() {
        use fakecloud_core::service::AwsService;
        let prov = make_provisioner();
        prov.create_resource(&make_resource(
            "AWS::Organizations::Organization",
            "Org",
            serde_json::json!({"FeatureSet": "ALL"}),
        ))
        .unwrap();
        let rp = prov
            .create_resource(&make_resource(
                "AWS::Organizations::ResourcePolicy",
                "Rp",
                serde_json::json!({"Content": {"Version": "2012-10-17", "Statement": []}}),
            ))
            .unwrap();
        let orgs =
            fakecloud_organizations::OrganizationsService::new(prov.organizations_state.clone());
        let mut req = json_request("organizations", "/", serde_json::json!({}));
        req.action = "DescribeResourcePolicy".to_string();
        req.headers.insert(
            "x-amz-target",
            "AWSOrganizationsV20161128.DescribeResourcePolicy"
                .parse()
                .unwrap(),
        );
        let described = json_body(&orgs.handle(req).await.unwrap());
        assert_eq!(
            described["ResourcePolicy"]["ResourcePolicySummary"]["Arn"],
            serde_json::json!(rp.attributes["Arn"])
        );
    }

    #[test]
    fn listener_arns_derive_from_the_load_balancer_arn() {
        let mut prov = cn_provisioner();
        let lb = prov
            .create_resource(&make_resource(
                "AWS::ElasticLoadBalancingV2::LoadBalancer",
                "Lb",
                serde_json::json!({"Name": "cn-lb"}),
            ))
            .unwrap();
        prov.region = "us-east-1".to_string();
        let listener = prov
            .create_resource(&make_resource(
                "AWS::ElasticLoadBalancingV2::Listener",
                "L",
                serde_json::json!({
                    "LoadBalancerArn": lb.physical_id,
                    "Port": 80,
                    "Protocol": "HTTP",
                    "DefaultActions": [{"Type": "fixed-response", "FixedResponseConfig": {"StatusCode": "200"}}],
                }),
            ))
            .unwrap();
        let lb_tail = lb.physical_id.split_once(":loadbalancer/").unwrap().1;
        assert!(
            listener.physical_id.starts_with(&format!(
                "arn:aws-cn:elasticloadbalancing:cn-north-1:123456789012:listener/{lb_tail}/"
            )),
            "{}",
            listener.physical_id
        );
        let rule = prov
            .create_resource(&make_resource(
                "AWS::ElasticLoadBalancingV2::ListenerRule",
                "R",
                serde_json::json!({
                    "ListenerArn": listener.physical_id,
                    "Priority": 1,
                    "Conditions": [{"Field": "path-pattern", "Values": ["/x"]}],
                    "Actions": [{"Type": "fixed-response", "FixedResponseConfig": {"StatusCode": "200"}}],
                }),
            ))
            .unwrap();
        let listener_tail = listener.physical_id.split_once(":listener/").unwrap().1;
        assert!(
            rule.physical_id.starts_with(&format!(
                "arn:aws-cn:elasticloadbalancing:cn-north-1:123456789012:listener-rule/{listener_tail}/"
            )),
            "{}",
            rule.physical_id
        );
    }

    #[test]
    fn layer_version_numbers_are_never_reused() {
        let prov = make_provisioner();
        let publish = |logical: &str| {
            prov.create_resource(&make_resource(
                "AWS::Lambda::LayerVersion",
                logical,
                serde_json::json!({"LayerName": "shared"}),
            ))
            .unwrap()
        };
        let v1 = publish("V1");
        publish("V2");
        prov.delete_resource(&v1).unwrap();
        let v3 = publish("V3");
        assert!(
            v3.physical_id.ends_with(":layer:shared:3"),
            "{}",
            v3.physical_id
        );
    }

    #[test]
    fn replacing_a_layers_only_version_does_not_reuse_its_number() {
        let prov = make_provisioner();
        let publish = |logical: &str| {
            prov.create_resource(&make_resource(
                "AWS::Lambda::LayerVersion",
                logical,
                serde_json::json!({"LayerName": "solo"}),
            ))
            .unwrap()
        };
        let v1 = publish("V1");
        prov.delete_resource(&v1).unwrap();
        let v2 = publish("V2");
        assert!(
            v2.physical_id.ends_with(":layer:solo:2"),
            "{}",
            v2.physical_id
        );
    }

    #[test]
    fn regional_web_acl_in_commercial_region_uses_the_regional_scope() {
        let prov = make_provisioner();
        let acl = prov
            .create_resource(&make_resource(
                "AWS::WAFv2::WebACL",
                "Acl",
                serde_json::json!({
                    "Name": "acl",
                    "Scope": "REGIONAL",
                    "DefaultAction": {"Allow": {}},
                    "VisibilityConfig": {},
                }),
            ))
            .unwrap();
        assert!(
            acl.attributes["Arn"]
                .starts_with("arn:aws:wafv2:us-east-1:123456789012:regional/webacl/acl/"),
            "{}",
            acl.attributes["Arn"]
        );
    }

    #[test]
    fn elastic_beanstalk_and_codedeploy_arns_take_the_stack_partition() {
        let prov = cn_provisioner();
        prov.create_resource(&make_resource(
            "AWS::ElasticBeanstalk::Application",
            "EbApp",
            serde_json::json!({"ApplicationName": "cn-eb"}),
        ))
        .unwrap();
        let eb_arn = prov.elasticbeanstalk_state.read().accounts["123456789012"].applications
            ["cn-eb"]
            .arn
            .clone();
        assert_eq!(
            eb_arn,
            "arn:aws-cn:elasticbeanstalk:cn-north-1:123456789012:application/cn-eb"
        );
        assert_eq!(
            eb_arn,
            fakecloud_elasticbeanstalk::application_arn("cn-north-1", "123456789012", "cn-eb")
        );

        prov.create_resource(&make_resource(
            "AWS::CodeDeploy::Application",
            "CdApp",
            serde_json::json!({
                "ApplicationName": "cn-cd",
                "Tags": [{"Key": "team", "Value": "a"}],
            }),
        ))
        .unwrap();
        let expected = fakecloud_codedeploy::application_arn("cn-north-1", "123456789012", "cn-cd");
        assert_eq!(
            expected,
            "arn:aws-cn:codedeploy:cn-north-1:123456789012:application:cn-cd"
        );
        assert!(prov
            .codedeploy_state
            .read()
            .get("123456789012")
            .unwrap()
            .tags
            .contains_key(&expected));
    }

    #[test]
    fn china_stack_arns_match_the_service_builders() {
        const CN: &str = "cn-north-1";
        const ACCT: &str = "123456789012";
        let prov = cn_provisioner();
        let create = |ty: &str, logical: &str, props: serde_json::Value| {
            prov.create_resource(&make_resource(ty, logical, props))
                .unwrap()
        };

        let topic = create(
            "AWS::SNS::Topic",
            "T",
            serde_json::json!({"TopicName": "cn-topic"}),
        );
        assert_eq!(
            topic.physical_id,
            fakecloud_sns::topic_arn(CN, ACCT, "cn-topic")
        );
        assert!(topic.physical_id.starts_with("arn:aws-cn:sns:cn-north-1:"));

        let rule = create(
            "AWS::Events::Rule",
            "R",
            serde_json::json!({"Name": "cn-rule", "ScheduleExpression": "rate(1 day)"}),
        );
        assert_eq!(
            rule.attributes["Arn"],
            fakecloud_eventbridge::rule_arn(CN, ACCT, "default", "cn-rule")
        );
        assert!(rule.attributes["Arn"].starts_with("arn:aws-cn:events:cn-north-1:"));

        let alarm = create(
            "AWS::CloudWatch::Alarm",
            "A",
            serde_json::json!({
                "AlarmName": "cn-alarm",
                "MetricName": "CPUUtilization",
                "Namespace": "AWS/EC2",
                "Statistic": "Average",
                "Period": 60,
                "EvaluationPeriods": 1,
                "Threshold": 80,
                "ComparisonOperator": "GreaterThanThreshold",
            }),
        );
        assert_eq!(
            alarm.attributes["Arn"],
            fakecloud_cloudwatch::alarm_arn(CN, ACCT, "cn-alarm")
        );
        assert!(alarm.attributes["Arn"].starts_with("arn:aws-cn:cloudwatch:cn-north-1:"));

        create(
            "AWS::SSM::Parameter",
            "P",
            serde_json::json!({"Name": "/cn/param", "Value": "v", "Type": "String"}),
        );
        let param_arn = prov.ssm_state.read().regional(ACCT, CN).unwrap().parameters["/cn/param"]
            .arn
            .clone();
        assert_eq!(param_arn, fakecloud_ssm::param_arn(CN, ACCT, "/cn/param"));
        assert_eq!(
            param_arn,
            "arn:aws-cn:ssm:cn-north-1:123456789012:parameter/cn/param"
        );

        let wg = create(
            "AWS::Athena::WorkGroup",
            "Wg",
            serde_json::json!({"Name": "cn-wg"}),
        );
        let wg_arn = prov.get_att(&wg, "Arn").unwrap();
        assert_eq!(
            wg_arn,
            fakecloud_athena::athena_arn(CN, ACCT, "workgroup/cn-wg")
        );
        assert!(wg_arn.starts_with("arn:aws-cn:athena:cn-north-1:"));

        let fs = create(
            "AWS::EFS::FileSystem",
            "Fs",
            serde_json::json!({"Encrypted": true}),
        );
        let kms = prov.efs_state.read().get(ACCT).unwrap().file_systems[&fs.physical_id]
            ["KmsKeyId"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(kms.starts_with("arn:aws-cn:kms:cn-north-1:123456789012:key/"));
        assert_aws_managed_key(&prov, &kms, "alias/aws/elasticfilesystem");

        create(
            "AWS::Timestream::Database",
            "Db",
            serde_json::json!({"DatabaseName": "cndb"}),
        );
        let ts_kms = prov.timestream_state.read().get(ACCT).unwrap().databases["cndb"]
            .kms_key_id
            .clone();
        let ts_kms = ts_kms.expect("default database key");
        assert!(ts_kms.starts_with("arn:aws-cn:kms:cn-north-1:123456789012:key/"));
        assert_aws_managed_key(&prov, &ts_kms, "alias/aws/timestream");
    }

    /// `arn` is the AWS-managed key for `alias` in the provisioner's account
    /// and region, a real key in its KMS state.
    fn assert_aws_managed_key(prov: &ResourceProvisioner, arn: &str, alias: &str) {
        fakecloud_kms::test_support::assert_aws_managed_key(
            &prov.kms_state,
            &prov.account_id,
            &prov.region,
            arn,
            alias,
        );
    }

    /// Stack resources encrypted by default report the account's AWS-managed
    /// key for their service, the same key the direct API path reports.
    #[test]
    fn default_encrypted_stack_resources_use_aws_managed_keys() {
        let prov = make_provisioner();

        let domain = prov
            .create_resource(&make_resource(
                "AWS::CodeArtifact::Domain",
                "Dom",
                serde_json::json!({"DomainName": "dom"}),
            ))
            .unwrap();
        let key = prov.get_att(&domain, "EncryptionKey").unwrap();
        assert_aws_managed_key(&prov, &key, "alias/aws/codeartifact");

        prov.create_resource(&make_resource(
            "AWS::CodeCommit::Repository",
            "Repo",
            serde_json::json!({"RepositoryName": "repo"}),
        ))
        .unwrap();
        let key = prov
            .codecommit_state
            .read()
            .get(&prov.account_id)
            .unwrap()
            .repositories["repo"]
            .metadata["kmsKeyId"]
            .as_str()
            .unwrap()
            .to_string();
        assert_aws_managed_key(&prov, &key, "alias/aws/codecommit");

        let cluster = prov
            .create_resource(&make_resource(
                "AWS::MSK::Cluster",
                "Msk",
                serde_json::json!({
                    "ClusterName": "msk",
                    "KafkaVersion": "3.6.0",
                    "NumberOfBrokerNodes": 3,
                    "BrokerNodeGroupInfo": {
                        "InstanceType": "kafka.m5.large",
                        "ClientSubnets": ["subnet-1", "subnet-2", "subnet-3"]
                    }
                }),
            ))
            .unwrap();
        let accounts = prov.kafka_state.read();
        let data = accounts.get(&prov.account_id).unwrap();
        let key = data.clusters[&cluster.physical_id]["encryptionInfo"]["encryptionAtRest"]
            ["dataVolumeKMSKeyId"]
            .as_str()
            .unwrap()
            .to_string();
        drop(accounts);
        assert_aws_managed_key(&prov, &key, "alias/aws/kafka");
    }

    /// Managed keys come only from the injected KMS hook: a provisioner with
    /// none reports no key rather than minting through raw KMS state.
    #[test]
    fn default_keys_come_from_the_injected_kms_hook() {
        let mut prov = make_provisioner();
        prov.kms_hook = None;
        let db = prov
            .create_resource(&make_resource(
                "AWS::Timestream::Database",
                "Db",
                serde_json::json!({"DatabaseName": "nohook"}),
            ))
            .unwrap();
        let kms = prov
            .timestream_state
            .read()
            .get("123456789012")
            .unwrap()
            .databases[&db.physical_id]
            .kms_key_id
            .clone();
        assert_eq!(kms, None);
        assert!(prov
            .kms_state
            .read()
            .get("123456789012")
            .is_none_or(|s| s.keys.is_empty()));
    }

    /// Removing KmsKeyId in an in-place update reverts to the AWS-managed
    /// default, exactly what a fresh create reports.
    #[test]
    fn update_removing_kms_key_reverts_to_the_aws_managed_default() {
        let prov = make_provisioner();
        let named = "arn:aws:kms:us-east-1:123456789012:key/11111111-2222-3333-4444-555555555555";

        let db = prov
            .create_resource(&make_resource(
                "AWS::Timestream::Database",
                "Db",
                serde_json::json!({"DatabaseName": "revert", "KmsKeyId": named}),
            ))
            .unwrap();
        prov.update_resource(
            &db,
            &make_resource(
                "AWS::Timestream::Database",
                "Db",
                serde_json::json!({"DatabaseName": "revert"}),
            ),
        )
        .unwrap()
        .unwrap();
        let kms = prov
            .timestream_state
            .read()
            .get("123456789012")
            .unwrap()
            .databases["revert"]
            .kms_key_id
            .clone()
            .expect("default key");
        assert_aws_managed_key(&prov, &kms, "alias/aws/timestream");

        let repo = prov
            .create_resource(&make_resource(
                "AWS::CodeCommit::Repository",
                "Repo",
                serde_json::json!({"RepositoryName": "revert", "KmsKeyId": named}),
            ))
            .unwrap();
        prov.update_resource(
            &repo,
            &make_resource(
                "AWS::CodeCommit::Repository",
                "Repo",
                serde_json::json!({"RepositoryName": "revert"}),
            ),
        )
        .unwrap()
        .unwrap();
        let kms = prov
            .codecommit_state
            .read()
            .get("123456789012")
            .unwrap()
            .repositories["revert"]
            .metadata["kmsKeyId"]
            .as_str()
            .unwrap()
            .to_string();
        assert_aws_managed_key(&prov, &kms, "alias/aws/codecommit");
    }

    /// An encrypted stack Redshift cluster with no key reports the AWS-managed
    /// `aws/redshift` key, like CreateCluster.
    #[test]
    fn encrypted_stack_redshift_cluster_uses_the_aws_managed_key() {
        let prov = make_provisioner();
        prov.create_resource(&make_resource(
            "AWS::Redshift::Cluster",
            "Rs",
            serde_json::json!({
                "ClusterIdentifier": "enc-rs",
                "NodeType": "dc2.large",
                "MasterUsername": "admin",
                "MasterUserPassword": "Passw0rd!",
                "ClusterType": "single-node",
                "DBName": "dev",
                "Encrypted": true
            }),
        ))
        .unwrap();
        let kms = prov.redshift_state.write().account("123456789012").clusters["enc-rs"]
            .kms_key_id
            .clone()
            .expect("default key");
        assert_aws_managed_key(&prov, &kms, "alias/aws/redshift");
    }

    /// Encrypted stack RDS, DocumentDB and Neptune clusters and RDS instances
    /// with no key report the AWS-managed `aws/rds` key, like the API paths;
    /// an RDS instance in a cluster reports the cluster's key.
    #[test]
    fn encrypted_stack_rds_family_uses_the_aws_managed_rds_key() {
        let prov = make_provisioner();
        let acct = "123456789012";
        prov.create_resource(&make_resource(
            "AWS::RDS::DBCluster",
            "Aurora",
            serde_json::json!({
                "DBClusterIdentifier": "enc-aurora",
                "Engine": "aurora-postgresql",
                "StorageEncrypted": true
            }),
        ))
        .unwrap();
        let cluster_key = prov.rds_state.read().get(acct).unwrap().extras["clusters"]["enc-aurora"]
            ["KmsKeyId"]
            .as_str()
            .expect("default key")
            .to_string();
        assert_aws_managed_key(&prov, &cluster_key, "alias/aws/rds");

        prov.create_resource(&make_resource(
            "AWS::RDS::DBInstance",
            "Member",
            serde_json::json!({
                "DBInstanceIdentifier": "enc-member",
                "DBInstanceClass": "db.r6g.large",
                "Engine": "aurora-postgresql",
                "DBClusterIdentifier": "enc-aurora"
            }),
        ))
        .unwrap();
        prov.create_resource(&make_resource(
            "AWS::RDS::DBInstance",
            "Standalone",
            serde_json::json!({
                "DBInstanceIdentifier": "enc-standalone",
                "DBInstanceClass": "db.t4g.micro",
                "Engine": "postgres",
                "StorageEncrypted": true
            }),
        ))
        .unwrap();
        {
            let rds = prov.rds_state.read();
            let instances = &rds.get(acct).unwrap().instances;
            let member = &instances["enc-member"];
            assert!(member.storage_encrypted);
            assert_eq!(member.kms_key_id.as_deref(), Some(cluster_key.as_str()));
            let standalone = &instances["enc-standalone"];
            assert!(standalone.storage_encrypted);
            assert_eq!(standalone.kms_key_id.as_deref(), Some(cluster_key.as_str()));
        }

        prov.create_resource(&make_resource(
            "AWS::DocDB::DBCluster",
            "Doc",
            serde_json::json!({"DBClusterIdentifier": "enc-doc", "StorageEncrypted": true}),
        ))
        .unwrap();
        let doc_key = prov.docdb_state.write().get_or_create(acct).clusters["enc-doc"]
            .kms_key_id
            .clone()
            .expect("default key");
        assert_eq!(doc_key, cluster_key);

        prov.create_resource(&make_resource(
            "AWS::Neptune::DBCluster",
            "Graph",
            serde_json::json!({"DBClusterIdentifier": "enc-graph", "StorageEncrypted": true}),
        ))
        .unwrap();
        let graph_key = prov.neptune_state.write().get_or_create(acct).clusters["enc-graph"]
            .kms_key_id
            .clone()
            .expect("default key");
        assert_eq!(graph_key, cluster_key);
    }

    /// An encrypted stack EBS volume with no key, and an encrypted
    /// block-device mapping on a stack instance, report the AWS-managed
    /// `aws/ebs` key, like CreateVolume / RunInstances.
    #[test]
    fn encrypted_stack_ebs_volumes_use_the_aws_managed_ebs_key() {
        let prov = make_provisioner();
        let acct = "123456789012";
        let vol = prov
            .create_resource(&make_resource(
                "AWS::EC2::Volume",
                "Vol",
                serde_json::json!({
                    "AvailabilityZone": "us-east-1a",
                    "Size": 10,
                    "Encrypted": true
                }),
            ))
            .unwrap();
        assert!(vol.physical_id.starts_with("vol-"), "{}", vol.physical_id);
        assert_eq!(
            prov.get_att(&vol, "VolumeId").as_deref(),
            Some(vol.physical_id.as_str())
        );
        let (encrypted, key, size) = {
            let ec2 = prov.ec2_state.read();
            let v = &ec2.regional(acct, "us-east-1").unwrap().volumes[&vol.physical_id];
            (v.encrypted, v.kms_key_id.clone(), v.size)
        };
        assert!(encrypted);
        assert_eq!(size, 10);
        let key = key.expect("default key");
        assert_aws_managed_key(&prov, &key, "alias/aws/ebs");

        let inst = prov
            .create_resource(&make_resource(
                "AWS::EC2::Instance",
                "Box",
                serde_json::json!({
                    "ImageId": "ami-12345678",
                    "InstanceType": "t3.micro",
                    "BlockDeviceMappings": [{
                        "DeviceName": "/dev/xvda",
                        "Ebs": {"VolumeSize": 16, "Encrypted": true}
                    }]
                }),
            ))
            .unwrap();
        {
            let ec2 = prov.ec2_state.read();
            let root = ec2
                .regional(acct, "us-east-1")
                .unwrap()
                .volumes
                .values()
                .find(|v| {
                    v.attachments
                        .iter()
                        .any(|a| a.instance_id == inst.physical_id)
                })
                .expect("block-device volume")
                .clone();
            assert_eq!(root.size, 16);
            assert!(root.encrypted);
            assert_eq!(root.kms_key_id.as_deref(), Some(key.as_str()));
        }

        prov.delete_resource(&vol).unwrap();
        assert!(!prov
            .ec2_state
            .read()
            .regional(acct, "us-east-1")
            .unwrap()
            .volumes
            .contains_key(&vol.physical_id));
    }

    /// A stack launch template is a real EC2 launch template: an instance
    /// that references it launches from its data (image, type, encrypted
    /// volume, tags) under the instance's own properties, an update adds a
    /// new default version, and an Auto Scaling group referencing it records
    /// the resolved template while one naming a missing template fails.
    #[test]
    fn stack_launch_template_drives_instances_and_groups() {
        let prov = make_provisioner();
        let acct = "123456789012";
        let lt = prov
            .create_resource(&make_resource(
                "AWS::EC2::LaunchTemplate",
                "Tmpl",
                serde_json::json!({
                    "LaunchTemplateName": "stack-web",
                    "LaunchTemplateData": {
                        "ImageId": "ami-0tmpl",
                        "InstanceType": "t3.small",
                        "IamInstanceProfile": {"Name": "web-profile"},
                        "MetadataOptions": {"HttpTokens": "required"},
                        "BlockDeviceMappings": [{
                            "DeviceName": "/dev/xvda",
                            "Ebs": {"VolumeSize": 24, "Encrypted": true}
                        }],
                        "TagSpecifications": [{
                            "ResourceType": "instance",
                            "Tags": [{"Key": "tier", "Value": "web"}]
                        }]
                    }
                }),
            ))
            .unwrap();
        assert!(lt.physical_id.starts_with("lt-"), "{}", lt.physical_id);
        assert_eq!(
            prov.get_att(&lt, "LatestVersionNumber").as_deref(),
            Some("1")
        );
        assert_eq!(
            prov.get_att(&lt, "LaunchTemplateId").as_deref(),
            Some(lt.physical_id.as_str())
        );

        let inst = prov
            .create_resource(&make_resource(
                "AWS::EC2::Instance",
                "Box",
                serde_json::json!({
                    "InstanceType": "m5.large",
                    "LaunchTemplate": {"LaunchTemplateId": lt.physical_id, "Version": "1"},
                    "Tags": [{"Key": "Name", "Value": "box"}]
                }),
            ))
            .unwrap();
        {
            let ec2 = prov.ec2_state.read();
            let st = ec2.regional(acct, "us-east-1").unwrap();
            let i = &st.instances[&inst.physical_id];
            assert_eq!(i.image_id, "ami-0tmpl");
            assert_eq!(i.instance_type, "m5.large", "instance property wins");
            assert_eq!(i.metadata_options.http_tokens, "required");
            let tags: Vec<(String, String)> = st
                .tags_for(&inst.physical_id)
                .iter()
                .map(|t| (t.key.clone(), t.value.clone()))
                .collect();
            for want in [
                ("tier", "web"),
                ("Name", "box"),
                ("aws:ec2launchtemplate:version", "1"),
            ] {
                assert!(
                    tags.contains(&(want.0.to_string(), want.1.to_string())),
                    "{want:?} in {tags:?}"
                );
            }
            let vol = st
                .volumes
                .values()
                .find(|v| {
                    v.attachments
                        .iter()
                        .any(|a| a.instance_id == inst.physical_id)
                })
                .expect("template volume");
            assert_eq!(vol.size, 24);
            assert!(vol.encrypted);
            let key = vol.kms_key_id.clone().expect("aws/ebs key");
            drop(ec2);
            assert_aws_managed_key(&prov, &key, "alias/aws/ebs");
        }

        // Updating the data adds version 2 and makes it the default.
        let updated = prov
            .update_resource(
                &lt,
                &make_resource(
                    "AWS::EC2::LaunchTemplate",
                    "Tmpl",
                    serde_json::json!({
                        "LaunchTemplateName": "stack-web",
                        "LaunchTemplateData": {"ImageId": "ami-0v2", "InstanceType": "t3.large"}
                    }),
                ),
            )
            .unwrap()
            .expect("in-place update");
        assert_eq!(updated.physical_id, lt.physical_id, "id kept");
        assert_eq!(
            prov.get_att(&updated, "DefaultVersionNumber").as_deref(),
            Some("2")
        );
        {
            let ec2 = prov.ec2_state.read();
            let t = &ec2.regional(acct, "us-east-1").unwrap().launch_templates[&lt.physical_id];
            assert_eq!((t.default_version, t.latest_version), (2, 2));
        }
        // Same template version: in-place update keeps the instance. A new
        // version is a create-only change, which the update engine turns into a
        // new instance.
        let same = prov
            .update_resource(
                &inst,
                &make_resource(
                    "AWS::EC2::Instance",
                    "Box",
                    serde_json::json!({
                        "InstanceType": "m5.large",
                        "LaunchTemplate": {"LaunchTemplateId": lt.physical_id, "Version": "1"},
                        "Tags": [{"Key": "Name", "Value": "box2"}]
                    }),
                ),
            )
            .unwrap()
            .unwrap();
        assert_eq!(same.physical_id, inst.physical_id);
        let new_version = serde_json::json!({
            "LaunchTemplate": {"LaunchTemplateId": lt.physical_id, "Version": "2"}
        });
        assert!(crate::replacement::classify(
            "AWS::EC2::Instance",
            &serde_json::json!({
                "LaunchTemplate": {"LaunchTemplateId": lt.physical_id, "Version": "1"}
            }),
            &new_version
        )
        .is_replacement());
        let replaced = prov
            .create_resource(&make_resource("AWS::EC2::Instance", "Box", new_version))
            .unwrap();
        assert_ne!(
            replaced.physical_id, inst.physical_id,
            "new version replaces"
        );
        assert_eq!(
            prov.ec2_state
                .read()
                .regional(acct, "us-east-1")
                .unwrap()
                .instances[&replaced.physical_id]
                .image_id,
            "ami-0v2"
        );

        let asg = prov
            .create_resource(&make_resource(
                "AWS::AutoScaling::AutoScalingGroup",
                "Group",
                serde_json::json!({
                    "MinSize": "0", "MaxSize": "1", "DesiredCapacity": "0",
                    "LaunchTemplate": {"LaunchTemplateName": "stack-web"},
                    "Tags": [{"Key": "team", "Value": "a", "PropagateAtLaunch": "true"}]
                }),
            ))
            .unwrap();
        {
            let st = prov.autoscaling_state.read();
            let g = &st.accounts[acct].groups[&asg.physical_id];
            let spec = g.launch_template.as_ref().unwrap();
            assert_eq!(
                spec.launch_template_id.as_deref(),
                Some(lt.physical_id.as_str())
            );
            assert_eq!(spec.version.as_deref(), Some("$Default"));
            assert!(g.tags[0].propagate_at_launch);
        }
        let missing = prov.create_resource(&make_resource(
            "AWS::AutoScaling::AutoScalingGroup",
            "Bad",
            serde_json::json!({
                "MinSize": "0", "MaxSize": "1",
                "LaunchTemplate": {"LaunchTemplateName": "nope"}
            }),
        ));
        assert!(missing.is_err(), "missing launch template fails the create");
        // `InstanceId` is a launch source of its own.
        let from_instance = prov
            .create_resource(&make_resource(
                "AWS::AutoScaling::AutoScalingGroup",
                "FromInstance",
                serde_json::json!({
                    "MinSize": "0", "MaxSize": "1", "DesiredCapacity": "0",
                    "InstanceId": inst.physical_id
                }),
            ))
            .expect("InstanceId-sourced group");
        {
            // AWS derives a launch configuration named after the group from
            // the instance.
            let st = prov.autoscaling_state.read();
            let acct_state = &st.accounts[acct];
            let group = acct_state
                .groups
                .values()
                .find(|g| g.name.contains("FromInstance"))
                .expect("group");
            let lc = &acct_state.launch_configurations[group
                .launch_configuration_name
                .as_ref()
                .expect("derived LC")];
            assert_eq!(lc.image_id, "ami-0tmpl");
            assert_eq!(lc.instance_type, "m5.large");
            assert_eq!(lc.block_device_mappings.len(), 1);
        }
        // Updating to another instance re-derives the configuration.
        prov.update_resource(
            &from_instance,
            &make_resource(
                "AWS::AutoScaling::AutoScalingGroup",
                "FromInstance",
                serde_json::json!({
                    "MinSize": "0", "MaxSize": "1", "DesiredCapacity": "0",
                    "InstanceId": replaced.physical_id
                }),
            ),
        )
        .unwrap();
        let st = prov.autoscaling_state.read();
        let acct_state = &st.accounts[acct];
        let group = &acct_state.groups[&from_instance.physical_id];
        let lc =
            &acct_state.launch_configurations[group.launch_configuration_name.as_ref().unwrap()];
        assert_eq!(lc.image_id, "ami-0v2", "derived from the new instance");
        drop(st);
        // The same InstanceId is not re-derived: an unrelated update still
        // works after the source instance is gone.
        prov.ec2_state
            .write()
            .regional_mut(acct, "us-east-1")
            .instances
            .remove(&replaced.physical_id);
        prov.update_resource(
            &from_instance,
            &make_resource(
                "AWS::AutoScaling::AutoScalingGroup",
                "FromInstance",
                serde_json::json!({
                    "MinSize": "0", "MaxSize": "2", "DesiredCapacity": "0",
                    "InstanceId": replaced.physical_id
                }),
            ),
        )
        .expect("unchanged InstanceId needs no live instance");

        // A group switching to `InstanceId` never replaces an independently
        // defined launch configuration that happens to carry its name.
        let lc = prov
            .create_resource(&make_resource(
                "AWS::AutoScaling::LaunchConfiguration",
                "SharedLc",
                serde_json::json!({
                    "LaunchConfigurationName": "shared-name",
                    "ImageId": "ami-shared",
                    "InstanceType": "t3.micro"
                }),
            ))
            .unwrap();
        let named = prov
            .create_resource(&make_resource(
                "AWS::AutoScaling::AutoScalingGroup",
                "Named",
                serde_json::json!({
                    "AutoScalingGroupName": "shared-name",
                    "MinSize": "0", "MaxSize": "1", "DesiredCapacity": "0",
                    "LaunchConfigurationName": lc.physical_id
                }),
            ))
            .unwrap();
        let clash = prov.update_resource(
            &named,
            &make_resource(
                "AWS::AutoScaling::AutoScalingGroup",
                "Named",
                serde_json::json!({
                    "AutoScalingGroupName": "shared-name",
                    "MinSize": "0", "MaxSize": "1", "DesiredCapacity": "0",
                    "InstanceId": inst.physical_id
                }),
            ),
        );
        assert!(clash.is_err(), "independent configuration is not replaced");
        assert_eq!(
            prov.autoscaling_state.read().accounts[acct].launch_configurations["shared-name"]
                .image_id,
            "ami-shared"
        );
    }

    /// A stack launch template's tags follow `TagSpecifications` on update, and
    /// an unnamed template keeps its generated name.
    #[test]
    fn stack_launch_template_tags_and_name_on_update() {
        let prov = make_provisioner();
        let acct = "123456789012";
        let def = |name: Option<&str>, tags: serde_json::Value| {
            let mut props = serde_json::json!({
                "LaunchTemplateData": {"ImageId": "ami-1"},
                "TagSpecifications": [{"ResourceType": "launch-template", "Tags": tags}]
            });
            if let Some(n) = name {
                props["LaunchTemplateName"] = serde_json::json!(n);
            }
            make_resource("AWS::EC2::LaunchTemplate", "Tmpl", props)
        };
        let lt = prov
            .create_resource(&def(
                Some("named"),
                serde_json::json!([{"Key": "a", "Value": "1"}]),
            ))
            .unwrap();
        let updated = prov
            .update_resource(
                &lt,
                &def(
                    Some("named"),
                    serde_json::json!([{"Key": "b", "Value": "2"}]),
                ),
            )
            .unwrap()
            .unwrap();
        assert_eq!(updated.physical_id, lt.physical_id);
        {
            let ec2 = prov.ec2_state.read();
            let tags: Vec<(String, String)> = ec2
                .regional(acct, "us-east-1")
                .unwrap()
                .tags_for(&lt.physical_id)
                .iter()
                .map(|t| (t.key.clone(), t.value.clone()))
                .collect();
            assert_eq!(tags, vec![("b".to_string(), "2".to_string())]);
        }
        // Dropping the name is a create-only change.
        assert!(crate::replacement::classify(
            "AWS::EC2::LaunchTemplate",
            &def(Some("named"), serde_json::json!([])).properties,
            &def(None, serde_json::json!([])).properties
        )
        .is_replacement());
        let replaced = prov
            .create_resource(&def(None, serde_json::json!([])))
            .unwrap();
        assert_ne!(replaced.physical_id, lt.physical_id);
        // A generated name is kept on the next update.
        let again = prov
            .update_resource(&replaced, &def(None, serde_json::json!([])))
            .unwrap()
            .unwrap();
        assert_eq!(again.physical_id, replaced.physical_id);
    }

    /// A stack MSK cluster rejected for a duplicate name mints no key.
    #[test]
    fn duplicate_stack_msk_cluster_mints_no_key() {
        let prov = make_provisioner();
        let cluster = |key: Option<&str>| {
            let mut props = serde_json::json!({
                "ClusterName": "dup-msk",
                "KafkaVersion": "3.6.0",
                "NumberOfBrokerNodes": 3,
                "BrokerNodeGroupInfo": {
                    "InstanceType": "kafka.m5.large",
                    "ClientSubnets": ["subnet-1", "subnet-2", "subnet-3"]
                }
            });
            if let Some(key) = key {
                props["EncryptionInfo"] =
                    serde_json::json!({"EncryptionAtRest": {"DataVolumeKMSKeyId": key}});
            }
            make_resource("AWS::MSK::Cluster", "Msk", props)
        };
        prov.create_resource(&cluster(Some(
            "arn:aws:kms:us-east-1:123456789012:key/11111111-2222-3333-4444-555555555555",
        )))
        .unwrap();
        assert!(prov.create_resource(&cluster(None)).is_err());
        assert!(prov
            .kms_state
            .read()
            .get("123456789012")
            .is_none_or(|s| s.keys.is_empty()));
    }

    #[test]
    fn application_autoscaling_scaling_policy_requires_target() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::ApplicationAutoScaling::ScalingPolicy",
            "Policy",
            serde_json::json!({
                "PolicyName": "my-policy",
                "ServiceNamespace": "ecs",
                "ResourceId": "service/my-cluster/my-service",
                "ScalableDimension": "ecs:service:DesiredCount",
                "PolicyType": "TargetTrackingScaling",
                "TargetTrackingScalingPolicyConfiguration": {
                    "TargetValue": 50.0,
                    "PredefinedMetricSpecification": {
                        "PredefinedMetricType": "ECSServiceAverageCPUUtilization"
                    }
                },
            }),
        );
        // Should fail because scalable target does not exist
        assert!(prov.create_resource(&res).is_err());
    }

    #[test]
    fn application_autoscaling_scaling_policy_round_trip() {
        let prov = make_provisioner();
        let target = make_resource(
            "AWS::ApplicationAutoScaling::ScalableTarget",
            "Target",
            serde_json::json!({
                "ServiceNamespace": "ecs",
                "ResourceId": "service/my-cluster/my-service",
                "ScalableDimension": "ecs:service:DesiredCount",
                "MinCapacity": 1,
                "MaxCapacity": 10,
            }),
        );
        let sr = prov.create_resource(&target).unwrap();

        let policy = make_resource(
            "AWS::ApplicationAutoScaling::ScalingPolicy",
            "Policy",
            serde_json::json!({
                "PolicyName": "my-policy",
                "ServiceNamespace": "ecs",
                "ResourceId": "service/my-cluster/my-service",
                "ScalableDimension": "ecs:service:DesiredCount",
                "PolicyType": "TargetTrackingScaling",
                "TargetTrackingScalingPolicyConfiguration": {
                    "TargetValue": 50.0,
                    "PredefinedMetricSpecification": {
                        "PredefinedMetricType": "ECSServiceAverageCPUUtilization"
                    }
                },
            }),
        );
        let psr = prov.create_resource(&policy).unwrap();
        assert!(psr.physical_id.starts_with("arn:aws:autoscaling:"));
        assert!(prov.delete_resource(&psr).is_ok());
        assert!(prov.delete_resource(&sr).is_ok());
    }

    #[test]
    fn sqs_queue_with_fifo_suffix() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SQS::Queue",
            "Fifo",
            serde_json::json!({"QueueName": "fq.fifo", "FifoQueue": true}),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.ends_with(".fifo"));
    }

    // ── S3 bucket config-property provisioning (bug-hunt 1.26) ──

    #[test]
    fn s3_bucket_provisions_all_config_properties() {
        let prov = make_provisioner();
        let bucket = make_resource(
            "AWS::S3::Bucket",
            "MyBucket",
            serde_json::json!({
                "BucketName": "protected-bucket",
                "VersioningConfiguration": { "Status": "Enabled" },
                "BucketEncryption": {
                    "ServerSideEncryptionConfiguration": [{
                        "ServerSideEncryptionByDefault": { "SSEAlgorithm": "AES256" }
                    }]
                },
                "PublicAccessBlockConfiguration": {
                    "BlockPublicAcls": true,
                    "BlockPublicPolicy": true,
                    "IgnorePublicAcls": true,
                    "RestrictPublicBuckets": true
                },
                "NotificationConfiguration": {
                    "QueueConfigurations": [{
                        "Event": "s3:ObjectCreated:*",
                        "Queue": "arn:aws:sqs:us-east-1:123456789012:q"
                    }],
                    "EventBridgeConfiguration": {}
                },
                "Tags": [{ "Key": "env", "Value": "prod" }]
            }),
        );
        let sr = prov.create_resource(&bucket).unwrap();
        assert_eq!(sr.physical_id, "protected-bucket");

        let s3 = prov.s3_state.read();
        let acct = s3.get("123456789012").unwrap();
        let b = acct.buckets.get("protected-bucket").unwrap();
        // GetBucketVersioning
        assert_eq!(b.versioning.as_deref(), Some("Enabled"));
        // GetBucketEncryption
        assert!(b
            .encryption_config
            .as_deref()
            .unwrap()
            .contains("<SSEAlgorithm>AES256</SSEAlgorithm>"));
        // GetPublicAccessBlock
        assert!(b
            .public_access_block
            .as_deref()
            .unwrap()
            .contains("<BlockPublicAcls>true</BlockPublicAcls>"));
        // GetBucketNotification + EventBridge
        assert!(b
            .notification_config
            .as_deref()
            .unwrap()
            .contains("<Queue>arn:aws:sqs:us-east-1:123456789012:q</Queue>"));
        assert!(b.eventbridge_enabled);
        // GetBucketTagging
        assert_eq!(b.tags.get("env").map(String::as_str), Some("prod"));
    }

    #[test]
    fn s3_bucket_update_enables_versioning() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::S3::Bucket",
                "MyBucket",
                serde_json::json!({ "BucketName": "later-versioned" }),
            ))
            .unwrap();
        // Freshly created: no versioning.
        {
            let s3 = prov.s3_state.read();
            let b = s3
                .get("123456789012")
                .unwrap()
                .buckets
                .get("later-versioned")
                .unwrap();
            assert!(b.versioning.is_none());
        }
        // A follow-up update turning on versioning must be applied, not a no-op.
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::S3::Bucket",
                "MyBucket",
                serde_json::json!({
                    "BucketName": "later-versioned",
                    "VersioningConfiguration": { "Status": "Enabled" }
                }),
            ),
        )
        .unwrap();
        let s3 = prov.s3_state.read();
        let b = s3
            .get("123456789012")
            .unwrap()
            .buckets
            .get("later-versioned")
            .unwrap();
        assert_eq!(b.versioning.as_deref(), Some("Enabled"));
    }

    #[test]
    fn sqs_queue_provisions_tags() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::SQS::Queue",
                "TaggedQ",
                serde_json::json!({
                    "QueueName": "tagged-q",
                    "Tags": [
                        { "Key": "team", "Value": "core" },
                        { "Key": "env", "Value": "prod" }
                    ]
                }),
            ))
            .unwrap();
        {
            let sqs = prov.sqs_state.read();
            let q = sqs
                .regional("123456789012", "us-east-1")
                .unwrap()
                .queues
                .get(&created.physical_id)
                .unwrap();
            assert_eq!(q.tags.get("team").map(String::as_str), Some("core"));
            assert_eq!(q.tags.get("env").map(String::as_str), Some("prod"));
        }
        // Update replaces the tag set.
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::SQS::Queue",
                "TaggedQ",
                serde_json::json!({
                    "QueueName": "tagged-q",
                    "Tags": [{ "Key": "team", "Value": "platform" }]
                }),
            ),
        )
        .unwrap();
        let sqs = prov.sqs_state.read();
        let q = sqs
            .regional("123456789012", "us-east-1")
            .unwrap()
            .queues
            .get(&created.physical_id)
            .unwrap();
        assert_eq!(q.tags.get("team").map(String::as_str), Some("platform"));
        assert!(!q.tags.contains_key("env"));
    }

    // ── get_att dispatch ──

    #[test]
    fn getatt_s3_bucket_arn_returns_arn() {
        let prov = make_provisioner();
        let bucket = make_resource(
            "AWS::S3::Bucket",
            "MyBucket",
            serde_json::json!({"BucketName": "my-bucket"}),
        );
        let sr = prov.create_resource(&bucket).unwrap();
        assert_eq!(
            prov.get_att(&sr, "Arn"),
            Some("arn:aws:s3:::my-bucket".to_string())
        );
    }

    #[test]
    fn getatt_s3_bucket_domain_name_returns_dns_name() {
        let prov = make_provisioner();
        let bucket = make_resource(
            "AWS::S3::Bucket",
            "MyBucket",
            serde_json::json!({"BucketName": "my-bucket"}),
        );
        let sr = prov.create_resource(&bucket).unwrap();
        assert_eq!(
            prov.get_att(&sr, "DomainName"),
            Some("my-bucket.s3.amazonaws.com".to_string())
        );
    }

    #[test]
    fn getatt_lambda_function_arn_returns_function_arn() {
        let prov = make_provisioner();
        // Lambda needs an existing IAM role to validate the function role.
        let role = make_resource(
            "AWS::IAM::Role",
            "MyRole",
            serde_json::json!({
                "RoleName": "my-role",
                "AssumeRolePolicyDocument": {
                    "Version": "2012-10-17",
                    "Statement": [{
                        "Effect": "Allow",
                        "Principal": {"Service": "lambda.amazonaws.com"},
                        "Action": "sts:AssumeRole"
                    }]
                }
            }),
        );
        let role_sr = prov.create_resource(&role).unwrap();
        let fn_res = make_resource(
            "AWS::Lambda::Function",
            "MyFn",
            serde_json::json!({
                "FunctionName": "my-fn",
                "Runtime": "python3.11",
                "Handler": "index.handler",
                "Role": role_sr.physical_id,
                "Code": {"ZipFile": "def handler(e,c): return e"}
            }),
        );
        let fn_sr = prov.create_resource(&fn_res).unwrap();
        let arn = prov.get_att(&fn_sr, "Arn").expect("Arn should resolve");
        assert!(arn.starts_with("arn:aws:lambda:"));
        assert!(arn.contains(":function:my-fn"));
    }

    #[test]
    fn lambda_function_role_runs_the_create_function_checks() {
        let prov = make_provisioner();
        let untrusted = make_resource(
            "AWS::IAM::Role",
            "Untrusted",
            serde_json::json!({
                "RoleName": "untrusted",
                "AssumeRolePolicyDocument": {"Version": "2012-10-17", "Statement": []}
            }),
        );
        let untrusted = prov.create_resource(&untrusted).unwrap();
        let func = |role: &str| {
            make_resource(
                "AWS::Lambda::Function",
                "Fn",
                serde_json::json!({
                    "FunctionName": "checked-fn",
                    "Runtime": "python3.12",
                    "Handler": "index.handler",
                    "Role": role,
                    "Code": {"ZipFile": "def handler(e,c): return e"}
                }),
            )
        };
        let err = prov
            .create_resource(&func(&untrusted.physical_id))
            .unwrap_err();
        assert!(err.contains("InvalidParameterValueException"), "{err}");

        // Another account's role: accepted with IAM enforcement off (the
        // default), refused like AWS with it on.
        prov.create_resource(&func("arn:aws:iam::999999999999:role/elsewhere"))
            .expect("default mode accepts another account's role");
        // Reserved environment keys fail with the Lambda error code too.
        let mut reserved = func("arn:aws:iam::123456789012:role/r");
        reserved.properties["FunctionName"] = serde_json::json!("reserved-fn");
        reserved.properties["Environment"] =
            serde_json::json!({"Variables": {"AWS_REGION": "eu-west-1"}});
        let err = prov.create_resource(&reserved).unwrap_err();
        assert!(
            err.starts_with("InvalidParameterValueException: ")
                && err.ends_with("Reserved keys used in this request: AWS_REGION"),
            "{err}"
        );
        let mut enforcing = make_provisioner();
        enforcing.iam_mode = fakecloud_core::auth::IamMode::Strict;
        let err = enforcing
            .create_resource(&func("arn:aws:iam::999999999999:role/elsewhere"))
            .unwrap_err();
        assert!(
            err.contains("AccessDeniedException") && err.contains("Cross-account pass role"),
            "{err}"
        );
    }

    #[test]
    fn lambda_function_role_trust_is_read_in_both_accounts() {
        // Two accounts each hold a role named `app`; only one trusts Lambda.
        let mut prov = make_provisioner();
        let role = |trusts_lambda: bool| {
            let statement = if trusts_lambda {
                serde_json::json!([{
                    "Effect": "Allow",
                    "Principal": {"Service": "lambda.amazonaws.com"},
                    "Action": "sts:AssumeRole"
                }])
            } else {
                serde_json::json!([])
            };
            make_resource(
                "AWS::IAM::Role",
                "App",
                serde_json::json!({
                    "RoleName": "app",
                    "AssumeRolePolicyDocument": {"Version": "2012-10-17", "Statement": statement}
                }),
            )
        };
        prov.account_id = "999999999999".to_string();
        let foreign = prov.create_resource(&role(true)).unwrap().physical_id;
        prov.account_id = "123456789012".to_string();
        let own = prov.create_resource(&role(false)).unwrap().physical_id;
        assert_eq!(foreign, "arn:aws:iam::999999999999:role/app");
        assert_eq!(own, "arn:aws:iam::123456789012:role/app");

        let func = |name: &str, role: &str| {
            make_resource(
                "AWS::Lambda::Function",
                "Fn",
                serde_json::json!({
                    "FunctionName": name,
                    "Runtime": "python3.12",
                    "Handler": "index.handler",
                    "Role": role,
                    "Code": {"ZipFile": "def handler(e,c): return e"}
                }),
            )
        };
        // The foreign role trusts Lambda, but the session is minted for its
        // untrusting namesake in the stack's account, which refuses it.
        let err = prov
            .create_resource(&func("foreign-fn", &foreign))
            .unwrap_err();
        assert!(
            err.contains("InvalidParameterValueException") && err.contains(&own),
            "{err}"
        );
        let err = prov.create_resource(&func("own-fn", &own)).unwrap_err();
        assert!(err.contains("InvalidParameterValueException"), "{err}");

        // Swap the trust: now the stack's role trusts Lambda, the foreign
        // one does not, and the foreign one is refused on its own policy.
        prov.account_id = "999999999999".to_string();
        prov.create_resource(&role(false)).unwrap();
        prov.account_id = "123456789012".to_string();
        prov.create_resource(&role(true)).unwrap();
        let err = prov
            .create_resource(&func("foreign-fn-2", &foreign))
            .unwrap_err();
        assert!(
            err.contains("InvalidParameterValueException") && err.contains(&foreign),
            "{err}"
        );
        prov.create_resource(&func("own-fn-2", &own))
            .expect("stack's role trusting Lambda accepted");

        // Both trust Lambda: the foreign role is accepted (IAM off).
        prov.account_id = "999999999999".to_string();
        prov.create_resource(&role(true)).unwrap();
        prov.account_id = "123456789012".to_string();
        prov.create_resource(&func("foreign-fn-3", &foreign))
            .expect("both roles trusting Lambda accepted");
    }

    #[test]
    fn getatt_iam_role_arn_returns_role_arn() {
        let prov = make_provisioner();
        let role = make_resource(
            "AWS::IAM::Role",
            "MyRole",
            serde_json::json!({
                "RoleName": "my-role",
                "AssumeRolePolicyDocument": {"Version": "2012-10-17", "Statement": []}
            }),
        );
        let sr = prov.create_resource(&role).unwrap();
        assert_eq!(
            prov.get_att(&sr, "Arn"),
            Some("arn:aws:iam::123456789012:role/my-role".to_string())
        );
        // RoleId is a real value generated at create time (FKIA-prefixed).
        let role_id = prov.get_att(&sr, "RoleId").expect("RoleId should resolve");
        assert!(role_id.starts_with("FKIA"));
    }

    #[test]
    fn getatt_unknown_attribute_returns_none() {
        let prov = make_provisioner();
        let bucket = make_resource(
            "AWS::S3::Bucket",
            "MyBucket",
            serde_json::json!({"BucketName": "my-bucket"}),
        );
        let sr = prov.create_resource(&bucket).unwrap();
        // Fall-back behaviour: unknown attribute on a known type returns
        // None; the resolver in template.rs surfaces a "Logical.Attr"
        // placeholder so the existing template still builds.
        assert_eq!(prov.get_att(&sr, "NotARealAttr"), None);
    }

    #[test]
    fn getatt_unknown_resource_type_returns_none() {
        let prov = make_provisioner();
        // Hand-crafted StackResource with a resource_type we don't dispatch
        // on at all. The captured attributes map is also empty, so there's
        // nothing to return.
        let stack_resource = StackResource {
            logical_id: "Mystery".to_string(),
            physical_id: "mystery-id".to_string(),
            resource_type: "AWS::Made::Up".to_string(),
            status: "CREATE_COMPLETE".to_string(),
            service_token: None,
            attributes: BTreeMap::new(),
            deletion_policy: None,
            update_replace_policy: None,
            custom_properties: None,
        };
        assert_eq!(prov.get_att(&stack_resource, "Arn"), None);
    }

    #[test]
    fn getatt_falls_back_to_captured_attributes() {
        let prov = make_provisioner();
        // Captured attributes always win — even if live-state dispatch
        // would return something different. This keeps `Fn::GetAtt`
        // deterministic for resources with cached attrs.
        let stack_resource = StackResource {
            logical_id: "MyTopic".to_string(),
            physical_id: "arn:aws:sns:us-east-1:123456789012:my-topic".to_string(),
            resource_type: "AWS::SNS::Topic".to_string(),
            status: "CREATE_COMPLETE".to_string(),
            service_token: None,
            attributes: {
                let mut m = BTreeMap::new();
                m.insert("TopicArn".to_string(), "captured-arn".to_string());
                m
            },
            deletion_policy: None,
            update_replace_policy: None,
            custom_properties: None,
        };
        assert_eq!(
            prov.get_att(&stack_resource, "TopicArn"),
            Some("captured-arn".to_string())
        );
    }

    #[test]
    fn getatt_mq_broker_endpoints_track_the_live_data_plane() {
        // An MQ broker's endpoint attributes are captured cosmetic at create
        // time (no container yet), but once a backing container binds they must
        // resolve to the REAL `tcp://`/`amqp://<host>:<port>` the direct
        // DescribeBroker returns -- CFN GetAtt is NOT frozen to the cosmetic set.
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::AmazonMQ::Broker",
                "MyBroker",
                serde_json::json!({
                    "BrokerName": "cfn-live-ep",
                    "EngineType": "ACTIVEMQ",
                    "HostInstanceType": "mq.m5.large",
                    "DeploymentMode": "SINGLE_INSTANCE",
                    "PubliclyAccessible": false
                }),
            ))
            .expect("create broker");
        let broker_id = created.physical_id.clone();
        // The captured attribute is the cosmetic amazonaws endpoint.
        assert!(
            created.attributes["AmqpEndpoints"].contains("amazonaws.com"),
            "create-time capture is cosmetic: {}",
            created.attributes["AmqpEndpoints"]
        );
        // Bind a live data plane, as settle_broker_up does once the container is up.
        {
            let mut g = prov.mq_state.write();
            let acct = g.get_or_create("123456789012");
            let mut ports = std::collections::BTreeMap::new();
            ports.insert("amqp".to_string(), 15672u16);
            ports.insert("openwire".to_string(), 15616u16);
            acct.data_plane.insert(
                broker_id.clone(),
                fakecloud_mq::BrokerDataPlane {
                    container_id: "c-live".to_string(),
                    host: "127.0.0.1".to_string(),
                    ports,
                },
            );
        }
        // GetAtt now returns the REAL bound endpoints, not the cosmetic capture.
        let amqp = prov
            .get_att(&created, "AmqpEndpoints")
            .expect("AmqpEndpoints");
        assert!(
            amqp.contains("amqp://127.0.0.1:15672") && !amqp.contains("amazonaws.com"),
            "GetAtt must project the live data plane, got: {amqp}"
        );
        let ips = prov.get_att(&created, "IpAddresses").expect("IpAddresses");
        assert!(ips.contains("127.0.0.1"), "IpAddresses live: {ips}");
        let openwire = prov
            .get_att(&created, "OpenWireEndpoints")
            .expect("OpenWireEndpoints");
        assert!(
            openwire.contains("tcp://127.0.0.1:15616"),
            "OpenWireEndpoints live: {openwire}"
        );
    }

    /// A stack secret follows CreateSecret's name rules for a name scheduled
    /// for deletion: still in its recovery window -> InvalidRequestException;
    /// window passed -> the old secret is purged and the create proceeds.
    #[test]
    fn stack_secret_name_scheduled_for_deletion() {
        let prov = make_provisioner();
        let seed = |name: &str, deletion_date: chrono::DateTime<Utc>| {
            let mut sm = prov.secretsmanager_state.write();
            let st = sm.regional_mut("123456789012", "us-east-1");
            let now = Utc::now();
            st.secrets.insert(
                name.to_string(),
                Secret {
                    name: name.to_string(),
                    arn: format!(
                        "arn:aws:secretsmanager:us-east-1:123456789012:secret:{name}-OldOld"
                    ),
                    description: None,
                    kms_key_id: None,
                    versions: BTreeMap::new(),
                    current_version_id: None,
                    tags: vec![],
                    tags_ever_set: false,
                    deleted: true,
                    deletion_date: Some(deletion_date),
                    created_at: now,
                    last_changed_at: now,
                    last_accessed_at: None,
                    rotation_enabled: None,
                    rotation_lambda_arn: None,
                    rotation_rules: None,
                    last_rotated_at: None,
                    rotation_failed_at: None,
                    resource_policy: None,
                    replica_regions: Vec::new(),
                    replica_settings: Default::default(),
                    primary_region: None,
                },
            );
        };
        seed("pending", Utc::now() + chrono::Duration::days(7));
        seed("expired", Utc::now() - chrono::Duration::seconds(1));

        let err = prov
            .create_resource(&make_resource(
                "AWS::SecretsManager::Secret",
                "Pending",
                serde_json::json!({"Name": "pending", "SecretString": "x"}),
            ))
            .expect_err("a secret in its recovery window blocks the name");
        assert!(err.contains("InvalidRequestException"), "{err}");
        assert!(err.contains("already scheduled for deletion"), "{err}");

        let created = prov
            .create_resource(&make_resource(
                "AWS::SecretsManager::Secret",
                "Expired",
                serde_json::json!({"Name": "expired", "SecretString": "x"}),
            ))
            .expect("an expired recovery window frees the name");
        assert!(!created.physical_id.ends_with("-OldOld"));
        let sm = prov.secretsmanager_state.read();
        let secret = &sm.regional("123456789012", "us-east-1").unwrap().secrets["expired"];
        assert!(!secret.deleted);
        assert_eq!(secret.arn, created.physical_id);

        // A live secret of that name is a conflict, as in CreateSecret.
        drop(sm);
        let err = prov
            .create_resource(&make_resource(
                "AWS::SecretsManager::Secret",
                "Again",
                serde_json::json!({"Name": "expired", "SecretString": "y"}),
            ))
            .expect_err("live name conflicts");
        assert!(err.contains("ResourceExistsException"), "{err}");
    }

    #[test]
    fn getatt_secrets_manager_arn_resolves_via_live_state() {
        // Secrets create handler captures Id but not Arn; live-state
        // fallback fills in Arn.
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SecretsManager::Secret",
            "MySecret",
            serde_json::json!({"Name": "my-secret", "SecretString": "hunter2"}),
        );
        let sr = prov.create_resource(&res).unwrap();
        let arn = prov.get_att(&sr, "Arn").expect("Arn should resolve");
        assert!(arn.starts_with("arn:aws:secretsmanager:"));
        // Same ARN form CreateSecret mints: name + `-` + six random chars.
        let suffix = arn
            .strip_prefix("arn:aws:secretsmanager:us-east-1:123456789012:secret:my-secret-")
            .unwrap_or_else(|| panic!("unexpected secret ARN {arn}"));
        assert_eq!(suffix.len(), 6, "{arn}");
        assert_eq!(sr.physical_id, arn);
        // Keyed by name like API-created secrets, so name lookups resolve it.
        let sm = prov.secretsmanager_state.read();
        let acct = sm.regional("123456789012", "us-east-1").unwrap();
        assert_eq!(
            acct.secrets.get("my-secret").map(|s| s.arn.as_str()),
            Some(arn.as_str())
        );
    }

    #[test]
    fn wafv2_web_acl_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::WAFv2::WebACL",
            "MyAcl",
            serde_json::json!({
                "Name": "my-acl",
                "Scope": "REGIONAL",
                "DefaultAction": {"Allow": {}},
                "Rules": [{"Name": "rule1", "Priority": 1, "Statement": {}, "VisibilityConfig": {}}],
                "VisibilityConfig": {"SampledRequestsEnabled": true, "CloudWatchMetricsEnabled": true, "MetricName": "my-acl-metric"},
                "Capacity": 100,
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.starts_with("arn:aws:wafv2:"));
        assert_eq!(prov.get_att(&sr, "Arn"), Some(sr.physical_id.clone()));
        assert_eq!(prov.get_att(&sr, "Name"), Some("my-acl".to_string()));
        assert!(prov.get_att(&sr, "Id").is_some());
        assert_eq!(prov.get_att(&sr, "Capacity"), Some("100".to_string()));

        prov.delete_resource(&sr.clone()).unwrap();
        // Verify live-state fallback returns None by using a fresh resource
        // with empty attributes (captured attrs would still win).
        let fresh = StackResource {
            logical_id: "MyAcl".to_string(),
            physical_id: sr.physical_id.clone(),
            resource_type: "AWS::WAFv2::WebACL".to_string(),
            status: "CREATE_COMPLETE".to_string(),
            service_token: None,
            attributes: BTreeMap::new(),
            deletion_policy: None,
            update_replace_policy: None,
            custom_properties: None,
        };
        assert_eq!(prov.get_att(&fresh, "Arn"), None);
    }

    #[test]
    fn wafv2_ip_set_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::WAFv2::IPSet",
            "MyIpSet",
            serde_json::json!({
                "Name": "my-ipset",
                "Scope": "REGIONAL",
                "IPAddressVersion": "IPV4",
                "Addresses": ["10.0.0.0/8"],
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.starts_with("arn:aws:wafv2:"));
        assert_eq!(prov.get_att(&sr, "Arn"), Some(sr.physical_id.clone()));
        assert_eq!(prov.get_att(&sr, "Name"), Some("my-ipset".to_string()));

        prov.delete_resource(&sr.clone()).unwrap();
        let fresh = StackResource {
            logical_id: "MyIpSet".to_string(),
            physical_id: sr.physical_id.clone(),
            resource_type: "AWS::WAFv2::IPSet".to_string(),
            status: "CREATE_COMPLETE".to_string(),
            service_token: None,
            attributes: BTreeMap::new(),
            deletion_policy: None,
            update_replace_policy: None,
            custom_properties: None,
        };
        assert_eq!(prov.get_att(&fresh, "Arn"), None);
    }

    #[test]
    fn wafv2_regex_pattern_set_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::WAFv2::RegexPatternSet",
            "MyRegexSet",
            serde_json::json!({
                "Name": "my-regex",
                "Scope": "REGIONAL",
                "RegularExpressions": [{"RegexString": "^test"}],
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.starts_with("arn:aws:wafv2:"));
        assert_eq!(prov.get_att(&sr, "Arn"), Some(sr.physical_id.clone()));
        assert_eq!(prov.get_att(&sr, "Name"), Some("my-regex".to_string()));

        prov.delete_resource(&sr.clone()).unwrap();
        let fresh = StackResource {
            logical_id: "MyRegexSet".to_string(),
            physical_id: sr.physical_id.clone(),
            resource_type: "AWS::WAFv2::RegexPatternSet".to_string(),
            status: "CREATE_COMPLETE".to_string(),
            service_token: None,
            attributes: BTreeMap::new(),
            deletion_policy: None,
            update_replace_policy: None,
            custom_properties: None,
        };
        assert_eq!(prov.get_att(&fresh, "Arn"), None);
    }

    #[test]
    fn wafv2_rule_group_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::WAFv2::RuleGroup",
            "MyRuleGroup",
            serde_json::json!({
                "Name": "my-rg",
                "Scope": "REGIONAL",
                "Capacity": 50,
                "Rules": [{"Name": "r1", "Priority": 1, "Statement": {}, "VisibilityConfig": {}}],
                "VisibilityConfig": {"SampledRequestsEnabled": true, "CloudWatchMetricsEnabled": true, "MetricName": "rg-metric"},
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(sr.physical_id.starts_with("arn:aws:wafv2:"));
        assert_eq!(prov.get_att(&sr, "Arn"), Some(sr.physical_id.clone()));
        assert_eq!(prov.get_att(&sr, "Name"), Some("my-rg".to_string()));

        prov.delete_resource(&sr.clone()).unwrap();
        let fresh = StackResource {
            logical_id: "MyRuleGroup".to_string(),
            physical_id: sr.physical_id.clone(),
            resource_type: "AWS::WAFv2::RuleGroup".to_string(),
            status: "CREATE_COMPLETE".to_string(),
            service_token: None,
            attributes: BTreeMap::new(),
            deletion_policy: None,
            update_replace_policy: None,
            custom_properties: None,
        };
        assert_eq!(prov.get_att(&fresh, "Arn"), None);
    }

    #[test]
    fn wafv2_logging_configuration_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::WAFv2::LoggingConfiguration",
            "MyLogConfig",
            serde_json::json!({
                "ResourceArn": "arn:aws:wafv2:us-east-1:123456789012:regional/webacl/test/abc",
                "LogDestinationConfigs": ["arn:aws:logs:us-east-1:123456789012:log-group:/aws/waf"],
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(
            sr.physical_id,
            "arn:aws:wafv2:us-east-1:123456789012:regional/webacl/test/abc"
        );

        prov.delete_resource(&sr.clone()).unwrap();
    }

    #[test]
    fn wafv2_web_acl_association_lifecycle() {
        let prov = make_provisioner();
        let acl = prov
            .create_resource(&make_resource(
                "AWS::WAFv2::WebACL",
                "Acl",
                serde_json::json!({
                    "Name": "my-acl", "Scope": "REGIONAL",
                    "DefaultAction": {"Allow": {}}, "Rules": [], "VisibilityConfig": {}
                }),
            ))
            .expect("web acl provisions");
        let alb = "arn:aws:elasticloadbalancing:us-east-1:123456789012:loadbalancer/app/my-alb/50dc6c495c0c9188";
        let res = make_resource(
            "AWS::WAFv2::WebACLAssociation",
            "MyAssoc",
            serde_json::json!({ "ResourceArn": alb, "WebACLArn": acl.physical_id }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, alb);
        // The association lives with the resource, in the stack's region.
        assert_eq!(
            prov.wafv2_state
                .read()
                .region(&prov.account_id, &prov.region)
                .unwrap()
                .associations
                .get(alb),
            Some(&acl.physical_id)
        );

        prov.delete_resource(&sr.clone()).unwrap();
        assert!(prov
            .wafv2_state
            .read()
            .region(&prov.account_id, &prov.region)
            .unwrap()
            .associations
            .is_empty());
    }

    #[test]
    fn wafv2_web_acl_association_rejects_other_regions() {
        let prov = make_provisioner();
        let acl = prov
            .create_resource(&make_resource(
                "AWS::WAFv2::WebACL",
                "Acl",
                serde_json::json!({
                    "Name": "my-acl", "Scope": "REGIONAL",
                    "DefaultAction": {"Allow": {}}, "Rules": [], "VisibilityConfig": {}
                }),
            ))
            .expect("web acl provisions");
        // A resource in another region than the stack (and the web ACL).
        let err = prov
            .create_resource(&make_resource(
                "AWS::WAFv2::WebACLAssociation",
                "Assoc",
                serde_json::json!({
                    "ResourceArn": "arn:aws:elasticloadbalancing:eu-west-1:123456789012:loadbalancer/app/a/1",
                    "WebACLArn": acl.physical_id,
                }),
            ))
            .unwrap_err();
        assert!(err.contains("WAFNonexistentItemException"), "{err}");
        // A web ACL of another region than the resource.
        let err = prov
            .create_resource(&make_resource(
                "AWS::WAFv2::WebACLAssociation",
                "Assoc2",
                serde_json::json!({
                    "ResourceArn": "arn:aws:elasticloadbalancing:us-east-1:123456789012:loadbalancer/app/a/1",
                    "WebACLArn": acl.physical_id.replace(":us-east-1:", ":eu-west-1:"),
                }),
            ))
            .unwrap_err();
        assert!(err.contains("WAFNonexistentItemException"), "{err}");
    }

    #[test]
    fn ses_configuration_set_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SES::ConfigurationSet",
            "MyConfigSet",
            serde_json::json!({
                "Name": "my-cs",
                "SendingOptions": {"SendingEnabled": true},
                "DeliveryOptions": {"TlsPolicy": "REQUIRE"},
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "my-cs");
        assert_eq!(prov.get_att(&sr, "Name"), Some("my-cs".to_string()));

        prov.delete_resource(&sr.clone()).unwrap();
        let fresh = StackResource {
            logical_id: "MyConfigSet".to_string(),
            physical_id: "my-cs".to_string(),
            resource_type: "AWS::SES::ConfigurationSet".to_string(),
            status: "CREATE_COMPLETE".to_string(),
            service_token: None,
            attributes: BTreeMap::new(),
            deletion_policy: None,
            update_replace_policy: None,
            custom_properties: None,
        };
        assert_eq!(prov.get_att(&fresh, "Name"), None);
    }

    #[test]
    fn ses_email_identity_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SES::EmailIdentity",
            "MyIdentity",
            serde_json::json!({"EmailIdentity": "example.com"}),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "example.com");
        assert_eq!(
            prov.get_att(&sr, "IdentityName"),
            Some("example.com".to_string())
        );

        prov.delete_resource(&sr.clone()).unwrap();
        let fresh = StackResource {
            logical_id: "MyIdentity".to_string(),
            physical_id: "example.com".to_string(),
            resource_type: "AWS::SES::EmailIdentity".to_string(),
            status: "CREATE_COMPLETE".to_string(),
            service_token: None,
            attributes: BTreeMap::new(),
            deletion_policy: None,
            update_replace_policy: None,
            custom_properties: None,
        };
        assert_eq!(prov.get_att(&fresh, "IdentityName"), None);
    }

    #[test]
    fn ses_template_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SES::Template",
            "MyTemplate",
            serde_json::json!({
                "Template": {
                    "TemplateName": "my-tpl",
                    "SubjectPart": "Hello",
                    "HtmlPart": "<h1>Hi</h1>",
                    "TextPart": "Hi",
                },
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "my-tpl");
        assert_eq!(
            prov.get_att(&sr, "TemplateName"),
            Some("my-tpl".to_string())
        );

        prov.delete_resource(&sr.clone()).unwrap();
        let fresh = StackResource {
            logical_id: "MyTemplate".to_string(),
            physical_id: "my-tpl".to_string(),
            resource_type: "AWS::SES::Template".to_string(),
            status: "CREATE_COMPLETE".to_string(),
            service_token: None,
            attributes: BTreeMap::new(),
            deletion_policy: None,
            update_replace_policy: None,
            custom_properties: None,
        };
        assert_eq!(prov.get_att(&fresh, "TemplateName"), None);
    }

    #[test]
    fn ses_contact_list_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SES::ContactList",
            "MyContactList",
            serde_json::json!({
                "ContactListName": "my-cl",
                "Description": "Test contacts",
                "Topics": [{"TopicName": "news", "DisplayName": "Newsletter", "Description": "Weekly news"}],
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "my-cl");
        assert_eq!(
            prov.get_att(&sr, "ContactListName"),
            Some("my-cl".to_string())
        );

        prov.delete_resource(&sr.clone()).unwrap();
        let fresh = StackResource {
            logical_id: "MyContactList".to_string(),
            physical_id: "my-cl".to_string(),
            resource_type: "AWS::SES::ContactList".to_string(),
            status: "CREATE_COMPLETE".to_string(),
            service_token: None,
            attributes: BTreeMap::new(),
            deletion_policy: None,
            update_replace_policy: None,
            custom_properties: None,
        };
        assert_eq!(prov.get_att(&fresh, "ContactListName"), None);
    }

    #[test]
    fn ses_dedicated_ip_pool_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SES::DedicatedIpPool",
            "MyPool",
            serde_json::json!({"PoolName": "my-pool", "ScalingMode": "STANDARD"}),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "my-pool");
        assert_eq!(prov.get_att(&sr, "PoolName"), Some("my-pool".to_string()));

        prov.delete_resource(&sr.clone()).unwrap();
        let fresh = StackResource {
            logical_id: "MyPool".to_string(),
            physical_id: "my-pool".to_string(),
            resource_type: "AWS::SES::DedicatedIpPool".to_string(),
            status: "CREATE_COMPLETE".to_string(),
            service_token: None,
            attributes: BTreeMap::new(),
            deletion_policy: None,
            update_replace_policy: None,
            custom_properties: None,
        };
        assert_eq!(prov.get_att(&fresh, "PoolName"), None);
    }

    #[test]
    fn ses_receipt_rule_set_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SES::ReceiptRuleSet",
            "MyRuleSet",
            serde_json::json!({"RuleSetName": "my-rs"}),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "my-rs");
        assert_eq!(prov.get_att(&sr, "RuleSetName"), Some("my-rs".to_string()));

        prov.delete_resource(&sr.clone()).unwrap();
        let fresh = StackResource {
            logical_id: "MyRuleSet".to_string(),
            physical_id: "my-rs".to_string(),
            resource_type: "AWS::SES::ReceiptRuleSet".to_string(),
            status: "CREATE_COMPLETE".to_string(),
            service_token: None,
            attributes: BTreeMap::new(),
            deletion_policy: None,
            update_replace_policy: None,
            custom_properties: None,
        };
        assert_eq!(prov.get_att(&fresh, "RuleSetName"), None);
    }

    #[test]
    fn ses_receipt_rule_lifecycle() {
        let prov = make_provisioner();
        let rs = make_resource(
            "AWS::SES::ReceiptRuleSet",
            "MyRuleSet",
            serde_json::json!({"RuleSetName": "my-rs2"}),
        );
        prov.create_resource(&rs).unwrap();

        let res = make_resource(
            "AWS::SES::ReceiptRule",
            "MyRule",
            serde_json::json!({
                "RuleSetName": "my-rs2",
                "Rule": {
                    "Name": "rule1",
                    "Priority": 1,
                    "Enabled": true,
                    "Actions": [{"S3Action": {"BucketName": "my-bucket"}}],
                },
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "my-rs2|rule1");

        prov.delete_resource(&sr.clone()).unwrap();
    }

    #[test]
    fn ses_receipt_filter_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SES::ReceiptFilter",
            "MyFilter",
            serde_json::json!({
                "Filter": {
                    "Name": "my-filter",
                    "IpFilter": {"Policy": "Block", "Cidr": "10.0.0.0/8"},
                },
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "my-filter");

        prov.delete_resource(&sr.clone()).unwrap();
    }

    #[test]
    fn ses_vdm_attributes_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::SES::VdmAttributes",
            "MyVdm",
            serde_json::json!({
                "DashboardAttributes": {"EngagementMetrics": "ENABLED"},
                "GuardianAttributes": {"OptimizedSharedDelivery": "ENABLED"},
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "vdm-MyVdm");

        prov.delete_resource(&sr.clone()).unwrap();
    }

    #[test]
    fn athena_work_group_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::Athena::WorkGroup",
            "MyWg",
            serde_json::json!({
                "Name": "my-wg",
                "Description": "test wg",
                "Configuration": {"EnforceWorkGroupConfiguration": true},
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "my-wg");
        assert_eq!(sr.attributes.get("Name"), Some(&"my-wg".to_string()));
        assert!(sr
            .attributes
            .get("Arn")
            .unwrap()
            .contains("workgroup/my-wg"));

        assert_eq!(
            prov.get_att(
                &StackResource {
                    resource_type: "AWS::Athena::WorkGroup".to_string(),
                    physical_id: sr.physical_id.clone(),
                    logical_id: "MyWg".to_string(),
                    status: "CREATE_COMPLETE".to_string(),
                    service_token: None,
                    attributes: BTreeMap::new(),
                    deletion_policy: None,
                    update_replace_policy: None,
                    custom_properties: None,
                },
                "Name",
            ),
            Some("my-wg".to_string()),
        );

        prov.delete_resource(&sr.clone()).unwrap();
    }

    #[test]
    fn athena_data_catalog_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::Athena::DataCatalog",
            "MyCatalog",
            serde_json::json!({
                "Name": "my-catalog",
                "Type": "GLUE",
                "Description": "test catalog",
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "my-catalog");
        assert_eq!(sr.attributes.get("Name"), Some(&"my-catalog".to_string()));
        assert!(sr
            .attributes
            .get("Arn")
            .unwrap()
            .contains("datacatalog/my-catalog"));

        prov.delete_resource(&sr.clone()).unwrap();
    }

    #[test]
    fn athena_named_query_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::Athena::NamedQuery",
            "MyQuery",
            serde_json::json!({
                "Name": "my-query",
                "Database": "mydb",
                "QueryString": "SELECT 1",
                "WorkGroup": "primary",
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert!(!sr.physical_id.is_empty());
        assert_eq!(sr.attributes.get("NamedQueryId"), Some(&sr.physical_id));

        prov.delete_resource(&sr.clone()).unwrap();
    }

    #[test]
    fn athena_prepared_statement_lifecycle() {
        let prov = make_provisioner();
        let res = make_resource(
            "AWS::Athena::PreparedStatement",
            "MyPs",
            serde_json::json!({
                "StatementName": "my-ps",
                "WorkGroupName": "primary",
                "QueryStatement": "SELECT 1",
            }),
        );
        let sr = prov.create_resource(&res).unwrap();
        assert_eq!(sr.physical_id, "primary|my-ps");

        prov.delete_resource(&sr.clone()).unwrap();
    }

    #[test]
    fn a_permission_on_a_version_or_alias_targets_that_qualifiers_policy() {
        for (input, target) in [
            ("my-func", "my-func"),
            ("my-func:live", "my-func:live"),
            ("my-func:$LATEST", "my-func"),
            (
                "arn:aws:lambda:us-east-1:123456789012:function:my-func",
                "my-func",
            ),
            (
                "arn:aws:lambda:us-east-1:123456789012:function:my-func:live",
                "my-func:live",
            ),
            ("123456789012:function:my-func:3", "my-func:3"),
        ] {
            assert_eq!(lambda_permission_target(input), target, "{input}");
        }
        assert_eq!(
            split_lambda_permission_target("my-func:live"),
            ("my-func", Some("live"))
        );
        assert_eq!(split_lambda_permission_target("my-func"), ("my-func", None));
    }

    #[test]
    fn parse_lambda_function_name_handles_every_shape() {
        // Plain name, unqualified — passes through.
        assert_eq!(parse_lambda_function_name("my-func"), "my-func");
        // Bare name with an alias/version qualifier (what `Ref` on an
        // alias used to feed the ESM create path).
        assert_eq!(parse_lambda_function_name("my-func:live"), "my-func");
        assert_eq!(parse_lambda_function_name("my-func:42"), "my-func");
        // Full ARN, unqualified and qualified.
        assert_eq!(
            parse_lambda_function_name("arn:aws:lambda:us-east-1:123456789012:function:my-func"),
            "my-func"
        );
        assert_eq!(
            parse_lambda_function_name(
                "arn:aws:lambda:us-east-1:123456789012:function:my-func:live"
            ),
            "my-func"
        );
        // Partial ARN, unqualified and qualified.
        assert_eq!(
            parse_lambda_function_name("123456789012:function:my-func"),
            "my-func"
        );
        assert_eq!(
            parse_lambda_function_name("123456789012:function:my-func:live"),
            "my-func"
        );
    }

    #[test]
    fn alias_state_key_recovers_internal_key_from_arn() {
        // Alias ARN -> `{function}:{alias}` internal map key.
        assert_eq!(
            alias_state_key("arn:aws:lambda:us-east-1:123456789012:function:my-func:live"),
            "my-func:live"
        );
        // Legacy bare `name:alias` physical id is returned unchanged.
        assert_eq!(alias_state_key("my-func:live"), "my-func:live");
    }

    // ----------------------------------------------------------------- MQ

    #[test]
    fn cfn_mq_broker_creates_declared_users() {
        // The required `Users` property must actually create users on the
        // broker (previously the CFN path inserted an empty map).
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::AmazonMQ::Broker",
                "B",
                serde_json::json!({
                    "BrokerName": "cfn-users",
                    "EngineType": "ACTIVEMQ",
                    "DeploymentMode": "SINGLE_INSTANCE",
                    "HostInstanceType": "mq.m5.large",
                    "PubliclyAccessible": false,
                    "Users": [ { "Username": "admin", "Password": "SuperSecret1234" } ]
                }),
            ))
            .expect("broker provisions");

        let guard = prov.mq_state.read();
        let acct = guard.get("123456789012").unwrap();
        let users = acct
            .users
            .get(&created.physical_id)
            .expect("broker has a users map");
        assert!(users.contains_key("admin"), "declared user was created");
    }

    #[test]
    fn cfn_vpc_resources_resolve_through_ec2_and_autoscaling() {
        let prov = make_provisioner();
        let subnets = fakecloud_ec2::vpc_lookup::default_vpc_subnets(
            &prov.ec2_state,
            &prov.account_id,
            &prov.region,
        );
        let vpc = subnets[0].vpc_id.clone();
        let default_sg = fakecloud_ec2::vpc_lookup::default_security_group_id(
            &prov.ec2_state,
            &prov.account_id,
            &prov.region,
            &vpc,
        )
        .unwrap();

        // Load balancer: VPC, zones and the default security group from EC2.
        let lb = prov
            .create_resource(&make_resource(
                "AWS::ElasticLoadBalancingV2::LoadBalancer",
                "LB",
                serde_json::json!({
                    "Name": "cfn-placed",
                    "Subnets": [subnets[0].subnet_id, subnets[1].subnet_id]
                }),
            ))
            .expect("load balancer provisions");
        {
            let st = prov.elbv2_state.read();
            let lb = &st.get(&prov.account_id).unwrap().load_balancers[&lb.physical_id];
            assert_eq!(lb.vpc_id, vpc);
            assert_eq!(lb.canonical_hosted_zone_id, "Z35SXDOTRQ7X7K");
            assert_eq!(
                lb.availability_zones[1].zone_name,
                subnets[1].availability_zone
            );
            assert_eq!(lb.security_groups, vec![default_sg.clone()]);
        }
        assert!(prov
            .create_resource(&make_resource(
                "AWS::ElasticLoadBalancingV2::LoadBalancer",
                "Ghost",
                serde_json::json!({ "Name": "cfn-ghost", "Subnets": ["subnet-0000dead"] }),
            ))
            .is_err());

        // EKS node group: a real Auto Scaling group.
        prov.create_resource(&make_resource(
            "AWS::EKS::Cluster",
            "C",
            serde_json::json!({
                "Name": "cfn-c",
                "RoleArn": "arn:aws:iam::123456789012:role/eks",
                "ResourcesVpcConfig": { "SubnetIds": [subnets[0].subnet_id] }
            }),
        ))
        .expect("cluster provisions");
        let ng = prov
            .create_resource(&make_resource(
                "AWS::EKS::Nodegroup",
                "NG",
                serde_json::json!({
                    "ClusterName": "cfn-c",
                    "NodegroupName": "cfn-ng",
                    "NodeRole": "arn:aws:iam::123456789012:role/node",
                    "Subnets": [subnets[0].subnet_id]
                }),
            ))
            .expect("node group provisions");
        let asg_name = prov
            .eks_state
            .read()
            .get(&prov.account_id)
            .unwrap()
            .nodegroups["cfn-c"]["cfn-ng"]
            .asg_name
            .clone();
        assert!(prov.autoscaling_state.read().accounts[&prov.account_id]
            .groups
            .contains_key(&asg_name));
        prov.delete_resource(&ng).expect("node group deletes");
        assert!(!prov.autoscaling_state.read().accounts[&prov.account_id]
            .groups
            .contains_key(&asg_name));

        // EKS add-on default versions resolve per Kubernetes minor: kube-proxy
        // on a 1.33 cluster gets the 1.33 default, not the 1.31 one.
        prov.create_resource(&make_resource(
            "AWS::EKS::Cluster",
            "C133",
            serde_json::json!({
                "Name": "cfn-c133",
                "Version": "1.33",
                "RoleArn": "arn:aws:iam::123456789012:role/eks",
                "ResourcesVpcConfig": { "SubnetIds": [subnets[0].subnet_id] }
            }),
        ))
        .expect("1.33 cluster provisions");
        let kp = prov
            .create_resource(&make_resource(
                "AWS::EKS::Addon",
                "KP",
                serde_json::json!({ "ClusterName": "cfn-c133", "AddonName": "kube-proxy" }),
            ))
            .expect("kube-proxy provisions");
        assert_eq!(
            prov.eks_state.read().get(&prov.account_id).unwrap().addons["cfn-c133"]["kube-proxy"]
                .addon_version,
            "v1.33.3-eksbuild.4"
        );
        // An AddonVersion built only for a newer minor fails the update and
        // leaves the add-on untouched.
        let err = prov
            .update_resource(
                &kp,
                &make_resource(
                    "AWS::EKS::Addon",
                    "KP",
                    serde_json::json!({
                        "ClusterName": "cfn-c133",
                        "AddonName": "kube-proxy",
                        "AddonVersion": "v1.34.1-eksbuild.2"
                    }),
                ),
            )
            .unwrap_err();
        assert_eq!(err, "Addon version specified is not supported");
        assert_eq!(
            prov.eks_state.read().get(&prov.account_id).unwrap().addons["cfn-c133"]["kube-proxy"]
                .addon_version,
            "v1.33.3-eksbuild.4"
        );
        // adot has no 1.34 build: the add-on itself is refused.
        prov.create_resource(&make_resource(
            "AWS::EKS::Cluster",
            "C134",
            serde_json::json!({
                "Name": "cfn-c134",
                "Version": "1.34",
                "RoleArn": "arn:aws:iam::123456789012:role/eks",
                "ResourcesVpcConfig": { "SubnetIds": [subnets[0].subnet_id] }
            }),
        ))
        .expect("1.34 cluster provisions");
        let err = prov
            .create_resource(&make_resource(
                "AWS::EKS::Addon",
                "Adot",
                serde_json::json!({ "ClusterName": "cfn-c134", "AddonName": "adot" }),
            ))
            .unwrap_err();
        assert_eq!(
            err,
            "Addon adot specified is not supported in 1.34 kubernetes version"
        );
        assert!(!prov
            .eks_state
            .read()
            .get(&prov.account_id)
            .unwrap()
            .addons
            .get("cfn-c134")
            .is_some_and(|m| m.contains_key("adot")));

        // EKS add-on: its pod identity associations are real records.
        prov.create_resource(&make_resource(
            "AWS::EKS::Addon",
            "A",
            serde_json::json!({
                "ClusterName": "cfn-c",
                "AddonName": "vpc-cni",
                "PodIdentityAssociations": [
                    { "ServiceAccount": "aws-node", "RoleArn": "arn:aws:iam::123456789012:role/cni" }
                ]
            }),
        ))
        .expect("add-on provisions");
        let st = prov.eks_state.read();
        let st = st.get(&prov.account_id).unwrap();
        let addon = &st.addons["cfn-c"]["vpc-cni"];
        let assoc = st.pod_identity_associations["cfn-c"]
            .values()
            .find(|a| a.association_arn == addon.pod_identity_associations[0])
            .expect("association record");
        assert_eq!(assoc.owner_arn.as_deref(), Some(addon.arn.as_str()));
        assert_eq!(assoc.namespace, "kube-system");
        // No AddonVersion: the catalog default for the cluster's Kubernetes
        // version, as CreateAddon installs (not a synthesized string).
        assert_eq!(addon.addon_version, "v1.20.4-eksbuild.2");
    }

    #[test]
    fn cfn_mq_broker_places_subnets_matching_api_path() {
        // Omitting SubnetIds places the broker in the default VPC's subnets,
        // exactly as the direct CreateBroker path does (no import drift).
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::AmazonMQ::Broker",
                "B",
                serde_json::json!({
                    "BrokerName": "cfn-subnets",
                    "EngineType": "ACTIVEMQ",
                    "DeploymentMode": "SINGLE_INSTANCE",
                    "HostInstanceType": "mq.m5.large",
                    "PubliclyAccessible": false
                }),
            ))
            .expect("broker provisions");

        let guard = prov.mq_state.read();
        let acct = guard.get("123456789012").unwrap();
        let broker = acct.brokers.get(&created.physical_id).unwrap();
        let subnets: Vec<String> = broker["subnetIds"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        // Placed in one real default-VPC subnet, as the API path does.
        let expected: Vec<String> = fakecloud_ec2::vpc_lookup::default_vpc_subnets(
            &prov.ec2_state,
            "123456789012",
            "us-east-1",
        )
        .into_iter()
        .take(1)
        .map(|s| s.subnet_id)
        .collect();
        assert_eq!(subnets.len(), 1);
        assert_eq!(subnets, expected, "CFN subnets match the shared API path");
    }

    #[test]
    fn cfn_mq_configuration_association_preserves_history() {
        // Associating a new configuration must push the broker's prior current
        // configuration onto history rather than wiping it.
        let prov = make_provisioner();
        let broker = prov
            .create_resource(&make_resource(
                "AWS::AmazonMQ::Broker",
                "B",
                serde_json::json!({
                    "BrokerName": "cfn-hist",
                    "EngineType": "ACTIVEMQ",
                    "DeploymentMode": "SINGLE_INSTANCE",
                    "HostInstanceType": "mq.m5.large",
                    "PubliclyAccessible": false
                }),
            ))
            .expect("broker provisions");

        // The auto-generated current configuration id (pushed to history next).
        let prior_id = {
            let guard = prov.mq_state.read();
            let acct = guard.get("123456789012").unwrap();
            acct.brokers.get(&broker.physical_id).unwrap()["configurations"]["current"]["id"]
                .as_str()
                .unwrap()
                .to_string()
        };

        prov.create_resource(&make_resource(
            "AWS::AmazonMQ::ConfigurationAssociation",
            "A",
            serde_json::json!({
                "Broker": broker.physical_id,
                "Configuration": { "Id": "c-new-config", "Revision": 2 }
            }),
        ))
        .expect("association provisions");

        let guard = prov.mq_state.read();
        let acct = guard.get("123456789012").unwrap();
        let configs = &acct.brokers.get(&broker.physical_id).unwrap()["configurations"];
        assert_eq!(configs["current"]["id"].as_str(), Some("c-new-config"));
        assert_eq!(configs["current"]["revision"].as_i64(), Some(2));
        let history = configs["history"].as_array().unwrap();
        assert!(
            history
                .iter()
                .any(|h| h["id"].as_str() == Some(prior_id.as_str())),
            "prior current configuration is preserved in history"
        );
    }

    #[test]
    fn config_rule_getatt_config_rule_id_resolves() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::Config::ConfigRule",
                "MyRule",
                serde_json::json!({
                    "ConfigRuleName": "s3-versioning",
                    "Source": { "Owner": "AWS", "SourceIdentifier": "S3_BUCKET_VERSIONING_ENABLED" },
                }),
            ))
            .expect("provision config rule");
        // The real rule id stored in Config state.
        let stored_id = prov
            .config_state
            .read()
            .account("123456789012")
            .and_then(|a| a.rules.get("s3-versioning").map(|r| r.rule_id.clone()))
            .expect("rule stored");
        // `!GetAtt MyRule.ConfigRuleId` resolves to that real id, not a
        // placeholder, and `.ComplianceType` / `.Arn` are populated too.
        let got = created.attributes.get("ConfigRuleId").cloned();
        assert_eq!(got.as_deref(), Some(stored_id.as_str()));
        assert!(!stored_id.is_empty());
        assert_eq!(
            created.attributes.get("ComplianceType").map(String::as_str),
            Some("INSUFFICIENT_DATA")
        );
        assert!(created.attributes.contains_key("Arn"));
    }

    // A CFN-provisioned Route 53 Resolver endpoint resolves its HostVPCId from
    // the referenced subnet's real VPC (created via the EC2 provisioner), and a
    // ResolverConfig's declared GetAtt attributes (Id/OwnerId/ResourceId) all
    // resolve to real values.
    #[test]
    fn route53resolver_endpoint_host_vpc_and_config_getatt() {
        let prov = make_provisioner();
        let vpc = prov
            .create_resource(&make_resource(
                "AWS::EC2::VPC",
                "Vpc",
                serde_json::json!({ "CidrBlock": "10.0.0.0/16" }),
            ))
            .expect("vpc provisions");
        let vpc_id = vpc.physical_id.clone();
        let subnet = prov
            .create_resource(&make_resource(
                "AWS::EC2::Subnet",
                "Subnet",
                serde_json::json!({
                    "VpcId": vpc_id,
                    "CidrBlock": "10.0.1.0/24",
                    "AvailabilityZone": "us-east-1a",
                }),
            ))
            .expect("subnet provisions");
        let subnet_id = subnet.physical_id.clone();

        let endpoint = prov
            .create_resource(&make_resource(
                "AWS::Route53Resolver::ResolverEndpoint",
                "Endpoint",
                serde_json::json!({
                    "Direction": "OUTBOUND",
                    "SecurityGroupIds": ["sg-1"],
                    "IpAddresses": [{ "SubnetId": subnet_id }],
                }),
            ))
            .expect("endpoint provisions");
        // HostVPCId is the real VPC id, not an empty string.
        assert_eq!(
            endpoint.attributes.get("HostVPCId").map(String::as_str),
            Some(vpc_id.as_str())
        );
        assert_eq!(
            prov.get_att(&endpoint, "HostVPCId").as_deref(),
            Some(vpc_id.as_str())
        );

        // A ResolverConfig's declared GetAtt attributes all resolve.
        let cfg = prov
            .create_resource(&make_resource(
                "AWS::Route53Resolver::ResolverConfig",
                "Cfg",
                serde_json::json!({ "ResourceId": vpc_id, "AutodefinedReverseFlag": "DISABLE" }),
            ))
            .expect("resolver config provisions");
        assert_eq!(
            prov.get_att(&cfg, "ResourceId").as_deref(),
            Some(vpc_id.as_str())
        );
        assert_eq!(
            prov.get_att(&cfg, "OwnerId").as_deref(),
            Some("123456789012")
        );
        assert!(prov.get_att(&cfg, "Id").is_some());
    }

    // --- UpdateStack in-place fidelity for common freely-mutable types ---
    // Each of these creates a resource, runs an UpdateStack that changes a
    // supported property, and asserts the owning service's live state reflects
    // the new value (regression guard for the silent `_ => None` update arm).

    #[test]
    fn update_stack_applies_ssm_parameter_value() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::SSM::Parameter",
                "P",
                serde_json::json!({"Name": "/app/db", "Type": "String", "Value": "v1"}),
            ))
            .expect("param provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::SSM::Parameter",
                "P",
                serde_json::json!({"Name": "/app/db", "Type": "String", "Value": "v2"}),
            ),
        )
        .expect("update succeeds")
        .expect("AWS::SSM::Parameter is updatable");
        let ssm = prov.ssm_state.read();
        let acct = ssm.regional("123456789012", "us-east-1").unwrap();
        let param = acct.parameters.get("/app/db").unwrap();
        assert_eq!(param.value, "v2", "GetParameter must return the new value");
        assert_eq!(param.version, 2, "overwrite bumps the version");
        assert_eq!(param.history.len(), 1, "old value rotated into history");
    }

    #[test]
    fn policy_retains_physical_truth_table() {
        for v in [
            "Retain",
            "retain",
            "Snapshot",
            "RetainExceptOnCreate",
            " Retain ",
        ] {
            assert!(policy_retains_physical(Some(v)), "{v} should retain");
        }
        for v in [
            None,
            Some("Delete"),
            Some("delete"),
            Some(""),
            Some("other"),
        ] {
            assert!(!policy_retains_physical(v), "{v:?} should delete");
        }
    }

    #[test]
    fn generate_secret_string_clamps_password_length() {
        // -1 previously became usize::MAX and aborted with a capacity overflow.
        let neg = generate_secret_string_payload(&serde_json::json!({
            "PasswordLength": -1
        }))
        .expect("negative length must not panic");
        assert_eq!(neg.chars().count(), 1, "clamped up to the min of 1");

        // A huge value would OOM the fill loop; clamp to the AWS max of 4096.
        let huge = generate_secret_string_payload(&serde_json::json!({
            "PasswordLength": 1_000_000_000
        }))
        .expect("huge length must not OOM");
        assert_eq!(
            huge.chars().count(),
            4096,
            "clamped down to the max of 4096"
        );

        // A normal value is honored.
        let ok = generate_secret_string_payload(&serde_json::json!({
            "PasswordLength": 24
        }))
        .unwrap();
        assert_eq!(ok.chars().count(), 24);
    }

    #[test]
    fn deletion_policy_retain_preserves_backing_resource() {
        let prov = make_provisioner();
        let mut def = make_resource(
            "AWS::SSM::Parameter",
            "P",
            serde_json::json!({"Name": "/keep/me", "Type": "String", "Value": "v1"}),
        );
        def.deletion_policy = Some("Retain".to_string());
        let created = prov.create_resource(&def).expect("param provisions");
        // The recorded StackResource carries the policy through provisioning.
        assert_eq!(created.deletion_policy.as_deref(), Some("Retain"));

        // A stack delete honoring the policy must NOT remove the parameter.
        prov.delete_resource_respecting_policy(&created)
            .expect("delete returns ok");
        {
            let ssm = prov.ssm_state.read();
            let acct = ssm.regional("123456789012", "us-east-1").unwrap();
            assert!(
                acct.parameters.contains_key("/keep/me"),
                "DeletionPolicy: Retain must preserve the parameter"
            );
        }

        // The unconditional delete still tears it down (control).
        prov.delete_resource(&created).expect("hard delete ok");
        let ssm = prov.ssm_state.read();
        let acct = ssm.regional("123456789012", "us-east-1").unwrap();
        assert!(
            !acct.parameters.contains_key("/keep/me"),
            "an explicit delete removes the parameter"
        );
    }

    #[test]
    fn default_deletion_policy_deletes_backing_resource() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::SSM::Parameter",
                "P",
                serde_json::json!({"Name": "/gone", "Type": "String", "Value": "v1"}),
            ))
            .expect("param provisions");
        assert_eq!(created.deletion_policy, None, "default policy is None");
        prov.delete_resource_respecting_policy(&created)
            .expect("delete ok");
        let ssm = prov.ssm_state.read();
        let acct = ssm.regional("123456789012", "us-east-1").unwrap();
        assert!(
            !acct.parameters.contains_key("/gone"),
            "default (None) policy deletes the parameter"
        );
    }

    #[test]
    fn update_stack_applies_log_group_retention() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::Logs::LogGroup",
                "LG",
                serde_json::json!({"LogGroupName": "/svc/logs", "RetentionInDays": 7}),
            ))
            .expect("log group provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::Logs::LogGroup",
                "LG",
                serde_json::json!({"LogGroupName": "/svc/logs", "RetentionInDays": 30}),
            ),
        )
        .expect("update succeeds")
        .expect("AWS::Logs::LogGroup is updatable");
        let logs = prov.logs_state.read();
        let acct = logs.regional("123456789012", "us-east-1").unwrap();
        let group = acct.log_groups.get("/svc/logs").unwrap();
        assert_eq!(group.retention_in_days, Some(30));
    }

    #[test]
    fn update_stack_applies_kinesis_stream_retention_and_shards() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::Kinesis::Stream",
                "KS",
                serde_json::json!({"Name": "events", "ShardCount": 1, "RetentionPeriodHours": 24}),
            ))
            .expect("stream provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::Kinesis::Stream",
                "KS",
                serde_json::json!({"Name": "events", "ShardCount": 2, "RetentionPeriodHours": 48}),
            ),
        )
        .expect("update succeeds")
        .expect("AWS::Kinesis::Stream is updatable");
        let kinesis = prov.kinesis_state.read();
        let acct = kinesis.regional("123456789012", "us-east-1").unwrap();
        let stream = acct.streams.get("events").unwrap();
        assert_eq!(stream.retention_period_hours, 48);
        assert_eq!(stream.open_shard_count, 2);
        // UpdateShardCount semantics: the original shard is closed (kept,
        // with its records) and is the parent of both new shards.
        assert_eq!(stream.shard_count, 3);
        let original = &stream.shards[0];
        assert!(!original.is_open);
        assert!(
            stream.shards[1..]
                .iter()
                .all(|s| s.is_open
                    && s.parent_shard_id.as_deref() == Some(original.shard_id.as_str()))
        );
    }

    #[test]
    fn update_stack_applies_eventbridge_rule_schedule_and_state() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::Events::Rule",
                "R",
                serde_json::json!({"Name": "r1", "ScheduleExpression": "rate(1 hour)", "State": "ENABLED"}),
            ))
            .expect("rule provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::Events::Rule",
                "R",
                serde_json::json!({
                    "Name": "r1",
                    "ScheduleExpression": "rate(5 minutes)",
                    "State": "DISABLED",
                    "Targets": [{"Id": "t1", "Arn": "arn:aws:lambda:us-east-1:123456789012:function:fn"}]
                }),
            ),
        )
        .expect("update succeeds")
        .expect("AWS::Events::Rule is updatable");
        let eb = prov.eventbridge_state.read();
        let acct = eb.get("123456789012").unwrap();
        let rule = acct
            .rules
            .get(&("default".to_string(), "r1".to_string()))
            .unwrap();
        assert_eq!(rule.schedule_expression.as_deref(), Some("rate(5 minutes)"));
        assert_eq!(rule.state, "DISABLED");
        assert_eq!(rule.targets.len(), 1, "Targets re-applied on update");
    }

    #[test]
    fn update_stack_applies_dynamodb_table_throughput() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::DynamoDB::Table",
                "T",
                serde_json::json!({
                    "TableName": "items",
                    "AttributeDefinitions": [{"AttributeName": "id", "AttributeType": "S"}],
                    "KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
                    "BillingMode": "PROVISIONED",
                    "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
                }),
            ))
            .expect("table provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::DynamoDB::Table",
                "T",
                serde_json::json!({
                    "TableName": "items",
                    "AttributeDefinitions": [{"AttributeName": "id", "AttributeType": "S"}],
                    "KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
                    "BillingMode": "PROVISIONED",
                    "ProvisionedThroughput": {"ReadCapacityUnits": 25, "WriteCapacityUnits": 40}
                }),
            ),
        )
        .expect("update succeeds")
        .expect("AWS::DynamoDB::Table is updatable");
        let ddb = prov.dynamodb_state.read();
        let acct = ddb.regional("123456789012", "us-east-1").unwrap();
        let table = acct.tables.get("items").unwrap();
        assert_eq!(table.provisioned_throughput.read_capacity_units, 25);
        assert_eq!(table.provisioned_throughput.write_capacity_units, 40);
    }

    #[test]
    fn update_stack_applies_sns_subscription_attributes() {
        let prov = make_provisioner();
        let topic = prov
            .create_resource(&make_resource(
                "AWS::SNS::Topic",
                "Topic",
                serde_json::json!({"TopicName": "t"}),
            ))
            .expect("topic provisions");
        let created = prov
            .create_resource(&make_resource(
                "AWS::SNS::Subscription",
                "Sub",
                serde_json::json!({
                    "TopicArn": topic.physical_id,
                    "Protocol": "sqs",
                    "Endpoint": "arn:aws:sqs:us-east-1:123456789012:q"
                }),
            ))
            .expect("subscription provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::SNS::Subscription",
                "Sub",
                serde_json::json!({
                    "TopicArn": topic.physical_id,
                    "Protocol": "sqs",
                    "Endpoint": "arn:aws:sqs:us-east-1:123456789012:q",
                    "RawMessageDelivery": true,
                    "FilterPolicy": {"store": ["s1"]}
                }),
            ),
        )
        .expect("update succeeds")
        .expect("AWS::SNS::Subscription is updatable");
        let sns = prov.sns_state.read();
        let acct = sns.regional("123456789012", "us-east-1").unwrap();
        let sub = acct.subscriptions.get(&created.physical_id).unwrap();
        assert_eq!(
            sub.attributes.get("RawMessageDelivery").map(String::as_str),
            Some("true")
        );
        assert!(sub
            .attributes
            .get("FilterPolicy")
            .is_some_and(|p| p.contains("store")));
    }

    #[test]
    fn update_stack_applies_secretsmanager_secret_string() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::SecretsManager::Secret",
                "S",
                serde_json::json!({"Name": "db-cred", "SecretString": "old"}),
            ))
            .expect("secret provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::SecretsManager::Secret",
                "S",
                serde_json::json!({"Name": "db-cred", "SecretString": "new", "Description": "updated"}),
            ),
        )
        .expect("update succeeds")
        .expect("AWS::SecretsManager::Secret is updatable");
        let sm = prov.secretsmanager_state.read();
        let acct = sm.regional("123456789012", "us-east-1").unwrap();
        let key = acct.secret_key(&created.physical_id).unwrap();
        let secret = acct.secrets.get(&key).unwrap();
        let current = secret
            .current_version_id
            .as_ref()
            .and_then(|vid| secret.versions.get(vid))
            .unwrap();
        // Stored encrypted (under aws/secretsmanager), as CreateSecret /
        // PutSecretValue store it; its plaintext is the new value.
        let stored = current.secret_string.clone().unwrap();
        assert_ne!(stored, "new");
        assert_eq!(
            fakecloud_secretsmanager::value::plaintext_secret_string(
                prov.kms_hook.as_deref(),
                "123456789012",
                &secret.arn,
                &current.version_id,
                stored,
            )
            .unwrap(),
            "new"
        );
        assert_eq!(secret.description.as_deref(), Some("updated"));
        let previous_count = secret
            .versions
            .values()
            .filter(|v| v.stages.iter().any(|s| s == "AWSPREVIOUS"))
            .count();
        assert_eq!(previous_count, 1, "exactly one AWSPREVIOUS version");
    }

    #[test]
    fn update_stack_secretsmanager_kms_key_validates_and_re_encrypts() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::SecretsManager::Secret",
                "S",
                serde_json::json!({"Name": "db-cred", "SecretString": "v1"}),
            ))
            .expect("secret provisions");
        let key = prov
            .create_resource(&make_resource("AWS::KMS::Key", "K", serde_json::json!({})))
            .expect("key provisions")
            .physical_id;
        let current = |prov: &ResourceProvisioner| {
            let sm = prov.secretsmanager_state.read();
            let acct = sm.regional("123456789012", "us-east-1").unwrap();
            let secret = acct
                .secrets
                .get(&acct.secret_key(&created.physical_id).unwrap())
                .unwrap()
                .clone();
            let version = secret
                .versions
                .get(secret.current_version_id.as_ref().unwrap())
                .unwrap()
                .clone();
            (secret, version)
        };

        // A key KMS cannot find fails the update and changes nothing, as
        // UpdateSecret refuses it.
        let err = prov
            .update_resource(
                &created,
                &make_resource(
                    "AWS::SecretsManager::Secret",
                    "S",
                    serde_json::json!({
                        "Name": "db-cred",
                        "SecretString": "v1",
                        "Description": "changed",
                        "KmsKeyId": "alias/fc-does-not-exist",
                    }),
                ),
            )
            .expect_err("a missing key is refused");
        assert!(err.starts_with("InvalidParameterException"), "{err}");
        let (secret, version) = current(&prov);
        assert_eq!(secret.kms_key_id, None);
        assert_eq!(secret.description, None);
        assert_eq!(version.kms_key_ids, ["DefaultEncryptionKey".to_string()]);

        // A usable key re-encrypts the current version under it, keeping its
        // id and value.
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::SecretsManager::Secret",
                "S",
                serde_json::json!({"Name": "db-cred", "SecretString": "v1", "KmsKeyId": key}),
            ),
        )
        .expect("update succeeds")
        .expect("AWS::SecretsManager::Secret is updatable");
        let (secret, rekeyed) = current(&prov);
        assert_eq!(secret.kms_key_id.as_deref(), Some(key.as_str()));
        assert_eq!(rekeyed.version_id, version.version_id);
        assert_eq!(
            rekeyed.kms_key_ids,
            ["DefaultEncryptionKey".to_string(), key.clone()]
        );
        assert_ne!(rekeyed.secret_string, version.secret_string);
        assert_eq!(
            fakecloud_secretsmanager::value::plaintext_secret_string(
                prov.kms_hook.as_deref(),
                "123456789012",
                &secret.arn,
                &rekeyed.version_id,
                rekeyed.secret_string.clone().unwrap(),
            )
            .unwrap(),
            "v1"
        );

        // Sealed under the new key: once it is disabled the value no longer
        // opens, and reading it is an error, never an empty value.
        {
            let mut kms = prov.kms_state.write();
            let k = kms
                .get_mut("123456789012")
                .unwrap()
                .keys
                .get_mut(&key)
                .unwrap();
            k.enabled = false;
            k.key_state = "Disabled".to_string();
        }
        let err = fakecloud_secretsmanager::value::plaintext_secret_string(
            prov.kms_hook.as_deref(),
            "123456789012",
            &secret.arn,
            &rekeyed.version_id,
            rekeyed.secret_string.clone().unwrap(),
        )
        .expect_err("a disabled key does not open the value");
        assert_eq!(err.code(), "DecryptionFailure");
    }

    /// A SecretTargetAttachment whose secret's key KMS refuses fails, and
    /// leaves no plaintext version behind: the seeded value is stored only
    /// once it is sealed.
    #[test]
    fn secret_target_attachment_kms_refusal_leaves_no_plaintext_version() {
        let prov = make_provisioner();
        let key = prov
            .create_resource(&make_resource("AWS::KMS::Key", "K", serde_json::json!({})))
            .expect("key provisions")
            .physical_id;
        let created = prov
            .create_resource(&make_resource(
                "AWS::SecretsManager::Secret",
                "S",
                serde_json::json!({"Name": "db-cred", "KmsKeyId": key}),
            ))
            .expect("secret provisions");
        {
            let mut kms = prov.kms_state.write();
            let k = kms
                .get_mut("123456789012")
                .unwrap()
                .keys
                .get_mut(&key)
                .unwrap();
            k.enabled = false;
            k.key_state = "Disabled".to_string();
        }
        let err = prov
            .create_resource(&make_resource(
                "AWS::SecretsManager::SecretTargetAttachment",
                "A",
                serde_json::json!({
                    "SecretId": created.physical_id,
                    "TargetType": "AWS::RDS::DBInstance",
                    "TargetId": "db",
                }),
            ))
            .expect_err("a disabled key fails the attachment");
        assert!(err.starts_with("EncryptionFailure"), "{err}");
        let sm = prov.secretsmanager_state.read();
        let acct = sm.regional("123456789012", "us-east-1").unwrap();
        let secret = acct
            .secrets
            .get(&acct.secret_key(&created.physical_id).unwrap())
            .unwrap();
        assert!(secret.versions.is_empty(), "{:?}", secret.versions);
        assert_eq!(secret.current_version_id, None);
    }

    #[test]
    fn update_stack_applies_cognito_user_pool_config() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::Cognito::UserPool",
                "UP",
                serde_json::json!({"PoolName": "pool", "MfaConfiguration": "OFF"}),
            ))
            .expect("pool provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::Cognito::UserPool",
                "UP",
                serde_json::json!({"PoolName": "pool", "MfaConfiguration": "ON", "DeletionProtection": "ACTIVE"}),
            ),
        )
        .expect("update succeeds")
        .expect("AWS::Cognito::UserPool is updatable");
        let cognito = prov.cognito_state.read();
        let acct = cognito.get("123456789012").unwrap();
        let pool = acct.user_pools.get(&created.physical_id).unwrap();
        assert_eq!(pool.mfa_configuration, "ON");
        assert_eq!(pool.deletion_protection.as_deref(), Some("ACTIVE"));
    }

    #[test]
    fn update_stack_applies_cognito_user_pool_client_config() {
        let prov = make_provisioner();
        let pool = prov
            .create_resource(&make_resource(
                "AWS::Cognito::UserPool",
                "UP",
                serde_json::json!({"PoolName": "pool"}),
            ))
            .expect("pool provisions");
        let created = prov
            .create_resource(&make_resource(
                "AWS::Cognito::UserPoolClient",
                "Client",
                serde_json::json!({
                    "UserPoolId": pool.physical_id,
                    "ClientName": "c1",
                    "CallbackURLs": ["https://old.example.com/cb"]
                }),
            ))
            .expect("client provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::Cognito::UserPoolClient",
                "Client",
                serde_json::json!({
                    "UserPoolId": pool.physical_id,
                    "ClientName": "c1-renamed",
                    "CallbackURLs": ["https://new.example.com/cb"]
                }),
            ),
        )
        .expect("update succeeds")
        .expect("AWS::Cognito::UserPoolClient is updatable");
        let cognito = prov.cognito_state.read();
        let acct = cognito.get("123456789012").unwrap();
        let client = acct.user_pool_clients.get(&created.physical_id).unwrap();
        assert_eq!(client.client_name, "c1-renamed");
        assert_eq!(
            client.callback_urls,
            vec!["https://new.example.com/cb".to_string()]
        );
    }

    #[test]
    fn update_stack_reports_rotated_cognito_client_secret() {
        let prov = make_provisioner();
        let pool = prov
            .create_resource(&make_resource(
                "AWS::Cognito::UserPool",
                "UP",
                serde_json::json!({"PoolName": "pool"}),
            ))
            .expect("pool provisions");
        let created = prov
            .create_resource(&make_resource(
                "AWS::Cognito::UserPoolClient",
                "Client",
                serde_json::json!({
                    "UserPoolId": pool.physical_id,
                    "ClientName": "c1",
                    "GenerateSecret": true
                }),
            ))
            .expect("client provisions");
        let original = created.attributes["ClientSecret"].clone();
        // Rotate out of band: the primary is replaced by a newer secret.
        let rotated = "rotatedsecretvalue0123456789abcdef".to_string();
        {
            let mut cognito = prov.cognito_state.write();
            let client = cognito
                .get_or_create("123456789012")
                .user_pool_clients
                .get_mut(&created.physical_id)
                .unwrap();
            client.client_secret = Some(rotated.clone());
        }
        let updated = prov
            .update_resource(
                &created,
                &make_resource(
                    "AWS::Cognito::UserPoolClient",
                    "Client",
                    serde_json::json!({
                        "UserPoolId": pool.physical_id,
                        "ClientName": "c1-renamed",
                        "GenerateSecret": true
                    }),
                ),
            )
            .expect("update succeeds")
            .expect("AWS::Cognito::UserPoolClient is updatable");
        assert_ne!(original, rotated);
        assert_eq!(updated.attributes["ClientSecret"], rotated);
        // GetAtt Name is the client's name, following a rename.
        assert_eq!(created.attributes["Name"], "c1");
        assert_eq!(updated.attributes["Name"], "c1-renamed");
    }

    #[test]
    fn update_stack_resets_removed_cognito_client_properties() {
        let prov = make_provisioner();
        let pool = prov
            .create_resource(&make_resource(
                "AWS::Cognito::UserPool",
                "UP",
                serde_json::json!({"PoolName": "pool"}),
            ))
            .expect("pool provisions");
        let created = prov
            .create_resource(&make_resource(
                "AWS::Cognito::UserPoolClient",
                "Client",
                serde_json::json!({
                    "UserPoolId": pool.physical_id,
                    "ClientName": "c1",
                    "AllowedOAuthFlowsUserPoolClient": true,
                    "PreventUserExistenceErrors": "ENABLED",
                    "EnableTokenRevocation": false,
                    "AuthSessionValidity": 10,
                    "EnablePropagateAdditionalUserContextData": true,
                    "AnalyticsConfiguration": {"ApplicationId": "app"},
                    "RefreshTokenRotation": {"Feature": "ENABLED", "RetryGracePeriodSeconds": 10}
                }),
            ))
            .expect("client provisions");
        {
            let cognito = prov.cognito_state.read();
            let client =
                &cognito.get("123456789012").unwrap().user_pool_clients[&created.physical_id];
            let rotation = client
                .refresh_token_rotation
                .as_ref()
                .expect("rotation set");
            assert_eq!(rotation.feature, "ENABLED");
            assert_eq!(rotation.retry_grace_period_seconds, Some(10));
        }
        // The template drops every optional property, the name included.
        let updated = prov
            .update_resource(
                &created,
                &make_resource(
                    "AWS::Cognito::UserPoolClient",
                    "Client",
                    serde_json::json!({"UserPoolId": pool.physical_id}),
                ),
            )
            .expect("update succeeds")
            .expect("AWS::Cognito::UserPoolClient is updatable");
        assert_eq!(updated.attributes["Name"], "c1");
        let cognito = prov.cognito_state.read();
        let client = &cognito.get("123456789012").unwrap().user_pool_clients[&created.physical_id];
        assert_eq!(client.client_name, "c1");
        assert!(!client.allowed_o_auth_flows_user_pool_client);
        assert_eq!(client.prevent_user_existence_errors, None);
        assert!(client.enable_token_revocation);
        assert_eq!(client.auth_session_validity, Some(3));
        assert!(!client.enable_propagate_additional_user_context_data);
        assert_eq!(client.analytics_configuration, None);
        assert!(client.refresh_token_rotation.is_none());
    }

    #[test]
    fn update_stack_resets_removed_cognito_identity_pool_properties() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::Cognito::IdentityPool",
                "IdP",
                serde_json::json!({
                    "IdentityPoolName": "full",
                    "AllowUnauthenticatedIdentities": true,
                    "AllowClassicFlow": true,
                    "DeveloperProviderName": "login.example.com",
                    "SupportedLoginProviders": {"graph.facebook.com": "123"},
                    "OpenIdConnectProviderARNs": ["arn:aws:iam::123456789012:oidc-provider/example.com"],
                    "SamlProviderARNs": ["arn:aws:iam::123456789012:saml-provider/corp"],
                    "CognitoIdentityProviders": [{
                        "ProviderName": "cognito-idp.us-east-1.amazonaws.com/us-east-1_abc",
                        "ClientId": "client"
                    }],
                    "CognitoStreams": {"StreamingStatus": "ENABLED"},
                    "PushSync": {"RoleArn": "arn:aws:iam::123456789012:role/sync"},
                    "IdentityPoolTags": [{"Key": "team", "Value": "a"}]
                }),
            ))
            .expect("identity pool provisions");
        let creation_date = {
            let cognito = prov.cognito_state.read();
            cognito.get("123456789012").unwrap().identity_pools[&created.physical_id].creation_date
        };
        let updated = prov
            .update_resource(
                &created,
                &make_resource(
                    "AWS::Cognito::IdentityPool",
                    "IdP",
                    serde_json::json!({"AllowUnauthenticatedIdentities": false}),
                ),
            )
            .expect("update succeeds")
            .expect("AWS::Cognito::IdentityPool is updatable");
        assert_eq!(updated.physical_id, created.physical_id);
        assert_eq!(updated.attributes["Name"], "full");
        let cognito = prov.cognito_state.read();
        let pool = &cognito.get("123456789012").unwrap().identity_pools[&created.physical_id];
        assert_eq!(pool.identity_pool_id, created.physical_id);
        assert_eq!(pool.creation_date, creation_date);
        assert_eq!(pool.identity_pool_name, "full");
        assert!(!pool.allow_unauthenticated_identities);
        assert!(!pool.allow_classic_flow);
        // A developer provider name cannot change once set.
        assert_eq!(
            pool.developer_provider_name.as_deref(),
            Some("login.example.com")
        );
        assert!(pool.supported_login_providers.is_empty());
        assert!(pool.open_id_connect_provider_arns.is_empty());
        assert!(pool.saml_provider_arns.is_empty());
        assert!(pool.cognito_identity_providers.is_empty());
        assert_eq!(pool.cognito_streams, None);
        assert_eq!(pool.push_sync, None);
        assert!(pool.identity_pool_tags.is_empty());
    }

    #[test]
    fn cognito_user_pool_client_token_validity_honors_units_and_range() {
        let prov = make_provisioner();
        let pool = prov
            .create_resource(&make_resource(
                "AWS::Cognito::UserPool",
                "UP",
                serde_json::json!({"PoolName": "pool"}),
            ))
            .expect("pool provisions");
        // 60 minutes is valid only because TokenValidityUnits is honored.
        let created = prov
            .create_resource(&make_resource(
                "AWS::Cognito::UserPoolClient",
                "Client",
                serde_json::json!({
                    "UserPoolId": pool.physical_id,
                    "ClientName": "c1",
                    "AccessTokenValidity": 60,
                    "TokenValidityUnits": {"AccessToken": "minutes"}
                }),
            ))
            .expect("client provisions");
        {
            let cognito = prov.cognito_state.read();
            let client =
                &cognito.get("123456789012").unwrap().user_pool_clients[&created.physical_id];
            assert_eq!(
                client
                    .token_validity_units
                    .as_ref()
                    .and_then(|u| u.access_token.as_deref()),
                Some("minutes")
            );
        }
        let err = prov
            .create_resource(&make_resource(
                "AWS::Cognito::UserPoolClient",
                "Client2",
                serde_json::json!({
                    "UserPoolId": pool.physical_id,
                    "ClientName": "c2",
                    "AccessTokenValidity": i64::MAX,
                }),
            ))
            .expect_err("huge AccessTokenValidity accepted");
        assert!(err.contains("token validity"), "{err}");
        let err = prov
            .update_resource(
                &created,
                &make_resource(
                    "AWS::Cognito::UserPoolClient",
                    "Client",
                    serde_json::json!({
                        "UserPoolId": pool.physical_id,
                        "ClientName": "c1",
                        "RefreshTokenValidity": i64::MAX,
                    }),
                ),
            )
            .expect_err("huge RefreshTokenValidity accepted on update");
        assert!(err.contains("token validity"), "{err}");
    }

    #[test]
    fn cognito_user_pool_client_removed_units_reset_to_defaults() {
        let prov = make_provisioner();
        let pool = prov
            .create_resource(&make_resource(
                "AWS::Cognito::UserPool",
                "UP",
                serde_json::json!({"PoolName": "pool"}),
            ))
            .expect("pool provisions");
        let created = prov
            .create_resource(&make_resource(
                "AWS::Cognito::UserPoolClient",
                "Client",
                serde_json::json!({
                    "UserPoolId": pool.physical_id,
                    "ClientName": "c1",
                    "AccessTokenValidity": 60,
                    "TokenValidityUnits": {"AccessToken": "minutes", "RefreshToken": "minutes"}
                }),
            ))
            .expect("client provisions");
        {
            let cognito = prov.cognito_state.read();
            let client =
                &cognito.get("123456789012").unwrap().user_pool_clients[&created.physical_id];
            // Omitted refresh validity is 30 days, in the template's minutes.
            assert_eq!(client.refresh_token_validity, Some(43_200));
        }
        // The new template drops TokenValidityUnits and the validity values:
        // they revert to Cognito's defaults instead of the stale minutes
        // values being reinterpreted in hours/days.
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::Cognito::UserPoolClient",
                "Client",
                serde_json::json!({"UserPoolId": pool.physical_id, "ClientName": "c1"}),
            ),
        )
        .expect("update succeeds")
        .expect("AWS::Cognito::UserPoolClient is updatable");
        let cognito = prov.cognito_state.read();
        let client = &cognito.get("123456789012").unwrap().user_pool_clients[&created.physical_id];
        assert!(client.token_validity_units.is_none());
        assert_eq!(client.access_token_validity, None);
        assert_eq!(client.refresh_token_validity, Some(30));
    }

    #[test]
    fn sqs_queue_out_of_range_attributes_fail_create_and_update() {
        let prov = make_provisioner();
        let err = prov
            .create_resource(&make_resource(
                "AWS::SQS::Queue",
                "Q",
                serde_json::json!({ "QueueName": "q1", "VisibilityTimeout": i64::MAX }),
            ))
            .expect_err("huge VisibilityTimeout accepted");
        assert!(err.contains("VisibilityTimeout"), "{err}");
        let created = prov
            .create_resource(&make_resource(
                "AWS::SQS::Queue",
                "Q",
                serde_json::json!({ "QueueName": "q2", "VisibilityTimeout": 30 }),
            ))
            .expect("queue provisions");
        let err = prov
            .update_resource(
                &created,
                &make_resource(
                    "AWS::SQS::Queue",
                    "Q",
                    serde_json::json!({ "QueueName": "q2", "DelaySeconds": 901 }),
                ),
            )
            .expect_err("DelaySeconds 901 accepted on update");
        assert!(err.contains("DelaySeconds"), "{err}");
        let sqs = prov.sqs_state.read();
        let queue =
            &sqs.regional("123456789012", "us-east-1").unwrap().queues[&created.physical_id];
        assert_eq!(
            queue.attributes.get("DelaySeconds").map(String::as_str),
            Some("0")
        );
    }

    #[test]
    fn ecs_service_desired_count_above_quota_fails() {
        let prov = make_provisioner();
        let err = prov
            .create_resource(&make_resource(
                "AWS::ECS::Service",
                "Svc",
                serde_json::json!({
                    "ServiceName": "s",
                    "TaskDefinition": "arn:aws:ecs:us-east-1:123456789012:task-definition/web:1",
                    "DesiredCount": i64::MAX,
                }),
            ))
            .expect_err("huge DesiredCount accepted");
        assert!(err.contains("DesiredCount"), "{err}");
    }

    #[test]
    fn secrets_rotation_schedule_days_out_of_range_fails() {
        let prov = make_provisioner();
        let err = prov
            .create_resource(&make_resource(
                "AWS::SecretsManager::RotationSchedule",
                "Rot",
                serde_json::json!({
                    "SecretId": "arn:aws:secretsmanager:us-east-1:123456789012:secret:s",
                    "RotationRules": {"AutomaticallyAfterDays": i64::MAX},
                }),
            ))
            .expect_err("huge AutomaticallyAfterDays accepted");
        assert!(err.contains("AutomaticallyAfterDays"), "{err}");
    }

    #[test]
    fn update_stack_applies_rds_db_instance_config() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::RDS::DBInstance",
                "DB",
                serde_json::json!({
                    "DBInstanceIdentifier": "app-db",
                    "DBInstanceClass": "db.t3.micro",
                    "Engine": "postgres",
                    "AllocatedStorage": "20"
                }),
            ))
            .expect("instance provisions");
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::RDS::DBInstance",
                "DB",
                serde_json::json!({
                    "DBInstanceIdentifier": "app-db",
                    "DBInstanceClass": "db.t3.large",
                    "Engine": "postgres",
                    "AllocatedStorage": "100",
                    "BackupRetentionPeriod": 7
                }),
            ),
        )
        .expect("update succeeds")
        .expect("AWS::RDS::DBInstance is updatable");
        let rds = prov.rds_state.read();
        let acct = rds.get("123456789012").unwrap();
        let inst = acct.instances.get("app-db").unwrap();
        assert_eq!(inst.db_instance_class, "db.t3.large");
        assert_eq!(inst.allocated_storage, 100);
        assert_eq!(inst.backup_retention_period, 7);
    }

    #[test]
    fn rds_db_instance_persists_preferred_windows() {
        // bug-audit 2026-07-29 (cycle 8) CF2-2: create hardcoded the backup
        // window "03:00-04:00" and a null maintenance window, and update never
        // touched them -> DescribeDBInstances always drifted on both.
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::RDS::DBInstance",
                "DB",
                serde_json::json!({
                    "DBInstanceIdentifier": "win-db",
                    "DBInstanceClass": "db.t3.micro",
                    "Engine": "postgres",
                    "AllocatedStorage": "20",
                    "PreferredBackupWindow": "07:00-09:00",
                    "PreferredMaintenanceWindow": "sun:05:00-sun:06:00"
                }),
            ))
            .expect("instance provisions");
        {
            let rds = prov.rds_state.read();
            let inst = &rds.get("123456789012").unwrap().instances["win-db"];
            assert_eq!(inst.preferred_backup_window, "07:00-09:00");
            assert_eq!(
                inst.preferred_maintenance_window.as_deref(),
                Some("sun:05:00-sun:06:00")
            );
        }
        // Update applies new windows in place.
        prov.update_resource(
            &created,
            &make_resource(
                "AWS::RDS::DBInstance",
                "DB",
                serde_json::json!({
                    "DBInstanceIdentifier": "win-db",
                    "DBInstanceClass": "db.t3.micro",
                    "Engine": "postgres",
                    "AllocatedStorage": "20",
                    "PreferredBackupWindow": "10:00-11:00"
                }),
            ),
        )
        .expect("update ok")
        .expect("updatable");
        let rds = prov.rds_state.read();
        let inst = &rds.get("123456789012").unwrap().instances["win-db"];
        assert_eq!(inst.preferred_backup_window, "10:00-11:00");
    }

    // --- Orchestration/persistence sweep (#1766 family): CFN write-through for
    // codepipeline/codebuild/codedeploy/opensearch/emr/sagemaker/backup/appsync/
    // timestream/mwaa/amplify/appconfig. Each test provisions via the CFN
    // provisioner, asserts the resource landed in the OWNING service's store
    // (so Describe/Get reads it), and checks the returned Ref/GetAtt.

    fn attr<'a>(r: &'a StackResource, k: &str) -> &'a str {
        r.attributes.get(k).map(String::as_str).unwrap_or("")
    }

    #[test]
    fn codepipeline_pipeline_writes_through_and_survives_snapshot() {
        let prov = make_provisioner();
        let r = prov
            .create_resource(&make_resource(
                "AWS::CodePipeline::Pipeline",
                "P",
                serde_json::json!({
                    "Name": "my-pipe",
                    "RoleArn": "arn:aws:iam::123456789012:role/cp",
                    "ArtifactStore": {"Type": "S3", "Location": "bkt"},
                    "Stages": [{
                        "Name": "Source",
                        "Actions": [{
                            "Name": "Src",
                            "ActionTypeId": {"Category": "Source", "Owner": "AWS",
                                "Provider": "S3", "Version": "1"},
                            "Configuration": {"S3Bucket": "bkt", "S3ObjectKey": "k.zip"}
                        }]
                    }]
                }),
            ))
            .expect("pipeline provisions");
        assert_eq!(r.physical_id, "my-pipe");
        assert_eq!(attr(&r, "Version"), "1");
        {
            let g = prov.codepipeline_state.read();
            let st = g.get("123456789012").unwrap();
            let decl = st.pipelines.get("my-pipe").expect("pipeline in store");
            assert_eq!(decl["name"], "my-pipe");
            assert_eq!(decl["roleArn"], "arn:aws:iam::123456789012:role/cp");
            // Action Configuration keys are carried verbatim (not camel-cased).
            assert_eq!(
                decl["stages"][0]["actions"][0]["configuration"]["S3Bucket"],
                "bkt"
            );
            assert_eq!(decl["stages"][0]["actions"][0]["runOrder"], 1);
            assert!(st.pipeline_order.contains(&"my-pipe".to_string()));
            assert!(st.pipeline_meta.contains_key("my-pipe"));
        }
        // Snapshot round-trip: the record must survive serialize/deserialize of
        // the whole MultiAccountState (what the snapshot hook persists).
        let json = serde_json::to_string(&*prov.codepipeline_state.read()).unwrap();
        let restored: fakecloud_core::multi_account::MultiAccountState<
            fakecloud_codepipeline::CodePipelineState,
        > = serde_json::from_str(&json).unwrap();
        assert!(restored
            .get("123456789012")
            .unwrap()
            .pipelines
            .contains_key("my-pipe"));

        prov.delete_resource(&r).expect("delete");
        assert!(prov
            .codepipeline_state
            .read()
            .get("123456789012")
            .unwrap()
            .pipelines
            .is_empty());
    }

    #[test]
    fn codebuild_project_writes_through() {
        let prov = make_provisioner();
        let r = prov
            .create_resource(&make_resource(
                "AWS::CodeBuild::Project",
                "B",
                serde_json::json!({
                    "Name": "builder",
                    "ServiceRole": "arn:aws:iam::123456789012:role/cb",
                    "Source": {"Type": "GITHUB", "Location": "https://x", "BuildSpec": "y"},
                    "Artifacts": {"Type": "NO_ARTIFACTS"},
                    "Environment": {"Type": "LINUX_CONTAINER", "Image": "img",
                        "ComputeType": "BUILD_GENERAL1_SMALL"}
                }),
            ))
            .expect("project provisions");
        assert_eq!(r.physical_id, "builder");
        let g = prov.codebuild_state.read();
        let st = g.get("123456789012").unwrap();
        let p = st.projects.get("builder").expect("project in store");
        assert_eq!(p["name"], "builder");
        assert_eq!(p["arn"], attr(&r, "Arn"));
        assert_eq!(p["serviceRole"], "arn:aws:iam::123456789012:role/cb");
        // BuildSpec is normalized to the API's lowercase `buildspec`.
        assert_eq!(p["source"]["buildspec"], "y");
        assert_eq!(p["badge"]["badgeEnabled"], false);
    }

    #[test]
    fn codedeploy_application_and_group_write_through() {
        let prov = make_provisioner();
        let app = prov
            .create_resource(&make_resource(
                "AWS::CodeDeploy::Application",
                "App",
                serde_json::json!({"ApplicationName": "app1", "ComputePlatform": "Lambda"}),
            ))
            .expect("app provisions");
        assert_eq!(app.physical_id, "app1");
        let dg = prov
            .create_resource(&make_resource(
                "AWS::CodeDeploy::DeploymentGroup",
                "Dg",
                serde_json::json!({
                    "ApplicationName": "app1",
                    "DeploymentGroupName": "dg1",
                    "ServiceRoleArn": "arn:aws:iam::123456789012:role/cd"
                }),
            ))
            .expect("group provisions");
        assert_eq!(dg.physical_id, "app1/dg1");
        assert!(!attr(&dg, "Id").is_empty());
        let g = prov.codedeploy_state.read();
        let st = g.get("123456789012").unwrap();
        assert_eq!(
            st.applications.get("app1").unwrap()["computePlatform"],
            "Lambda"
        );
        let group = st
            .deployment_groups
            .get("app1")
            .unwrap()
            .get("dg1")
            .unwrap();
        assert_eq!(group["computePlatform"], "Lambda");
        assert_eq!(group["serviceRoleArn"], "arn:aws:iam::123456789012:role/cd");
    }

    #[test]
    fn opensearch_domain_writes_through() {
        let prov = make_provisioner();
        let r = prov
            .create_resource(&make_resource(
                "AWS::OpenSearchService::Domain",
                "D",
                serde_json::json!({
                    "DomainName": "logs",
                    "EngineVersion": "OpenSearch_2.11",
                    "ClusterConfig": {"InstanceType": "t3.small.search", "InstanceCount": 2}
                }),
            ))
            .expect("domain provisions");
        assert_eq!(r.physical_id, "logs");
        let g = prov.opensearch_state.read();
        let d = g
            .get("123456789012")
            .unwrap()
            .domains
            .get("logs")
            .expect("domain in store");
        assert_eq!(d.arn, attr(&r, "Arn"));
        assert_eq!(d.engine_version, "OpenSearch_2.11");
        assert_eq!(d.config["ClusterConfig"]["InstanceCount"], 2);
    }

    #[test]
    fn emr_cluster_writes_through() {
        let prov = make_provisioner();
        let r = prov
            .create_resource(&make_resource(
                "AWS::EMR::Cluster",
                "C",
                serde_json::json!({
                    "Name": "analytics",
                    "ReleaseLabel": "emr-6.15.0",
                    "ServiceRole": "EMR_DefaultRole"
                }),
            ))
            .expect("cluster provisions");
        assert!(r.physical_id.starts_with("j-"));
        let g = prov.emr_state.read();
        let st = g.get("123456789012").unwrap();
        let c = st.clusters.get(&r.physical_id).expect("cluster in store");
        assert_eq!(c["Name"], "analytics");
        assert_eq!(c["ReleaseLabel"], "emr-6.15.0");
        assert!(st.cluster_order.contains(&r.physical_id));
    }

    #[test]
    fn sagemaker_model_writes_through() {
        let prov = make_provisioner();
        let r = prov
            .create_resource(&make_resource(
                "AWS::SageMaker::Model",
                "M",
                serde_json::json!({
                    "ModelName": "m1",
                    "ExecutionRoleArn": "arn:aws:iam::123456789012:role/sm"
                }),
            ))
            .expect("model provisions");
        assert_eq!(r.physical_id, "m1");
        let g = prov.sagemaker_state.read();
        let rec = g
            .get("123456789012")
            .unwrap()
            .get_resource("Model", "m1")
            .expect("model in store");
        assert_eq!(rec["ModelName"], "m1");
        assert_eq!(
            rec["ModelArn"],
            "arn:aws:sagemaker:us-east-1:123456789012:model/m1"
        );
        assert!(rec["CreationTime"].is_number());
    }

    #[test]
    fn sagemaker_model_tags_land_in_list_tags_store() {
        let prov = make_provisioner();
        prov.create_resource(&make_resource(
            "AWS::SageMaker::Model",
            "M",
            serde_json::json!({
                "ModelName": "mt",
                "ExecutionRoleArn": "arn:aws:iam::123456789012:role/sm",
                "Tags": [{"Key": "env", "Value": "prod"}]
            }),
        ))
        .expect("model provisions");
        let g = prov.sagemaker_state.read();
        let data = g.get("123456789012").unwrap();
        let arn = "arn:aws:sagemaker:us-east-1:123456789012:model/mt";
        assert_eq!(
            data.tag_list(arn),
            vec![serde_json::json!({"Key": "env", "Value": "prod"})]
        );
        assert!(data
            .get_resource("Model", "mt")
            .unwrap()
            .get("Tags")
            .is_none());
    }

    #[test]
    fn backup_vault_and_plan_write_through() {
        let prov = make_provisioner();
        let vault = prov
            .create_resource(&make_resource(
                "AWS::Backup::BackupVault",
                "V",
                serde_json::json!({"BackupVaultName": "vault1"}),
            ))
            .expect("vault provisions");
        assert_eq!(vault.physical_id, "vault1");
        let plan = prov
            .create_resource(&make_resource(
                "AWS::Backup::BackupPlan",
                "Pl",
                serde_json::json!({
                    "BackupPlan": {
                        "BackupPlanName": "daily",
                        "BackupPlanRule": [{"RuleName": "r1", "TargetBackupVault": "vault1"}]
                    }
                }),
            ))
            .expect("plan provisions");
        assert!(!attr(&plan, "BackupPlanId").is_empty());
        let g = prov.backup_state.read();
        let st = g.get("123456789012").unwrap();
        assert!(st.vaults.contains_key("vault1"));
        let p = st.plans.get(&plan.physical_id).expect("plan in store");
        assert_eq!(p.plan["BackupPlanName"], "daily");
        // BackupPlanRule normalized to the API's `Rules`.
        assert!(p.plan.get("Rules").is_some());
    }

    #[test]
    fn appsync_api_datasource_resolver_write_through() {
        let prov = make_provisioner();
        let api = prov
            .create_resource(&make_resource(
                "AWS::AppSync::GraphQLApi",
                "Api",
                serde_json::json!({"Name": "gql", "AuthenticationType": "API_KEY"}),
            ))
            .expect("api provisions");
        let api_id = api.physical_id.clone();
        let ds = prov
            .create_resource(&make_resource(
                "AWS::AppSync::DataSource",
                "Ds",
                serde_json::json!({"ApiId": api_id, "Name": "src", "Type": "NONE"}),
            ))
            .expect("datasource provisions");
        let res = prov
            .create_resource(&make_resource(
                "AWS::AppSync::Resolver",
                "Res",
                serde_json::json!({
                    "ApiId": api.physical_id, "TypeName": "Query", "FieldName": "getX",
                    "DataSourceName": "src"
                }),
            ))
            .expect("resolver provisions");
        let g = prov.appsync_state.read();
        let data = g.get("123456789012").unwrap();
        let stored = data
            .graphql_apis
            .get(&api.physical_id)
            .expect("api in store");
        assert_eq!(stored["name"], "gql");
        assert_eq!(stored["authenticationType"], "API_KEY");
        assert!(!attr(&api, "GraphQLUrl").is_empty());
        assert!(data
            .data_sources
            .get(&api.physical_id)
            .unwrap()
            .contains_key("src"));
        assert_eq!(ds.physical_id, format!("{}|src", api.physical_id));
        assert!(data
            .resolvers
            .get(&api.physical_id)
            .unwrap()
            .contains_key("Query::getX"));
        assert!(res.physical_id.ends_with("|Query|getX"));
    }

    #[test]
    fn timestream_database_and_table_write_through() {
        let prov = make_provisioner();
        let db = prov
            .create_resource(&make_resource(
                "AWS::Timestream::Database",
                "Db",
                serde_json::json!({"DatabaseName": "metrics"}),
            ))
            .expect("db provisions");
        assert_eq!(db.physical_id, "metrics");
        let table = prov
            .create_resource(&make_resource(
                "AWS::Timestream::Table",
                "T",
                serde_json::json!({"DatabaseName": "metrics", "TableName": "cpu"}),
            ))
            .expect("table provisions");
        assert_eq!(table.physical_id, "metrics|cpu");
        let g = prov.timestream_state.read();
        let data = g.get("123456789012").unwrap();
        assert!(data.databases.contains_key("metrics"));
        assert_eq!(data.databases.get("metrics").unwrap().table_count, 1);
        let key = fakecloud_timestream::shared::table_key("metrics", "cpu");
        assert!(data.tables.contains_key(&key));
    }

    // Fix 1: UpdateStack changing a property on a type that has a create/delete
    // provisioner but no dedicated `update_*` arm must re-provision so the
    // service's stored resource reflects the change -- and must return a
    // resource (not `None`) so the driver records a ResourceChange -- instead
    // of silently reporting UPDATE_COMPLETE while applying nothing.
    #[test]
    fn update_reprovisions_type_without_update_arm() {
        let prov = make_provisioner();
        let created = prov
            .create_resource(&make_resource(
                "AWS::Timestream::Database",
                "Db",
                serde_json::json!({
                    "DatabaseName": "metrics",
                    "KmsKeyId": "arn:aws:kms:us-east-1:123456789012:key/old"
                }),
            ))
            .expect("db provisions");
        // Sanity: stored with the old KMS key.
        {
            let g = prov.timestream_state.read();
            let data = g.get("123456789012").unwrap();
            assert_eq!(
                data.databases.get("metrics").unwrap().kms_key_id.as_deref(),
                Some("arn:aws:kms:us-east-1:123456789012:key/old")
            );
        }

        // Change the KmsKeyId. Timestream::Database has no dedicated update arm.
        let new_def = make_resource(
            "AWS::Timestream::Database",
            "Db",
            serde_json::json!({
                "DatabaseName": "metrics",
                "KmsKeyId": "arn:aws:kms:us-east-1:123456789012:key/new"
            }),
        );
        let updated = prov
            .update_resource(&created, &new_def)
            .expect("update ok")
            .expect("update returns a resource (not None) so a ResourceChange is recorded");
        // Name-keyed service: physical id is preserved (in-place-style update).
        assert_eq!(updated.physical_id, "metrics");
        assert_eq!(updated.status, "UPDATE_COMPLETE");

        // The stored resource now reflects the new property -- not a no-op.
        let g = prov.timestream_state.read();
        let data = g.get("123456789012").unwrap();
        assert_eq!(
            data.databases.get("metrics").unwrap().kms_key_id.as_deref(),
            Some("arn:aws:kms:us-east-1:123456789012:key/new")
        );
    }

    #[test]
    fn mwaa_environment_writes_through() {
        let prov = make_provisioner();
        let r = prov
            .create_resource(&make_resource(
                "AWS::MWAA::Environment",
                "E",
                serde_json::json!({
                    "Name": "airflow",
                    "ExecutionRoleArn": "arn:aws:iam::123456789012:role/mwaa",
                    "SourceBucketArn": "arn:aws:s3:::dags",
                    "DagS3Path": "dags"
                }),
            ))
            .expect("env provisions");
        assert_eq!(r.physical_id, "airflow");
        let g = prov.mwaa_state.read();
        let env = g
            .get("123456789012")
            .unwrap()
            .environments
            .get("airflow")
            .expect("env in store");
        assert_eq!(env["Name"], "airflow");
        assert_eq!(
            env["ExecutionRoleArn"],
            "arn:aws:iam::123456789012:role/mwaa"
        );
        assert_eq!(env["Arn"], attr(&r, "Arn"));
    }

    #[test]
    fn amplify_app_writes_through() {
        let prov = make_provisioner();
        let r = prov
            .create_resource(&make_resource(
                "AWS::Amplify::App",
                "A",
                serde_json::json!({"Name": "web", "Repository": "https://git/x"}),
            ))
            .expect("app provisions");
        let g = prov.amplify_state.read();
        let rec = g
            .get("123456789012")
            .unwrap()
            .apps
            .get(&r.physical_id)
            .expect("app in store");
        assert_eq!(rec.app["name"], "web");
        assert_eq!(rec.app["appId"], r.physical_id);
        assert_eq!(attr(&r, "AppName"), "web");
        assert!(!attr(&r, "DefaultDomain").is_empty());
    }

    #[test]
    fn appconfig_application_environment_profile_write_through() {
        let prov = make_provisioner();
        let app = prov
            .create_resource(&make_resource(
                "AWS::AppConfig::Application",
                "App",
                serde_json::json!({"Name": "svc"}),
            ))
            .expect("app provisions");
        let app_id = app.physical_id.clone();
        let env = prov
            .create_resource(&make_resource(
                "AWS::AppConfig::Environment",
                "Env",
                serde_json::json!({"ApplicationId": app_id, "Name": "prod"}),
            ))
            .expect("env provisions");
        let prof = prov
            .create_resource(&make_resource(
                "AWS::AppConfig::ConfigurationProfile",
                "Prof",
                serde_json::json!({
                    "ApplicationId": app.physical_id, "Name": "cfg",
                    "LocationUri": "hosted"
                }),
            ))
            .expect("profile provisions");
        let g = prov.appconfig_state.read();
        let st = g.get("123456789012").unwrap();
        let a = st.applications.get(&app.physical_id).expect("app in store");
        assert_eq!(a.name, "svc");
        assert_eq!(a.environments.len(), 1);
        assert_eq!(a.profiles.len(), 1);
        assert!(env
            .physical_id
            .starts_with(&format!("{}|", app.physical_id)));
        assert!(prof
            .physical_id
            .starts_with(&format!("{}|", app.physical_id)));
        let env_id = env.physical_id.split('|').nth(1).unwrap();
        assert_eq!(a.environments.get(env_id).unwrap().name, "prod");
    }

    #[test]
    fn unnamed_resources_get_generated_names_that_updates_keep() {
        let prov = make_provisioner();

        let repo = prov
            .create_resource(&make_resource(
                "AWS::CodeCommit::Repository",
                "Repo",
                serde_json::json!({}),
            ))
            .expect("create repository");
        assert!(
            repo.physical_id.starts_with("test-Repo-"),
            "{}",
            repo.physical_id
        );
        let updated = prov
            .update_resource(
                &repo,
                &make_resource(
                    "AWS::CodeCommit::Repository",
                    "Repo",
                    serde_json::json!({"RepositoryDescription": "now described"}),
                ),
            )
            .expect("update succeeds")
            .expect("repository is updatable");
        assert_eq!(updated.physical_id, repo.physical_id);

        let alarm_props = |threshold: u32| {
            serde_json::json!({
                "ComparisonOperator": "GreaterThanThreshold",
                "EvaluationPeriods": 1,
                "MetricName": "CPUUtilization",
                "Namespace": "AWS/EC2",
                "Period": 60,
                "Statistic": "Average",
                "Threshold": threshold
            })
        };
        let alarm = prov
            .create_resource(&make_resource(
                "AWS::CloudWatch::Alarm",
                "HighCpu",
                alarm_props(80),
            ))
            .expect("create alarm");
        assert!(
            alarm.physical_id.starts_with("test-HighCpu-"),
            "{}",
            alarm.physical_id
        );
        // An alarm without AlarmName is not renamed (and so not a replacement)
        // by an update that still leaves it out.
        let updated = prov
            .update_resource(
                &alarm,
                &make_resource("AWS::CloudWatch::Alarm", "HighCpu", alarm_props(90)),
            )
            .expect("update does not require replacement")
            .expect("alarm is updatable");
        assert_eq!(updated.physical_id, alarm.physical_id);
    }

    /// A handler answering at its `ResponseURL`, as the recorded one did.
    struct Answering {
        answer: serde_json::Value,
        responses: Arc<CustomResponses>,
        requests: Arc<parking_lot::Mutex<Vec<serde_json::Value>>>,
    }

    impl fakecloud_core::delivery::LambdaDelivery for Answering {
        fn invoke_lambda(
            &self,
            _function_arn: &str,
            payload: &str,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<fakecloud_core::delivery::LambdaInvocationOutput, String>,
                    > + Send,
            >,
        > {
            let request: serde_json::Value = serde_json::from_str(payload).unwrap();
            self.responses.accept(
                request["RequestId"].as_str().unwrap(),
                self.answer.to_string().as_bytes(),
            );
            self.requests.lock().push(request);
            Box::pin(async {
                Ok(fakecloud_core::delivery::LambdaInvocationOutput::success(
                    Vec::new(),
                ))
            })
        }

        /// CloudFormation invokes custom resources asynchronously; the
        /// handler answers at its ResponseURL before the call returns.
        fn invoke_lambda_async(&self, _function_arn: &str, payload: &str) -> Result<(), String> {
            let request: serde_json::Value = serde_json::from_str(payload).unwrap();
            // A null answer models a handler that never answers.
            if !self.answer.is_null() {
                self.responses.accept(
                    request["RequestId"].as_str().unwrap(),
                    self.answer.to_string().as_bytes(),
                );
            }
            self.requests.lock().push(request);
            Ok(())
        }
    }

    /// Lambda accepts the event, then discards it without running the
    /// handler.
    struct Unrunnable;

    impl fakecloud_core::delivery::LambdaDelivery for Unrunnable {
        fn invoke_lambda(
            &self,
            _function_arn: &str,
            _payload: &str,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<fakecloud_core::delivery::LambdaInvocationOutput, String>,
                    > + Send,
            >,
        > {
            Box::pin(async { Err("unused".to_string()) })
        }

        fn invoke_lambda_async_observed(
            &self,
            _function_arn: &str,
            _payload: &str,
            on_unrunnable: fakecloud_core::delivery::AsyncUnrunnableHook,
        ) -> Result<(), String> {
            std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(50));
                on_unrunnable("unsupported runtime: python0.1".to_string());
            });
            Ok(())
        }
    }

    /// A handler Lambda cannot run fails the resource with that error at
    /// once instead of after its (hour-long) ServiceTimeout.
    #[test]
    fn a_handler_lambda_cannot_run_fails_without_waiting_out_the_timeout() {
        let mut prov = make_provisioner();
        prov.delivery = Arc::new(
            fakecloud_core::delivery::DeliveryBus::new().with_lambda(Arc::new(Unrunnable)),
        );
        let started = std::time::Instant::now();
        let reason = prov.create_resource(&custom_definition()).unwrap_err();
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
        assert_eq!(
            reason,
            "Lambda invocation failed: unsupported runtime: python0.1"
        );
    }

    fn answering(
        answer: serde_json::Value,
    ) -> (
        ResourceProvisioner,
        Arc<parking_lot::Mutex<Vec<serde_json::Value>>>,
    ) {
        let mut prov = make_provisioner();
        let requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
        prov.delivery = Arc::new(fakecloud_core::delivery::DeliveryBus::new().with_lambda(
            Arc::new(Answering {
                answer,
                responses: prov.custom_responses.clone(),
                requests: requests.clone(),
            }),
        ));
        (prov, requests)
    }

    fn custom_definition() -> ResourceDefinition {
        make_resource(
            "Custom::Thing",
            "Thing",
            serde_json::json!({"ServiceToken": "arn:aws:lambda:us-east-1:1:function:f"}),
        )
    }

    #[test]
    fn a_custom_resource_takes_its_id_and_data_from_the_handler() {
        let (prov, requests) = answering(serde_json::json!({
            "Status": "SUCCESS",
            "PhysicalResourceId": "phys-1",
            "Data": {"X": "y", "N": 5}
        }));
        let created = prov.create_resource(&custom_definition()).unwrap();
        assert_eq!(created.physical_id, "phys-1");
        assert_eq!(created.attributes["X"], "y");
        assert_eq!(created.attributes["N"], "5");
        let requests = requests.lock();
        assert_eq!(requests[0]["RequestType"], "Create");
        let url = requests[0]["ResponseURL"].as_str().unwrap();
        assert!(
            url.ends_with(&format!(
                "/_fakecloud/cloudformation/custom-resource-response/{}",
                requests[0]["RequestId"].as_str().unwrap()
            )),
            "{url}"
        );
    }

    /// A handler that never answers fails the resource once its
    /// `ServiceTimeout` passes, with CloudFormation's recorded reason
    /// (`cloudformation.custom_resource_no_response` in
    /// fakecloud-lambda/tests/fixtures/function-errors/aws-recordings.json).
    #[test]
    fn a_silent_handler_fails_after_its_service_timeout() {
        let (prov, requests) = answering(serde_json::Value::Null);
        let resource = make_resource(
            "Custom::Thing",
            "Thing",
            serde_json::json!({
                "ServiceToken": "arn:aws:lambda:us-east-1:1:function:f",
                "ServiceTimeout": "1"
            }),
        );
        let started = std::time::Instant::now();
        let reason = prov.create_resource(&resource).unwrap_err();
        assert!(started.elapsed() >= std::time::Duration::from_secs(1));
        let request_id = requests.lock()[0]["RequestId"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(reason, custom_no_response_reason(&request_id));
        assert!(reason.starts_with(
            "CloudFormation did not receive a response from your Custom Resource. Please check your logs for requestId ["
        ));
    }

    #[test]
    fn custom_service_timeout_reads_the_property() {
        let ev =
            |v: serde_json::Value| serde_json::json!({"ResourceProperties": {"ServiceTimeout": v}});
        assert_eq!(
            custom_service_timeout(&ev(serde_json::json!("5"))).as_secs(),
            5
        );
        assert_eq!(
            custom_service_timeout(&ev(serde_json::json!(90))).as_secs(),
            90
        );
        assert_eq!(
            custom_service_timeout(&ev(serde_json::json!("9999"))).as_secs(),
            3600
        );
        assert_eq!(
            custom_service_timeout(&serde_json::json!({})).as_secs(),
            3600
        );
    }

    #[test]
    fn a_handlers_failed_answer_is_the_resources_failure() {
        let (prov, requests) = answering(serde_json::json!({
            "Status": "FAILED",
            "Reason": "handler said no",
            "PhysicalResourceId": "phys-1"
        }));
        let reason = prov.create_resource(&custom_definition()).unwrap_err();
        let request_id = requests.lock()[0]["RequestId"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(
            reason,
            format!(
                "Received response status [FAILED] from custom resource. Message returned: handler said no (RequestId: {request_id})"
            )
        );
        assert_eq!(prov.take_custom_failure("Thing").as_deref(), Some("phys-1"));
    }

    /// Multi-pass provisioning retries what might resolve later, but a handler has
    /// already answered: it must not hear a second Create.
    #[test]
    fn provisioning_does_not_ask_a_handler_twice() {
        let (prov, requests) = answering(serde_json::json!({
            "Status": "FAILED",
            "Reason": "no",
            "PhysicalResourceId": "phys-1"
        }));
        let def = custom_definition();
        let body = serde_json::json!({"Resources": {"Thing": {
            "Type": "Custom::Thing",
            "Properties": def.properties
        }}})
        .to_string();
        let failure = crate::service::provision_stack_resources(
            &prov,
            std::slice::from_ref(&def),
            &body,
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .unwrap_err();
        assert_eq!(requests.lock().len(), 1);
        assert_eq!(failure.logical_id, "Thing");
        assert_eq!(failure.failed.physical_id, "phys-1");
        assert_eq!(
            failure.failed.service_token.as_deref(),
            Some("arn:aws:lambda:us-east-1:1:function:f")
        );
    }

    #[test]
    fn a_handler_answering_nothing_or_an_unknown_request_changes_nothing() {
        let responses = CustomResponses::default();
        responses.accept("nobody-waits", br#"{"Status":"FAILED"}"#);
        assert!(responses.take("nobody-waits").is_none());
        responses.expect("r");
        assert!(responses.take("r").is_none());
        responses.expect("garbled");
        responses.accept("garbled", b"not json");
        assert!(responses.take("garbled").is_none());
    }

    #[test]
    fn a_resource_created_twice_never_reuses_a_name() {
        let prov = make_provisioner();
        let def = make_resource("AWS::SQS::Queue", "Jobs", serde_json::json!({}));
        let first = prov.create_resource(&def).expect("first queue");
        // A replacement recreates the resource in the same stack.
        let second = prov.create_resource(&def).expect("replacement queue");
        assert_ne!(first.physical_id, second.physical_id);
    }

    #[test]
    fn a_reprovisioned_unnamed_resource_keeps_its_name() {
        let prov = make_provisioner();
        let subnets: Vec<String> = fakecloud_ec2::vpc_lookup::default_vpc_subnets(
            &prov.ec2_state,
            &prov.account_id,
            &prov.region,
        )
        .into_iter()
        .map(|s| s.subnet_id)
        .collect();
        // No dedicated update arm: an update re-provisions the resource.
        let group = prov
            .create_resource(&make_resource(
                "AWS::RDS::DBSubnetGroup",
                "Subnets",
                serde_json::json!({
                    "DBSubnetGroupDescription": "first",
                    "SubnetIds": [subnets[0], subnets[1]]
                }),
            ))
            .expect("create subnet group");
        assert!(
            group.physical_id.starts_with("test-subnets-"),
            "{}",
            group.physical_id
        );
        let updated = prov
            .update_resource(
                &group,
                &make_resource(
                    "AWS::RDS::DBSubnetGroup",
                    "Subnets",
                    serde_json::json!({
                        "DBSubnetGroupDescription": "second",
                        "SubnetIds": [subnets[0], subnets[1]]
                    }),
                ),
            )
            .expect("update succeeds")
            .expect("subnet group is updatable");
        assert_eq!(updated.physical_id, group.physical_id);

        // A resource created before names were generated keeps its
        // logical-id name the same way.
        let legacy = StackResource {
            physical_id: "Subnets".to_string(),
            ..group.clone()
        };
        assert_eq!(prov.existing_name(&legacy).as_deref(), Some("Subnets"));
    }

    #[test]
    fn task_definition_roles_run_the_register_task_definition_checks() {
        let prov = make_provisioner();
        let untrusted = prov
            .create_resource(&make_resource(
                "AWS::IAM::Role",
                "Untrusted",
                serde_json::json!({
                    "RoleName": "untrusted-task-role",
                    "AssumeRolePolicyDocument": {"Version": "2012-10-17", "Statement": []}
                }),
            ))
            .unwrap();
        let def = |props: serde_json::Value| {
            let mut p = serde_json::json!({
                "ContainerDefinitions": [{"Name": "app", "Image": "nginx", "Memory": 256}]
            });
            p.as_object_mut()
                .unwrap()
                .extend(props.as_object().unwrap().clone());
            make_resource("AWS::ECS::TaskDefinition", "Task", p)
        };
        for key in ["TaskRoleArn", "ExecutionRoleArn"] {
            let err = prov
                .create_resource(&def(serde_json::json!({ key: untrusted.physical_id })))
                .unwrap_err();
            assert!(
                err.contains("ClientException")
                    && err.contains("ECS was unable to assume the role"),
                "{key}: {err}"
            );
        }

        // Another account's role: accepted with IAM enforcement off (the
        // default), refused like AWS with it on.
        let foreign =
            serde_json::json!({"TaskRoleArn": "arn:aws:iam::999999999999:role/elsewhere"});
        prov.create_resource(&def(foreign.clone()))
            .expect("default mode accepts another account's role");
        let mut enforcing = make_provisioner();
        enforcing.iam_mode = fakecloud_core::auth::IamMode::Strict;
        let err = enforcing.create_resource(&def(foreign)).unwrap_err();
        assert!(err.contains("ClientException"), "{err}");
    }

    #[test]
    fn an_unnamed_task_definition_update_registers_the_next_revision() {
        let prov = make_provisioner();
        let def = |image: &str| {
            make_resource(
                "AWS::ECS::TaskDefinition",
                "Task",
                serde_json::json!({
                    "ContainerDefinitions": [{"Name": "app", "Image": image, "Memory": 256}]
                }),
            )
        };
        let first = prov.create_resource(&def("nginx:1")).expect("register");
        let updated = prov
            .update_resource(&first, &def("nginx:2"))
            .expect("update succeeds")
            .expect("task definitions are updatable");
        let family = |arn: &str| {
            arn.rsplit('/')
                .next()
                .and_then(|f| f.rsplit_once(':'))
                .map(|(family, rev)| (family.to_string(), rev.to_string()))
                .unwrap()
        };
        let (family_1, rev_1) = family(&first.physical_id);
        let (family_2, rev_2) = family(&updated.physical_id);
        assert!(family_1.starts_with("test-Task-"), "{family_1}");
        assert_eq!(family_1, family_2);
        assert_eq!(rev_1, "1");
        assert_eq!(rev_2, "2");
    }

    #[test]
    fn unnamed_fifo_topics_and_queues_keep_the_fifo_ending() {
        let prov = make_provisioner();
        let topic = prov
            .create_resource(&make_resource(
                "AWS::SNS::Topic",
                "Orders",
                serde_json::json!({"FifoTopic": true}),
            ))
            .expect("create FIFO topic");
        assert!(
            topic.physical_id.ends_with(".fifo"),
            "{}",
            topic.physical_id
        );
        let queue = prov
            .create_resource(&make_resource(
                "AWS::SQS::Queue",
                "Orders",
                serde_json::json!({"FifoQueue": true}),
            ))
            .expect("create FIFO queue");
        assert!(
            queue.physical_id.ends_with(".fifo"),
            "{}",
            queue.physical_id
        );
        // A long stack name truncates a FIFO name, and it is still recovered.
        let mut long = make_provisioner();
        long.stack_id = format!(
            "arn:aws:cloudformation:us-east-1:123456789012:stack/{}/0000",
            "s".repeat(90)
        );
        let long_queue = long
            .create_resource(&make_resource(
                "AWS::SQS::Queue",
                "Orders",
                serde_json::json!({"FifoQueue": true}),
            ))
            .expect("create truncated FIFO queue");
        let name = long_queue.physical_id.rsplit('/').next().unwrap();
        assert_eq!(name.len(), 80, "{name}");
        assert_eq!(
            long.existing_name(&long_queue)
                .map(|n| format!("{n}.fifo"))
                .as_deref(),
            Some(name)
        );
        assert_eq!(
            prov.with_existing_name(&queue, || prov.physical_name_ending(
                &make_resource("AWS::SQS::Queue", "Orders", serde_json::json!({})),
                ".fifo"
            )),
            queue.physical_id.rsplit('/').next().unwrap()
        );
    }
}

#[cfg(test)]
mod resource_property_tests {
    use super::stringify_resource_properties;

    #[test]
    fn scalars_arrive_as_strings_like_cloudformation_sends_them() {
        let props = serde_json::json!({"Prune": true, "Retries": 3, "Name": "site"});
        let out = stringify_resource_properties(&props);
        assert_eq!(out["Prune"], "true");
        assert_eq!(out["Retries"], "3");
        assert_eq!(out["Name"], "site");
    }

    #[test]
    fn lists_and_maps_keep_their_shape() {
        let props = serde_json::json!({
            "SourceObjectKeys": ["a.zip", "b.zip"],
            "Nested": {"Enabled": false, "Count": 2},
            "Flags": [true, 1]
        });
        let out = stringify_resource_properties(&props);
        assert_eq!(
            out["SourceObjectKeys"],
            serde_json::json!(["a.zip", "b.zip"])
        );
        assert_eq!(out["Nested"]["Enabled"], "false");
        assert_eq!(out["Nested"]["Count"], "2");
        assert_eq!(out["Flags"], serde_json::json!(["true", "1"]));
    }

    #[test]
    fn null_is_left_alone() {
        // CloudFormation has no string form to invent for it.
        let out = stringify_resource_properties(&serde_json::json!({"Absent": null}));
        assert!(out["Absent"].is_null());
    }

    #[test]
    fn a_float_keeps_its_value() {
        let out = stringify_resource_properties(&serde_json::json!({"Ratio": 1.5}));
        assert_eq!(out["Ratio"], "1.5");
    }
}
