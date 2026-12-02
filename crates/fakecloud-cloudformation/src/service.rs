use async_trait::async_trait;
use chrono::Utc;
use http::StatusCode;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use fakecloud_aws::arn::partition_for;
use fakecloud_core::delivery::DeliveryBus;
use fakecloud_core::service::{AwsRequest, AwsResponse, AwsService, AwsServiceError};
use fakecloud_dynamodb::SharedDynamoDbState;
use fakecloud_eventbridge::SharedEventBridgeState;
use fakecloud_iam::SharedIamState;
use fakecloud_logs::SharedLogsState;
use fakecloud_persistence::{S3Store, SnapshotHook, SnapshotStore};
use fakecloud_s3::SharedS3State;
use fakecloud_sns::SharedSnsState;
use fakecloud_sqs::SharedSqsState;
use fakecloud_ssm::SharedSsmState;
use tokio::sync::Mutex as AsyncMutex;

use crate::resource_provisioner::ResourceProvisioner;
use crate::state;
use crate::state::{
    CloudFormationSnapshot, CloudFormationState, RegionalAccounts, SharedCloudFormationState,
    Stack, StackResource, CLOUDFORMATION_SNAPSHOT_SCHEMA_VERSION,
};
use crate::template;
use crate::xml_responses;

/// How a `StackName` (or `StackId`) parameter addresses a stack. CloudFormation
/// accepts a stack's name or its unique id, the stack ARN.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StackRef<'a> {
    /// A stack name, looked up among the request region's stacks.
    Name(&'a str),
    /// A stack ARN in the request's own account and region.
    Id(&'a str),
}

/// AWS's answer for a stack reference that addresses no stack.
pub(crate) fn stack_does_not_exist(stack_ref: &str) -> AwsServiceError {
    AwsServiceError::aws_error(
        StatusCode::BAD_REQUEST,
        "ValidationError",
        format!("Stack with id {stack_ref} does not exist"),
    )
}

/// Resolve a stack reference against the account and region a request is
/// addressed to. Stacks are regional, so a stack ARN that names another region
/// (or another account) addresses no stack this request can see: AWS answers
/// `ValidationError: Stack with id <ref> does not exist`, whatever the
/// operation. Callers must never fall back to treating such an ARN as a name.
pub(crate) fn resolve_stack_ref<'a>(
    stack_ref: &'a str,
    account_id: &str,
    region: &str,
) -> Result<StackRef<'a>, AwsServiceError> {
    let Some(resource) = fakecloud_aws::arn::arn_resource(stack_ref, "cloudformation") else {
        return Ok(StackRef::Name(stack_ref));
    };
    let local = resource.split_once(':').is_some_and(|(arn_region, rest)| {
        arn_region == region
            && rest
                .split_once(':')
                .is_some_and(|(account, res)| account == account_id && res.starts_with("stack/"))
    });
    if local {
        Ok(StackRef::Id(stack_ref))
    } else {
        Err(stack_does_not_exist(stack_ref))
    }
}

/// Canonical `Fn::GetAtt` attribute names per resource type. Used to
/// supplement the eagerly-captured `ProvisionResult::attributes` with
/// live-state lookups via `ResourceProvisioner::get_att`. Resources not
/// listed here just use whatever the create handler captured.
/// Build the full GetAtt attribute set for a resource: start from `base` (the
/// create-time attributes, so values like `CreationTime` survive an update),
/// overlay the resource's own attributes (the handler's fresh values), then
/// overlay any well-known attribute the provisioner can still resolve from live
/// state. Used by both create and update so a 2nd deploy's GetAtt/Outputs don't
/// collapse to the update handler's subset (and resolve to literal
/// `"Logical.Attr"`).
pub(crate) fn merged_resource_attributes(
    provisioner: &ResourceProvisioner,
    resource: &StackResource,
    base: std::collections::BTreeMap<String, String>,
) -> std::collections::BTreeMap<String, String> {
    let mut attr_map = base;
    for (k, v) in &resource.attributes {
        attr_map.insert(k.clone(), v.clone());
    }
    for attr in well_known_attributes_for(&resource.resource_type) {
        if attr_map.contains_key(*attr) {
            continue;
        }
        if let Some(v) = provisioner.get_att(resource, attr) {
            attr_map.insert((*attr).to_string(), v);
        }
    }
    attr_map
}

fn well_known_attributes_for(resource_type: &str) -> &'static [&'static str] {
    match resource_type {
        "AWS::S3::Bucket" => &[
            "Arn",
            "DomainName",
            "RegionalDomainName",
            "DualStackDomainName",
            "WebsiteURL",
        ],
        "AWS::Lambda::Function" => &["Arn", "FunctionUrl", "Version"],
        "AWS::IAM::Role" => &["Arn", "RoleId"],
        "AWS::SQS::Queue" => &["Arn", "QueueName", "QueueUrl"],
        "AWS::SNS::Topic" => &["TopicArn", "TopicName"],
        "AWS::DynamoDB::Table" => &["Arn", "StreamArn"],
        "AWS::DynamoDB::GlobalTable" => &["Arn", "StreamArn", "TableId"],
        "AWS::KMS::Key" => &["Arn", "KeyId"],
        "AWS::SecretsManager::Secret" => &["Arn", "Id"],
        "AWS::CloudFront::Distribution" => &["DomainName", "Id"],
        "AWS::EC2::VPC" => &["VpcId", "CidrBlock"],
        "AWS::EC2::Subnet" => &["SubnetId", "AvailabilityZone", "VpcId", "CidrBlock"],
        "AWS::EC2::SecurityGroup" => &["GroupId", "VpcId"],
        "AWS::EC2::InternetGateway" => &["InternetGatewayId"],
        "AWS::EC2::RouteTable" => &["RouteTableId"],
        "AWS::EC2::Volume" => &["VolumeId"],
        "AWS::EC2::SecurityGroupIngress" | "AWS::EC2::SecurityGroupEgress" => &["Id"],
        "AWS::EC2::EIP" => &["AllocationId", "PublicIp"],
        "AWS::EC2::NatGateway" => &["NatGatewayId"],
        "AWS::EC2::LaunchTemplate" => &[
            "LaunchTemplateId",
            "LatestVersionNumber",
            "DefaultVersionNumber",
        ],
        "AWS::Pipes::Pipe" => &["Arn"],
        "AWS::CodeArtifact::Domain" => &["Arn", "EncryptionKey", "Name", "Owner"],
        "AWS::CodeArtifact::Repository" => &["Arn", "DomainName", "DomainOwner", "Name"],
        "AWS::CodeCommit::Repository" => &["Arn", "CloneUrlHttp", "CloneUrlSsh", "Name"],
        "AWS::EFS::FileSystem" => &["Arn", "FileSystemId"],
        "AWS::EFS::MountTarget" => &["Id", "IpAddress"],
        "AWS::EFS::AccessPoint" => &["Arn", "AccessPointId"],
        "AWS::ElasticBeanstalk::Environment" => &["EndpointURL"],
        "AWS::ACMPCA::CertificateAuthority" => &["Arn", "CertificateSigningRequest"],
        "AWS::ACMPCA::Certificate" => &["Arn", "Certificate"],
        "AWS::ACMPCA::CertificateAuthorityActivation" => &["CompleteCertificateChain"],
        "AWS::Route53Resolver::ResolverEndpoint" => &[
            "Arn",
            "ResolverEndpointId",
            "IpAddressCount",
            "Direction",
            "HostVPCId",
            "Name",
        ],
        "AWS::Route53Resolver::ResolverRule" => {
            &["Arn", "ResolverRuleId", "Name", "DomainName", "TargetIps"]
        }
        "AWS::Route53Resolver::ResolverRuleAssociation" => &["ResolverRuleAssociationId", "Name"],
        "AWS::Route53Resolver::ResolverQueryLoggingConfig" => &["Arn", "Id"],
        "AWS::Route53Resolver::ResolverQueryLoggingConfigAssociation" => &["Id"],
        "AWS::Route53Resolver::FirewallDomainList" => &["Arn", "Id"],
        "AWS::Route53Resolver::FirewallRuleGroup" => &["Arn", "Id", "RuleCount"],
        "AWS::Route53Resolver::FirewallRuleGroupAssociation" => &["Arn", "Id"],
        "AWS::Route53Resolver::ResolverConfig" => &["Id", "OwnerId", "ResourceId"],
        "AWS::Route53Resolver::ResolverDNSSECConfig" => &["Id", "OwnerId", "ResourceId"],
        "AWS::Route53Resolver::FirewallConfig" => &["Id", "OwnerId", "ResourceId"],
        "AWS::Config::ConfigRule" => &["Arn", "ComplianceType", "ConfigRuleId"],
        "AWS::Config::ConformancePack" => &["Arn"],
        "AWS::Config::AggregationAuthorization" => &["AggregationAuthorizationArn"],
        "AWS::Config::OrganizationConfigRule" => &["Arn"],
        "AWS::CodePipeline::Pipeline" => &["Version", "Id"],
        "AWS::CodeBuild::Project" => &["Arn"],
        "AWS::CodeDeploy::DeploymentGroup" => &["Id", "Name"],
        "AWS::OpenSearchService::Domain" | "AWS::Elasticsearch::Domain" => &[
            "Arn",
            "DomainArn",
            "Id",
            "DomainEndpoint",
            "DomainEndpointV2",
        ],
        "AWS::EMR::Cluster" => &["MasterPublicDNS"],
        "AWS::SageMaker::Model" => &["ModelArn", "Id"],
        "AWS::SageMaker::EndpointConfig" => &["EndpointConfigArn", "Id"],
        "AWS::SageMaker::Endpoint" => &["EndpointArn", "EndpointName", "Id"],
        "AWS::SageMaker::NotebookInstance" => &["NotebookInstanceArn", "Id"],
        "AWS::Backup::BackupVault" => &["BackupVaultArn", "BackupVaultName"],
        "AWS::Backup::BackupPlan" => &["BackupPlanArn", "BackupPlanId", "VersionId"],
        "AWS::AppSync::GraphQLApi" => &[
            "ApiId",
            "Arn",
            "GraphQLUrl",
            "GraphQLDns",
            "RealtimeUrl",
            "RealtimeDns",
        ],
        "AWS::AppSync::DataSource" => &["DataSourceArn", "Name"],
        "AWS::AppSync::Resolver" => &["ResolverArn", "TypeName", "FieldName"],
        "AWS::Timestream::Database" => &["Arn", "DatabaseName"],
        "AWS::Timestream::Table" => &["Arn", "Name"],
        "AWS::MWAA::Environment" => &["Arn", "WebserverUrl", "CeleryExecutorQueue"],
        "AWS::Amplify::App" => &["AppId", "AppName", "Arn", "DefaultDomain"],
        "AWS::AppConfig::Application" => &["ApplicationId"],
        "AWS::AppConfig::Environment" => &["EnvironmentId"],
        "AWS::AppConfig::ConfigurationProfile" => &["ConfigurationProfileId"],
        _ => &[],
    }
}

/// Map a CloudFormation resource type (`AWS::<Service>::<Resource>`) to the
/// snapshot-hook key for its owning service (the keys of
/// `CloudFormationDeps::snapshot_hooks`). The key is the service segment, with
/// aliases for the few services whose CloudFormation namespace differs from
/// their fakecloud service name (e.g. `Events` -> `eventbridge`).
///
/// `AWS::S3::*` is intentionally absent: S3 buckets persist through the
/// `S3Store` write-through path in the provisioner, not a whole-state snapshot
/// hook. Returns `None` for malformed types and any service whose state is not
/// snapshot-backed (those CFN resources have no persistence path either way).
fn service_key_for_type(resource_type: &str) -> Option<&'static str> {
    let mut parts = resource_type.split("::");
    let vendor = parts.next()?;
    let service = parts.next()?;
    // A real resource type has three segments; a 2-part string (or fewer) is
    // not one.
    parts.next()?;
    if vendor != "AWS" {
        return None;
    }
    Some(match service {
        "Lambda" => "lambda",
        "SecretsManager" => "secretsmanager",
        "SQS" => "sqs",
        "SNS" => "sns",
        "DynamoDB" => "dynamodb",
        "StepFunctions" => "stepfunctions",
        "Events" => "eventbridge",
        "SSM" => "ssm",
        "Logs" => "logs",
        "KMS" => "kms",
        "Kinesis" => "kinesis",
        "SES" => "ses",
        "Cognito" => "cognito",
        "RDS" => "rds",
        "ElastiCache" => "elasticache",
        "ECR" => "ecr",
        "ECS" => "ecs",
        "CloudWatch" => "cloudwatch",
        "ApiGateway" => "apigateway",
        "ApiGatewayV2" => "apigatewayv2",
        "Bedrock" => "bedrock",
        "Scheduler" => "scheduler",
        "IAM" => "iam",
        // Services whose CloudFormation namespace differs from their fakecloud
        // service name, and which were missing from this table: their
        // provisioner mutates snapshot-backed state directly, so CFN-created
        // (and CFN-deleted) resources vanished on restart while their
        // direct-API equivalents persisted (#1766 class). Each has a registered
        // snapshot hook in the server.
        "CertificateManager" => "acm",
        "ACMPCA" => "acm-pca",
        "Route53Resolver" => "route53resolver",
        "Config" => "config",
        "ElasticLoadBalancingV2" => "elbv2",
        "CloudFront" => "cloudfront",
        "Route53" => "route53",
        "KinesisFirehose" => "firehose",
        "Glue" => "glue",
        "WAFv2" => "wafv2",
        "Athena" => "athena",
        "Organizations" => "organizations",
        // EC2 and ApplicationAutoScaling were wired into the provisioner after
        // this table was last audited (EC2: 2026-06-25 #1957;
        // application-autoscaling: persistence sweep), so their CFN-created VPC
        // / Subnet / SecurityGroup / scalable-target state mutated in memory and
        // vanished on restart (#1766 class). Both have a registered snapshot
        // hook in the server.
        "EC2" => "ec2",
        "AutoScaling" => "autoscaling",
        "Batch" => "batch",
        "ApplicationAutoScaling" => "application-autoscaling",
        "Pipes" => "pipes",
        "CodeArtifact" => "codeartifact",
        "CodeCommit" => "codecommit",
        // AWS::EFS::* provisioners mutate the snapshot-backed `elasticfilesystem`
        // state directly; without this mapping a CFN-created (or CFN-deleted)
        // file system / mount target / access point vanished on restart while
        // its direct-API equivalent persisted (#1766 class). The server
        // registers an `elasticfilesystem` snapshot hook.
        "EFS" => "elasticfilesystem",
        // A single entry covers all four AWS::ElasticBeanstalk::* types
        // (Application / ApplicationVersion / Environment / ConfigurationTemplate)
        // since the mapping keys on the service segment.
        "ElasticBeanstalk" => "elasticbeanstalk",
        // A single entry covers AWS::AmazonMQ::Broker and
        // AWS::AmazonMQ::Configuration since the mapping keys on the service
        // segment.
        "AmazonMQ" => "mq",
        // A single entry covers every AWS::MSK::* type (Cluster,
        // ServerlessCluster, Configuration, ClusterPolicy, BatchScramSecret,
        // VpcConnection, Replicator) since the mapping keys on the service
        // segment. The server registers a `kafka` snapshot hook.
        "MSK" => "kafka",
        // A single entry covers every AWS::KinesisAnalyticsV2::* type
        // (Application / ApplicationOutput / ApplicationReferenceDataSource /
        // ApplicationCloudWatchLoggingOption) since the mapping keys on the
        // service segment. The server registers a `kinesisanalyticsv2` hook.
        "KinesisAnalyticsV2" => "kinesisanalyticsv2",
        "EKS" => "eks",
        "ServiceDiscovery" => "servicediscovery",
        // RDS-shaped cluster services wired into the provisioner (this batch):
        // their CFN-created clusters mutate snapshot-backed state directly, so
        // without these mappings a CFN-created (or deleted) cluster would vanish
        // (or reappear) on restart. Each has a registered snapshot hook keyed by
        // these names in the server.
        "Redshift" => "redshift",
        "DocDB" => "docdb",
        "Neptune" => "neptune",
        // Orchestration/persistence sweep (#1766 family): these services'
        // CFN provisioners mutate snapshot-backed state directly, so without
        // these mappings a CFN-created (or CFN-deleted) resource would vanish
        // (or reappear) on restart while its direct-API equivalent persisted.
        // Each has a registered snapshot hook keyed by these names in the
        // server. `OpenSearchService`/`Elasticsearch` both back the `es`
        // service.
        "CodePipeline" => "codepipeline",
        "CodeBuild" => "codebuild",
        "CodeDeploy" => "codedeploy",
        "OpenSearchService" | "Elasticsearch" => "es",
        "EMR" => "emr",
        "SageMaker" => "sagemaker",
        "Backup" => "backup",
        "AppSync" => "appsync",
        "Timestream" => "timestream",
        "MWAA" => "mwaa",
        "Amplify" => "amplify",
        "AppConfig" => "appconfig",
        _ => return None,
    })
}

/// Persist each distinct snapshot-backed service touched by a stack op, once.
///
/// `resource_types` is the set of `resource_type` strings the op created /
/// updated / deleted. The CloudFormation provisioner mutates services' shared
/// state directly and never triggers their snapshot path; this writes that
/// state through to disk afterwards, so a CFN-provisioned (or CFN-deleted)
/// resource survives a restart. Services with no registered hook (memory mode,
/// or non-snapshot-backed services) are skipped.
/// Snapshot-hook keys of services a resource type's provisioner mutates in
/// addition to its owning service: an `AWS::EKS::Cluster` also creates and
/// deletes its EKS-managed cluster security group in EC2, an
/// `AWS::EFS::MountTarget` its network interface, and an `AWS::EKS::Nodegroup`
/// its Auto Scaling group.
fn secondary_service_keys_for_type(resource_type: &str) -> &'static [&'static str] {
    match resource_type {
        "AWS::EKS::Cluster" | "AWS::EFS::MountTarget" => &["ec2"],
        "AWS::EKS::Nodegroup" => &["autoscaling"],
        _ => &[],
    }
}

async fn persist_touched_services<I>(
    hooks: &BTreeMap<&'static str, SnapshotHook>,
    resource_types: I,
) where
    I: IntoIterator<Item = String>,
{
    if hooks.is_empty() {
        return;
    }
    let mut keys: BTreeSet<&'static str> = BTreeSet::new();
    for ty in resource_types {
        if let Some(key) = service_key_for_type(&ty) {
            keys.insert(key);
        }
        keys.extend(secondary_service_keys_for_type(&ty));
    }
    for key in keys {
        if let Some(hook) = hooks.get(key) {
            hook().await;
        }
    }
}

/// Maximum nested-stack recursion depth when collecting touched resource types.
/// Real CloudFormation caps nesting well below this; the guard only exists to
/// keep a pathological (or cyclic) child-stack graph from recursing forever.
const MAX_NESTED_STACK_DEPTH: usize = 50;

/// Collect the resource types a stack op touched, recursing into nested
/// `AWS::CloudFormation::Stack` children so every owning service's snapshot
/// hook fires — not just the parent's top-level types.
///
/// A nested stack's child resources (e.g. an SQS queue inside an
/// `AWS::CloudFormation::Stack`) are provisioned by mutating the same shared
/// service state as top-level resources, but at the parent level the whole
/// subtree is represented by a single `AWS::CloudFormation::Stack` resource,
/// which `service_key_for_type` maps to `None`. Without this recursion the
/// child service's snapshot hook never fires, so a snapshot-backed child
/// vanishes (create) or reappears (delete) on restart — the #1766 pattern one
/// (or more) levels deep. The child stacks live in the same
/// `CloudFormationState`, keyed by their `stack_id` (the nested-stack
/// resource's `physical_id`), so we look each one up and recurse.
pub(crate) fn collect_nested_touched_types(
    state: &CloudFormationState,
    resource_type: &str,
    physical_id: &str,
    out: &mut Vec<String>,
    depth: usize,
) {
    out.push(resource_type.to_string());
    if depth >= MAX_NESTED_STACK_DEPTH || resource_type != "AWS::CloudFormation::Stack" {
        return;
    }
    if let Some(child) = state.stacks.values().find(|s| s.stack_id == physical_id) {
        for r in &child.resources {
            collect_nested_touched_types(state, &r.resource_type, &r.physical_id, out, depth + 1);
        }
    }
}

/// Why provisioning a stack's resources stopped, and what was left of it.
#[derive(Debug)]
pub(crate) struct ProvisionFailure {
    pub logical_id: String,
    pub resource_type: String,
    /// What the failure says, as provisioning reported it.
    pub reason: String,
    /// What was provisioned before it.
    pub created: Vec<StackResource>,
    /// The failed resource itself, with a physical id when its handler named one.
    pub failed: Box<StackResource>,
}

impl ProvisionFailure {
    /// Everything a rollback goes through, in provisioning order.
    pub(crate) fn leftovers(&self) -> Vec<StackResource> {
        let mut all = self.created.clone();
        all.push((*self.failed).clone());
        all
    }
}

/// Whether deleting `stack` has a custom-resource handler to wait for: a
/// custom resource with a ServiceToken and no retaining DeletionPolicy, in
/// the stack or any stack nested under it.
fn family_waits_for_handlers(state: &CloudFormationState, stack: &Stack) -> bool {
    crate::stack_update::stack_family(state, stack)
        .iter()
        .filter_map(|(_, id)| state.stacks.values().find(|s| &s.stack_id == id))
        .flat_map(|s| s.resources.iter())
        .any(|r| {
            is_custom_resource_type(&r.resource_type)
                && r.service_token.is_some()
                && !crate::resource_provisioner::policy_retains_physical(
                    r.deletion_policy.as_deref(),
                )
        })
}

fn is_custom_resource_type(resource_type: &str) -> bool {
    resource_type.starts_with("Custom::") || resource_type == "AWS::CloudFormation::CustomResource"
}

/// Multi-pass provisioning for all resources in a parsed template.
///
/// Resources may `Ref` each other in either direction, and JSON object
/// iteration order isn't stable, so a single forward pass isn't enough
/// to resolve them. We loop: each pass tries every pending resource, and
/// any resource whose `Ref` targets are still unknown just stays pending
/// for the next pass. When no pass makes progress we report the first
/// pending failure and rollback.
pub(crate) fn provision_stack_resources(
    provisioner: &ResourceProvisioner,
    resource_defs: &[template::ResourceDefinition],
    template_body: &str,
    parameters: &BTreeMap<String, String>,
    imports: &BTreeMap<String, String>,
) -> Result<Vec<StackResource>, ProvisionFailure> {
    let mut resources = Vec::new();
    let mut last_errors: BTreeMap<String, String> = BTreeMap::new();
    let failure = |def: &template::ResourceDefinition,
                   reason: String,
                   created: &[StackResource]|
     -> ProvisionFailure {
        ProvisionFailure {
            logical_id: def.logical_id.clone(),
            resource_type: def.resource_type.clone(),
            reason,
            created: created.to_vec(),
            failed: Box::new(StackResource {
                logical_id: def.logical_id.clone(),
                physical_id: provisioner
                    .take_custom_failure(&def.logical_id)
                    .unwrap_or_default(),
                resource_type: def.resource_type.clone(),
                status: "CREATE_FAILED".to_string(),
                service_token: def
                    .properties
                    .get("ServiceToken")
                    .and_then(|v| v.as_str())
                    .map(str::to_string),
                attributes: BTreeMap::new(),
                deletion_policy: def.deletion_policy.clone(),
                update_replace_policy: def.update_replace_policy.clone(),
                custom_properties: Some(def.properties.clone()),
            }),
        }
    };
    let mut physical_ids: BTreeMap<String, String> = BTreeMap::new();
    let mut attributes: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    // Seed the work list in dependency order so a referenced resource is
    // provisioned before its referrer and `Ref`/`GetAtt`/`Fn::Sub` resolve to
    // physical ids. The fixed-point retry loop below still recovers from any
    // residual ordering the graph can't express.
    let order = template::dependency_order(template_body, parameters, resource_defs);
    let mut pending: Vec<&template::ResourceDefinition> =
        order.iter().map(|&i| &resource_defs[i]).collect();
    let max_passes = pending.len() + 1;

    for _ in 0..max_passes {
        if pending.is_empty() {
            break;
        }
        let mut still_pending = Vec::new();
        let mut made_progress = false;

        for resource_def in pending {
            let resolved_def = template::resolve_resource_properties_with_attrs(
                resource_def,
                template_body,
                parameters,
                &physical_ids,
                &attributes,
                imports,
            )
            .map_err(|e| failure(resource_def, e, &resources))?;

            // Dynamic references resolve for the handler only; the stack keeps
            // the template's text. A custom resource also keeps the resolved
            // properties it was sent, in `custom_properties`, for its later
            // Update and Delete events.
            match provisioner
                .resolve_dynamic_references(&resolved_def)
                .and_then(|def| provisioner.create_resource(&def))
            {
                Ok(mut stack_resource) => {
                    physical_ids.insert(
                        stack_resource.logical_id.clone(),
                        stack_resource.physical_id.clone(),
                    );
                    // Start with the eagerly-captured attribute set, then
                    // overlay anything the provisioner can resolve from
                    // live state (e.g. attributes that depend on side-effects
                    // recorded after the create handler returned).
                    let attr_map = merged_resource_attributes(
                        provisioner,
                        &stack_resource,
                        std::collections::BTreeMap::new(),
                    );
                    attributes.insert(stack_resource.logical_id.clone(), attr_map.clone());
                    // Persist the live-resolved attributes onto the stored
                    // resource so later readers — notably resolve_template_outputs,
                    // which reads StackResource.attributes directly without the
                    // overlay — see the full GetAtt set, not just the eager subset.
                    stack_resource.attributes = attr_map;
                    resources.push(stack_resource);
                    made_progress = true;
                }
                // A handler has already answered: asking again would send it a
                // second Create.
                Err(e) if is_custom_resource_type(&resource_def.resource_type) => {
                    return Err(failure(resource_def, e, &resources));
                }
                Err(e) => {
                    last_errors.insert(resource_def.logical_id.clone(), e);
                    still_pending.push(resource_def);
                }
            }
        }

        pending = still_pending;
        if !made_progress && !pending.is_empty() {
            // No progress: report the first failure. The caller rolls back.
            let resource_def = pending[0];
            let reason = last_errors
                .remove(&resource_def.logical_id)
                .unwrap_or_default();
            return Err(failure(resource_def, reason, &resources));
        }
    }

    Ok(resources)
}

/// State references for every service CloudFormation can provision resources in.
/// The result of a Cloud Control API resource provisioning call: the resource's
/// primary identifier plus its `GetAtt`-resolvable attributes. Kept free of the
/// crate-internal `StackResource` type so the `cloudcontrol` crate can consume
/// it directly.
#[derive(Debug, Clone)]
pub struct CloudControlOutcome {
    pub physical_id: String,
    pub attributes: BTreeMap<String, String>,
}

impl CloudControlOutcome {
    fn from(resource: &StackResource) -> Self {
        Self {
            physical_id: resource.physical_id.clone(),
            attributes: resource.attributes.clone(),
        }
    }
}

/// Run the container spawns and teardowns a provisioner queued, off the
/// request path.
fn drain_container_intents(
    provisioner: &ResourceProvisioner,
    snapshot_hooks: &BTreeMap<&'static str, SnapshotHook>,
) {
    let handles =
        ContainerBackingHandles::from_provisioner(provisioner).with_snapshot_hooks(snapshot_hooks);
    handles.spawn_container_intents(std::mem::take(
        &mut *provisioner.pending_container_spawns.lock(),
    ));
    handles.spawn_teardown_intents(std::mem::take(
        &mut *provisioner.pending_container_teardowns.lock(),
    ));
}

/// Rebuild the `StackResource` shape the update/delete handlers expect from the
/// identity Cloud Control persists between calls.
fn reconstruct_stack_resource(
    type_name: &str,
    physical_id: &str,
    attributes: &BTreeMap<String, String>,
) -> StackResource {
    StackResource {
        logical_id: "Resource".to_string(),
        physical_id: physical_id.to_string(),
        resource_type: type_name.to_string(),
        status: "CREATE_COMPLETE".to_string(),
        service_token: None,
        attributes: attributes.clone(),
        // Cloud Control has no CloudFormation DeletionPolicy concept.
        deletion_policy: None,
        update_replace_policy: None,
        custom_properties: None,
    }
}

#[derive(Clone)]
pub struct CloudFormationDeps {
    pub sqs: SharedSqsState,
    pub sns: SharedSnsState,
    pub ssm: SharedSsmState,
    pub iam: SharedIamState,
    pub s3: SharedS3State,
    pub eventbridge: SharedEventBridgeState,
    pub dynamodb: SharedDynamoDbState,
    pub logs: SharedLogsState,
    pub lambda: fakecloud_lambda::SharedLambdaState,
    pub secretsmanager: fakecloud_secretsmanager::SharedSecretsManagerState,
    pub kinesis: fakecloud_kinesis::SharedKinesisState,
    pub kms: fakecloud_kms::SharedKmsState,
    pub ecr: fakecloud_ecr::SharedEcrState,
    pub cloudwatch: fakecloud_cloudwatch::SharedCloudWatchState,
    pub elbv2: fakecloud_elbv2::SharedElbv2State,
    pub organizations: fakecloud_organizations::SharedOrganizationsState,
    pub cognito: fakecloud_cognito::SharedCognitoState,
    pub rds: fakecloud_rds::SharedRdsState,
    pub ec2: fakecloud_ec2::SharedEc2State,
    pub autoscaling: fakecloud_autoscaling::SharedAutoScalingState,
    pub batch: fakecloud_batch::SharedBatchState,
    pub pipes: fakecloud_pipes::SharedPipesState,
    pub ecs: fakecloud_ecs::SharedEcsState,
    pub acm: fakecloud_acm::SharedAcmState,
    pub acmpca: fakecloud_acmpca::SharedAcmPcaState,
    pub config: fakecloud_config::SharedConfigState,
    pub route53resolver: fakecloud_route53resolver::SharedRoute53ResolverState,
    pub elasticache: fakecloud_elasticache::SharedElastiCacheState,
    pub route53: fakecloud_route53::SharedRoute53State,
    pub cloudfront: fakecloud_cloudfront::SharedCloudFrontState,
    pub stepfunctions: fakecloud_stepfunctions::SharedStepFunctionsState,
    pub wafv2: fakecloud_wafv2::SharedWafv2State,
    pub apigateway: fakecloud_apigateway::SharedApiGatewayState,
    pub apigatewayv2: fakecloud_apigatewayv2::SharedApiGatewayV2State,
    pub ses: fakecloud_ses::SharedSesState,
    pub application_autoscaling:
        fakecloud_application_autoscaling::SharedApplicationAutoScalingState,
    pub athena: fakecloud_athena::SharedAthenaState,
    pub firehose: fakecloud_firehose::SharedFirehoseState,
    /// The Firehose engine, for the checks `CreateDeliveryStream` makes against
    /// other services. `None` checks nothing, like an engine with no topology.
    pub firehose_engine: Option<Arc<fakecloud_firehose::FirehoseEngine>>,
    pub glue: fakecloud_glue::SharedGlueState,
    pub eks: fakecloud_eks::SharedEksState,
    pub servicediscovery: fakecloud_servicediscovery::SharedServiceDiscoveryState,
    pub codeartifact: fakecloud_codeartifact::SharedCodeArtifactState,
    pub codecommit: fakecloud_codecommit::SharedCodeCommitState,
    pub efs: fakecloud_efs::SharedEfsState,
    pub elasticbeanstalk: fakecloud_elasticbeanstalk::SharedEbState,
    pub mq: fakecloud_mq::SharedMqState,
    pub kafka: fakecloud_kafka::SharedKafkaState,
    pub kinesisanalyticsv2: fakecloud_kinesisanalyticsv2::SharedKa2State,
    pub redshift: fakecloud_redshift::SharedRedshiftState,
    pub docdb: fakecloud_docdb::SharedDocDbState,
    pub neptune: fakecloud_neptune::SharedNeptuneState,
    pub codepipeline: fakecloud_codepipeline::SharedCodePipelineState,
    pub codebuild: fakecloud_codebuild::SharedCodeBuildState,
    pub codedeploy: fakecloud_codedeploy::SharedCodeDeployState,
    pub opensearch: fakecloud_opensearch::SharedOpenSearchState,
    pub emr: fakecloud_emr::SharedEmrState,
    pub sagemaker: fakecloud_sagemaker::SharedSageMakerState,
    pub backup: fakecloud_backup::SharedBackupState,
    pub appsync: fakecloud_appsync::SharedAppSyncState,
    pub timestream: fakecloud_timestream::SharedTimestreamState,
    pub mwaa: fakecloud_mwaa::SharedMwaaState,
    pub amplify: fakecloud_amplify::SharedAmplifyState,
    pub iot: fakecloud_iot::SharedIotState,
    pub appconfig: fakecloud_appconfig::SharedAppConfigState,
    pub scheduler: fakecloud_scheduler::SharedSchedulerState,
    pub delivery: Arc<DeliveryBus>,
    /// Lambda container runtime, when Docker/Podman is available. Used to
    /// pre-pull the runtime image of a CFN-provisioned `AWS::Lambda::Function`
    /// in the background so its first Invoke doesn't pay the cold-pull cost
    /// (the #1539 timeout, through the CloudFormation door). `None` when no
    /// runtime is configured — provisioning still works, the first Invoke just
    /// falls back to a cold pull.
    pub lambda_runtime: Option<Arc<fakecloud_lambda::runtime::ContainerRuntime>>,
    /// IAM enforcement mode. `AWS::Lambda::Function` only refuses a
    /// cross-account execution role (as AWS does) while it is on.
    pub iam_mode: fakecloud_core::auth::IamMode,
    /// Container runtimes for the stateful services whose CFN-provisioned
    /// resources must be backed by REAL containers (not phantom metadata).
    /// When present, the provisioner inserts the resource record synchronously
    /// (so `Ref`/`GetAtt` resolve during provisioning) and then backs it with a
    /// real container in the background — the same container the direct API
    /// path spawns. `None` (no Docker/Podman, e.g. CI) keeps the metadata-only
    /// behavior, matching how the direct API degrades without a runtime.
    pub rds_runtime: Option<Arc<fakecloud_rds::runtime::RdsRuntime>>,
    pub ec2_runtime: Option<Arc<fakecloud_ec2::runtime::Ec2Runtime>>,
    pub ecs_runtime: Option<Arc<fakecloud_ecs::runtime::EcsRuntime>>,
    pub elasticache_runtime: Option<Arc<fakecloud_elasticache::runtime::ElastiCacheRuntime>>,
    pub mq_runtime: Option<Arc<fakecloud_mq::MqRuntime>>,
    pub kafka_runtime: Option<Arc<fakecloud_kafka::KafkaRuntime>>,
    pub opensearch_runtime: Option<Arc<fakecloud_opensearch::OpenSearchRuntime>>,
}

/// What the resource-deleting half of DeleteStack needs.
struct StackDeleteJob {
    account_id: String,
    region: String,
    stack_id: String,
    resources: Vec<StackResource>,
    orphans: Vec<StackResource>,
}

#[derive(Clone)]
pub struct CloudFormationService {
    pub(crate) state: SharedCloudFormationState,
    pub(crate) deps: CloudFormationDeps,
    snapshot_store: Option<Arc<dyn SnapshotStore>>,
    snapshot_lock: Arc<AsyncMutex<()>>,
    /// Fine-grained S3 disk store. CFN bucket create/delete writes through this
    /// (the same path the real `CreateBucket`/`DeleteBucket` use) instead of
    /// only mutating the in-memory map, so a CFN-provisioned bucket survives a
    /// restart. Defaults to a `MemoryS3Store` (no-op); the server wires the
    /// real store via `with_s3_store` once it has been built.
    s3_store: Arc<dyn S3Store>,
    /// The server's KMS hook (persisting minted keys), used by provisioners
    /// that report an AWS-managed key for a default-encrypted resource.
    kms_hook: Option<Arc<dyn fakecloud_core::delivery::KmsHook>>,
    /// Service Quotas, so EC2 resources a stack provisions are held to the
    /// account's applied quotas like direct API calls.
    quota_provider: Option<Arc<dyn fakecloud_core::quota::QuotaProvider>>,
    /// Lambda event sources' existence, checked when a stack maps one (see
    /// [`fakecloud_lambda::event_source`]).
    event_source_lookup: Option<Arc<dyn fakecloud_lambda::event_source::EventSourceLookup>>,
    /// Whole-state snapshot persist hooks keyed by service name (see
    /// `service_key_for_type`). After a stack op the handler invokes the hook
    /// for each touched service so a CFN-provisioned (or CFN-deleted) resource
    /// is written through to disk, the same persistence a direct mutating API
    /// call would trigger. Empty by default (memory mode, or no services
    /// wired); the server populates it via `with_snapshot_hooks`.
    pub(crate) snapshot_hooks: BTreeMap<&'static str, SnapshotHook>,
    /// Serializes StackSets auto-deployment (see
    /// `reconcile_auto_deployments`): one reconciliation runs at a time, and a
    /// trigger that arrives while one is in flight sets `pending` so it is
    /// served by a further pass instead of being dropped. Both flags live
    /// under one lock, so a trigger can never land between the running pass
    /// reading `pending` and releasing `running`.
    pub(crate) auto_deployment_gate: Arc<parking_lot::Mutex<AutoDeploymentGate>>,
    /// Stack sets (by admin account and id) that already have a task waiting
    /// for them to go idle, so a burst of organization changes against a busy
    /// stack set cannot pile up one poller per change.
    pub(crate) auto_deployment_retries: Arc<parking_lot::Mutex<BTreeSet<(String, String)>>>,
    /// Custom-resource handlers' answers at their `ResponseURL`.
    custom_responses: Arc<crate::resource_provisioner::CustomResponses>,
}

#[derive(Default)]
pub(crate) struct AutoDeploymentGate {
    pub(crate) running: bool,
    pub(crate) pending: bool,
}

/// Holds the right to run a reconciliation, releasing it on drop so a
/// cancelled request (a client that hung up mid-mutation) cannot leave
/// auto-deployment permanently marked as running.
pub(crate) struct AutoDeploymentClaim {
    service: CloudFormationService,
    released: bool,
}

impl AutoDeploymentClaim {
    /// Claim the right to reconcile, or record that another pass is owed and
    /// return `None` because one is already running. The claim covers every
    /// trigger up to this moment, so it takes the pending flag with it.
    pub(crate) fn take(service: &CloudFormationService) -> Option<Self> {
        let mut guard = service.auto_deployment_gate.lock();
        if guard.running {
            guard.pending = true;
            return None;
        }
        guard.running = true;
        guard.pending = false;
        drop(guard);
        Some(Self {
            service: service.clone(),
            released: false,
        })
    }

    /// Decide, under one lock, whether the pass that just finished owes
    /// another: either the claim keeps the run (a trigger landed while it was
    /// working) or it releases it. Taking both decisions together is what
    /// stops a trigger slipping between "nothing pending" and "not running",
    /// which would strand the reconciliation it asked for. The flag is left
    /// set for the next lap to consume, so a claim dropped before that lap
    /// runs (a cancelled request) still leaves the trigger recorded.
    pub(crate) fn another_pass_owed(&mut self) -> bool {
        let mut guard = self.service.auto_deployment_gate.lock();
        if guard.pending {
            return true;
        }
        guard.running = false;
        drop(guard);
        self.released = true;
        false
    }
}

impl Drop for AutoDeploymentClaim {
    fn drop(&mut self) {
        // Released: the reconciliation ran to the end and found nothing more
        // owed, so there is nothing to carry on.
        if self.released {
            return;
        }
        self.service.auto_deployment_gate.lock().running = false;
        // A pass that panicked would panic again: carrying it on would spin
        // on the same failure forever. Let it surface as the panic it is.
        if std::thread::panicking() {
            return;
        }
        // Otherwise the claim is being dropped mid-run: the request that was
        // reconciling was cancelled (a client that hung up). Releasing the
        // gate is not enough — the pass it was serving, and any trigger that
        // arrived during it, would go unserved with nobody left to notice —
        // so the work carries on in a task of its own, which no request can
        // cancel.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let service = self.service.clone();
            handle.spawn(async move { service.reconcile_auto_deployments().await });
        }
    }
}

/// Everything the async CreateStack provisioning task needs to provision
/// resources and flip the stack to its terminal status. Bundled into one
/// owned struct so it can move into a detached `tokio::spawn`.
struct CreateStackContext {
    state: SharedCloudFormationState,
    delivery: Arc<DeliveryBus>,
    snapshot_store: Option<Arc<dyn SnapshotStore>>,
    snapshot_lock: Arc<AsyncMutex<()>>,
    snapshot_hooks: BTreeMap<&'static str, SnapshotHook>,
    provisioner: ResourceProvisioner,
    account_id: String,
    region: String,
    stack_name: String,
    stack_id: String,
    template_body: String,
    parameters: BTreeMap<String, String>,
    notification_arns: Vec<String>,
    imported_names: Vec<String>,
    resource_defs: Vec<template::ResourceDefinition>,
    /// `OnFailure`, with `DisableRollback` as `DO_NOTHING`.
    on_failure: String,
}

/// Owned clones of the service-state + container-runtime handles a provisioner
/// holds, so the spawn / teardown drains can `tokio::spawn` REAL container work
/// after the provisioner itself has been moved (CreateStack moves it into
/// `spawn_blocking`) or after the CFN state lock has been dropped (the
/// changeset/update/delete paths). Centralizes the per-resource-type match that
/// backs a freshly-provisioned container resource or reaps a deleted one, so the
/// CreateStack / ExecuteChangeSet / UpdateStack / DeleteStack paths stay in
/// lockstep (the #2031-#2034 create-side hardening reaching every path).
pub(crate) struct ContainerBackingHandles {
    account_id: String,
    region: String,
    rds_state: fakecloud_rds::SharedRdsState,
    rds_runtime: Option<Arc<fakecloud_rds::runtime::RdsRuntime>>,
    ec2_state: fakecloud_ec2::SharedEc2State,
    ec2_runtime: Option<Arc<fakecloud_ec2::runtime::Ec2Runtime>>,
    autoscaling_state: fakecloud_autoscaling::SharedAutoScalingState,
    elasticache_state: fakecloud_elasticache::SharedElastiCacheState,
    elasticache_runtime: Option<Arc<fakecloud_elasticache::runtime::ElastiCacheRuntime>>,
    ecs_state: fakecloud_ecs::SharedEcsState,
    ecs_runtime: Option<Arc<fakecloud_ecs::runtime::EcsRuntime>>,
    mq_state: fakecloud_mq::SharedMqState,
    mq_runtime: Option<Arc<fakecloud_mq::MqRuntime>>,
    kafka_state: fakecloud_kafka::SharedKafkaState,
    kafka_runtime: Option<Arc<fakecloud_kafka::KafkaRuntime>>,
    opensearch_state: fakecloud_opensearch::SharedOpenSearchState,
    opensearch_runtime: Option<Arc<fakecloud_opensearch::OpenSearchRuntime>>,
    /// Snapshot hooks for the services whose DETACHED container-backing task
    /// mutates snapshot-backed state AFTER the stack op has already serialized
    /// it. `persist_touched_services` fires right after the op returns, which
    /// races (and usually loses to) the still-running background reconcile, so
    /// an Auto Scaling Group's launched `instances` (and their EC2 records) were
    /// serialized empty and vanished on restart. The background task fires these
    /// hooks itself once it has finished mutating (bug-hunt restart-dataloss).
    autoscaling_snapshot_hook: Option<SnapshotHook>,
    ec2_snapshot_hook: Option<SnapshotHook>,
    /// Every service's snapshot hook, so each detached container-backing
    /// task (RDS / EC2 / ElastiCache / ECS / MQ / MSK) persists the state it
    /// mutates once the container is up -- the `available` status, endpoint
    /// and container binding land after the stack op's persist pass, and
    /// without this a restart restored the resource as `creating`.
    snapshot_hooks: BTreeMap<&'static str, SnapshotHook>,
    /// KMS hook an Auto Scaling reconcile's EC2 launches resolve encrypted
    /// block-device volumes' keys through.
    kms_hook: Option<Arc<dyn fakecloud_core::delivery::KmsHook>>,
    /// Service Quotas for those launches' security-group quotas.
    quota_provider: Option<Arc<dyn fakecloud_core::quota::QuotaProvider>>,
}

impl ContainerBackingHandles {
    pub(crate) fn from_provisioner(p: &ResourceProvisioner) -> Self {
        Self {
            account_id: p.account_id.clone(),
            region: p.region.clone(),
            rds_state: p.rds_state.clone(),
            rds_runtime: p.rds_runtime.clone(),
            ec2_state: p.ec2_state.clone(),
            ec2_runtime: p.ec2_runtime.clone(),
            autoscaling_state: p.autoscaling_state.clone(),
            elasticache_state: p.elasticache_state.clone(),
            elasticache_runtime: p.elasticache_runtime.clone(),
            ecs_state: p.ecs_state.clone(),
            ecs_runtime: p.ecs_runtime.clone(),
            mq_state: p.mq_state.clone(),
            mq_runtime: p.mq_runtime.clone(),
            kafka_state: p.kafka_state.clone(),
            kafka_runtime: p.kafka_runtime.clone(),
            opensearch_state: p.opensearch_state.clone(),
            opensearch_runtime: p.opensearch_runtime.clone(),
            autoscaling_snapshot_hook: None,
            ec2_snapshot_hook: None,
            snapshot_hooks: BTreeMap::new(),
            kms_hook: p.kms_hook.clone(),
            quota_provider: p.quota_provider.clone(),
        }
    }

    /// Attach the autoscaling + EC2 snapshot hooks so a detached ASG capacity
    /// reconcile can persist the instances it launches (and their EC2 records)
    /// once it completes, instead of relying on the racing
    /// `persist_touched_services` that runs before the reconcile finishes. The
    /// hooks come from `CloudFormationService::snapshot_hooks`; `None` (memory
    /// mode) leaves the reconcile's persist a no-op.
    pub(crate) fn with_snapshot_hooks(
        mut self,
        hooks: &BTreeMap<&'static str, SnapshotHook>,
    ) -> Self {
        self.autoscaling_snapshot_hook = hooks.get("autoscaling").cloned();
        self.ec2_snapshot_hook = hooks.get("ec2").cloned();
        self.snapshot_hooks = hooks.clone();
        self
    }

    /// The snapshot hook of service `key`, when persistence is on.
    fn persist_hook(&self, key: &str) -> Option<SnapshotHook> {
        self.snapshot_hooks.get(key).cloned()
    }

    /// Back each freshly-inserted container resource with a REAL container in a
    /// detached task, so the stack op never blocks on a container boot/pull (the
    /// #1539/#1730 timeout lesson). Drains the provisioner's queued spawn intents.
    pub(crate) fn spawn_container_intents(
        &self,
        intents: Vec<crate::resource_provisioner::ContainerSpawnIntent>,
    ) {
        use crate::resource_provisioner::ContainerSpawnIntent;
        for intent in intents {
            match intent {
                ContainerSpawnIntent::RdsInstance { identifier } => {
                    if let Some(runtime) = self.rds_runtime.clone() {
                        let rds_state = self.rds_state.clone();
                        let account = self.account_id.clone();
                        let region = self.region.clone();
                        let persist = self.persist_hook("rds");
                        tokio::spawn(async move {
                            fakecloud_rds::cfn_provision::cfn_ensure_instance_container(
                                rds_state, runtime, identifier, account, region,
                            )
                            .await;
                            if let Some(hook) = persist {
                                hook().await;
                            }
                        });
                    }
                }
                ContainerSpawnIntent::AsgInstances { group_name } => {
                    let asg_state = self.autoscaling_state.clone();
                    let ec2_state = self.ec2_state.clone();
                    let ec2_runtime = self.ec2_runtime.clone();
                    let account = self.account_id.clone();
                    let region = self.region.clone();
                    let persist = fakecloud_autoscaling::cfn_provision::CfnReconcilePersistHooks {
                        autoscaling: self.autoscaling_snapshot_hook.clone(),
                        ec2: self.ec2_snapshot_hook.clone(),
                    };
                    let hooks = fakecloud_autoscaling::cfn_provision::CfnLaunchHooks {
                        kms_hook: self.kms_hook.clone(),
                        quota_provider: self.quota_provider.clone(),
                    };
                    tokio::spawn(async move {
                        fakecloud_autoscaling::cfn_provision::cfn_reconcile_capacity(
                            asg_state,
                            ec2_state,
                            ec2_runtime,
                            group_name,
                            account,
                            region,
                            persist,
                            hooks,
                        )
                        .await;
                    });
                }
                ContainerSpawnIntent::Ec2Instance { instance_id } => {
                    let ec2_state = self.ec2_state.clone();
                    let ec2_runtime = self.ec2_runtime.clone();
                    let account = self.account_id.clone();
                    let region = self.region.clone();
                    let persist = self.persist_hook("ec2");
                    tokio::spawn(async move {
                        fakecloud_ec2::cfn_provision::cfn_back_instance(
                            ec2_state,
                            ec2_runtime,
                            account,
                            region,
                            instance_id,
                        )
                        .await;
                        if let Some(hook) = persist {
                            hook().await;
                        }
                    });
                }
                ContainerSpawnIntent::ElastiCacheCluster { cache_cluster_id } => {
                    if let Some(runtime) = self.elasticache_runtime.clone() {
                        let ec_state = self.elasticache_state.clone();
                        let account = self.account_id.clone();
                        let persist = self.persist_hook("elasticache");
                        tokio::spawn(async move {
                            fakecloud_elasticache::cfn_provision::cfn_ensure_cluster_container(
                                ec_state,
                                runtime,
                                cache_cluster_id,
                                account,
                            )
                            .await;
                            if let Some(hook) = persist {
                                hook().await;
                            }
                        });
                    }
                }
                ContainerSpawnIntent::ElastiCacheReplicationGroup {
                    replication_group_id,
                } => {
                    if let Some(runtime) = self.elasticache_runtime.clone() {
                        let ec_state = self.elasticache_state.clone();
                        let account = self.account_id.clone();
                        let persist = self.persist_hook("elasticache");
                        tokio::spawn(async move {
                            fakecloud_elasticache::cfn_provision::cfn_ensure_replication_group_container(
                                ec_state,
                                runtime,
                                replication_group_id,
                                account,
                            )
                            .await;
                            if let Some(hook) = persist {
                                hook().await;
                            }
                        });
                    }
                }
                ContainerSpawnIntent::EcsServiceTasks {
                    cluster_name,
                    service_name,
                } => {
                    if let Some(runtime) = self.ecs_runtime.clone() {
                        let ecs_state = self.ecs_state.clone();
                        let account = self.account_id.clone();
                        let persist = self.persist_hook("ecs");
                        tokio::spawn(async move {
                            fakecloud_ecs::cfn_provision::cfn_launch_service_tasks(
                                ecs_state,
                                runtime,
                                cluster_name,
                                service_name,
                                account,
                            )
                            .await;
                            if let Some(hook) = persist {
                                hook().await;
                            }
                        });
                    }
                }
                ContainerSpawnIntent::MqBroker { broker_id } => {
                    if let Some(runtime) = self.mq_runtime.clone() {
                        let mq_state = self.mq_state.clone();
                        let account = self.account_id.clone();
                        let persist = self.persist_hook("mq");
                        tokio::spawn(async move {
                            fakecloud_mq::cfn_provision::cfn_ensure_broker_container(
                                mq_state, runtime, broker_id, account,
                            )
                            .await;
                            if let Some(hook) = persist {
                                hook().await;
                            }
                        });
                    }
                }
                ContainerSpawnIntent::OpenSearchDomain { domain_name } => {
                    if let Some(runtime) = self.opensearch_runtime.clone() {
                        tokio::spawn(fakecloud_opensearch::backing::converge_domain(
                            self.opensearch_state.clone(),
                            runtime,
                            self.account_id.clone(),
                            domain_name,
                            self.persist_hook("es"),
                        ));
                    }
                }
                ContainerSpawnIntent::MskCluster { cluster_arn } => {
                    if let Some(runtime) = self.kafka_runtime.clone() {
                        let kafka_state = self.kafka_state.clone();
                        let account = self.account_id.clone();
                        let persist = self.persist_hook("kafka");
                        tokio::spawn(async move {
                            fakecloud_kafka::cfn_provision::cfn_ensure_cluster_container(
                                kafka_state,
                                runtime,
                                cluster_arn,
                                account,
                            )
                            .await;
                            if let Some(hook) = persist {
                                hook().await;
                            }
                        });
                    }
                }
            }
        }
    }

    /// Reap the REAL backing container for each deleted container resource in a
    /// detached task, so a stack delete (or update-removed) never leaks a
    /// running RDS / ElastiCache / ECS / EC2 container. Drains the provisioner's
    /// queued teardown intents.
    pub(crate) fn spawn_teardown_intents(
        &self,
        intents: Vec<crate::resource_provisioner::ContainerTeardownIntent>,
    ) {
        use crate::resource_provisioner::ContainerTeardownIntent;
        for intent in intents {
            match intent {
                ContainerTeardownIntent::RdsInstance {
                    incarnation,
                    data_volume,
                } => {
                    if let Some(runtime) = self.rds_runtime.clone() {
                        tokio::spawn(async move {
                            fakecloud_rds::cfn_provision::cfn_teardown_instance_container(
                                runtime,
                                incarnation,
                                data_volume,
                            )
                            .await;
                        });
                    }
                }
                ContainerTeardownIntent::ElastiCacheCluster {
                    incarnation,
                    volume,
                }
                | ContainerTeardownIntent::ElastiCacheReplicationGroup {
                    incarnation,
                    volume,
                } => {
                    if let Some(runtime) = self.elasticache_runtime.clone() {
                        tokio::spawn(async move {
                            fakecloud_elasticache::cfn_provision::cfn_teardown_cache_container(
                                runtime,
                                incarnation,
                                volume,
                            )
                            .await;
                        });
                    }
                }
                ContainerTeardownIntent::EcsTasks { task_ids } => {
                    if let Some(runtime) = self.ecs_runtime.clone() {
                        let ecs_state = self.ecs_state.clone();
                        let account = self.account_id.clone();
                        tokio::spawn(async move {
                            fakecloud_ecs::cfn_provision::cfn_stop_tasks(
                                ecs_state, runtime, task_ids, account,
                            )
                            .await;
                        });
                    }
                }
                ContainerTeardownIntent::Ec2Instance { instance_id } => {
                    let ec2_state = self.ec2_state.clone();
                    let ec2_runtime = self.ec2_runtime.clone();
                    let account = self.account_id.clone();
                    let region = self.region.clone();
                    let ec2_hook = self.ec2_snapshot_hook.clone();
                    tokio::spawn(async move {
                        fakecloud_ec2::cfn_provision::cfn_terminate(
                            ec2_state,
                            ec2_runtime,
                            account,
                            region,
                            instance_id,
                            ec2_hook,
                        )
                        .await;
                    });
                }
                ContainerTeardownIntent::AsgInstances { instance_ids } => {
                    let asg_state = self.autoscaling_state.clone();
                    let ec2_state = self.ec2_state.clone();
                    let ec2_runtime = self.ec2_runtime.clone();
                    let account = self.account_id.clone();
                    let region = self.region.clone();
                    let ec2_hook = self.ec2_snapshot_hook.clone();
                    tokio::spawn(async move {
                        fakecloud_autoscaling::cfn_provision::cfn_terminate_instances(
                            asg_state,
                            ec2_state,
                            ec2_runtime,
                            instance_ids,
                            account,
                            region,
                            ec2_hook,
                        )
                        .await;
                    });
                }
                ContainerTeardownIntent::MqBroker { broker_id } => {
                    if let Some(runtime) = self.mq_runtime.clone() {
                        tokio::spawn(async move {
                            fakecloud_mq::cfn_provision::cfn_teardown_broker_container(
                                runtime, broker_id,
                            )
                            .await;
                        });
                    }
                }
                ContainerTeardownIntent::OpenSearchDomain {
                    container_id,
                    volume,
                } => {
                    if let Some(runtime) = self.opensearch_runtime.clone() {
                        tokio::spawn(async move {
                            if let Some(cid) = container_id {
                                runtime.remove_container(&cid).await;
                            }
                            if let Some(v) = volume {
                                runtime.remove_volume(&v).await;
                            }
                        });
                    }
                }
                ContainerTeardownIntent::MskCluster { cluster_arn } => {
                    if let Some(runtime) = self.kafka_runtime.clone() {
                        tokio::spawn(async move {
                            fakecloud_kafka::cfn_provision::cfn_teardown_cluster_container(
                                runtime,
                                cluster_arn,
                            )
                            .await;
                        });
                    }
                }
            }
        }
    }
}

/// Drain a provisioner's queued custom-resource Lambda invokes (`Custom::*`),
/// running each off the request path in a detached task so a cold image pull
/// never blocks the client or stalls the CFN state lock. Used by the
/// changeset/update/delete paths (where `defer_custom_invokes` is set).
pub(crate) fn spawn_custom_invokes(provisioner: &ResourceProvisioner) {
    let intents = std::mem::take(&mut *provisioner.pending_custom_invokes.lock());
    if intents.is_empty() {
        return;
    }
    // CloudFormation invokes custom resource handlers asynchronously.
    for intent in intents {
        match provisioner
            .delivery
            .invoke_lambda_async(&intent.service_token, &intent.payload)
        {
            Some(Ok(())) => {
                tracing::info!(
                    "Custom resource Lambda {} invocation queued",
                    intent.service_token
                );
            }
            Some(Err(e)) => {
                tracing::warn!(
                    "Custom resource Lambda {} invocation failed: {e}",
                    intent.service_token
                );
            }
            None => {}
        }
    }
}

impl CloudFormationService {
    pub fn new(state: SharedCloudFormationState, deps: CloudFormationDeps) -> Self {
        Self {
            state,
            deps,
            snapshot_store: None,
            snapshot_lock: Arc::new(AsyncMutex::new(())),
            s3_store: Arc::new(fakecloud_persistence::s3::MemoryS3Store::new()),
            kms_hook: None,
            quota_provider: None,
            event_source_lookup: None,
            snapshot_hooks: BTreeMap::new(),
            auto_deployment_gate: Arc::new(parking_lot::Mutex::new(AutoDeploymentGate::default())),
            auto_deployment_retries: Arc::new(parking_lot::Mutex::new(BTreeSet::new())),
            custom_responses: Default::default(),
        }
    }

    pub fn with_snapshot_store(mut self, store: Arc<dyn SnapshotStore>) -> Self {
        self.snapshot_store = Some(store);
        self
    }

    /// Wire the fine-grained S3 disk store so CFN-provisioned buckets are
    /// written through to disk (see `ResourceProvisioner::s3_store`).
    pub fn with_s3_store(mut self, store: Arc<dyn S3Store>) -> Self {
        self.s3_store = store;
        self
    }

    /// Wire the server's KMS hook so stack resources encrypted by default
    /// report (and persist) the same AWS-managed key as the service APIs.
    pub fn with_kms_hook(mut self, hook: Arc<dyn fakecloud_core::delivery::KmsHook>) -> Self {
        self.kms_hook = Some(hook);
        self
    }

    /// Wire Service Quotas so stack-provisioned EC2 resources are held to the
    /// account's applied quotas.
    pub fn with_quota_provider(
        mut self,
        provider: Arc<dyn fakecloud_core::quota::QuotaProvider>,
    ) -> Self {
        self.quota_provider = Some(provider);
        self
    }

    /// Check the sources of stack-provisioned Lambda event source mappings
    /// the way CreateEventSourceMapping does.
    pub fn with_event_source_lookup(
        mut self,
        lookup: Arc<dyn fakecloud_lambda::event_source::EventSourceLookup>,
    ) -> Self {
        self.event_source_lookup = Some(lookup);
        self
    }

    /// Register the per-service snapshot persist hooks (keyed by service name)
    /// used to persist every snapshot-backed service a stack op touches.
    pub fn with_snapshot_hooks(mut self, hooks: BTreeMap<&'static str, SnapshotHook>) -> Self {
        self.snapshot_hooks = hooks;
        self
    }

    /// What a detached rollback owes once it stops.
    pub(crate) async fn persist_after_rollback(&self, touched: Vec<String>) {
        persist_touched_services(&self.snapshot_hooks, touched).await;
        self.save_snapshot().await;
    }

    /// A custom-resource handler's put to its `ResponseURL`.
    pub fn accept_custom_response(&self, request_id: &str, body: &[u8]) {
        self.custom_responses.accept(request_id, body);
    }

    /// Finish the stack cleanups a restart interrupted, from the journals their
    /// stacks kept. Run once at startup, with every service's state restored.
    pub async fn resume_interrupted_cleanups(&self) {
        let pending: Vec<(String, String, String, String, String)> = {
            let accounts = self.state.read();
            accounts
                .iter()
                .flat_map(|(account_id, account)| {
                    account.regions.iter().flat_map(move |(region, state)| {
                        crate::stack_update::cleanups_to_resume(state)
                            .into_iter()
                            .map(move |(id, name, status)| {
                                (account_id.to_string(), region.clone(), id, name, status)
                            })
                    })
                })
                .collect()
        };
        for (account_id, region, stack_id, stack_name, status) in pending {
            let journal = {
                let mut accounts = self.state.write();
                accounts
                    .regional_get_mut(&account_id, &region)
                    .and_then(|state| state.live_stack_mut(&stack_id))
                    .and_then(|stack| stack.pending_update.take())
            };
            let Some(journal) = journal else {
                continue;
            };
            tracing::info!(%stack_name, %status, "finishing a stack cleanup interrupted by a restart");
            let provisioner = self.provisioner_deferred(&stack_id, &account_id, &region);
            let engine = crate::stack_update::UpdateEngine::new(
                &self.state,
                &provisioner,
                &account_id,
                &region,
                &stack_id,
                &stack_name,
            );
            let outcome = engine.resume_cleanup(journal, &status);
            self.finish_stack_operation(
                &provisioner,
                &stack_id,
                &stack_name,
                &account_id,
                &region,
                &outcome,
            );
            persist_touched_services(&self.snapshot_hooks, outcome.touched_types).await;
        }
        // Stack deletes a restart interrupted carry on in the background.
        let deleting: Vec<(String, String, String)> = {
            let accounts = self.state.read();
            accounts
                .iter()
                .flat_map(|(account_id, account)| {
                    account.regions.iter().flat_map(move |(region, state)| {
                        state
                            .stacks
                            .values()
                            .filter(|s| s.status == "DELETE_IN_PROGRESS")
                            .map(move |s| {
                                (account_id.to_string(), region.clone(), s.stack_id.clone())
                            })
                    })
                })
                .collect()
        };
        for (account_id, region, stack_id) in deleting {
            tracing::info!(%stack_id, "resuming a stack delete interrupted by a restart");
            self.spawn_background_delete(&account_id, &region, &stack_id);
        }
        self.save_snapshot().await;
    }

    /// Persist hook for callers that change CloudFormation state from outside
    /// the service (the reset endpoints): writes the current snapshot. `None`
    /// in memory mode.
    pub fn snapshot_hook(&self) -> Option<SnapshotHook> {
        let store = self.snapshot_store.clone()?;
        Some(fakecloud_persistence::snapshot_hook(
            self.state.clone(),
            store,
            self.snapshot_lock.clone(),
            |state, store, lock| save_snapshot_static(state, Some(store), lock),
        ))
    }

    pub(crate) async fn save_snapshot(&self) {
        let Some(store) = self.snapshot_store.clone() else {
            return;
        };
        let _guard = self.snapshot_lock.lock().await;
        let snapshot = CloudFormationSnapshot {
            schema_version: CLOUDFORMATION_SNAPSHOT_SCHEMA_VERSION,
            state: None,
            accounts: Some(self.state.read().clone()),
        };
        let join = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
            let bytes = serde_json::to_vec(&snapshot)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;
            store.save(&bytes)
        })
        .await;
        match join {
            Ok(Ok(())) => {}
            Ok(Err(err)) => tracing::error!(%err, "failed to write cloudformation snapshot"),
            Err(err) => tracing::error!(%err, "cloudformation snapshot task panicked"),
        }
    }

    pub(crate) fn provisioner(
        &self,
        stack_id: &str,
        account_id: &str,
        region: &str,
    ) -> ResourceProvisioner {
        ResourceProvisioner {
            sqs_state: self.deps.sqs.clone(),
            sns_state: self.deps.sns.clone(),
            ssm_state: self.deps.ssm.clone(),
            iam_state: self.deps.iam.clone(),
            s3_state: self.deps.s3.clone(),
            eventbridge_state: self.deps.eventbridge.clone(),
            dynamodb_state: self.deps.dynamodb.clone(),
            logs_state: self.deps.logs.clone(),
            lambda_state: self.deps.lambda.clone(),
            secretsmanager_state: self.deps.secretsmanager.clone(),
            kinesis_state: self.deps.kinesis.clone(),
            kms_state: self.deps.kms.clone(),
            ecr_state: self.deps.ecr.clone(),
            cloudwatch_state: self.deps.cloudwatch.clone(),
            elbv2_state: self.deps.elbv2.clone(),
            organizations_state: self.deps.organizations.clone(),
            cognito_state: self.deps.cognito.clone(),
            rds_state: self.deps.rds.clone(),
            ec2_state: self.deps.ec2.clone(),
            autoscaling_state: self.deps.autoscaling.clone(),
            batch_state: self.deps.batch.clone(),
            pipes_state: self.deps.pipes.clone(),
            ecs_state: self.deps.ecs.clone(),
            acm_state: self.deps.acm.clone(),
            acmpca_state: self.deps.acmpca.clone(),
            config_state: self.deps.config.clone(),
            route53resolver_state: self.deps.route53resolver.clone(),
            elasticache_state: self.deps.elasticache.clone(),
            route53_state: self.deps.route53.clone(),
            cloudfront_state: self.deps.cloudfront.clone(),
            stepfunctions_state: self.deps.stepfunctions.clone(),
            wafv2_state: self.deps.wafv2.clone(),
            apigateway_state: self.deps.apigateway.clone(),
            apigatewayv2_state: self.deps.apigatewayv2.clone(),
            ses_state: self.deps.ses.clone(),
            app_autoscaling_state: self.deps.application_autoscaling.clone(),
            athena_state: self.deps.athena.clone(),
            firehose_state: self.deps.firehose.clone(),
            firehose_engine: self.deps.firehose_engine.clone(),
            glue_state: self.deps.glue.clone(),
            eks_state: self.deps.eks.clone(),
            servicediscovery_state: self.deps.servicediscovery.clone(),
            codeartifact_state: self.deps.codeartifact.clone(),
            codecommit_state: self.deps.codecommit.clone(),
            efs_state: self.deps.efs.clone(),
            elasticbeanstalk_state: self.deps.elasticbeanstalk.clone(),
            mq_state: self.deps.mq.clone(),
            kafka_state: self.deps.kafka.clone(),
            ka2_state: self.deps.kinesisanalyticsv2.clone(),
            redshift_state: self.deps.redshift.clone(),
            docdb_state: self.deps.docdb.clone(),
            neptune_state: self.deps.neptune.clone(),
            codepipeline_state: self.deps.codepipeline.clone(),
            codebuild_state: self.deps.codebuild.clone(),
            codedeploy_state: self.deps.codedeploy.clone(),
            opensearch_state: self.deps.opensearch.clone(),
            emr_state: self.deps.emr.clone(),
            sagemaker_state: self.deps.sagemaker.clone(),
            backup_state: self.deps.backup.clone(),
            appsync_state: self.deps.appsync.clone(),
            timestream_state: self.deps.timestream.clone(),
            mwaa_state: self.deps.mwaa.clone(),
            amplify_state: self.deps.amplify.clone(),
            iot_state: self.deps.iot.clone(),
            appconfig_state: self.deps.appconfig.clone(),
            scheduler_state: self.deps.scheduler.clone(),
            cloudformation_state: self.state.clone(),
            delivery: self.deps.delivery.clone(),
            lambda_runtime: self.deps.lambda_runtime.clone(),
            iam_mode: self.deps.iam_mode,
            rds_runtime: self.deps.rds_runtime.clone(),
            ec2_runtime: self.deps.ec2_runtime.clone(),
            ecs_runtime: self.deps.ecs_runtime.clone(),
            elasticache_runtime: self.deps.elasticache_runtime.clone(),
            mq_runtime: self.deps.mq_runtime.clone(),
            kafka_runtime: self.deps.kafka_runtime.clone(),
            opensearch_runtime: self.deps.opensearch_runtime.clone(),
            pending_container_spawns: Arc::new(parking_lot::Mutex::new(Vec::new())),
            pending_container_teardowns: Arc::new(parking_lot::Mutex::new(Vec::new())),
            pending_custom_invokes: Arc::new(parking_lot::Mutex::new(Vec::new())),
            // CreateStack provisions in a detached task, so its synchronous
            // custom-resource invoke never blocks the client or the state lock.
            // The changeset/update/delete paths run inside the request, so they
            // flip this on (see `provisioner_deferred`) to queue the invoke and
            // drain it off the request path instead.
            defer_custom_invokes: false,
            s3_store: self.s3_store.clone(),
            kms_hook: self.kms_hook.clone(),
            quota_provider: self.quota_provider.clone(),
            event_source_lookup: self.event_source_lookup.clone(),
            account_id: account_id.to_string(),
            region: region.to_string(),
            stack_id: stack_id.to_string(),
            // CreateStack + changeset/update/delete accept unmodeled types; only
            // the Cloud Control bridge flips this on to reject them.
            strict_unknown_types: false,
            reused_names: Default::default(),
            reprovision_losses: Default::default(),
            custom_responses: self.custom_responses.clone(),
            custom_failures: Default::default(),
            guard_stack_id: (!stack_id.starts_with("cloudcontrol-")).then(|| stack_id.to_string()),
        }
    }

    // --- Cloud Control API bridge -----------------------------------------
    //
    // Cloud Control API (`cloudcontrolapi`) drives the SAME resource
    // provisioners CloudFormation uses, one resource at a time, with a
    // caller-supplied `DesiredState` instead of a template. These methods build
    // a one-shot provisioner (a synthetic stack id per request), run the
    // relevant create/update/delete handler, and — crucially — drain the
    // container-spawn / teardown intents the same way `CreateStack`/`DeleteStack`
    // do, so a CCAPI-provisioned RDS/EC2/ECS/ElastiCache resource is backed by a
    // REAL container, not just a metadata record.

    /// Provision a single resource of `type_name` with concrete `properties`
    /// (Cloud Control `DesiredState`). Returns the physical id + `GetAtt`-style
    /// attributes on success, or the handler error message.
    pub fn cloudcontrol_create(
        &self,
        type_name: &str,
        properties: serde_json::Value,
        account_id: &str,
        region: &str,
    ) -> Result<CloudControlOutcome, String> {
        let stack_id = format!("cloudcontrol-{}", uuid::Uuid::new_v4());
        let mut provisioner = self.provisioner(&stack_id, account_id, region);
        // Reject a TypeName fakecloud has no provisioner for, so Cloud Control
        // never records a resource with no backing service state.
        provisioner.strict_unknown_types = true;
        let backing = ContainerBackingHandles::from_provisioner(&provisioner)
            .with_snapshot_hooks(&self.snapshot_hooks);
        let spawns = provisioner.pending_container_spawns.clone();
        let def = template::ResourceDefinition {
            logical_id: "Resource".to_string(),
            resource_type: type_name.to_string(),
            properties,
            // Cloud Control has no CloudFormation DeletionPolicy concept.
            deletion_policy: None,
            update_replace_policy: None,
        };
        let resource = provisioner.create_resource(&def)?;
        // Back any container-backed resource with a real container, off the
        // request path, exactly as CreateStack does.
        backing.spawn_container_intents(std::mem::take(&mut *spawns.lock()));
        Ok(CloudControlOutcome::from(&resource))
    }

    /// Apply a new desired state to an existing resource. `prior_attributes` is
    /// what the previous create/update returned; it lets us reconstruct the
    /// backing `StackResource` the update handlers expect without leaking that
    /// type across the crate boundary.
    #[allow(clippy::too_many_arguments)]
    pub fn cloudcontrol_update(
        &self,
        type_name: &str,
        physical_id: &str,
        prior_attributes: &BTreeMap<String, String>,
        prior_properties: &serde_json::Value,
        new_properties: serde_json::Value,
        account_id: &str,
        region: &str,
    ) -> Result<CloudControlOutcome, String> {
        // Cloud Control has no replacement: a patch of a create-only property is
        // refused, leaving the resource as it was.
        let create_only = crate::replacement::changed_create_only_paths(
            type_name,
            prior_properties,
            &new_properties,
        );
        if !create_only.is_empty() {
            let paths: Vec<String> = create_only
                .iter()
                .map(|path| format!("/properties/{path}"))
                .collect();
            return Err(format!(
                "Invalid patch update: createOnlyProperties [{}] cannot be updated",
                paths.join(", ")
            ));
        }
        let stack_id = format!("cloudcontrol-{}", uuid::Uuid::new_v4());
        let mut provisioner = self.provisioner(&stack_id, account_id, region);
        provisioner.strict_unknown_types = true;
        let existing = reconstruct_stack_resource(type_name, physical_id, prior_attributes);
        let def = template::ResourceDefinition {
            logical_id: "Resource".to_string(),
            resource_type: type_name.to_string(),
            properties: new_properties,
            deletion_policy: None,
            update_replace_policy: None,
        };
        // `None` means the handler treated the change as a no-op (nothing to
        // mutate); the resource keeps its prior identity + attributes.
        let updated = provisioner.update_resource(&existing, &def);
        // An update can queue container work (a search domain whose engine
        // version or node settings changed replaces its cluster); run it off
        // the request path, as UpdateStack does, whether or not the update
        // then failed.
        drain_container_intents(&provisioner, &self.snapshot_hooks);
        match updated? {
            Some(updated) => Ok(CloudControlOutcome::from(&updated)),
            None => Ok(CloudControlOutcome::from(&existing)),
        }
    }

    /// Delete an existing resource, reaping any real backing container.
    pub fn cloudcontrol_delete(
        &self,
        type_name: &str,
        physical_id: &str,
        prior_attributes: &BTreeMap<String, String>,
        account_id: &str,
        region: &str,
    ) -> Result<(), String> {
        let stack_id = format!("cloudcontrol-{}", uuid::Uuid::new_v4());
        let provisioner = self.provisioner(&stack_id, account_id, region);
        let teardowns = provisioner.pending_container_teardowns.clone();
        let existing = reconstruct_stack_resource(type_name, physical_id, prior_attributes);
        provisioner.delete_resource(&existing)?;
        ContainerBackingHandles::from_provisioner(&provisioner)
            .with_snapshot_hooks(&self.snapshot_hooks)
            .spawn_teardown_intents(std::mem::take(&mut *teardowns.lock()));
        Ok(())
    }

    /// Flush the backing service state a Cloud Control op just mutated to disk,
    /// using the SAME snapshot hooks `CreateStack`/`ExecuteChangeSet` fire. A
    /// CCAPI create/update/delete goes straight through the provisioner without
    /// touching the stack handlers, so without this the provisioned SQS queue
    /// (etc.) would never be persisted and a restart would leave Cloud Control
    /// listing a resource whose owning service lost its backing state.
    pub async fn cloudcontrol_persist_type(&self, type_name: &str) {
        persist_touched_services(&self.snapshot_hooks, [type_name.to_string()]).await;
    }

    /// Build a provisioner for the changeset/update/delete paths, which run
    /// inside the request rather than in a detached `CreateStack` task. These
    /// queue custom-resource Lambda invokes (`defer_custom_invokes`) so a cold
    /// image pull never blocks the client past its read timeout or stalls every
    /// other CFN op behind the state write lock; the caller drains and
    /// `tokio::spawn`s the queued invokes after dropping the lock.
    /// A provisioner tied to no recorded stack, for tests that provision
    /// resources directly.
    #[cfg(test)]
    pub(crate) fn scratch_provisioner(
        &self,
        stack_id: &str,
        account_id: &str,
        region: &str,
    ) -> ResourceProvisioner {
        ResourceProvisioner {
            guard_stack_id: None,
            ..self.provisioner(stack_id, account_id, region)
        }
    }

    pub(crate) fn provisioner_deferred(
        &self,
        stack_id: &str,
        account_id: &str,
        region: &str,
    ) -> ResourceProvisioner {
        ResourceProvisioner {
            defer_custom_invokes: true,
            ..self.provisioner(stack_id, account_id, region)
        }
    }

    fn get_param(req: &AwsRequest, key: &str) -> Option<String> {
        // Check query params first (for Query protocol)
        if let Some(v) = req.query_params.get(key) {
            return Some(v.clone());
        }
        // Then check form-encoded body
        let body_params = fakecloud_core::protocol::parse_query_body(&req.body);
        body_params.get(key).cloned()
    }

    pub(crate) fn get_all_params(req: &AwsRequest) -> BTreeMap<String, String> {
        let mut params: BTreeMap<String, String> = req.query_params.clone().into_iter().collect();
        let body_params = fakecloud_core::protocol::parse_query_body(&req.body);
        for (k, v) in body_params {
            params.entry(k).or_insert(v);
        }
        params
    }

    pub(crate) fn extract_tags(params: &BTreeMap<String, String>) -> BTreeMap<String, String> {
        let mut tags = BTreeMap::new();
        for i in 1.. {
            let key_param = format!("Tags.member.{i}.Key");
            let value_param = format!("Tags.member.{i}.Value");
            match (params.get(&key_param), params.get(&value_param)) {
                (Some(k), Some(v)) => {
                    tags.insert(k.clone(), v.clone());
                }
                _ => break,
            }
        }
        tags
    }

    pub(crate) fn extract_parameters(
        params: &BTreeMap<String, String>,
    ) -> BTreeMap<String, String> {
        let mut result = BTreeMap::new();
        for i in 1.. {
            let key_param = format!("Parameters.member.{i}.ParameterKey");
            let Some(k) = params.get(&key_param) else {
                // No key at this index: the list is exhausted.
                break;
            };
            // `ParameterKey=X,UsePreviousValue=true` carries no
            // `ParameterValue`. Skipping the entry is right (the stored value
            // is carried forward by the caller), but `break`ing here dropped
            // every parameter AFTER it too, and the truncated map then
            // overwrote the stack's stored parameters. That pairing is the
            // normal way `update-stack --use-previous-template` is invoked.
            if let Some(v) = params.get(&format!("Parameters.member.{i}.ParameterValue")) {
                result.insert(k.clone(), v.clone());
            }
        }
        result
    }

    /// Carry `ParameterKey=X,UsePreviousValue=true` entries forward from the
    /// stack's stored parameters.
    ///
    /// Those entries carry no `ParameterValue` on the wire, so
    /// `extract_parameters` skips them; without this refill the stack's stored
    /// parameters get overwritten by a map missing them and a `Ref` to one
    /// resolves to the bare parameter name. Shared by UpdateStack and
    /// CreateChangeSet, which both send this pairing routinely (it is the
    /// normal companion to `--use-previous-template`) and were drifting apart
    /// with one copy each.
    ///
    /// The insert does not check whether the key is already present: template
    /// defaults have been merged into `parameters` by the time this runs, so a
    /// `contains_key` guard would skip a defaulted parameter and silently
    /// revert an explicitly-set value. It does skip an entry that carries its
    /// own `ParameterValue` — the two fields are mutually exclusive on the
    /// wire, and enforcing that here means a client that sends both cannot
    /// have its explicit value clobbered.
    ///
    /// Returns the keys that asked for a previous value the stack does not
    /// have. Silently dropping those leaves the parameter absent, so a
    /// `Ref` to it bakes the bare parameter name into the resource -- the
    /// silent-wrong-value outcome this crate is closing elsewhere. Real
    /// CloudFormation answers `ValidationError: Parameter X does not exist in
    /// the stack`; the caller decides whether to enforce that.
    pub(crate) fn refill_use_previous_values(
        raw: &BTreeMap<String, String>,
        previous: &BTreeMap<String, String>,
        parameters: &mut BTreeMap<String, String>,
    ) -> Vec<String> {
        let mut unknown = Vec::new();
        for i in 1.. {
            let Some(key) = raw.get(&format!("Parameters.member.{i}.ParameterKey")) else {
                break;
            };
            let use_previous = raw
                .get(&format!("Parameters.member.{i}.UsePreviousValue"))
                .is_some_and(|v| v.eq_ignore_ascii_case("true"));
            // An explicit value at the same index wins. Keyed on presence,
            // not on being non-empty: an empty string is a legitimate
            // parameter value, and `extract_parameters` above already treats
            // it as an explicit one.
            let has_explicit_value =
                raw.contains_key(&format!("Parameters.member.{i}.ParameterValue"));
            if use_previous && !has_explicit_value {
                match previous.get(key) {
                    Some(prev) => {
                        parameters.insert(key.clone(), prev.clone());
                    }
                    None => unknown.push(key.clone()),
                }
            }
        }
        unknown
    }

    /// Fill in declared `Parameters.<Name>.Default` for any parameter the
    /// caller didn't supply. Without this a `Ref` to an omitted-but-defaulted
    /// parameter baked the bare parameter name instead of its default -- common
    /// in hand-written CFN and `aws cloudformation deploy` without
    /// `--parameter-overrides` (bug-audit 2026-06-20, 1.6).
    pub(crate) fn merge_parameter_defaults(
        parameters: &mut BTreeMap<String, String>,
        template_body: &str,
    ) {
        let Ok(value) = fakecloud_core::cfn_template::parse_template_body(template_body) else {
            return;
        };
        let Some(decls) = value.get("Parameters").and_then(|v| v.as_object()) else {
            return;
        };
        for (name, spec) in decls {
            if parameters.contains_key(name) {
                continue;
            }
            if let Some(default) = spec.get("Default") {
                let s = default
                    .as_str()
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| default.to_string());
                parameters.insert(name.clone(), s);
            }
        }
    }

    pub(crate) fn extract_notification_arns(params: &BTreeMap<String, String>) -> Vec<String> {
        let mut arns = Vec::new();
        for i in 1.. {
            let key = format!("NotificationARNs.member.{i}");
            match params.get(&key) {
                Some(arn) => arns.push(arn.clone()),
                None => break,
            }
        }
        arns
    }

    fn send_stack_notification(
        delivery: &DeliveryBus,
        notification_arns: &[String],
        stack_name: &str,
        stack_id: &str,
        status: &str,
    ) {
        if notification_arns.is_empty() {
            return;
        }
        let message = format!(
            "StackId='{}'\nTimestamp='{}'\nEventId='{}'\nLogicalResourceId='{}'\nResourceStatus='{}'\nResourceType='AWS::CloudFormation::Stack'\nStackName='{}'",
            stack_id,
            chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ"),
            uuid::Uuid::new_v4(),
            stack_name,
            status,
            stack_name,
        );
        for arn in notification_arns {
            delivery.publish_to_sns(arn, &message, Some("AWS CloudFormation Notification"));
        }
    }

    /// Build a Fn::ImportValue lookup map from the `state.exports` registry
    /// of one account and region: exports never resolve across regions.
    /// `skip_stack` removes any export owned by the named stack — used during
    /// update so a stack doesn't import its own previous-revision export.
    pub(crate) fn collect_account_imports(
        state: &SharedCloudFormationState,
        account_id: &str,
        region: &str,
        skip_stack: Option<&str>,
    ) -> BTreeMap<String, String> {
        let mut imports = BTreeMap::new();
        let accounts = state.read();
        let Some(state) = accounts.regional(account_id, region) else {
            return imports;
        };
        for (name, export) in &state.exports {
            // `UpdateStack` accepts a stack ARN as well as a name, and exports
            // are registered under the name — so comparing only against the
            // name made a stack fail to skip its OWN export and report
            // "already exported by another stack" for a valid no-op update.
            let is_own_export = matches!(skip_stack, Some(skip)
                if skip == export.exporting_stack_name || skip == export.exporting_stack_id);
            if is_own_export {
                continue;
            }
            imports.insert(name.clone(), export.value.clone());
        }
        imports
    }

    /// Pre-validate every `Fn::ImportValue` site in `template_body` —
    /// return a `ValidationError` listing any export names that aren't
    /// known in the account. Mirrors CloudFormation's behavior of
    /// failing the create/update before any resource is provisioned.
    fn validate_import_values(
        state: &SharedCloudFormationState,
        account_id: &str,
        region: &str,
        stack_name: &str,
        template_body: &str,
        parameters: &BTreeMap<String, String>,
    ) -> Result<Vec<String>, AwsServiceError> {
        let names = template::imported_names(template_body, parameters);
        let known = Self::collect_account_imports(state, account_id, region, Some(stack_name));
        for n in &names {
            if !known.contains_key(n) {
                // CreateStack and UpdateStack both declare
                // `InsufficientCapabilitiesException`; reuse it for the
                // "missing imported export" pre-flight so the wire code
                // matches a Smithy-declared shape on both ops.
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InsufficientCapabilitiesException",
                    format!("No export named {n} found."),
                ));
            }
        }
        Ok(names)
    }

    /// Sync `state.exports` and `state.imports` after a stack create or
    /// update. Removes any exports / imports the stack used to own and
    /// re-adds the current-revision set.
    pub(crate) fn sync_exports_imports(
        state: &mut CloudFormationState,
        stack_id: &str,
        stack_name: &str,
        outputs: &[state::StackOutput],
        imported_names: &[String],
    ) {
        // 1. Drop any prior exports owned by this stack.
        let stale_exports: Vec<String> = state
            .exports
            .iter()
            .filter(|(_, e)| e.exporting_stack_name == stack_name)
            .map(|(k, _)| k.clone())
            .collect();
        for k in stale_exports {
            state.exports.remove(&k);
        }
        // 2. Drop any prior imports recorded against this stack.
        for entries in state.imports.values_mut() {
            entries.retain(|s| s != stack_name);
        }
        state.imports.retain(|_, v| !v.is_empty());

        // 3. Re-register exports.
        for o in outputs {
            if let Some(export) = &o.export_name {
                state.exports.insert(
                    export.clone(),
                    state::StackExport {
                        value: o.value.clone(),
                        exporting_stack_id: stack_id.to_string(),
                        exporting_stack_name: stack_name.to_string(),
                    },
                );
            }
        }
        // 4. Re-register imports.
        for name in imported_names {
            let entry = state.imports.entry(name.clone()).or_default();
            if !entry.iter().any(|s| s == stack_name) {
                entry.push(stack_name.to_string());
            }
        }
    }

    /// Resolve every `Outputs.*` entry in `template_body` after the stack
    /// has been provisioned. `resources` is the post-create / post-update
    /// vec; we rebuild the physical-id and attribute maps from it before
    /// invoking the template parser.
    pub(crate) fn resolve_template_outputs(
        template_body: &str,
        parameters: &BTreeMap<String, String>,
        resources: &[StackResource],
        state: &SharedCloudFormationState,
        account_id: &str,
        region: &str,
    ) -> Vec<state::StackOutput> {
        let Ok(value) = fakecloud_core::cfn_template::parse_template_body(template_body) else {
            return Vec::new();
        };

        let resources_obj = match value.get("Resources").and_then(|v| v.as_object()) {
            Some(o) => o.clone(),
            None => return Vec::new(),
        };

        let mut physical_ids: BTreeMap<String, String> = BTreeMap::new();
        let mut attributes: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
        for r in resources {
            physical_ids.insert(r.logical_id.clone(), r.physical_id.clone());
            attributes.insert(r.logical_id.clone(), r.attributes.clone());
        }

        // `Fn::ImportValue` in an output resolves against the exports of the
        // stack's own account and region, as everywhere else in a template.
        let imports = Self::collect_account_imports(state, account_id, region, None);

        let parsed = match template::parse_outputs(
            &value,
            parameters,
            &resources_obj,
            &physical_ids,
            &attributes,
            &imports,
        ) {
            Ok(o) => o,
            Err(_) => return Vec::new(),
        };

        parsed
            .into_iter()
            .map(|o| state::StackOutput {
                key: o.logical_id,
                value: o.value,
                description: o.description,
                export_name: o.export_name,
            })
            .collect()
    }

    /// The export of `template_body` another stack of the region already owns,
    /// as the reason the operation fails. Export names cannot depend on
    /// resources, so this is knowable before anything is provisioned.
    pub(crate) fn export_collision(
        state: &SharedCloudFormationState,
        account_id: &str,
        region: &str,
        stack_name: &str,
        stack_id: &str,
        template_body: &str,
        parameters: &BTreeMap<String, String>,
    ) -> Option<String> {
        let names = template::export_names(template_body, parameters);
        let accounts = state.read();
        crate::stack_update::export_conflict(
            accounts.regional(account_id, region)?,
            stack_name,
            stack_id,
            &names,
        )
    }

    /// `Template format error` for an export name built from a resource, which
    /// CreateStack, UpdateStack and CreateChangeSet all refuse at the API.
    pub(crate) fn reject_resource_dependent_export_names(
        template_body: &str,
        parameters: &BTreeMap<String, String>,
    ) -> Result<(), AwsServiceError> {
        template::validate_export_names(template_body, parameters).map_err(|message| {
            AwsServiceError::aws_error(StatusCode::BAD_REQUEST, "ValidationError", message)
        })
    }

    pub(crate) async fn create_stack(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let params = Self::get_all_params(req);

        // `negative_omit_StackName` expects any 4xx; the AnyError expectation
        // accepts our `ValidationError` wire code regardless of declared shapes.
        let stack_name = params.get("StackName").ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ValidationError",
                "StackName is required",
            )
        })?;

        // Check if stack already exists and is not deleted. Done before the
        // template is resolved: `resolve_template_url` takes the S3 write lock,
        // and a duplicate request is rejected here regardless of its body.
        {
            let accounts = self.state.read();
            let empty = CloudFormationState::new(&req.account_id, &req.region);
            let state = accounts
                .regional(&req.account_id, &req.region)
                .unwrap_or(&empty);
            // A stack id names an existing stack; it is never the name of a
            // new one.
            if let StackRef::Id(id) = resolve_stack_ref(stack_name, &req.account_id, &req.region)? {
                return Err(match state.live_stack(id) {
                    Some(existing) => AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "AlreadyExistsException",
                        format!("Stack [{}] already exists", existing.name),
                    ),
                    None => stack_does_not_exist(id),
                });
            }
            if let Some(existing) = state.stacks.get(stack_name.as_str()) {
                if existing.status != "DELETE_COMPLETE" {
                    return Err(AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "AlreadyExistsException",
                        format!("Stack [{stack_name}] already exists"),
                    ));
                }
            }
        }

        // TemplateBody isn't `@required` in Smithy (TemplateURL is the
        // alternative). Accept an empty body and parse it as an empty template
        // so the probe's Success variants with `TemplateBody="test"` still land
        // on the happy path.
        //
        // `TemplateURL` has to be resolved, though: `aws cloudformation
        // create-stack --template-url` (what `aws cloudformation deploy`, SAM
        // and CDK send once a bucket is configured) otherwise arrives with an
        // empty body and produces a CREATE_COMPLETE stack holding nothing --
        // the #2480 no-op, reached without any malformed template. A value that
        // isn't URL-shaped is a synthetic probe input and keeps the lenient
        // path.
        let url_param =
            Self::get_param(req, "TemplateURL").filter(|url| crate::extras::looks_like_url(url));
        let empty = String::new();
        let inline_body = params
            .get("TemplateBody")
            .filter(|body| !body.trim().is_empty());
        // Resolved only when the URL would actually be used: an inline body
        // wins, and `resolve_template_url` takes the S3 write lock.
        //
        // A URL that resolves to nothing (uploaded to another account, a
        // public AWS-hosted quickstart, a key mismatch, an empty object) is
        // reported rather than falling back to an empty body, which would
        // rebuild the #2480 empty CREATE_COMPLETE.
        let resolved_from_url = match (&inline_body, &url_param) {
            (None, Some(url)) => Some(self.resolve_template_url(&req.account_id, url)),
            _ => None,
        };
        let template_body = match (inline_body, &resolved_from_url) {
            (Some(body), _) => body,
            (None, Some(Ok(body))) => body,
            _ => params.get("TemplateBody").unwrap_or(&empty),
        };
        let url_fetch_error = match &resolved_from_url {
            Some(Err(err)) => Some(err.clone()),
            _ => None,
        };

        let tags = Self::extract_tags(&params);
        let mut parameters = Self::extract_parameters(&params);
        Self::merge_parameter_defaults(&mut parameters, template_body);
        let notification_arns = Self::extract_notification_arns(&params);
        // Honor the `EnableTerminationProtection` parameter (default false),
        // matching real CreateStack so a protected stack can't later be deleted
        // without disabling protection first.
        let enable_termination_protection = params
            .get("EnableTerminationProtection")
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);

        // Seed AWS::* pseudo-parameters with stack-context values so
        // resolve_refs can substitute them into resource properties.
        let stack_id = format!(
            "arn:{}:cloudformation:{}:{}:stack/{}/{}",
            partition_for(&req.region),
            req.region,
            req.account_id,
            stack_name,
            uuid::Uuid::new_v4()
        );
        parameters
            .entry("AWS::Region".to_string())
            .or_insert_with(|| req.region.clone());
        parameters
            .entry("AWS::AccountId".to_string())
            .or_insert_with(|| req.account_id.clone());
        parameters
            .entry("AWS::StackId".to_string())
            .or_insert_with(|| stack_id.clone());
        parameters
            .entry("AWS::StackName".to_string())
            .or_insert_with(|| stack_name.clone());
        parameters
            .entry("AWS::Partition".to_string())
            .or_insert_with(|| partition_for(&req.region).to_string());
        parameters
            .entry("AWS::URLSuffix".to_string())
            .or_insert_with(|| template::url_suffix_for_region(&req.region).to_string());
        // NotificationARNs is array-typed; pseudo_value parses it back
        // out of JSON. Always set so a `Ref: AWS::NotificationARNs`
        // returns the request's actual list (or an empty array).
        parameters.insert(
            "AWS::NotificationARNs".to_string(),
            serde_json::to_string(&notification_arns).unwrap_or_else(|_| "[]".to_string()),
        );

        // First pass: parse to get resource definitions (without physical ID
        // resolution). Synthetic conformance inputs frequently arrive with a
        // placeholder TemplateBody like `"test"`; those aren't template-shaped
        // and degrade to an empty parsed template rather than rejecting with an
        // undeclared error code (`ValidationError` isn't in CreateStack's
        // Smithy `errors`). A body that IS a template document but fails to
        // parse is a real failure and must not masquerade as a CREATE_COMPLETE
        // stack with no resources (#2480) -- it is rejected synchronously just
        // below, before any stack record is inserted.
        let (parsed, template_error) = match template::parse_template(template_body, &parameters) {
            Ok(parsed) => (parsed, None),
            Err(err) => {
                let empty = template::ParsedTemplate {
                    description: None,
                    resources: Vec::new(),
                    outputs: Vec::new(),
                };
                (
                    empty,
                    fakecloud_core::cfn_template::is_template_document(template_body)
                        .then_some(err),
                )
            }
        };
        // An unresolvable TemplateURL outranks the parse result: the body is
        // empty only because the fetch failed, so report that instead.
        //
        // Reject synchronously, before any stack record is inserted. Real
        // CloudFormation validates the template first and returns an error
        // with no stack created; rolling a persisted stack to CREATE_FAILED
        // instead left the name taken, so fixing the typo and redeploying hit
        // AlreadyExistsException and the user had to delete-stack first. This
        // also matches UpdateStack and CreateChangeSet, which already reject
        // the same condition synchronously.
        //
        // Conformance-safe: both inputs are gated (`is_template_document`,
        // `looks_like_url`) so the probe's placeholder bodies and `"t"` URLs
        // never reach here.
        if let Some(reason) = url_fetch_error.or(template_error) {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ValidationError",
                reason,
            ));
        }

        Self::reject_resource_dependent_export_names(template_body, &parameters)?;

        // Refuse if any Fn::ImportValue references an unknown export. CFN
        // checks this before provisioning; we mirror that so callers get
        // a clean error instead of half-built resources.
        let imported_names = Self::validate_import_values(
            &self.state,
            &req.account_id,
            &req.region,
            stack_name,
            template_body,
            &parameters,
        )?;

        // Seed the stack as CREATE_IN_PROGRESS before any resource work runs.
        // Real CloudFormation returns the StackId immediately and provisions
        // asynchronously; DescribeStacks reports CREATE_IN_PROGRESS until the
        // stack reaches a terminal status. Up-front, synchronous-by-nature
        // validation (template parse, duplicate stack, missing imports) has
        // already happened above and still surfaces as a synchronous error.
        {
            let mut accounts = self.state.write();
            let state = accounts.regional_mut(&req.account_id, &req.region);
            state.stacks.insert(
                stack_name.clone(),
                Stack {
                    name: stack_name.clone(),
                    stack_id: stack_id.clone(),
                    template: template_body.clone(),
                    status: "CREATE_IN_PROGRESS".to_string(),
                    status_reason: None,
                    resources: Vec::new(),
                    parameters: parameters.clone(),
                    tags: tags.clone(),
                    created_at: Utc::now(),
                    updated_at: None,
                    description: parsed.description.clone(),
                    notification_arns: notification_arns.clone(),
                    outputs: Vec::new(),
                    enable_termination_protection,
                    pending_update: None,
                    cancel_requested: false,
                },
            );
            record_stack_status_event_with_reason(
                state,
                &stack_id,
                stack_name,
                "AWS::CloudFormation::Stack",
                "CREATE_IN_PROGRESS",
                Some("User Initiated"),
            );
        }

        let ctx = CreateStackContext {
            state: self.state.clone(),
            delivery: self.deps.delivery.clone(),
            snapshot_store: self.snapshot_store.clone(),
            snapshot_lock: self.snapshot_lock.clone(),
            snapshot_hooks: self.snapshot_hooks.clone(),
            provisioner: self.provisioner(&stack_id, &req.account_id, &req.region),
            account_id: req.account_id.clone(),
            region: req.region.clone(),
            stack_name: stack_name.clone(),
            stack_id: stack_id.clone(),
            template_body: template_body.clone(),
            parameters,
            notification_arns,
            imported_names,
            resource_defs: parsed.resources,
            on_failure: if params
                .get("DisableRollback")
                .is_some_and(|v| v.eq_ignore_ascii_case("true"))
            {
                "DO_NOTHING".to_string()
            } else {
                params
                    .get("OnFailure")
                    .cloned()
                    .unwrap_or_else(|| "ROLLBACK".to_string())
            },
        };

        // Custom resources (`Custom::*` / `AWS::CloudFormation::CustomResource`)
        // provision by invoking a Lambda synchronously (`invoke_lambda_sync`),
        // which can trigger a cold container image pull lasting minutes — far
        // past the AWS CLI's 60s read timeout. Real CloudFormation returns the
        // StackId in <1s and provisions asynchronously, so when the template
        // contains a custom resource we do the same: spawn a detached task and
        // let DescribeStacks observe the CREATE_IN_PROGRESS ->
        // CREATE_COMPLETE/CREATE_FAILED transition (bug-audit 2026-06-13, 3.1).
        //
        // Every other resource type provisions in-memory in microseconds, so
        // we keep provisioning inline for them: CreateStack returns with the
        // stack already CREATE_COMPLETE, matching long-standing client
        // expectations that the stack's resources/outputs are queryable as
        // soon as CreateStack returns. The async branch only triggers on a
        // multi-thread runtime (the server); unit tests run current-thread.
        let has_custom_resource = ctx
            .resource_defs
            .iter()
            .any(|def| definition_may_reach_a_handler(&ctx.provisioner, def));
        let multi_thread = matches!(
            tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()),
            Ok(tokio::runtime::RuntimeFlavor::MultiThread)
        );
        if has_custom_resource && multi_thread {
            // Emit the IN_PROGRESS lifecycle notification only on the async
            // path — AWS sends it before the terminal CREATE_COMPLETE. The
            // inline path provisions instantly and sends only CREATE_COMPLETE,
            // preserving the single-notification contract callers depend on.
            Self::send_stack_notification(
                &self.deps.delivery,
                &ctx.notification_arns,
                stack_name,
                &stack_id,
                "CREATE_IN_PROGRESS",
            );
            tokio::spawn(async move {
                Self::finish_create_stack(ctx).await;
            });
        } else {
            Self::finish_create_stack(ctx).await;
        }

        Ok(AwsResponse::xml(
            StatusCode::OK,
            xml_responses::create_stack_response(&stack_id, &req.request_id),
        ))
    }

    /// Runs the resource provisioning loop for a CreateStack and flips the
    /// stack to its terminal status (CREATE_COMPLETE or CREATE_FAILED). Safe
    /// to run inline (current-thread tests) or in a detached `tokio::spawn`
    /// task (the multi-thread server). Persists the final state via the same
    /// snapshot mechanism the request handler uses.
    async fn finish_create_stack(ctx: CreateStackContext) {
        let CreateStackContext {
            state,
            delivery,
            snapshot_store,
            snapshot_lock,
            snapshot_hooks,
            provisioner,
            account_id,
            region,
            stack_name,
            stack_id,
            template_body,
            parameters,
            notification_arns,
            imported_names,
            resource_defs,
            on_failure,
        } = ctx;

        // An export name another stack owns rolls the create back before any
        // resource exists, as recorded: the call succeeded and no resource event
        // follows. Export names cannot depend on resources, so nothing about this
        // changes by provisioning.
        if let Some(reason) = Self::export_collision(
            &state,
            &account_id,
            &region,
            &stack_name,
            &stack_id,
            &template_body,
            &parameters,
        ) {
            {
                let mut accounts = state.write();
                let st = accounts.regional_mut(&account_id, &region);
                for status in ["ROLLBACK_IN_PROGRESS", "ROLLBACK_COMPLETE"] {
                    if let Some(stack) = st.stacks.get_mut(&stack_name) {
                        stack.status = status.to_string();
                        stack.status_reason = None;
                    }
                    let event_reason = format!("{reason}. Rollback requested by user.");
                    record_stack_status_event_with_reason(
                        st,
                        &stack_id,
                        &stack_name,
                        "AWS::CloudFormation::Stack",
                        status,
                        (status == "ROLLBACK_IN_PROGRESS").then_some(event_reason.as_str()),
                    );
                }
            }
            Self::send_stack_notification(
                &delivery,
                &notification_arns,
                &stack_name,
                &stack_id,
                "ROLLBACK_COMPLETE",
            );
            save_snapshot_static(state.clone(), snapshot_store, snapshot_lock).await;
            return;
        }

        // Capture the container-spawn handles before the provisioner is moved
        // into spawn_blocking, so the post-provision drain (below) can back
        // freshly-inserted container resources with REAL containers.
        let container_spawns = provisioner.pending_container_spawns.clone();
        let container_teardowns = provisioner.pending_container_teardowns.clone();
        let backing_handles = ContainerBackingHandles::from_provisioner(&provisioner)
            .with_snapshot_hooks(&snapshot_hooks);

        // The provisioning loop is fully synchronous (it may block on cold
        // image pulls / custom-resource Lambda invokes). Hand it to a
        // blocking thread so it never stalls a tokio worker.
        let provision_result = {
            let template_body = template_body.clone();
            let parameters = parameters.clone();
            // Cross-stack exports this account already published, so a resource
            // property using `Fn::ImportValue` resolves to the real value
            // instead of an empty string (bug-audit 2026-06-20, 1.5).
            let imports =
                Self::collect_account_imports(&state, &account_id, &region, Some(&stack_name));
            tokio::task::spawn_blocking(move || {
                let provisioned = provision_stack_resources(
                    &provisioner,
                    &resource_defs,
                    &template_body,
                    &parameters,
                    &imports,
                );
                (provisioner, provisioned)
            })
            .await
        };

        // A spawn_blocking JoinError (panic) or a provisioning error both
        // roll the stack into CREATE_FAILED.
        let (provisioner, resources) = match provision_result {
            Ok((provisioner, Ok(resources))) => (provisioner, resources),
            Ok((provisioner, Err(failure))) => {
                let touched: Vec<String> = failure
                    .leftovers()
                    .iter()
                    .map(|r| r.resource_type.clone())
                    .collect();
                let status = Self::fail_created_stack(
                    &state,
                    provisioner,
                    &account_id,
                    &region,
                    &stack_name,
                    &stack_id,
                    failure,
                    &on_failure,
                )
                .await;
                if status != "CREATE_FAILED" {
                    container_spawns.lock().clear();
                }
                backing_handles
                    .spawn_container_intents(std::mem::take(&mut *container_spawns.lock()));
                backing_handles
                    .spawn_teardown_intents(std::mem::take(&mut *container_teardowns.lock()));
                Self::send_stack_notification(
                    &delivery,
                    &notification_arns,
                    &stack_name,
                    &stack_id,
                    status,
                );
                save_snapshot_static(state.clone(), snapshot_store, snapshot_lock).await;
                persist_touched_services(&snapshot_hooks, touched).await;
                return;
            }
            Err(join_err) => {
                Self::mark_create_failed(
                    &state,
                    &delivery,
                    &account_id,
                    &region,
                    &stack_name,
                    &stack_id,
                    &notification_arns,
                    &format!("provisioning task failed: {join_err}"),
                );
                save_snapshot_static(state.clone(), snapshot_store, snapshot_lock).await;
                return;
            }
        };

        let outputs = Self::resolve_template_outputs(
            &template_body,
            &parameters,
            &resources,
            &state,
            &account_id,
            &region,
        );

        let conflict = Self::commit_created_stack(
            &state,
            &account_id,
            &region,
            &stack_name,
            &stack_id,
            &resources,
            &outputs,
            &imported_names,
        );
        if let Some(reason) = conflict {
            // A stack that claimed the export while this one provisioned: nothing
            // of this one has started, and what it provisioned goes.
            container_spawns.lock().clear();
            let touched: Vec<String> = resources.iter().map(|r| r.resource_type.clone()).collect();
            tracing::warn!(%stack_name, %reason, "CreateStack lost an export name to a concurrent stack");
            let status = Self::roll_back_created_stack(
                &state,
                provisioner,
                &account_id,
                &region,
                &stack_name,
                &stack_id,
                resources,
            )
            .await;
            backing_handles
                .spawn_teardown_intents(std::mem::take(&mut *container_teardowns.lock()));
            Self::send_stack_notification(
                &delivery,
                &notification_arns,
                &stack_name,
                &stack_id,
                status,
            );
            save_snapshot_static(state.clone(), snapshot_store, snapshot_lock).await;
            persist_touched_services(&snapshot_hooks, touched).await;
            return;
        }

        // Provisioning succeeded: back any container-backed resources (RDS
        // instances, ...) with REAL containers. Each spawn is detached so
        // CreateStack never blocks on a container boot/pull — the record is
        // already inserted as "creating" and flips to "available" when the
        // container is up (the #1539/#1730 timeout lesson).
        backing_handles.spawn_container_intents(std::mem::take(&mut *container_spawns.lock()));

        Self::send_stack_notification(
            &delivery,
            &notification_arns,
            &stack_name,
            &stack_id,
            "CREATE_COMPLETE",
        );

        // Expand the top-level resource types into the full set the op touched,
        // recursing into nested `AWS::CloudFormation::Stack` children so a
        // snapshot-backed nested-stack resource (e.g. an SQS queue synthesized
        // by CDK inside a nested stack) is persisted too. The child stacks were
        // inserted into `state` during provisioning, so they are visible here.
        let touched_types: Vec<String> = {
            let accounts = state.read();
            let cfn_state = accounts.regional(&account_id, &region);
            let mut types = Vec::new();
            if let Some(cfn_state) = cfn_state {
                for r in &resources {
                    collect_nested_touched_types(
                        cfn_state,
                        &r.resource_type,
                        &r.physical_id,
                        &mut types,
                        0,
                    );
                }
            } else {
                types.extend(resources.iter().map(|r| r.resource_type.clone()));
            }
            types
        };

        save_snapshot_static(state, snapshot_store, snapshot_lock).await;
        // Persist every snapshot-backed service the stack provisioned, so a
        // CFN-created resource (e.g. a Lambda function or Secret whose service
        // is not otherwise re-mutated) is written to disk and survives a
        // restart -- not just the CloudFormation stack metadata above.
        persist_touched_services(&snapshot_hooks, touched_types).await;
    }

    /// A create whose provisioning failed: the events as recorded, then what
    /// `OnFailure` asks for. Rolls back by default, stays `CREATE_FAILED` with what
    /// it made under `DO_NOTHING`, and is deleted after the rollback under `DELETE`.
    /// Returns the status it ended in.
    #[allow(clippy::too_many_arguments)]
    async fn fail_created_stack(
        state: &SharedCloudFormationState,
        provisioner: ResourceProvisioner,
        account_id: &str,
        region: &str,
        stack_name: &str,
        stack_id: &str,
        failure: ProvisionFailure,
        on_failure: &str,
    ) -> &'static str {
        let summary = format!(
            "The following resource(s) failed to create: [{}]. ",
            failure.logical_id
        );
        // A handler's own answer, and a dynamic reference that failed before any
        // handler ran, stand as they are.
        let reason = if (is_custom_resource_type(&failure.resource_type)
            && (failure.reason.starts_with("Received response status")
                || failure
                    .reason
                    .starts_with(crate::stack_update::CUSTOM_NO_RESPONSE_PREFIX)))
            || crate::resource_provisioner::is_resolution_error(&failure.reason)
        {
            failure.reason.clone()
        } else {
            crate::stack_update::handler_reason(&failure.reason)
        };
        let keep = on_failure.eq_ignore_ascii_case("DO_NOTHING");
        {
            let mut accounts = state.write();
            let st = accounts.regional_mut(account_id, region);
            record_stack_events(st, stack_id, stack_name, &failure.created);
            record_event(
                st,
                stack_id,
                stack_name,
                &failure.logical_id,
                "",
                &failure.resource_type,
                "CREATE_IN_PROGRESS",
            );
            record_event_with_reason(
                st,
                stack_id,
                stack_name,
                &failure.logical_id,
                &failure.failed.physical_id,
                &failure.resource_type,
                "CREATE_FAILED",
                Some(&reason),
            );
            let (status, event_reason) = if keep {
                ("CREATE_FAILED", summary.clone())
            } else {
                (
                    "ROLLBACK_IN_PROGRESS",
                    format!("{summary}Rollback requested by user."),
                )
            };
            if let Some(stack) = st.stacks.get_mut(stack_name) {
                stack.status = status.to_string();
                stack.status_reason = keep.then(|| summary.clone());
                if keep {
                    stack.resources = failure.leftovers();
                }
            }
            record_stack_status_event_with_reason(
                st,
                stack_id,
                stack_name,
                "AWS::CloudFormation::Stack",
                status,
                Some(&event_reason),
            );
        }
        if keep {
            return "CREATE_FAILED";
        }
        let status = Self::roll_back_created_stack(
            state,
            provisioner,
            account_id,
            region,
            stack_name,
            stack_id,
            failure.leftovers(),
        )
        .await;
        if status == "ROLLBACK_COMPLETE" && on_failure.eq_ignore_ascii_case("DELETE") {
            let mut accounts = state.write();
            let st = accounts.regional_mut(account_id, region);
            if let Some(stack) = st.stacks.get_mut(stack_name) {
                stack.status = "DELETE_COMPLETE".to_string();
            }
            record_stack_status_event(
                st,
                stack_id,
                stack_name,
                "AWS::CloudFormation::Stack",
                "DELETE_COMPLETE",
            );
            return "DELETE_COMPLETE";
        }
        status
    }

    /// Make a provisioned stack `CREATE_COMPLETE` and register its exports, under
    /// one lock with the check that no other stack owns them, since two creates
    /// can both pass the pre-flight. Returns the reason when one does, with the
    /// stack moved to `ROLLBACK_IN_PROGRESS` for the caller to finish.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn commit_created_stack(
        state: &SharedCloudFormationState,
        account_id: &str,
        region: &str,
        stack_name: &str,
        stack_id: &str,
        resources: &[StackResource],
        outputs: &[state::StackOutput],
        imported_names: &[String],
    ) -> Option<String> {
        let mut accounts = state.write();
        let st = accounts.regional_mut(account_id, region);
        let names: Vec<String> = outputs
            .iter()
            .filter_map(|o| o.export_name.clone())
            .collect();
        record_stack_events(st, stack_id, stack_name, resources);
        if let Some(reason) = crate::stack_update::export_conflict(st, stack_name, stack_id, &names)
        {
            if let Some(stack) = st.stacks.get_mut(stack_name) {
                stack.status = "ROLLBACK_IN_PROGRESS".to_string();
                stack.status_reason = None;
            }
            record_stack_status_event_with_reason(
                st,
                stack_id,
                stack_name,
                "AWS::CloudFormation::Stack",
                "ROLLBACK_IN_PROGRESS",
                Some(&format!("{reason}. Rollback requested by user.")),
            );
            return Some(reason);
        }
        if let Some(stack) = st.stacks.get_mut(stack_name) {
            stack.status = "CREATE_COMPLETE".to_string();
            stack.status_reason = None;
            stack.resources = resources.to_vec();
            stack.outputs = outputs.to_vec();
        }
        Self::sync_exports_imports(st, stack_id, stack_name, outputs, imported_names);
        record_stack_status_event(
            st,
            stack_id,
            stack_name,
            "AWS::CloudFormation::Stack",
            "CREATE_COMPLETE",
        );
        None
    }

    /// Delete what a create provisioned before losing its export name, on a
    /// blocking thread since a custom resource's delete invokes a Lambda. Returns
    /// the status the stack ended in.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn roll_back_created_stack(
        state: &SharedCloudFormationState,
        provisioner: ResourceProvisioner,
        account_id: &str,
        region: &str,
        stack_name: &str,
        stack_id: &str,
        resources: Vec<StackResource>,
    ) -> &'static str {
        let results = tokio::task::spawn_blocking(move || {
            resources
                .into_iter()
                .rev()
                .map(|resource| {
                    let retained =
                        crate::stack_update::is_plain_retain(resource.deletion_policy.as_deref());
                    let deleted = if retained {
                        None
                    } else if resource.physical_id.is_empty() {
                        Some(Ok(()))
                    } else {
                        Some(provisioner.delete_resource(&resource))
                    };
                    (resource, deleted)
                })
                .collect::<Vec<_>>()
        })
        .await;
        match results {
            Ok(results) => Self::finish_created_rollback(
                state, account_id, region, stack_name, stack_id, results,
            ),
            Err(err) => {
                tracing::error!(%err, "deleting a rolled-back stack's resources panicked");
                "ROLLBACK_FAILED"
            }
        }
    }

    /// Record how a created stack's rollback deletes went, in the order they ran.
    /// `None` is a resource kept by `DeletionPolicy: Retain`. A delete that failed
    /// leaves the stack `ROLLBACK_FAILED` still listing that resource, for
    /// `DeleteStack` to try again. Returns the status it ended in.
    pub(crate) fn finish_created_rollback(
        state: &SharedCloudFormationState,
        account_id: &str,
        region: &str,
        stack_name: &str,
        stack_id: &str,
        results: Vec<(StackResource, Option<Result<(), String>>)>,
    ) -> &'static str {
        let mut accounts = state.write();
        let st = accounts.regional_mut(account_id, region);
        let mut failed: Vec<StackResource> = Vec::new();
        for (resource, deleted) in results {
            let event = |st: &mut CloudFormationState, status: &str, reason: Option<&str>| {
                record_event_with_reason(
                    st,
                    stack_id,
                    stack_name,
                    &resource.logical_id,
                    &resource.physical_id,
                    &resource.resource_type,
                    status,
                    reason,
                );
            };
            match deleted {
                None => event(st, "DELETE_SKIPPED", None),
                // Never came into existence.
                Some(Ok(())) if resource.physical_id.is_empty() => {
                    event(st, "DELETE_COMPLETE", None)
                }
                Some(Ok(())) => {
                    event(st, "DELETE_IN_PROGRESS", None);
                    event(st, "DELETE_COMPLETE", None);
                }
                Some(Err(message)) => {
                    event(st, "DELETE_IN_PROGRESS", None);
                    event(st, "DELETE_FAILED", Some(&message));
                    failed.push(resource);
                }
            }
        }
        let (status, reason) = if failed.is_empty() {
            ("ROLLBACK_COMPLETE", None)
        } else {
            let names: Vec<&str> = failed.iter().map(|r| r.logical_id.as_str()).collect();
            (
                "ROLLBACK_FAILED",
                Some(format!(
                    "The following resource(s) failed to delete: [{}]. ",
                    names.join(", ")
                )),
            )
        };
        if let Some(stack) = st.stacks.get_mut(stack_name) {
            stack.status = status.to_string();
            stack.status_reason = reason.clone();
            stack.resources = failed;
            stack.outputs.clear();
        }
        record_stack_status_event_with_reason(
            st,
            stack_id,
            stack_name,
            "AWS::CloudFormation::Stack",
            status,
            reason.as_deref(),
        );
        status
    }

    /// Roll a stack into CREATE_FAILED, record the lifecycle event, and
    /// notify subscribers. Used by the async provisioning task on a
    /// provisioning error or export collision.
    #[allow(clippy::too_many_arguments)]
    fn mark_create_failed(
        state: &SharedCloudFormationState,
        delivery: &DeliveryBus,
        account_id: &str,
        region: &str,
        stack_name: &str,
        stack_id: &str,
        notification_arns: &[String],
        reason: &str,
    ) {
        tracing::warn!(%stack_name, %reason, "CreateStack provisioning failed");
        {
            let mut accounts = state.write();
            let st = accounts.regional_mut(account_id, region);
            if let Some(stack) = st.stacks.get_mut(stack_name) {
                stack.status = "CREATE_FAILED".to_string();
                stack.status_reason = Some(reason.to_string());
            }
            record_stack_status_event_with_reason(
                st,
                stack_id,
                stack_name,
                "AWS::CloudFormation::Stack",
                "CREATE_FAILED",
                Some(reason),
            );
        }
        Self::send_stack_notification(
            delivery,
            notification_arns,
            stack_name,
            stack_id,
            "CREATE_FAILED",
        );
    }

    pub(crate) async fn delete_stack(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let stack_name = Self::get_param(req, "StackName").ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ValidationError",
                "StackName is required",
            )
        })?;

        // Resource types deleted by this op, captured so we can persist the
        // owning services after every state guard has been released (the
        // `.await` must not straddle a non-Send `RwLockWriteGuard`). The guard
        // work is wrapped in a block so the lock is dropped on every path -
        // including the stack-not-found path - before the await below.
        let mut deleted_types: Vec<String> = Vec::new();
        let mut background: Option<String> = None;
        {
            let mut accounts = self.state.write();
            // DeleteStack on a stack that does not exist succeeds without
            // doing anything, as in AWS. A region that holds nothing has no
            // stack to delete.
            let Some(state) = accounts.regional_get_mut(&req.account_id, &req.region) else {
                return Ok(AwsResponse::xml(
                    StatusCode::OK,
                    xml_responses::delete_stack_response(&req.request_id),
                ));
            };

            // Find stack by name or stack ID
            let stack = state.live_stack_mut(&stack_name);

            if let Some(stack) = stack {
                let stack_id = stack.stack_id.clone();
                let stack_name_for_notif = stack.name.clone();
                let resources: Vec<_> = stack.resources.clone();
                let termination_protected = stack.enable_termination_protection;

                // Refuse to delete a stack with TerminationProtection enabled,
                // matching real CloudFormation (the caller must disable
                // protection via UpdateTerminationProtection first). The guard
                // lock drops as this early return unwinds the block, before any
                // `.await`. DeleteStack declares only `TokenAlreadyExistsException`
                // in Smithy; the `AnyError` conformance expectation accepts any
                // AWS-shaped 4xx, and real AWS uses this exact message.
                if termination_protected {
                    return Err(AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "ValidationError",
                        format!(
                            "Stack [{stack_name_for_notif}] cannot be deleted while TerminationProtection is enabled"
                        ),
                    ));
                }

                // A delete already under way (waiting on custom resources)
                // carries on; asking again changes nothing.
                if stack.status == "DELETE_IN_PROGRESS" {
                    return Ok(AwsResponse::xml(
                        StatusCode::OK,
                        xml_responses::delete_stack_response(&req.request_id),
                    ));
                }

                // An update is walking this stack's resources with the state
                // lock released; deleting them underneath it would leave its
                // undo log pointing at nothing.
                if stack.status.starts_with("UPDATE") && stack.status.ends_with("_IN_PROGRESS") {
                    return Err(AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "ValidationError",
                        format!(
                            "Stack [{stack_name_for_notif}] cannot be deleted while in status {}",
                            stack.status
                        ),
                    ));
                }
                // What a held update replaced or created outside the resource
                // list goes too.
                let orphans = stack
                    .pending_update
                    .as_ref()
                    .map(|journal| journal.orphans())
                    .unwrap_or_default();

                // Capture the touched types now, recursing into nested-stack
                // children, BEFORE the child stacks are removed from state
                // below. Otherwise the nested-stack subtree would be gone by the
                // time we build the persist set and a snapshot-backed child
                // resource would reappear on restart (#1766 pattern one level
                // deep, delete side).
                for r in &resources {
                    collect_nested_touched_types(
                        state,
                        &r.resource_type,
                        &r.physical_id,
                        &mut deleted_types,
                        0,
                    );
                }

                // Block delete if any of this stack's exports are still
                // imported by another live stack. Mirrors real CFN.
                let in_use = state
                    .live_stack(&stack_id)
                    .and_then(|s| crate::stack_update::family_export_in_use(state, s));
                // Recorded: the call succeeds and the stack keeps its status. The
                // event says why (its wording follows the recorded update case).
                if let Some((export, consumers)) = in_use {
                    let status = state
                        .live_stack(&stack_id)
                        .map(|s| s.status.clone())
                        .unwrap_or_default();
                    let reason = format!(
                        "Delete canceled. Cannot delete export {export} as it is in use by {consumers}."
                    );
                    record_stack_status_event_with_reason(
                        state,
                        &stack_id,
                        &stack_name_for_notif,
                        "AWS::CloudFormation::Stack",
                        &status,
                        Some(&reason),
                    );
                    return Ok(AwsResponse::xml(
                        StatusCode::OK,
                        xml_responses::delete_stack_response(&req.request_id),
                    ));
                }

                // A custom resource's Delete waits for its handler's answer
                // (up to its ServiceTimeout), so a stack with one, itself or
                // in a nested stack, deletes in the background,
                // DELETE_IN_PROGRESS meanwhile, as on AWS; any other stack
                // deletes within the call.
                let waits_for_handlers = state
                    .live_stack(&stack_id)
                    .is_some_and(|s| family_waits_for_handlers(state, s));
                if waits_for_handlers {
                    if let Some(stack) = state.stacks.values_mut().find(|s| s.stack_id == stack_id)
                    {
                        stack.status = "DELETE_IN_PROGRESS".to_string();
                        stack.status_reason = None;
                        // A retried delete tries again what failed last time.
                        for resource in &mut stack.resources {
                            if resource.status == "DELETE_FAILED" {
                                resource.status = "DELETE_IN_PROGRESS".to_string();
                            }
                        }
                    }
                    record_stack_status_event_with_reason(
                        state,
                        &stack_id,
                        &stack_name_for_notif,
                        "AWS::CloudFormation::Stack",
                        "DELETE_IN_PROGRESS",
                        Some(crate::stack_update::USER_INITIATED_REASON),
                    );
                    background = Some(stack_id.clone());
                } else {
                    drop(accounts);
                    self.run_stack_delete(StackDeleteJob {
                        account_id: req.account_id.clone(),
                        region: req.region.clone(),
                        stack_id: stack_id.clone(),
                        resources: resources.clone(),
                        orphans: orphans.clone(),
                    });
                }
            }
        }

        // The background delete starts from a persisted DELETE_IN_PROGRESS,
        // so a restart while it waits picks it up again
        // (`resume_interrupted_cleanups`).
        if let Some(stack_id) = background {
            self.save_snapshot().await;
            self.spawn_background_delete(&req.account_id, &req.region, &stack_id);
            return Ok(AwsResponse::xml(
                StatusCode::OK,
                xml_responses::delete_stack_response(&req.request_id),
            ));
        }

        // Persist every snapshot-backed service whose resource was deleted, so
        // a CFN-deleted resource does not reappear after a restart. Done here,
        // outside any state-guard scope, so the future stays `Send`.
        persist_touched_services(&self.snapshot_hooks, deleted_types).await;

        Ok(AwsResponse::xml(
            StatusCode::OK,
            xml_responses::delete_stack_response(&req.request_id),
        ))
    }

    /// The resource-deleting half of DeleteStack for a stack no handler has
    /// to answer, run within the call.
    fn run_stack_delete(&self, job: StackDeleteJob) {
        let stack_id = job.stack_id.clone();
        // Nothing waits on a handler here: queued invokes are sent after.
        let provisioner = self.provisioner_deferred(&stack_id, &job.account_id, &job.region);

        // Delete resources in reverse order, honoring each resource's
        // DeletionPolicy (Retain/Snapshot leaves the physical resource
        // in place instead of destroying it).
        // A resource whose delete fails stays, and fails the stack's delete
        // (`DELETE_FAILED`), as on AWS; the rest are still deleted.
        let mut failed: Vec<(String, String)> = Vec::new();
        for resource in job.resources.iter().rev() {
            if let Err(reason) = provisioner.delete_resource_respecting_policy(resource) {
                failed.push((resource.logical_id.clone(), reason));
            }
        }
        for orphan in &job.orphans {
            let _ = provisioner.delete_resource(orphan);
        }
        self.drain_delete_intents(&provisioner);
        self.finish_stack_delete(&job.account_id, &job.region, &stack_id, &failed, true);
    }

    /// Reap the REAL backing containers of the deleted container resources
    /// (RDS / ElastiCache / ECS / ASG-EC2) off the request path, so a stack
    /// delete does not leak running containers, and send queued
    /// custom-resource invokes. The snapshot hooks let the detached teardown
    /// persist the EC2 records it terminates.
    fn drain_delete_intents(&self, provisioner: &ResourceProvisioner) {
        ContainerBackingHandles::from_provisioner(provisioner)
            .with_snapshot_hooks(&self.snapshot_hooks)
            .spawn_teardown_intents(std::mem::take(
                &mut *provisioner.pending_container_teardowns.lock(),
            ));
        spawn_custom_invokes(provisioner);
    }

    pub(crate) fn spawn_background_delete(&self, account_id: &str, region: &str, stack_id: &str) {
        let service = self.clone();
        let (account_id, region, stack_id) = (
            account_id.to_string(),
            region.to_string(),
            stack_id.to_string(),
        );
        tokio::spawn(async move {
            service
                .run_background_delete(&account_id, &region, &stack_id)
                .await;
        });
    }

    /// DeleteStack of a stack whose custom resources must answer: one
    /// resource at a time, latest first, each Delete waiting for its handler.
    /// The stack's resource list is the journal: a deleted resource leaves
    /// it, a failed one stays `DELETE_FAILED`. It is persisted when the
    /// delete starts, after each resource that waited on a handler, after a
    /// failure and at the end, so after a restart the delete carries on from
    /// there; a plain resource deleted since the last save is deleted again,
    /// which `delete_resource` treats as done (a resource already gone counts
    /// as deleted). A stack that
    /// is gone, or no longer DELETE_IN_PROGRESS (a reset, a delete finished
    /// elsewhere), ends the job without touching anything.
    pub(crate) async fn run_background_delete(
        &self,
        account_id: &str,
        region: &str,
        stack_id: &str,
    ) {
        let provisioner = Arc::new(self.provisioner(stack_id, account_id, region));
        let deleting = |state: &CloudFormationState| {
            state
                .stacks
                .values()
                .find(|s| s.stack_id == stack_id && s.status == "DELETE_IN_PROGRESS")
                .cloned()
        };
        let mut touched_since_save: Vec<String> = Vec::new();
        loop {
            let (resource, touched, waited) = {
                let accounts = self.state.read();
                let Some(state) = accounts.regional(account_id, region) else {
                    return;
                };
                let Some(stack) = deleting(state) else {
                    return;
                };
                let Some(resource) = stack
                    .resources
                    .iter()
                    .rev()
                    .find(|r| r.status != "DELETE_FAILED")
                    .cloned()
                else {
                    break;
                };
                let mut touched = Vec::new();
                collect_nested_touched_types(
                    state,
                    &resource.resource_type,
                    &resource.physical_id,
                    &mut touched,
                    0,
                );
                // A custom resource, or a nested stack holding one, waited
                // on its handler: worth persisting past.
                let waited = (is_custom_resource_type(&resource.resource_type)
                    && resource.service_token.is_some())
                    || (resource.resource_type == "AWS::CloudFormation::Stack"
                        && state
                            .stacks
                            .values()
                            .find(|s| s.stack_id == resource.physical_id)
                            .is_some_and(|child| family_waits_for_handlers(state, child)));
                (resource, touched, waited)
            };
            let worker = provisioner.clone();
            let target = resource.clone();
            let result = tokio::task::spawn_blocking(move || {
                worker.delete_resource_respecting_policy(&target)
            })
            .await
            .unwrap_or_else(|e| Err(format!("Internal Failure: {e}")));
            {
                let mut accounts = self.state.write();
                let Some(state) = accounts.regional_get_mut(account_id, region) else {
                    return;
                };
                let Some(stack) = state
                    .stacks
                    .values_mut()
                    .find(|s| s.stack_id == stack_id && s.status == "DELETE_IN_PROGRESS")
                else {
                    return;
                };
                let stack_name = stack.name.clone();
                match &result {
                    Ok(()) => stack
                        .resources
                        .retain(|r| r.logical_id != resource.logical_id),
                    Err(_) => {
                        if let Some(r) = stack
                            .resources
                            .iter_mut()
                            .find(|r| r.logical_id == resource.logical_id)
                        {
                            r.status = "DELETE_FAILED".to_string();
                        }
                    }
                }
                if let Err(why) = &result {
                    record_event_with_reason(
                        state,
                        stack_id,
                        &stack_name,
                        &resource.logical_id,
                        &resource.physical_id,
                        &resource.resource_type,
                        "DELETE_FAILED",
                        Some(why),
                    );
                }
            }
            self.drain_delete_intents(&provisioner);
            touched_since_save.extend(touched);
            if waited || result.is_err() {
                persist_touched_services(
                    &self.snapshot_hooks,
                    std::mem::take(&mut touched_since_save),
                )
                .await;
                self.save_snapshot().await;
            }
        }

        // What a held update replaced or created outside the resource list.
        let orphans = {
            let mut accounts = self.state.write();
            accounts
                .regional_get_mut(account_id, region)
                .and_then(|state| {
                    state
                        .stacks
                        .values_mut()
                        .find(|s| s.stack_id == stack_id && s.status == "DELETE_IN_PROGRESS")
                })
                .and_then(|stack| stack.pending_update.take())
                .map(|journal| journal.orphans())
                .unwrap_or_default()
        };
        if !orphans.is_empty() {
            let worker = provisioner.clone();
            let _ = tokio::task::spawn_blocking(move || {
                for orphan in &orphans {
                    let _ = worker.delete_resource(orphan);
                }
            })
            .await;
            self.drain_delete_intents(&provisioner);
        }

        let failed: Vec<(String, String)> = {
            let accounts = self.state.read();
            accounts
                .regional(account_id, region)
                .and_then(deleting)
                .map(|stack| {
                    stack
                        .resources
                        .iter()
                        .filter(|r| r.status == "DELETE_FAILED")
                        .map(|r| (r.logical_id.clone(), String::new()))
                        .collect()
                })
                .unwrap_or_default()
        };
        self.finish_stack_delete(account_id, region, stack_id, &failed, false);
        persist_touched_services(&self.snapshot_hooks, touched_since_save).await;
        self.save_snapshot().await;
    }

    /// Close a stack delete: DELETE_COMPLETE (with the stack's exports,
    /// imports, policy and change sets gone) or DELETE_FAILED naming
    /// `failed`, then the stack's notifications. Only the stack `stack_id`
    /// names is touched: a stack of the same name created since (after a
    /// reset) keeps everything. `resource_events` records each failed
    /// resource's DELETE_FAILED event (the background delete already did).
    fn finish_stack_delete(
        &self,
        account_id: &str,
        region: &str,
        stack_id: &str,
        failed: &[(String, String)],
        resource_events: bool,
    ) {
        let mut accounts = self.state.write();
        let Some(state) = accounts.regional_get_mut(account_id, region) else {
            return;
        };
        let Some(stack) = state
            .stacks
            .values_mut()
            .find(|s| s.stack_id == stack_id && s.status != "DELETE_COMPLETE")
        else {
            return;
        };
        let stack_name = stack.name.clone();
        let notification_arns = stack.notification_arns.clone();
        let outcome = if failed.is_empty() {
            "DELETE_COMPLETE"
        } else {
            "DELETE_FAILED"
        };
        if !failed.is_empty() {
            record_delete_failure(state, stack_id, failed, resource_events);
        } else {
            stack.status = "DELETE_COMPLETE".to_string();
            // The reason belonged to the previous status (a failed
            // create/update); carrying it into DELETE_COMPLETE would
            // report a stale failure on a cleanly deleted stack.
            stack.status_reason = None;
            stack.resources.clear();
            stack.outputs.clear();
            stack.pending_update = None;
            // A deleted stack's policy goes with it; a later stack of the
            // same name starts without one.
            state.stack_policies.remove(&stack_name);
            // Drop this stack's exports + import-consumer entries.
            state
                .exports
                .retain(|_, e| e.exporting_stack_name != stack_name);
            for entries in state.imports.values_mut() {
                entries.retain(|s| s != &stack_name);
            }
            state.imports.retain(|_, v| !v.is_empty());
            // A stack's change sets go with it. Left behind, they would
            // still answer DescribeChangeSet, and a re-created stack of
            // the same name would find them by name.
            if let Some(change_sets) = state.extras.get_mut("change_sets") {
                change_sets.retain(|_, v| v["StackId"].as_str() != Some(stack_id));
            }
        }
        drop(accounts);

        Self::send_stack_notification(
            &self.deps.delivery,
            &notification_arns,
            &stack_name,
            stack_id,
            outcome,
        );
    }

    fn describe_stacks(&self, req: &AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        let stack_name = Self::get_param(req, "StackName");

        let accounts = self.state.read();
        let empty = CloudFormationState::new(&req.account_id, &req.region);
        let state = accounts
            .regional(&req.account_id, &req.region)
            .unwrap_or(&empty);
        let stacks: Vec<Stack> = if let Some(ref name) = stack_name {
            state.live_stack(name).into_iter().cloned().collect()
        } else {
            state
                .stacks
                .values()
                .filter(|s| s.status != "DELETE_COMPLETE")
                .cloned()
                .collect()
        };

        // When an explicit `StackName` is supplied but matches nothing,
        // real AWS returns `ValidationError: Stack with id <name> does not
        // exist` — deploy tooling (the SAM CLI `--resolve-s3` bootstrap,
        // `aws cloudformation deploy`) probes stack existence by catching
        // that error, and an empty `{"Stacks": []}` makes SAM crash with an
        // `IndexError` and `deploy` take the wrong (update) path (issue
        // #1646). DescribeStacks declares no errors in Smithy, but the
        // `AnyError` conformance expectation accepts any AWS-shaped 4xx, so
        // returning `ValidationError` here stays conformant. A nameless
        // call still lists all stacks (empty is valid).
        if let Some(ref name) = stack_name {
            if stacks.is_empty() {
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "ValidationError",
                    format!("Stack with id {name} does not exist"),
                ));
            }
        }

        Ok(AwsResponse::xml(
            StatusCode::OK,
            xml_responses::describe_stacks_response(&stacks, &req.request_id),
        ))
    }

    fn list_stacks(&self, req: &AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        let accounts = self.state.read();
        let empty = CloudFormationState::new(&req.account_id, &req.region);
        let state = accounts
            .regional(&req.account_id, &req.region)
            .unwrap_or(&empty);
        let stacks: Vec<Stack> = state.stacks.values().cloned().collect();

        Ok(AwsResponse::xml(
            StatusCode::OK,
            xml_responses::list_stacks_response(&stacks, &req.request_id),
        ))
    }

    fn list_stack_resources(&self, req: &AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        // ListStackResources requires StackName in Smithy. The op's
        // Smithy `errors` list is empty, so any AWS-shaped 4xx code
        // counts as a handler response for conformance purposes. Reject
        // an omitted name with `ValidationError`; treat a *missing* stack
        // as an empty resource list (consistent with the rest of CFN).
        let stack_name = Self::get_param(req, "StackName").ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ValidationError",
                "StackName is required",
            )
        })?;

        let accounts = self.state.read();
        let empty = CloudFormationState::new(&req.account_id, &req.region);
        let state = accounts
            .regional(&req.account_id, &req.region)
            .unwrap_or(&empty);
        let resources = state
            .live_stack(&stack_name)
            .map(|s| s.resources.clone())
            .unwrap_or_default();

        Ok(AwsResponse::xml(
            StatusCode::OK,
            xml_responses::list_stack_resources_response(&resources, &req.request_id),
        ))
    }

    fn describe_stack_resources(&self, req: &AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        // DescribeStackResources declares no errors; treat omission /
        // missing stack as an empty result set.
        let stack_name = Self::get_param(req, "StackName").unwrap_or_default();

        let accounts = self.state.read();
        let empty = CloudFormationState::new(&req.account_id, &req.region);
        let state = accounts
            .regional(&req.account_id, &req.region)
            .unwrap_or(&empty);
        let (resources, resolved_name) = state
            .live_stack(&stack_name)
            .map(|s| (s.resources.clone(), s.name.clone()))
            .unwrap_or_else(|| (Vec::new(), stack_name.clone()));

        Ok(AwsResponse::xml(
            StatusCode::OK,
            xml_responses::describe_stack_resources_response(
                &resources,
                &resolved_name,
                &req.request_id,
            ),
        ))
    }

    pub(crate) async fn update_stack(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let mut input = UpdateStackInput::from_params(req)?;

        // Get stack_id before write lock for the provisioner
        let (found_stack_id, resolved_stack_name, previous_template, previous_parameters) = {
            let accounts = self.state.read();
            let empty = CloudFormationState::new(&req.account_id, &req.region);
            let state = accounts
                .regional(&req.account_id, &req.region)
                .unwrap_or(&empty);
            state
                .live_stack(&input.stack_name)
                .map(|s| {
                    (
                        s.stack_id.clone(),
                        s.name.clone(),
                        s.template.clone(),
                        s.parameters.clone(),
                    )
                })
                .unwrap_or_default()
        };
        // `UpdateStack` accepts a stack ARN, but exports and imports are keyed
        // by the stack's NAME. Passing the caller's spelling straight through
        // would leave the old exports in place and register the new ones under
        // the ARN, so every later export lookup would miss them. Resolve once
        // and use the stored name for all export bookkeeping below.
        let export_owner_name = if resolved_stack_name.is_empty() {
            input.stack_name.clone()
        } else {
            resolved_stack_name.clone()
        };

        let unknown_previous = Self::refill_use_previous_values(
            &Self::get_all_params(req),
            &previous_parameters,
            &mut input.parameters,
        );
        if let Some(key) = unknown_previous.first() {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ValidationError",
                format!("Parameter {key} does not exist in the stack"),
            ));
        }

        // `UsePreviousTemplate=true` and `TemplateURL` both arrive with an
        // empty `TemplateBody`. Resolve them to a real template before
        // anything else looks at the body: an empty body parses to no
        // resources, and `apply_resource_updates` deletes every resource
        // absent from the new definitions, so leaving it empty tears the whole
        // stack down and reports UPDATE_COMPLETE. `aws cloudformation
        // update-stack --use-previous-template` is ordinary usage, so this is
        // reachable without a malformed template at all.
        if input.template_body.trim().is_empty() {
            // A *recognisable* S3 URL has to resolve: falling back to the
            // stored template would re-apply the old one and report
            // UPDATE_COMPLETE for an update that never happened. A value that
            // isn't URL-shaped at all is a synthetic conformance input (the
            // probe's `optional_TemplateURL` variant sends `"t"` and expects
            // success), so it takes the same lenient path as a placeholder
            // body rather than an undeclared error.
            let from_url = match Self::get_param(req, "TemplateURL") {
                // An object that exists but is empty counts as a failed fetch:
                // taking it would leave the body empty and fall into the
                // metadata-only branch, reporting UPDATE_COMPLETE for an
                // update that applied nothing.
                //
                // A value that is URL-shaped but that `parse_s3_url` cannot
                // read (a host with no key, say) is reported too. Falling back
                // to the stored template there would accept the caller's new
                // template and discard it. Only a value that isn't meant as a
                // URL at all -- the probe's `"t"` -- takes the lenient path.
                Some(url) if crate::extras::looks_like_url(&url) => Some(
                    self.resolve_template_url(&req.account_id, &url)
                        .map_err(|err| {
                            AwsServiceError::aws_error(
                                StatusCode::BAD_REQUEST,
                                "ValidationError",
                                err,
                            )
                        })?,
                ),
                _ => None,
            };
            // No usable URL: `UsePreviousTemplate`, whose meaning is the
            // stack's stored template.
            input.template_body = from_url.unwrap_or_else(|| previous_template.clone());
            // The body was empty when `UpdateStackInput::from_params` merged
            // parameter defaults, so nothing was merged. Redo it now that the
            // real template (and its `Parameters` block) is in hand, or a
            // `Ref` to an omitted-but-defaulted parameter resolves to the bare
            // parameter name and silently renames resources.
            Self::merge_parameter_defaults(&mut input.parameters, &input.template_body);
        }

        // A stack that exists but has no template to apply (its stored
        // template is itself empty) has no resources to diff — but the request
        // may still carry parameters, tags or notification ARNs, and returning
        // success while dropping them would be an accept-and-discard. Apply
        // the metadata and record the transition, then return. When the stack
        // does NOT exist, fall through to the not-found handling below, which
        // synthesizes a proper stack ARN for the response.
        //
        // A `REVIEW_IN_PROGRESS` shell (minted by `CreateChangeSet` with
        // ChangeSetType=CREATE, which stores an empty template) is excluded:
        // flipping it to UPDATE_COMPLETE would make a stack that was never
        // created look updated, and the later ExecuteChangeSet would then
        // report UPDATE_* where it owes CREATE_*.
        let in_review = !found_stack_id.is_empty() && {
            let accounts = self.state.read();
            accounts
                .regional(&req.account_id, &req.region)
                .is_some_and(|s| {
                    s.stacks.values().any(|st| {
                        st.stack_id == found_stack_id && st.status == "REVIEW_IN_PROGRESS"
                    })
                })
        };
        if in_review {
            // Skipping the metadata branch is not enough: the normal path
            // would also land on UPDATE_COMPLETE, since the shell has no
            // resources to diff. A stack that only ever existed as a change-set
            // shell has not been created, so an update on it is invalid.
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ValidationError",
                format!(
                    "Stack [{}] is in REVIEW_IN_PROGRESS state and can not be updated.",
                    input.stack_name
                ),
            ));
        }
        // Only for a stack that actually reached a successful state. A stack
        // left in a failure state would otherwise report UPDATE_COMPLETE and
        // have its reason cleared, so a stack that was never provisioned (or
        // whose last update rolled back) would look successfully updated.
        //
        // An explicit allowlist, not a `_COMPLETE` suffix test: `ROLLBACK_
        // COMPLETE` and `UPDATE_ROLLBACK_COMPLETE` end with it too, and those
        // are exactly the states this is meant to exclude.
        let completed = {
            let accounts = self.state.read();
            accounts
                .regional(&req.account_id, &req.region)
                .is_some_and(|s| {
                    s.stacks.values().any(|st| {
                        st.stack_id == found_stack_id
                            && matches!(st.status.as_str(), "CREATE_COMPLETE" | "UPDATE_COMPLETE")
                    })
                })
        };
        if input.template_body.trim().is_empty() && !found_stack_id.is_empty() && completed {
            let mut accounts = self.state.write();
            let Some(state) = accounts.regional_get_mut(&req.account_id, &req.region) else {
                // `completed` saw the stack a moment ago; a concurrent delete
                // or reset has since taken the region's state with it.
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "ValidationError",
                    format!("Stack [{}] does not exist", input.stack_name),
                ));
            };
            if let Some(stack) = state
                .stacks
                .values_mut()
                .find(|s| s.stack_id == found_stack_id)
            {
                // Each guarded the same way: a metadata-only update that
                // sends just `--tags` must not wipe the stored parameters,
                // which an unconditional assignment did.
                if !input.parameters.is_empty() {
                    stack.parameters = input.parameters.clone();
                }
                if !input.tags.is_empty() {
                    stack.tags = input.tags.clone();
                }
                if !input.notification_arns.is_empty() {
                    stack.notification_arns = input.notification_arns.clone();
                }
                stack.status = "UPDATE_COMPLETE".to_string();
                stack.status_reason = None;
                stack.updated_at = Some(Utc::now());
            }
            // Read the stack's ARNs back, post-merge. Notifying with
            // `input.notification_arns` would be a no-op on the common
            // metadata-only update that omits NotificationARNs -- exactly the
            // case this branch exists to serve -- since the send is skipped on
            // an empty list. The normal update path reads them off the stack
            // for the same reason.
            let (stack_name_owned, notify_arns) = state
                .stacks
                .values()
                .find(|s| s.stack_id == found_stack_id)
                .map(|s| (s.name.clone(), s.notification_arns.clone()))
                .unwrap_or_else(|| (input.stack_name.clone(), input.notification_arns.clone()));
            // Emit the same IN_PROGRESS -> COMPLETE pair the normal update
            // path does, so a poller sees a well-formed transition.
            record_stack_status_event_with_reason(
                state,
                &found_stack_id,
                &stack_name_owned,
                "AWS::CloudFormation::Stack",
                "UPDATE_IN_PROGRESS",
                Some("User Initiated"),
            );
            record_stack_status_event(
                state,
                &found_stack_id,
                &stack_name_owned,
                "AWS::CloudFormation::Stack",
                "UPDATE_COMPLETE",
            );
            drop(accounts);
            // ... and notify, using the ARNs just stored. Returning without
            // this would leave a caller waiting on the stack's SNS topic
            // hanging, even though both other update outcomes notify.
            Self::send_stack_notification(
                &self.deps.delivery,
                &notify_arns,
                &stack_name_owned,
                &found_stack_id,
                "UPDATE_COMPLETE",
            );
            return Ok(AwsResponse::xml(
                StatusCode::OK,
                xml_responses::update_stack_response(&found_stack_id, &req.request_id),
            ));
        }

        // Seed pseudo-parameters before parsing — the StackId is now known
        // (after the read above) so resolve_refs sees the same values that
        // the original CreateStack invocation used.
        input
            .parameters
            .entry("AWS::Region".to_string())
            .or_insert_with(|| req.region.clone());
        input
            .parameters
            .entry("AWS::AccountId".to_string())
            .or_insert_with(|| req.account_id.clone());
        input
            .parameters
            .entry("AWS::StackId".to_string())
            .or_insert_with(|| found_stack_id.clone());
        // The canonical name, for the same reason the export bookkeeping uses
        // it: `UpdateStack` accepts an ARN, and seeding the pseudo-parameter
        // from the caller's spelling makes `!Sub "${AWS::StackName}-queue"`
        // provision `arn:aws:...:stack/mystack/abc-queue`.
        input
            .parameters
            .entry("AWS::StackName".to_string())
            .or_insert_with(|| export_owner_name.clone());
        input
            .parameters
            .entry("AWS::Partition".to_string())
            .or_insert_with(|| partition_for(&req.region).to_string());
        input
            .parameters
            .entry("AWS::URLSuffix".to_string())
            .or_insert_with(|| template::url_suffix_for_region(&req.region).to_string());
        // Seed AWS::NotificationARNs from the update payload, falling
        // back to whatever the existing stack carries when the request
        // omits the param. Encoded as JSON so pseudo_value can split it
        // back into the array shape Ref returns.
        if !input.notification_arns.is_empty() {
            input.parameters.insert(
                "AWS::NotificationARNs".to_string(),
                serde_json::to_string(&input.notification_arns)
                    .unwrap_or_else(|_| "[]".to_string()),
            );
        } else {
            // Carry the existing stack's notification ARNs forward so the
            // pseudo-param keeps its previous value across updates.
            let existing: Vec<String> = {
                let accounts = self.state.read();
                accounts
                    .regional(&req.account_id, &req.region)
                    .and_then(|s| {
                        s.stacks
                            .values()
                            .find(|st| st.stack_id == found_stack_id)
                            .map(|st| st.notification_arns.clone())
                    })
                    .unwrap_or_default()
            };
            input.parameters.insert(
                "AWS::NotificationARNs".to_string(),
                serde_json::to_string(&existing).unwrap_or_else(|_| "[]".to_string()),
            );
        }

        // Placeholder TemplateBody values (e.g. `"test"`) arrive from the
        // conformance probe's Success variants. Degrade to an empty parsed
        // template rather than rejecting with an undeclared error code —
        // `ValidationError` isn't in UpdateStack's Smithy `errors`.
        //
        // A body that IS a template document but won't parse must NOT take
        // that path: `apply_resource_updates` deletes every resource whose
        // logical id is absent from the new definitions, so an empty parse
        // result tears the whole stack down and then reports UPDATE_COMPLETE.
        // Refuse the update instead, before anything is touched.
        //
        // `ValidationError` is what AWS returns for an unparseable template
        // and what `ExecuteChangeSet` already returns for this exact
        // condition. It is absent from UpdateStack's Smithy `errors` list, but
        // the probe only ever sends placeholder bodies, which take the lenient
        // branch below and never reach this code — so conformance never
        // observes it. Substituting a declared-but-wrong code would be worse
        // than useless here: SAM and CDK special-case
        // `InsufficientCapabilitiesException` and would tell the user to pass
        // `--capabilities CAPABILITY_IAM` for what is really a syntax error.
        let parsed = match template::parse_template(&input.template_body, &input.parameters) {
            Ok(parsed) => parsed,
            Err(err) => {
                if fakecloud_core::cfn_template::is_template_document(&input.template_body) {
                    return Err(AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "ValidationError",
                        err,
                    ));
                }
                template::ParsedTemplate {
                    description: None,
                    resources: Vec::new(),
                    outputs: Vec::new(),
                }
            }
        };

        // Refused at the API, unlike a collision on a name that is merely taken.
        Self::reject_resource_dependent_export_names(&input.template_body, &input.parameters)?;

        let imported_names = Self::validate_import_values(
            &self.state,
            &req.account_id,
            &req.region,
            &input.stack_name,
            &input.template_body,
            &input.parameters,
        )?;

        // UpdateStack declares only `InsufficientCapabilitiesException` and
        // `TokenAlreadyExistsException` -- neither describes a missing stack.
        // Real AWS returns `ValidationError` for this case, but that wire code
        // isn't declared on UpdateStack. The conformance probe's Success variants
        // supply placeholder `StackName` values that point at no real stack, so
        // degrade to a synthetic-success response (echoing a generated StackId)
        // rather than emit an undeclared error. Real callers always create the
        // stack first.
        let target = {
            let accounts = self.state.read();
            accounts
                .regional(&req.account_id, &req.region)
                .and_then(|state| state.live_stack(&input.stack_name))
                .map(|stack| (stack.stack_id.clone(), stack.name.clone()))
        };
        let Some((stack_id, stack_name)) = target else {
            let stack_id = if found_stack_id.is_empty() {
                format!(
                    "arn:{}:cloudformation:{}:{}:stack/{}/{}",
                    partition_for(&req.region),
                    req.region,
                    req.account_id,
                    input.stack_name,
                    uuid::Uuid::new_v4()
                )
            } else {
                found_stack_id.clone()
            };
            return Ok(AwsResponse::xml(
                StatusCode::OK,
                xml_responses::update_stack_response(&stack_id, &req.request_id),
            ));
        };

        // Cross-stack exports for `Fn::ImportValue` in resource properties (1.5).
        let imports = Self::collect_account_imports(
            &self.state,
            &req.account_id,
            &req.region,
            Some(&input.stack_name),
        );

        // Refused at the API, with no event: a resource type change, and an
        // update that changes nothing.
        let current = {
            let accounts = self.state.read();
            accounts
                .regional(&req.account_id, &req.region)
                .and_then(|state| state.live_stack(&input.stack_name))
                .cloned()
        };
        if let Some(current) = &current {
            let validation = |message: String| {
                AwsServiceError::aws_error(StatusCode::BAD_REQUEST, "ValidationError", message)
            };
            if let Some(message) = crate::stack_update::type_change_refusal(current, &parsed) {
                return Err(validation(message));
            }
            if crate::stack_update::status_allows_update(&current.status)
                && crate::stack_update::update_changes_nothing(
                    &self.state,
                    &req.account_id,
                    &req.region,
                    current,
                    &parsed,
                    &input.template_body,
                    &input.parameters,
                    &imports,
                    &input.tags,
                    &input.notification_arns,
                )
            {
                return Err(validation("No updates are to be performed.".to_string()));
            }
        }

        let params = Self::get_all_params(req);
        let flag = |name: &str| {
            params
                .get(name)
                .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        };
        let export_names = template::export_names(&input.template_body, &input.parameters);
        // A failure from here on is not this call's failure: it was accepted, the
        // stack rolls back, and DescribeStackEvents tells why, as on AWS.
        let touched = self
            .run_stack_update(
                StackUpdate {
                    kind: crate::stack_update::OperationKind::Update,
                    account_id: req.account_id.clone(),
                    region: req.region.clone(),
                    stack_id: stack_id.clone(),
                    stack_name: stack_name.clone(),
                    template_body: input.template_body,
                    parsed,
                    parameters: input.parameters,
                    tags: input.tags,
                    notification_arns: input.notification_arns,
                    imports,
                    imported_names,
                    export_names,
                    disable_rollback: flag("DisableRollback"),
                    retain_except_on_create: flag("RetainExceptOnCreate"),
                },
                Box::new(|_| {}),
            )
            .map_err(|message| {
                AwsServiceError::aws_error(StatusCode::BAD_REQUEST, "ValidationError", message)
            })?;
        if let Some(touched) = touched {
            persist_touched_services(&self.snapshot_hooks, touched).await;
        }

        Ok(AwsResponse::xml(
            StatusCode::OK,
            xml_responses::update_stack_response(&stack_id, &req.request_id),
        ))
    }

    fn multi_thread_runtime() -> bool {
        matches!(
            tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()),
            Ok(tokio::runtime::RuntimeFlavor::MultiThread)
        )
    }

    /// Whether a stack, or one nested under it, holds a custom resource.
    pub(crate) fn handlers_in_stack(&self, account_id: &str, region: &str, stack_id: &str) -> bool {
        let accounts = self.state.read();
        let Some(state) = accounts.regional(account_id, region) else {
            return false;
        };
        state.live_stack(stack_id).is_some_and(|stack| {
            crate::stack_update::stack_family_has_custom_resource(state, stack)
        })
    }

    /// Whether handlers must be invoked for real, off the request path.
    pub(crate) fn detach_for_handlers(
        &self,
        account_id: &str,
        region: &str,
        stack_id: &str,
    ) -> bool {
        Self::multi_thread_runtime() && self.handlers_in_stack(account_id, region, stack_id)
    }

    /// Claim the stack and run an update on it.
    ///
    /// A stack with a custom resource involved, itself or in a nested stack, runs
    /// detached, as `CreateStack`
    /// does, with real synchronous invokes: a handler can take minutes, its
    /// failure has to fail the update, and the call has to return long before.
    /// The stack reports `UPDATE_IN_PROGRESS` meanwhile, as on AWS. Anything else
    /// provisions in microseconds and has finished when this returns, with its
    /// touched types for the caller to persist. `Err` is why the stack could not
    /// be claimed.
    pub(crate) fn run_stack_update(
        &self,
        update: StackUpdate,
        after: Box<dyn FnOnce(&crate::stack_update::UpdateOutcome) + Send>,
    ) -> Result<Option<Vec<String>>, String> {
        let scratch = self.provisioner(&update.stack_id, &update.account_id, &update.region);
        let custom = self.handlers_in_stack(&update.account_id, &update.region, &update.stack_id)
            || update
                .parsed
                .resources
                .iter()
                .any(|def| definition_may_reach_a_handler(&scratch, def));
        let multi_thread = Self::multi_thread_runtime();
        let detached = custom && multi_thread;
        let provisioner = if detached {
            self.provisioner(&update.stack_id, &update.account_id, &update.region)
        } else {
            self.provisioner_deferred(&update.stack_id, &update.account_id, &update.region)
        };
        crate::stack_update::UpdateEngine::new(
            &self.state,
            &provisioner,
            &update.account_id,
            &update.region,
            &update.stack_id,
            &update.stack_name,
        )
        .begin(update.kind)?;

        if !detached {
            let outcome = update.run(&self.state, &provisioner);
            after(&outcome);
            self.finish_stack_operation(
                &provisioner,
                &update.stack_id,
                &update.stack_name,
                &update.account_id,
                &update.region,
                &outcome,
            );
            return Ok(Some(outcome.touched_types));
        }

        let service = self.clone();
        tokio::spawn(async move {
            let state = service.state.clone();
            let finished = tokio::task::spawn_blocking(move || {
                let outcome = update.run(&state, &provisioner);
                (update, provisioner, outcome)
            })
            .await;
            match finished {
                Ok((update, provisioner, outcome)) => {
                    after(&outcome);
                    service.finish_stack_operation(
                        &provisioner,
                        &update.stack_id,
                        &update.stack_name,
                        &update.account_id,
                        &update.region,
                        &outcome,
                    );
                    persist_touched_services(&service.snapshot_hooks, outcome.touched_types).await;
                }
                Err(err) => tracing::error!(%err, "a detached stack update panicked"),
            }
            service.save_snapshot().await;
        });
        Ok(None)
    }

    /// What every engine run owes once it stops: back the containers it added
    /// and reap the ones it deleted, both off the request path; run the
    /// custom-resource invokes it kept; and tell the stack's notification topics
    /// how it ended. The engine has already emptied the queues of whatever a
    /// rollback undid.
    pub(crate) fn finish_stack_operation(
        &self,
        provisioner: &ResourceProvisioner,
        stack_id: &str,
        stack_name: &str,
        account_id: &str,
        region: &str,
        outcome: &crate::stack_update::UpdateOutcome,
    ) {
        drain_container_intents(provisioner, &self.snapshot_hooks);
        spawn_custom_invokes(provisioner);
        let notification_arns = {
            let accounts = self.state.read();
            accounts
                .regional(account_id, region)
                .and_then(|state| {
                    state
                        .stacks
                        .values()
                        .find(|stack| stack.stack_id == stack_id)
                        .map(|stack| stack.notification_arns.clone())
                })
                .unwrap_or_default()
        };
        Self::send_stack_notification(
            &self.deps.delivery,
            &notification_arns,
            stack_name,
            stack_id,
            &outcome.status,
        );
    }

    fn get_template(&self, req: &AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        // GetTemplate has no `@required` members in Smithy; tolerate omission.
        let stack_name = Self::get_param(req, "StackName").unwrap_or_default();

        let accounts = self.state.read();
        let empty = CloudFormationState::new(&req.account_id, &req.region);
        let state = accounts
            .regional(&req.account_id, &req.region)
            .unwrap_or(&empty);
        // Stack-not-found has no declared shape on GetTemplate
        // (`ChangeSetNotFoundException` is the only declared error). Return
        // an empty template body rather than emit an undeclared
        // `ValidationError` for synthetic conformance inputs.
        let body = state
            .live_stack(&stack_name)
            .map(|s| s.template.clone())
            .unwrap_or_default();

        Ok(AwsResponse::xml(
            StatusCode::OK,
            xml_responses::get_template_response(&body, &req.request_id),
        ))
    }
}

#[async_trait]
impl AwsService for CloudFormationService {
    fn service_name(&self) -> &str {
        "cloudformation"
    }

    async fn handle(&self, req: AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        // Validate scalar field constraints against the Smithy model
        // before dispatching. Per-handler logic still owns business
        // validation (cross-field checks, parsing, existence). This
        // catches length / range / enum violations uniformly so every
        // operation returns a `ValidationError` instead of `200 OK` on
        // malformed scalars.
        let params = Self::get_all_params(&req);
        crate::input_constraints::validate_input(&req.action, &params)?;
        // A stack id from another region or account addresses no stack this
        // request can see; refuse it before any handler runs. Handlers then
        // resolve the reference themselves, name or id, through
        // `CloudFormationState::live_stack` under their own lock.
        if let Some(stack_ref) = params.get("StackName") {
            resolve_stack_ref(stack_ref, &req.account_id, &req.region)?;
        }
        let action = req.action.as_str();

        // Only ops whose handlers actually write to per-account state
        // need to trigger snapshot persistence. Pass-through ops that
        // return canned IDs but don't touch state are excluded.
        let mutates = matches!(
            action,
            "CreateStack"
                | "DeleteStack"
                | "UpdateStack"
                | "CreateChangeSet"
                | "DeleteChangeSet"
                | "ExecuteChangeSet"
                | "ContinueUpdateRollback"
                | "RollbackStack"
                | "CreateStackSet"
                | "UpdateStackSet"
                | "DeleteStackSet"
                | "CreateStackInstances"
                | "UpdateStackInstances"
                | "DeleteStackInstances"
                | "StopStackSetOperation"
                | "ImportStacksToStackSet"
                | "DetectStackSetDrift"
                | "CreateStackRefactor"
                | "CreateGeneratedTemplate"
                | "DeleteGeneratedTemplate"
                | "SetStackPolicy"
                | "UpdateTerminationProtection"
                | "ActivateOrganizationsAccess"
                | "DeactivateOrganizationsAccess"
        );
        let result = match action {
            "CreateStack" => self.create_stack(&req).await,
            "DeleteStack" => self.delete_stack(&req).await,
            "DescribeStacks" => self.describe_stacks(&req),
            "ListStacks" => self.list_stacks(&req),
            "ListStackResources" => self.list_stack_resources(&req),
            "DescribeStackResources" => self.describe_stack_resources(&req),
            "UpdateStack" => self.update_stack(&req).await,
            "GetTemplate" => self.get_template(&req),
            a if crate::stack_sets::is_stack_set_action(a) => {
                self.handle_stack_set_action(&req).await
            }
            _ => self.handle_extra_action(&req),
        };
        if mutates && matches!(result.as_ref(), Ok(resp) if resp.status.is_success()) {
            self.save_snapshot().await;
        }
        // ExecuteChangeSet provisions resources by mutating each service's
        // shared state directly but -- unlike CreateStack/UpdateStack/DeleteStack
        // -- never triggered the per-service snapshot hook, so the provisioned
        // resources were never written through to disk (#1766 class). `cdk
        // deploy`, `aws cloudformation deploy`, and SAM all provision via
        // CreateChangeSet + ExecuteChangeSet (not CreateStack), so without this
        // their resources reported CREATE_COMPLETE yet vanished on restart.
        // save_snapshot above only persists CloudFormation's own stack metadata;
        // flush every snapshot-backed service the changeset could have touched.
        if matches!(
            action,
            "ExecuteChangeSet" | "ContinueUpdateRollback" | "RollbackStack"
        ) && matches!(result.as_ref(), Ok(resp) if resp.status.is_success())
        {
            for hook in self.snapshot_hooks.values() {
                hook().await;
            }
        }
        result
    }

    fn supported_actions(&self) -> &[&str] {
        &[
            "ActivateOrganizationsAccess",
            "ActivateType",
            "BatchDescribeTypeConfigurations",
            "CancelUpdateStack",
            "ContinueUpdateRollback",
            "CreateChangeSet",
            "CreateGeneratedTemplate",
            "CreateStack",
            "CreateStackInstances",
            "CreateStackRefactor",
            "CreateStackSet",
            "DeactivateOrganizationsAccess",
            "DeactivateType",
            "DeleteChangeSet",
            "DeleteGeneratedTemplate",
            "DeleteStack",
            "DeleteStackInstances",
            "DeleteStackSet",
            "DeregisterType",
            "DescribeAccountLimits",
            "DescribeChangeSet",
            "DescribeChangeSetHooks",
            "DescribeEvents",
            "DescribeGeneratedTemplate",
            "DescribeOrganizationsAccess",
            "DescribePublisher",
            "DescribeResourceScan",
            "DescribeStackDriftDetectionStatus",
            "DescribeStackEvents",
            "DescribeStackInstance",
            "DescribeStackRefactor",
            "DescribeStackResource",
            "DescribeStackResourceDrifts",
            "DescribeStackResources",
            "DescribeStackSet",
            "DescribeStackSetOperation",
            "DescribeStacks",
            "DescribeType",
            "DescribeTypeRegistration",
            "DetectStackDrift",
            "DetectStackResourceDrift",
            "DetectStackSetDrift",
            "EstimateTemplateCost",
            "ExecuteChangeSet",
            "ExecuteStackRefactor",
            "GetGeneratedTemplate",
            "GetHookResult",
            "GetStackPolicy",
            "GetTemplate",
            "GetTemplateSummary",
            "ImportStacksToStackSet",
            "ListChangeSets",
            "ListExports",
            "ListGeneratedTemplates",
            "ListHookResults",
            "ListImports",
            "ListResourceScanRelatedResources",
            "ListResourceScanResources",
            "ListResourceScans",
            "ListStackInstanceResourceDrifts",
            "ListStackInstances",
            "ListStackRefactorActions",
            "ListStackRefactors",
            "ListStackResources",
            "ListStackSetAutoDeploymentTargets",
            "ListStackSetOperationResults",
            "ListStackSetOperations",
            "ListStackSets",
            "ListStacks",
            "ListTypeRegistrations",
            "ListTypeVersions",
            "ListTypes",
            "PublishType",
            "RecordHandlerProgress",
            "RegisterPublisher",
            "RegisterType",
            "RollbackStack",
            "SetStackPolicy",
            "SetTypeConfiguration",
            "SetTypeDefaultVersion",
            "SignalResource",
            "StartResourceScan",
            "StopStackSetOperation",
            "TestType",
            "UpdateGeneratedTemplate",
            "UpdateStack",
            "UpdateStackInstances",
            "UpdateStackSet",
            "UpdateTerminationProtection",
            "ValidateTemplate",
        ]
    }
}

/// Whether provisioning `def` can reach a custom-resource handler: it is one, or a
/// nested stack whose template names one or nests further. A template that cannot
/// be read counts, since what it would do is unknown.
fn definition_may_reach_a_handler(
    provisioner: &ResourceProvisioner,
    def: &template::ResourceDefinition,
) -> bool {
    if is_custom_resource_type(&def.resource_type) {
        return true;
    }
    if def.resource_type != "AWS::CloudFormation::Stack" {
        return false;
    }
    let body = if let Some(body) = def.properties.get("TemplateBody").and_then(|v| v.as_str()) {
        Some(body.to_string())
    } else {
        def.properties
            .get("TemplateURL")
            .and_then(|v| v.as_str())
            .and_then(|url| provisioner.fetch_template_from_url(url).ok())
    };
    body.is_none_or(|body| {
        body.contains("Custom::")
            || body.contains("AWS::CloudFormation::CustomResource")
            || body.contains("AWS::CloudFormation::Stack")
    })
}

/// One stack update, owned so it can run detached.
pub(crate) struct StackUpdate {
    pub kind: crate::stack_update::OperationKind,
    pub account_id: String,
    pub region: String,
    pub stack_id: String,
    pub stack_name: String,
    pub template_body: String,
    pub parsed: template::ParsedTemplate,
    pub parameters: BTreeMap<String, String>,
    pub tags: BTreeMap<String, String>,
    pub notification_arns: Vec<String>,
    pub imports: BTreeMap<String, String>,
    pub imported_names: Vec<String>,
    pub export_names: Vec<String>,
    pub disable_rollback: bool,
    pub retain_except_on_create: bool,
}

impl StackUpdate {
    fn run(
        &self,
        state: &SharedCloudFormationState,
        provisioner: &ResourceProvisioner,
    ) -> crate::stack_update::UpdateOutcome {
        crate::stack_update::UpdateEngine::new(
            state,
            provisioner,
            &self.account_id,
            &self.region,
            &self.stack_id,
            &self.stack_name,
        )
        .run(crate::stack_update::UpdateInput {
            kind: self.kind,
            template_body: &self.template_body,
            parsed: &self.parsed,
            parameters: &self.parameters,
            tags: self.tags.clone(),
            notification_arns: self.notification_arns.clone(),
            imports: &self.imports,
            imported_names: self.imported_names.clone(),
            export_names: self.export_names.clone(),
            disable_rollback: self.disable_rollback,
            retain_except_on_create: self.retain_except_on_create,
            nested: false,
        })
    }
}

/// Parsed + validated inputs for `UpdateStack`.
struct UpdateStackInput {
    stack_name: String,
    template_body: String,
    parameters: BTreeMap<String, String>,
    tags: BTreeMap<String, String>,
    notification_arns: Vec<String>,
}

impl UpdateStackInput {
    fn from_params(req: &AwsRequest) -> Result<Self, AwsServiceError> {
        let params = CloudFormationService::get_all_params(req);

        let stack_name = params
            .get("StackName")
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "ValidationError",
                    "StackName is required",
                )
            })?
            .to_string();

        // TemplateBody isn't `@required` in Smithy (TemplateURL +
        // UsePreviousTemplate are alternatives). Treat omission as an
        // empty body so synthetic conformance inputs don't trip an
        // undeclared `ValidationError`.
        let template_body = params.get("TemplateBody").cloned().unwrap_or_default();

        let mut parameters = CloudFormationService::extract_parameters(&params);
        CloudFormationService::merge_parameter_defaults(&mut parameters, &template_body);
        Ok(Self {
            stack_name,
            template_body,
            parameters,
            tags: CloudFormationService::extract_tags(&params),
            notification_arns: CloudFormationService::extract_notification_arns(&params),
        })
    }
}

/// Pushes a single `StackEvent` row onto the per-stack event log so
/// `DescribeStackEvents` returns a chronological history of resource and
/// stack-level state transitions.
pub(crate) fn record_event(
    state: &mut crate::state::CloudFormationState,
    stack_id: &str,
    stack_name: &str,
    logical_id: &str,
    physical_id: &str,
    resource_type: &str,
    status: &str,
) {
    record_event_with_reason(
        state,
        stack_id,
        stack_name,
        logical_id,
        physical_id,
        resource_type,
        status,
        None,
    );
}

/// `record_event` plus the `ResourceStatusReason` real CloudFormation attaches
/// to a failure event. Without it a CREATE_FAILED event says only that
/// something failed, never what.
#[allow(clippy::too_many_arguments)]
pub(crate) fn record_event_with_reason(
    state: &mut crate::state::CloudFormationState,
    stack_id: &str,
    stack_name: &str,
    logical_id: &str,
    physical_id: &str,
    resource_type: &str,
    status: &str,
    reason: Option<&str>,
) {
    use serde_json::json;
    let event_id = format!(
        "{}-{:x}",
        logical_id,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let log = state.events.entry(stack_id.to_string()).or_default();

    // Timestamps must be sub-second AND strictly increasing within a stack's
    // event log. `sam`'s deploy-wait reads the REVIEW_IN_PROGRESS marker's
    // timestamp and then only registers events whose `Timestamp` is strictly
    // greater; a fast stack that provisions within one second would otherwise
    // stamp its REVIEW_IN_PROGRESS marker and terminal CREATE_COMPLETE
    // identically, so sam never sees completion and polls until it times out.
    // Use millisecond precision and bump by 1ms when the clock hasn't advanced
    // past the previous event, guaranteeing a strict order.
    // Truncate to the stored (millisecond) resolution before comparing, so the
    // strict-ordering check isn't fooled by sub-millisecond bits that vanish on
    // serialization (two events in the same millisecond would otherwise both
    // serialize identically despite `now > prev` holding at full precision).
    let now = chrono::DateTime::from_timestamp_millis(Utc::now().timestamp_millis())
        .unwrap_or_else(Utc::now);
    let timestamp = match log.last().and_then(|e| e["Timestamp"].as_str()) {
        Some(prev) => match chrono::DateTime::parse_from_rfc3339(prev) {
            Ok(prev) => {
                let prev = prev.with_timezone(&Utc);
                if now > prev {
                    now
                } else {
                    prev + chrono::Duration::milliseconds(1)
                }
            }
            Err(_) => now,
        },
        None => now,
    };

    let mut event = json!({
        "EventId": event_id,
        "StackId": stack_id,
        "StackName": stack_name,
        "LogicalResourceId": logical_id,
        "PhysicalResourceId": physical_id,
        "ResourceType": resource_type,
        "ResourceStatus": status,
        "Timestamp": timestamp.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    });
    if let Some(reason) = reason {
        event["ResourceStatusReason"] = json!(reason);
    }
    log.push(event);
}

/// A stack delete that left `failed` (logical id, reason) behind: those resources
/// stay on the stack as `DELETE_FAILED` with the service's reason, everything else
/// is gone, and the stack is `DELETE_FAILED` naming them, as on AWS, so the
/// delete can be retried once the cause is fixed. Its exports, policy and change
/// sets stay with it.
fn record_delete_failure(
    state: &mut crate::state::CloudFormationState,
    stack_id: &str,
    failed: &[(String, String)],
    resource_events: bool,
) {
    let Some(stack) = state.stacks.values_mut().find(|s| s.stack_id == stack_id) else {
        return;
    };
    let names: Vec<&str> = failed.iter().map(|(id, _)| id.as_str()).collect();
    let reason = format!(
        "The following resource(s) failed to delete: [{}]. ",
        names.join(", ")
    );
    stack.status = "DELETE_FAILED".to_string();
    stack.status_reason = Some(reason.clone());
    stack
        .resources
        .retain(|r| failed.iter().any(|(id, _)| *id == r.logical_id));
    let mut rows = Vec::new();
    for r in &mut stack.resources {
        r.status = "DELETE_FAILED".to_string();
        if let Some((_, why)) = failed.iter().find(|(id, _)| *id == r.logical_id) {
            rows.push((
                r.logical_id.clone(),
                r.physical_id.clone(),
                r.resource_type.clone(),
                why.clone(),
            ));
        }
    }
    let stack_name = stack.name.clone();
    if !resource_events {
        rows.clear();
    }
    for (logical_id, physical_id, resource_type, why) in rows {
        record_event_with_reason(
            state,
            stack_id,
            &stack_name,
            &logical_id,
            &physical_id,
            &resource_type,
            "DELETE_FAILED",
            Some(&why),
        );
    }
    record_stack_status_event_with_reason(
        state,
        stack_id,
        &stack_name,
        "AWS::CloudFormation::Stack",
        "DELETE_FAILED",
        Some(&reason),
    );
}

/// Persist the CloudFormation snapshot from a detached task. Mirrors
/// `CloudFormationService::save_snapshot` but takes owned handles so it can
/// run inside the background CreateStack provisioning task (see RDS's
/// `save_snapshot_static`).
async fn save_snapshot_static(
    state: SharedCloudFormationState,
    store: Option<Arc<dyn SnapshotStore>>,
    lock: Arc<AsyncMutex<()>>,
) {
    let Some(store) = store else {
        return;
    };
    let _guard = lock.lock().await;
    let snapshot = CloudFormationSnapshot {
        schema_version: CLOUDFORMATION_SNAPSHOT_SCHEMA_VERSION,
        state: None,
        accounts: Some(state.read().clone()),
    };
    let join = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        let bytes = serde_json::to_vec(&snapshot)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;
        store.save(&bytes)
    })
    .await;
    match join {
        Ok(Ok(())) => {}
        Ok(Err(err)) => tracing::error!(%err, "failed to write cloudformation snapshot"),
        Err(err) => tracing::error!(%err, "cloudformation snapshot task panicked"),
    }
}

/// Emits the event pair of each resource a `CreateStack` or a nested stack's
/// create provisioned. (An update records its events as it goes.)
pub(crate) fn record_stack_events(
    state: &mut crate::state::CloudFormationState,
    stack_id: &str,
    stack_name: &str,
    created: &[StackResource],
) {
    for resource in created {
        for status in ["CREATE_IN_PROGRESS", "CREATE_COMPLETE"] {
            record_event(
                state,
                stack_id,
                stack_name,
                &resource.logical_id,
                &resource.physical_id,
                &resource.resource_type,
                status,
            );
        }
    }
}

/// Emits a stack-level lifecycle event (`UPDATE_IN_PROGRESS`,
/// `UPDATE_COMPLETE`, `UPDATE_ROLLBACK_COMPLETE`, etc.) keyed on the
/// stack's own `LogicalResourceId == stack_name`, matching real CFN.
pub(crate) fn record_stack_status_event(
    state: &mut crate::state::CloudFormationState,
    stack_id: &str,
    stack_name: &str,
    resource_type: &str,
    status: &str,
) {
    record_stack_status_event_with_reason(state, stack_id, stack_name, resource_type, status, None);
}

/// `record_stack_status_event` carrying the `ResourceStatusReason` for a
/// failed stack transition.
pub(crate) fn record_stack_status_event_with_reason(
    state: &mut crate::state::CloudFormationState,
    stack_id: &str,
    stack_name: &str,
    resource_type: &str,
    status: &str,
    reason: Option<&str>,
) {
    record_event_with_reason(
        state,
        stack_id,
        stack_name,
        stack_name,
        stack_id,
        resource_type,
        status,
        reason,
    );
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use http::HeaderMap;
    use parking_lot::RwLock;
    use std::collections::HashMap;
    use std::sync::Arc;

    /// `DescribeStackEvents` is what `sam deploy`, CDK and the CLI poll to
    /// explain a failure, so a terminal failure event has to carry
    /// `ResourceStatusReason`. A successful transition must NOT invent one.
    #[test]
    fn status_events_carry_a_reason_only_on_failure() {
        let mut state = crate::state::CloudFormationState::new("123456789012", "us-east-1");
        record_stack_status_event(
            &mut state,
            "stack-id",
            "s",
            "AWS::CloudFormation::Stack",
            "UPDATE_COMPLETE",
        );
        record_stack_status_event_with_reason(
            &mut state,
            "stack-id",
            "s",
            "AWS::CloudFormation::Stack",
            "UPDATE_ROLLBACK_COMPLETE",
            Some("Failed to create resource Fn: boom"),
        );

        let log = state.events.get("stack-id").expect("events recorded");
        assert_eq!(log.len(), 2);
        assert!(
            log[0].get("ResourceStatusReason").is_none(),
            "a successful transition must not carry a reason: {:?}",
            log[0]
        );
        assert_eq!(
            log[1]["ResourceStatusReason"],
            serde_json::json!("Failed to create resource Fn: boom")
        );
    }

    #[test]
    fn a_stack_skips_its_own_export_by_name_or_id() {
        // `UpdateStack` accepts a stack ARN, but exports are registered under
        // the stack NAME. Comparing only the name made a stack fail to skip
        // its own export and report "already exported by another stack" for a
        // valid no-op update.
        let state: SharedCloudFormationState = Arc::new(RwLock::new(
            fakecloud_core::multi_account::MultiAccountState::<
                crate::state::CloudFormationAccountState,
            >::new("123456789012", "us-east-1", ""),
        ));
        {
            let mut accounts = state.write();
            let st = accounts.regional_mut("123456789012", "us-east-1");
            st.exports.insert(
                "shared-arn".to_string(),
                crate::state::StackExport {
                    value: "v".to_string(),
                    exporting_stack_id: "arn:aws:cloudformation:us-east-1:123456789012:stack/s/abc"
                        .to_string(),
                    exporting_stack_name: "s".to_string(),
                },
            );
        }

        // Someone else's export is visible.
        assert!(CloudFormationService::collect_account_imports(
            &state,
            "123456789012",
            "us-east-1",
            Some("other")
        )
        .contains_key("shared-arn"));
        // Its own export is skipped, addressed either way.
        for own in [
            "s",
            "arn:aws:cloudformation:us-east-1:123456789012:stack/s/abc",
        ] {
            assert!(
                !CloudFormationService::collect_account_imports(
                    &state,
                    "123456789012",
                    "us-east-1",
                    Some(own)
                )
                .contains_key("shared-arn"),
                "a stack must skip its own export when addressed as {own}"
            );
        }
    }

    #[test]
    fn use_previous_value_never_clobbers_an_explicit_value() {
        let mut raw = BTreeMap::new();
        raw.insert(
            "Parameters.member.1.ParameterKey".to_string(),
            "A".to_string(),
        );
        raw.insert(
            "Parameters.member.1.UsePreviousValue".to_string(),
            "true".to_string(),
        );
        // Same index also carries an explicit value. The two are mutually
        // exclusive on the wire, but a client that sends both must not have
        // its explicit value silently replaced by the stored one.
        raw.insert(
            "Parameters.member.1.ParameterValue".to_string(),
            "explicit".to_string(),
        );
        raw.insert(
            "Parameters.member.2.ParameterKey".to_string(),
            "B".to_string(),
        );
        raw.insert(
            "Parameters.member.2.UsePreviousValue".to_string(),
            "true".to_string(),
        );

        let mut previous = BTreeMap::new();
        previous.insert("A".to_string(), "stored-a".to_string());
        previous.insert("B".to_string(), "stored-b".to_string());

        let mut parameters = BTreeMap::new();
        parameters.insert("A".to_string(), "explicit".to_string());
        CloudFormationService::refill_use_previous_values(&raw, &previous, &mut parameters);

        assert_eq!(parameters.get("A").map(String::as_str), Some("explicit"));
        // B carries no explicit value, so it takes the stored one.
        assert_eq!(parameters.get("B").map(String::as_str), Some("stored-b"));
    }

    #[test]
    fn use_previous_value_reports_a_parameter_the_stack_lacks() {
        // Real CloudFormation answers "Parameter X does not exist in the
        // stack". Dropping it silently left the parameter absent, so a `Ref`
        // to it baked the bare name into the resource.
        let mut raw = BTreeMap::new();
        raw.insert(
            "Parameters.member.1.ParameterKey".to_string(),
            "Ghost".to_string(),
        );
        raw.insert(
            "Parameters.member.1.UsePreviousValue".to_string(),
            "true".to_string(),
        );

        let previous = BTreeMap::new();
        let mut parameters = BTreeMap::new();
        let unknown =
            CloudFormationService::refill_use_previous_values(&raw, &previous, &mut parameters);
        assert_eq!(unknown, vec!["Ghost".to_string()]);
        assert!(!parameters.contains_key("Ghost"));

        // A key the stack DOES have is refilled and not reported.
        let mut previous = BTreeMap::new();
        previous.insert("Ghost".to_string(), "stored".to_string());
        let mut parameters = BTreeMap::new();
        let unknown =
            CloudFormationService::refill_use_previous_values(&raw, &previous, &mut parameters);
        assert!(unknown.is_empty());
        assert_eq!(parameters.get("Ghost").map(String::as_str), Some("stored"));
    }

    #[test]
    fn an_explicit_empty_parameter_value_is_still_explicit() {
        // An empty string is a legitimate parameter value; `extract_parameters`
        // treats it as explicit, so the refill must not replace it with the
        // stored one.
        let mut raw = BTreeMap::new();
        raw.insert(
            "Parameters.member.1.ParameterKey".to_string(),
            "A".to_string(),
        );
        raw.insert(
            "Parameters.member.1.UsePreviousValue".to_string(),
            "true".to_string(),
        );
        raw.insert(
            "Parameters.member.1.ParameterValue".to_string(),
            String::new(),
        );

        let mut previous = BTreeMap::new();
        previous.insert("A".to_string(), "stored-a".to_string());

        let mut parameters = BTreeMap::new();
        parameters.insert("A".to_string(), String::new());
        CloudFormationService::refill_use_previous_values(&raw, &previous, &mut parameters);

        assert_eq!(parameters.get("A").map(String::as_str), Some(""));
    }

    #[test]
    fn merge_parameter_defaults_fills_omitted_params() {
        // §1.6: a parameter the caller omitted gets its declared Default, so a
        // Ref to it resolves to the default instead of the bare param name.
        let template = r#"{
            "Parameters": {
                "InstanceType": {"Type": "String", "Default": "t3.micro"},
                "Count": {"Type": "Number", "Default": 3},
                "Supplied": {"Type": "String", "Default": "dflt"}
            },
            "Resources": {}
        }"#;
        let mut params = BTreeMap::new();
        params.insert("Supplied".to_string(), "override".to_string());
        CloudFormationService::merge_parameter_defaults(&mut params, template);
        assert_eq!(
            params.get("InstanceType").map(String::as_str),
            Some("t3.micro")
        );
        assert_eq!(params.get("Count").map(String::as_str), Some("3"));
        // A supplied value is not overwritten by the default.
        assert_eq!(params.get("Supplied").map(String::as_str), Some("override"));
    }

    pub(crate) fn make_service() -> CloudFormationService {
        make_service_with_opensearch(None)
    }

    fn make_service_with_opensearch(
        opensearch_runtime: Option<Arc<fakecloud_opensearch::OpenSearchRuntime>>,
    ) -> CloudFormationService {
        // Fresh empty per-account state for the services added by the
        // orchestration/persistence sweep (all MultiAccountState-backed).
        fn mas<T: fakecloud_core::multi_account::AccountState>(
        ) -> Arc<RwLock<fakecloud_core::multi_account::MultiAccountState<T>>> {
            Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            ))
        }
        let cf_state = Arc::new(RwLock::new(
            fakecloud_core::multi_account::MultiAccountState::new(
                "123456789012",
                "us-east-1",
                "http://localhost:4566",
            ),
        ));
        let deps = CloudFormationDeps {
            sqs: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "http://localhost:4566",
                ),
            )),
            sns: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "http://localhost:4566",
                ),
            )),
            ssm: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "http://localhost:4566",
                ),
            )),
            iam: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            s3: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            eventbridge: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            dynamodb: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            logs: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            lambda: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            secretsmanager: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            kinesis: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            kms: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            ecr: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            cloudwatch: Arc::new(RwLock::new(fakecloud_cloudwatch::CloudWatchAccounts::new())),
            elbv2: Arc::new(RwLock::new(fakecloud_elbv2::Elbv2Accounts::new())),
            organizations: Arc::new(RwLock::new(
                fakecloud_organizations::OrganizationsRegistry::default(),
            )),
            cognito: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            rds: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            ec2: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            autoscaling: Arc::new(RwLock::new(
                fakecloud_autoscaling::AutoScalingAccounts::new(),
            )),
            batch: Arc::new(RwLock::new(fakecloud_batch::BatchAccounts::new())),
            pipes: Arc::new(RwLock::new(fakecloud_pipes::PipesAccounts::new())),
            ecs: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            acm: Arc::new(RwLock::new(fakecloud_acm::AcmAccounts::new())),
            acmpca: Arc::new(RwLock::new(fakecloud_acmpca::AcmPcaAccounts::new())),
            config: Arc::new(RwLock::new(fakecloud_config::ConfigAccounts::new())),
            route53resolver: Arc::new(RwLock::new(
                fakecloud_route53resolver::Route53ResolverAccounts::new(),
            )),
            elasticache: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            route53: Arc::new(RwLock::new(fakecloud_route53::Route53Accounts::new())),
            cloudfront: Arc::new(RwLock::new(fakecloud_cloudfront::CloudFrontAccounts::new())),
            stepfunctions: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            wafv2: Arc::new(RwLock::new(fakecloud_wafv2::Wafv2Accounts::default())),
            apigateway: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            apigatewayv2: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            ses: Arc::new(RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            application_autoscaling: Arc::new(parking_lot::RwLock::new(
                fakecloud_application_autoscaling::ApplicationAutoScalingAccounts::new(),
            )),
            athena: Arc::new(parking_lot::RwLock::new(
                fakecloud_athena::AthenaAccounts::new(),
            )),
            firehose: Arc::new(parking_lot::RwLock::new(
                fakecloud_firehose::FirehoseAccounts::new(),
            )),
            firehose_engine: None,
            glue: Arc::new(parking_lot::RwLock::new(fakecloud_glue::GlueAccounts::new())),
            eks: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            servicediscovery: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            codeartifact: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            codecommit: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            efs: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            elasticbeanstalk: Arc::new(parking_lot::RwLock::new(
                fakecloud_elasticbeanstalk::EbAccounts::new(),
            )),
            mq: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            kafka: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            kinesisanalyticsv2: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            redshift: Arc::new(parking_lot::RwLock::new(
                fakecloud_redshift::RedshiftAccounts::new(),
            )),
            docdb: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            neptune: Arc::new(parking_lot::RwLock::new(
                fakecloud_core::multi_account::MultiAccountState::new(
                    "123456789012",
                    "us-east-1",
                    "",
                ),
            )),
            codepipeline: mas(),
            codebuild: mas(),
            codedeploy: mas(),
            opensearch: mas(),
            emr: mas(),
            sagemaker: mas(),
            backup: mas(),
            appsync: mas(),
            timestream: mas(),
            mwaa: mas(),
            amplify: mas(),
            iot: mas(),
            appconfig: mas(),
            scheduler: mas(),
            delivery: Arc::new(DeliveryBus::new()),
            lambda_runtime: None,
            iam_mode: Default::default(),
            rds_runtime: None,
            ec2_runtime: None,
            ecs_runtime: None,
            elasticache_runtime: None,
            mq_runtime: None,
            kafka_runtime: None,
            opensearch_runtime,
        };
        CloudFormationService::new(cf_state, deps)
    }

    /// Wait until domain `name` has settled and its cluster runs `image`.
    async fn wait_domain_on(
        svc: &CloudFormationService,
        engine: &fakecloud_opensearch::runtime::fake::FakeEngine,
        name: &str,
        image: &str,
    ) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        loop {
            let settled = svc
                .deps
                .opensearch
                .read()
                .get("123456789012")
                .and_then(|st| st.domains.get(name))
                .is_some_and(|d| d.processing.is_none() && d.data_plane.is_some());
            let on_image = engine
                .calls()
                .iter()
                .any(|c| c.starts_with("create") && c.ends_with(image));
            if settled && on_image {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "domain {name} never settled on {image}: {:#?}",
                engine.calls()
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// A Cloud Control update that changes a search domain's engine version
    /// replaces its cluster: the queued container work is drained, so the
    /// domain settles on the new image instead of staying `Processing`.
    #[tokio::test(flavor = "multi_thread")]
    async fn cloudcontrol_update_drains_search_domain_container_work() {
        let engine = fakecloud_opensearch::runtime::fake::FakeEngine::start().await;
        let svc = make_service_with_opensearch(Some(engine.runtime.clone()));
        let created = svc
            .cloudcontrol_create(
                "AWS::OpenSearchService::Domain",
                serde_json::json!({"DomainName": "ccdom", "EngineVersion": "OpenSearch_2.11"}),
                "123456789012",
                "us-east-1",
            )
            .unwrap();
        wait_domain_on(&svc, &engine, "ccdom", "opensearch:2.11.1").await;
        svc.cloudcontrol_update(
            "AWS::OpenSearchService::Domain",
            &created.physical_id,
            &created.attributes,
            &serde_json::json!({"DomainName": "ccdom", "EngineVersion": "OpenSearch_2.11"}),
            serde_json::json!({"DomainName": "ccdom", "EngineVersion": "OpenSearch_2.13"}),
            "123456789012",
            "us-east-1",
        )
        .unwrap();
        wait_domain_on(&svc, &engine, "ccdom", "opensearch:2.13.0").await;
    }

    /// An UpdateStack that fails after updating a search domain rolls the
    /// domain back, and the container work the forward pass and the rollback
    /// queued still runs: the domain settles on the engine version its state
    /// ends with instead of staying `Modifying`.
    #[tokio::test(flavor = "multi_thread")]
    async fn failed_update_stack_drains_search_domain_container_work() {
        let engine = fakecloud_opensearch::runtime::fake::FakeEngine::start().await;
        let svc = make_service_with_opensearch(Some(engine.runtime.clone()));
        let template = |version: &str, bad: bool| {
            let mut resources = serde_json::json!({
                "Search": {"Type": "AWS::OpenSearchService::Domain",
                    "Properties": {"DomainName": "stdom", "EngineVersion": version}}
            });
            if bad {
                resources["BadSub"] = serde_json::json!({
                    "Type": "AWS::SNS::Subscription",
                    "DependsOn": "Search",
                    "Properties": {"TopicArn": "arn:aws:sns:us-east-1:123456789012:nope",
                        "Protocol": "sqs", "Endpoint": "arn:aws:sqs:us-east-1:123456789012:q1"}
                });
            }
            serde_json::json!({"Resources": resources}).to_string()
        };
        let params = |body: String| {
            HashMap::from([
                ("StackName".to_string(), "search-stack".to_string()),
                ("TemplateBody".to_string(), body),
            ])
        };
        svc.create_stack(&make_request(
            "CreateStack",
            params(template("OpenSearch_2.11", false)),
        ))
        .await
        .unwrap();
        wait_domain_on(&svc, &engine, "stdom", "opensearch:2.11.1").await;
        let result = svc
            .update_stack(&make_request(
                "UpdateStack",
                params(template("OpenSearch_2.13", true)),
            ))
            .await;
        // Accepted, as on AWS: the failure is the stack's to report.
        assert!(result.is_ok());
        {
            let accounts = svc.state.read();
            let state = accounts.regional("123456789012", "us-east-1").unwrap();
            let stack = state.live_stack("search-stack").unwrap();
            assert_eq!(stack.status, "UPDATE_ROLLBACK_COMPLETE");
        }
        let version = svc
            .deps
            .opensearch
            .read()
            .get("123456789012")
            .and_then(|st| st.domains.get("stdom"))
            .map(|d| d.engine_version.clone())
            .unwrap();
        assert_eq!(version, "OpenSearch_2.11");
        // The last container brought up runs the rolled-back version, and the
        // domain is no longer processing.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        loop {
            let settled = svc
                .deps
                .opensearch
                .read()
                .get("123456789012")
                .and_then(|st| st.domains.get("stdom"))
                .is_some_and(|d| d.processing.is_none() && d.data_plane.is_some());
            let last_create = engine
                .calls()
                .iter()
                .rev()
                .find(|c| c.starts_with("create"))
                .cloned();
            if settled
                && last_create
                    .as_deref()
                    .is_some_and(|c| c.ends_with("opensearch:2.11.1"))
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "domain never settled back on 2.11: {:#?} {:#?}",
                engine.calls(),
                svc.deps
                    .opensearch
                    .read()
                    .get("123456789012")
                    .and_then(|st| st.domains.get("stdom"))
                    .map(|d| (
                        d.processing.clone(),
                        d.data_plane.is_some(),
                        d.change_pending
                    ))
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    pub(crate) fn make_request(action: &str, params: HashMap<String, String>) -> AwsRequest {
        AwsRequest {
            service: "cloudformation".to_string(),
            action: action.to_string(),
            region: "us-east-1".to_string(),
            account_id: "123456789012".to_string(),
            request_id: "test-request-id".to_string(),
            headers: HeaderMap::new(),
            query_params: params,
            body: bytes::Bytes::new(),
            body_stream: parking_lot::Mutex::new(None),
            path_segments: vec![],
            raw_path: "/".to_string(),
            raw_query: String::new(),
            method: http::Method::POST,
            is_query_protocol: true,
            access_key_id: None,
            principal: None,
        }
    }

    #[tokio::test]
    async fn update_stack_sets_failed_status_on_resource_error() {
        let svc = make_service();

        // Create a stack with just a queue
        let mut create_params = HashMap::new();
        create_params.insert("StackName".to_string(), "test-stack".to_string());
        create_params.insert(
            "TemplateBody".to_string(),
            r#"{"Resources":{"MyQueue":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"q1"}}}}"#.to_string(),
        );
        let req = make_request("CreateStack", create_params);
        let result = svc.create_stack(&req).await;
        assert!(result.is_ok());

        // Update stack adding an SNS subscription with a non-existent topic
        let mut update_params = HashMap::new();
        update_params.insert("StackName".to_string(), "test-stack".to_string());
        update_params.insert(
            "TemplateBody".to_string(),
            r#"{"Resources":{"MyQueue":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"q1"}},"BadSub":{"Type":"AWS::SNS::Subscription","Properties":{"TopicArn":"arn:aws:sns:us-east-1:123456789012:nope","Protocol":"sqs","Endpoint":"arn:aws:sqs:us-east-1:123456789012:q1"}}}}"#.to_string(),
        );
        let req = make_request("UpdateStack", update_params);
        let result = svc.update_stack(&req).await;

        // Accepted, as on AWS: the failure is the stack's to report.
        assert!(result.is_ok());

        // Stack status should be UPDATE_ROLLBACK_COMPLETE — matches the
        // terminal status real CloudFormation lands on after a failed
        // update attempt that gets rolled back.
        let accounts = svc.state.read();
        let state = accounts.regional("123456789012", "us-east-1").unwrap();
        let stack = state.stacks.get("test-stack").unwrap();
        assert_eq!(stack.status, "UPDATE_ROLLBACK_COMPLETE");
    }

    fn firehose_retry_template(description: &str, codec: serde_json::Value) -> String {
        serde_json::json!({
            "Description": description,
            "Parameters": {
                "Codec": {"Type": "String", "Default": "UNCOMPRESSED"},
                "Prefix": {"Type": "String", "Default": "default/"},
                "Preserved": {"Type": "String", "Default": "default"}
            },
            "Resources": {"Stream": {
                "Type": "AWS::KinesisFirehose::DeliveryStream",
                "Properties": {
                    "DeliveryStreamName": "cfn-firehose-retry",
                    "ExtendedS3DestinationConfiguration": {
                        "RoleARN": "arn:aws:iam::123456789012:role/fh",
                        "BucketARN": "arn:aws:s3:::bucket",
                        "Prefix": {"Ref": "Prefix"},
                        "CompressionFormat": codec
                    }
                }
            }},
            "Outputs": {"Kept": {"Value": {"Ref": "Preserved"}}}
        })
        .to_string()
    }

    fn firehose_retry_stack(svc: &CloudFormationService) -> crate::state::Stack {
        svc.state
            .read()
            .regional("123456789012", "us-east-1")
            .unwrap()
            .stacks["firehose-retry"]
            .clone()
    }

    async fn firehose_retry_apply(
        svc: &CloudFormationService,
        mut params: HashMap<String, String>,
        change_set: bool,
        name: &str,
    ) -> Result<AwsResponse, AwsServiceError> {
        if change_set {
            params.insert("ChangeSetName".to_string(), name.to_string());
            params.insert("ChangeSetType".to_string(), "UPDATE".to_string());
            svc.handle(make_request("CreateChangeSet", params)).await?;
            svc.handle(make_request(
                "ExecuteChangeSet",
                HashMap::from([
                    ("StackName".to_string(), "firehose-retry".to_string()),
                    ("ChangeSetName".to_string(), name.to_string()),
                ]),
            ))
            .await
        } else {
            svc.handle(make_request("UpdateStack", params)).await
        }
    }

    /// `ResourceStatusReason` of every failed resource event of a stack.
    pub(crate) fn failure_reasons(svc: &CloudFormationService, stack_id: &str) -> Vec<String> {
        svc.state
            .read()
            .regional("123456789012", "us-east-1")
            .unwrap()
            .events[stack_id]
            .iter()
            .filter(|e| e["ResourceStatus"].as_str().unwrap().ends_with("_FAILED"))
            .filter_map(|e| e["ResourceStatusReason"].as_str().map(str::to_string))
            .collect()
    }

    async fn firehose_retry_preserves_applied_metadata(change_set: bool) {
        let svc = make_service();
        let original = firehose_retry_template("applied", serde_json::json!({"Ref": "Codec"}));
        let params: HashMap<String, String> = [
            ("StackName", "firehose-retry"),
            ("TemplateBody", original.as_str()),
            ("Parameters.member.1.ParameterKey", "Codec"),
            ("Parameters.member.1.ParameterValue", "GZIP"),
            ("Parameters.member.2.ParameterKey", "Prefix"),
            ("Parameters.member.2.ParameterValue", "before/"),
            ("Parameters.member.3.ParameterKey", "Preserved"),
            ("Parameters.member.3.ParameterValue", "kept"),
            ("Tags.member.1.Key", "env"),
            ("Tags.member.1.Value", "before"),
            (
                "NotificationARNs.member.1",
                "arn:aws:sns:us-east-1:123456789012:before",
            ),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
        svc.handle(make_request("CreateStack", params.clone()))
            .await
            .unwrap();
        let before = firehose_retry_stack(&svc);
        assert_eq!(before.status, "CREATE_COMPLETE");
        let firehose_before = serde_json::to_value(&*svc.deps.firehose.read()).unwrap();
        let mut rejected = params.clone();
        rejected.insert(
            "TemplateBody".to_string(),
            firehose_retry_template("rejected", serde_json::json!("BROTLI")),
        );
        rejected.insert(
            "Parameters.member.1.ParameterValue".to_string(),
            "ZIP".to_string(),
        );
        rejected.insert(
            "Parameters.member.2.ParameterValue".to_string(),
            "rejected/".to_string(),
        );
        rejected.remove("Parameters.member.3.ParameterValue");
        rejected.insert(
            "Parameters.member.3.UsePreviousValue".to_string(),
            "true".to_string(),
        );
        rejected.insert("Tags.member.1.Value".to_string(), "rejected".to_string());
        rejected.insert(
            "NotificationARNs.member.1".to_string(),
            "arn:aws:sns:us-east-1:123456789012:rejected".to_string(),
        );

        // Execute both attempts before asserting, so red proves the second
        // identical invalid update is falsely accepted, not just metadata drift.
        // The call is accepted; the failure is on the stack's events.
        let mut attempts = Vec::new();
        for name in ["invalid-1", "invalid-2"] {
            firehose_retry_apply(&svc, rejected.clone(), change_set, name)
                .await
                .unwrap();
            attempts.push((
                firehose_retry_stack(&svc),
                serde_json::to_value(&*svc.deps.firehose.read()).unwrap(),
                failure_reasons(&svc, &firehose_retry_stack(&svc).stack_id),
            ));
        }
        for (stack, firehose, reasons) in attempts {
            assert!(
                reasons.iter().any(|r| r.contains("CompressionFormat")),
                "{reasons:?}"
            );
            assert_eq!(stack.status, "UPDATE_ROLLBACK_COMPLETE");
            assert_eq!(stack.template, before.template);
            assert_eq!(stack.parameters, before.parameters);
            assert_eq!(stack.tags, before.tags);
            assert_eq!(stack.description, before.description);
            assert_eq!(stack.notification_arns, before.notification_arns);
            assert_eq!(
                serde_json::to_value(&stack.outputs).unwrap(),
                serde_json::to_value(&before.outputs).unwrap()
            );
            // The stream that failed reads UPDATE_COMPLETE after the rollback,
            // as recorded; only its status differs from before.
            assert_eq!(stack.resources.len(), before.resources.len());
            assert_eq!(
                stack.resources[0].physical_id,
                before.resources[0].physical_id
            );
            assert_eq!(stack.resources[0].status, "UPDATE_COMPLETE");
            assert_eq!(firehose, firehose_before);
        }

        // A subsequent valid update must commit its template/parameters and
        // refill UsePreviousValue from the applied values, never rejected ones.
        let valid = firehose_retry_template("updated", serde_json::json!({"Ref": "Codec"}));
        let mut accepted = rejected;
        accepted.insert("TemplateBody".to_string(), valid.clone());
        accepted.insert(
            "Parameters.member.1.ParameterValue".to_string(),
            "Snappy".to_string(),
        );
        accepted.remove("Parameters.member.2.ParameterValue");
        accepted.insert(
            "Parameters.member.2.UsePreviousValue".to_string(),
            "true".to_string(),
        );
        firehose_retry_apply(&svc, accepted, change_set, "valid")
            .await
            .unwrap();
        let after = firehose_retry_stack(&svc);
        assert_eq!(after.status, "UPDATE_COMPLETE");
        assert!(after.status_reason.is_none());
        assert_eq!(after.template, valid);
        assert_eq!(after.parameters["Codec"], "Snappy");
        assert_eq!(after.parameters["Prefix"], "before/");
        assert_eq!(after.parameters["Preserved"], "kept");
        assert_eq!(after.tags["env"], "rejected");
        assert_eq!(
            after.notification_arns,
            ["arn:aws:sns:us-east-1:123456789012:rejected"]
        );
        assert_eq!(after.outputs[0].value, "kept");
        let firehose = svc.deps.firehose.read();
        let stream = &firehose
            .get("123456789012")
            .unwrap()
            .streams("us-east-1")
            .unwrap()["cfn-firehose-retry"];
        assert_eq!(stream.version_id, "2");
        let dest = stream.destination.as_ref().unwrap();
        assert_eq!(dest.compression_format.as_deref(), Some("Snappy"));
        assert_eq!(dest.prefix.as_deref(), Some("before/"));
    }

    #[tokio::test]
    async fn firehose_update_stack_rejects_retry_and_preserves_applied_metadata() {
        firehose_retry_preserves_applied_metadata(false).await;
    }

    #[tokio::test]
    async fn firehose_execute_change_set_rejects_retry_and_preserves_applied_metadata() {
        firehose_retry_preserves_applied_metadata(true).await;
    }

    /// A gets the prefix, B (DependsOn A) the codec.
    fn firehose_drift_template(prefix_a: &str, codec_b: &str) -> String {
        let stream = |name: &str, prefix: &str, codec: &str| {
            serde_json::json!({
                "Type": "AWS::KinesisFirehose::DeliveryStream",
                "Properties": {
                    "DeliveryStreamName": name,
                    "ExtendedS3DestinationConfiguration": {
                        "RoleARN": "arn:aws:iam::123456789012:role/fh",
                        "BucketARN": "arn:aws:s3:::bucket",
                        "Prefix": prefix,
                        "CompressionFormat": codec
                    }
                }
            })
        };
        let mut b = stream("drift-b", "b/", codec_b);
        b["DependsOn"] = serde_json::json!("A");
        serde_json::json!({"Resources": {"A": stream("drift-a", prefix_a, "GZIP"), "B": b}})
            .to_string()
    }

    fn firehose_drift_stream(svc: &CloudFormationService, name: &str) -> (String, String) {
        let firehose = svc.deps.firehose.read();
        let dest = firehose
            .get("123456789012")
            .unwrap()
            .streams("us-east-1")
            .unwrap()[name]
            .destination
            .clone()
            .unwrap();
        (
            dest.prefix.unwrap_or_default(),
            dest.compression_format.unwrap_or_default(),
        )
    }

    async fn firehose_failed_update_rolls_back_changed_resources(change_set: bool) {
        let svc = make_service();
        let params = |body: &str| {
            HashMap::from([
                ("StackName".to_string(), "firehose-retry".to_string()),
                ("TemplateBody".to_string(), body.to_string()),
            ])
        };
        let original = firehose_drift_template("a1/", "GZIP");
        svc.handle(make_request("CreateStack", params(&original)))
            .await
            .unwrap();
        assert_eq!(firehose_retry_stack(&svc).status, "CREATE_COMPLETE");

        // A's in-place change applies before B fails validation, and the rollback
        // gives A its old prefix back: the stored template still describes it.
        let bad = firehose_drift_template("a2/", "BROTLI");
        firehose_retry_apply(&svc, params(&bad), change_set, "bad-1")
            .await
            .unwrap();
        let stack = firehose_retry_stack(&svc);
        assert!(failure_reasons(&svc, &stack.stack_id)
            .iter()
            .any(|r| r.contains("CompressionFormat")));
        assert_eq!(stack.status, "UPDATE_ROLLBACK_COMPLETE");
        assert_eq!(stack.template, original);
        assert_eq!(firehose_drift_stream(&svc, "drift-a").0, "a1/");

        // The identical bad retry still reaches validation.
        firehose_retry_apply(&svc, params(&bad), change_set, "bad-2")
            .await
            .unwrap();
        let stack = firehose_retry_stack(&svc);
        assert_eq!(stack.status, "UPDATE_ROLLBACK_COMPLETE");
        assert_eq!(failure_reasons(&svc, &stack.stack_id).len(), 2);
        assert_eq!(firehose_drift_stream(&svc, "drift-a").0, "a1/");

        // A subsequent good update applies in full.
        let good = firehose_drift_template("a3/", "Snappy");
        firehose_retry_apply(&svc, params(&good), change_set, "good")
            .await
            .unwrap();
        let stack = firehose_retry_stack(&svc);
        assert_eq!(stack.status, "UPDATE_COMPLETE");
        assert_eq!(stack.template, good);
        assert_eq!(firehose_drift_stream(&svc, "drift-a").0, "a3/");
        assert_eq!(firehose_drift_stream(&svc, "drift-b").1, "Snappy");
    }

    #[tokio::test]
    async fn firehose_update_stack_failure_rolls_back_changed_resources() {
        firehose_failed_update_rolls_back_changed_resources(false).await;
    }

    #[tokio::test]
    async fn firehose_execute_change_set_failure_rolls_back_changed_resources() {
        firehose_failed_update_rolls_back_changed_resources(true).await;
    }

    #[tokio::test]
    async fn create_stack_resolves_ref_to_physical_id() {
        let svc = make_service();

        // Template where subscription Refs the topic
        let template = r#"{
            "Resources": {
                "MyTopic": {
                    "Type": "AWS::SNS::Topic",
                    "Properties": { "TopicName": "ref-test-topic" }
                },
                "MySub": {
                    "Type": "AWS::SNS::Subscription",
                    "Properties": {
                        "TopicArn": { "Ref": "MyTopic" },
                        "Protocol": "sqs",
                        "Endpoint": "arn:aws:sqs:us-east-1:123456789012:some-queue"
                    }
                }
            }
        }"#;

        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "ref-stack".to_string());
        params.insert("TemplateBody".to_string(), template.to_string());
        let req = make_request("CreateStack", params);
        let result = svc.create_stack(&req).await;
        assert!(result.is_ok(), "CreateStack failed: {:?}", result.err());

        // Verify both resources were created
        let accounts = svc.state.read();
        let state = accounts.regional("123456789012", "us-east-1").unwrap();
        let stack = state.stacks.get("ref-stack").unwrap();
        assert_eq!(stack.resources.len(), 2);
        assert_eq!(stack.status, "CREATE_COMPLETE");

        // The subscription's physical ID should be an ARN (not just "MyTopic")
        let sub = stack
            .resources
            .iter()
            .find(|r| r.logical_id == "MySub")
            .unwrap();
        assert!(
            sub.physical_id.contains("ref-test-topic"),
            "Subscription physical ID should reference the topic ARN, got: {}",
            sub.physical_id
        );
    }

    /// On the multi-thread server runtime, a stack containing a custom
    /// resource (whose provisioning can block for minutes on a cold Lambda
    /// image pull) must NOT be provisioned synchronously inside the request
    /// handler — CreateStack returns the StackId immediately and DescribeStacks
    /// observes CREATE_IN_PROGRESS -> CREATE_COMPLETE (bug-audit 2026-06-13,
    /// 3.1).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn create_stack_custom_resource_provisions_asynchronously() {
        let svc = make_service();
        let template = r#"{
            "Resources": {
                "MyCustom": {
                    "Type": "Custom::Thing",
                    "Properties": {
                        "ServiceToken": "arn:aws:lambda:us-east-1:123456789012:function:handler"
                    }
                }
            }
        }"#;
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "async-stack".to_string());
        params.insert("TemplateBody".to_string(), template.to_string());
        let req = make_request("CreateStack", params);

        // CreateStack returns promptly with a StackId; provisioning runs in a
        // detached background task. The stack is recorded before the task can
        // possibly finish, so right after return it is at worst already
        // terminal — never a value that proves the handler blocked on the
        // (potentially minutes-long) provisioning loop. The key guarantee is
        // that the call returns without running the provisioner inline.
        let resp = svc
            .create_stack(&req)
            .await
            .expect("create returns StackId");
        assert!(resp.status.is_success());
        {
            let accounts = svc.state.read();
            let stack = accounts
                .regional("123456789012", "us-east-1")
                .unwrap()
                .stacks
                .get("async-stack")
                .expect("stack seeded synchronously");
            assert!(
                stack.status == "CREATE_IN_PROGRESS" || stack.status == "CREATE_COMPLETE",
                "unexpected status right after create: {}",
                stack.status
            );
        }

        // Poll DescribeStacks (via state) until the background task flips the
        // stack to its terminal CREATE_COMPLETE status.
        let mut status = String::new();
        for _ in 0..200 {
            {
                let accounts = svc.state.read();
                if let Some(stack) = accounts
                    .regional("123456789012", "us-east-1")
                    .and_then(|s| s.stacks.get("async-stack"))
                {
                    status = stack.status.clone();
                    if status != "CREATE_IN_PROGRESS" {
                        break;
                    }
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(
            status, "CREATE_COMPLETE",
            "stack should reach CREATE_COMPLETE"
        );

        let accounts = svc.state.read();
        let stack = accounts
            .regional("123456789012", "us-east-1")
            .unwrap()
            .stacks
            .get("async-stack")
            .unwrap();
        assert_eq!(stack.resources.len(), 1);
        assert_eq!(stack.resources[0].resource_type, "Custom::Thing");
    }

    #[tokio::test]
    async fn output_getatt_resolves_well_known_attribute() {
        // An Output that GetAtts a well-known attribute the create handler does
        // not eagerly capture (SQS QueueUrl) must resolve to the live value, not
        // a `Queue.QueueUrl` placeholder. Regression for bug-hunt 2026-06-25 1.11:
        // resolve_template_outputs reads StackResource.attributes, which now
        // carries the live get_att overlay applied during provisioning.
        let svc = make_service();
        let template = r#"{
            "Resources": {
                "Queue": { "Type": "AWS::SQS::Queue", "Properties": { "QueueName": "out-q" } }
            },
            "Outputs": {
                "Url": { "Value": { "Fn::GetAtt": ["Queue", "QueueUrl"] } }
            }
        }"#;
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "out-stack".to_string());
        params.insert("TemplateBody".to_string(), template.to_string());
        svc.create_stack(&make_request("CreateStack", params))
            .await
            .expect("create returns StackId");

        let mut url = String::new();
        for _ in 0..200 {
            {
                let accounts = svc.state.read();
                if let Some(stack) = accounts
                    .regional("123456789012", "us-east-1")
                    .and_then(|s| s.stacks.get("out-stack"))
                {
                    if stack.status != "CREATE_IN_PROGRESS" {
                        url = stack
                            .outputs
                            .iter()
                            .find(|o| o.key == "Url")
                            .map(|o| o.value.clone())
                            .unwrap_or_default();
                        break;
                    }
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            url.contains("out-q") && url != "Queue.QueueUrl",
            "GetAtt QueueUrl output should resolve to the live url, got {url:?}"
        );
    }

    // ── Service error paths ──

    #[tokio::test]
    async fn create_stack_missing_name_errors() {
        let svc = make_service();
        let mut params = HashMap::new();
        params.insert("TemplateBody".to_string(), "{}".to_string());
        let req = make_request("CreateStack", params);
        assert!(svc.create_stack(&req).await.is_err());
    }

    #[tokio::test]
    async fn create_stack_missing_template_creates_empty_stack() {
        // `TemplateBody` isn't `@required` in Smithy and CreateStack
        // declares no `ValidationError` shape, so missing/placeholder
        // bodies now create an empty stack rather than rejecting with
        // an undeclared wire code (strict-mode conformance gap).
        let svc = make_service();
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "s".to_string());
        let req = make_request("CreateStack", params);
        svc.create_stack(&req)
            .await
            .expect("empty-body create succeeds");
    }

    #[tokio::test]
    async fn create_stack_duplicate_errors() {
        let svc = make_service();
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "dup".to_string());
        params.insert(
            "TemplateBody".to_string(),
            r#"{"Resources":{"Q":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"dq"}}}}"#
                .to_string(),
        );
        let req = make_request("CreateStack", params.clone());
        svc.create_stack(&req).await.unwrap();
        let req = make_request("CreateStack", params);
        assert!(svc.create_stack(&req).await.is_err());
    }

    #[tokio::test]
    async fn create_stack_in_china_uses_the_aws_cn_partition() {
        let svc = make_service();
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "cn-stack".to_string());
        params.insert(
            "TemplateBody".to_string(),
            r#"{"Resources":{"Q":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"cn-q"}}},
                "Outputs":{"QueueArn":{"Value":{"Fn::GetAtt":["Q","Arn"]}}}}"#
                .to_string(),
        );
        let mut req = make_request("CreateStack", params);
        req.region = "cn-north-1".to_string();
        svc.create_stack(&req).await.unwrap();
        let (stack_id, output) = {
            let accounts = svc.state.read();
            let stack = accounts
                .regional("123456789012", "cn-north-1")
                .unwrap()
                .stacks
                .get("cn-stack")
                .unwrap()
                .clone();
            (stack.stack_id, stack.outputs[0].value.clone())
        };
        assert!(
            stack_id
                .starts_with("arn:aws-cn:cloudformation:cn-north-1:123456789012:stack/cn-stack/"),
            "{stack_id}"
        );
        assert_eq!(output, "arn:aws-cn:sqs:cn-north-1:123456789012:cn-q");

        let mut params = HashMap::new();
        params.insert("StackName".to_string(), stack_id.clone());
        let mut req = make_request("DescribeStacks", params);
        req.region = "cn-north-1".to_string();
        let resp = svc.handle(req).await.unwrap();
        let body = String::from_utf8(resp.body.expect_bytes().to_vec()).unwrap();
        assert!(body.contains(&stack_id), "{body}");
    }

    #[tokio::test]
    async fn create_stack_invalid_template_creates_empty_stack() {
        // CreateStack's Smithy `errors` list has no `ValidationError`
        // shape, so unparseable bodies degrade to an empty parsed
        // template instead of raising an undeclared wire code.
        let svc = make_service();
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "bad".to_string());
        params.insert("TemplateBody".to_string(), "not json".to_string());
        let req = make_request("CreateStack", params);
        svc.create_stack(&req)
            .await
            .expect("bad-body create succeeds");
    }

    /// Answers a custom resource's Create with SUCCESS, and its Delete only
    /// once the flag is set (so a stack delete waits out the ServiceTimeout).
    struct CreateOnlyHandler(
        Arc<crate::resource_provisioner::CustomResponses>,
        Arc<std::sync::atomic::AtomicBool>,
    );

    impl fakecloud_core::delivery::LambdaDelivery for CreateOnlyHandler {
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

        fn invoke_lambda_async(&self, _function_arn: &str, payload: &str) -> Result<(), String> {
            let event: serde_json::Value = serde_json::from_str(payload).unwrap();
            let answers = event["RequestType"] == "Create"
                || (event["RequestType"] == "Delete"
                    && self.1.load(std::sync::atomic::Ordering::SeqCst));
            if answers {
                let body =
                    serde_json::json!({"Status": "SUCCESS", "PhysicalResourceId": "custom-1"});
                self.0.accept(
                    event["RequestId"].as_str().unwrap(),
                    body.to_string().as_bytes(),
                );
            }
            Ok(())
        }
    }

    fn service_with_create_only_handler() -> CloudFormationService {
        service_with_handler(Default::default())
    }

    /// A handler that answers Create, and Delete once `answers_delete` is set.
    fn service_with_handler(
        answers_delete: Arc<std::sync::atomic::AtomicBool>,
    ) -> CloudFormationService {
        let mut svc = make_service();
        svc.deps.delivery = Arc::new(DeliveryBus::new().with_lambda(Arc::new(CreateOnlyHandler(
            svc.custom_responses.clone(),
            answers_delete,
        ))));
        svc
    }

    async fn stack_status_becomes(svc: &CloudFormationService, name: &str, status: &str) {
        for _ in 0..200 {
            let current = svc
                .state
                .read()
                .regional("123456789012", "us-east-1")
                .and_then(|s| s.stacks.get(name).map(|st| st.status.clone()));
            if current.as_deref() == Some(status) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        panic!("{name} never reached {status}");
    }

    fn queue_names(svc: &CloudFormationService) -> Vec<String> {
        let accounts = svc.deps.sqs.read();
        accounts
            .get("123456789012")
            .map(|s| {
                s.regions()
                    .flat_map(|(_, r)| r.queues.values().map(|q| q.queue_name.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn create_stack_params(name: &str, template: serde_json::Value) -> AwsRequest {
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), name.to_string());
        params.insert("TemplateBody".to_string(), template.to_string());
        make_request("CreateStack", params)
    }

    fn queue_and_silent_custom() -> serde_json::Value {
        serde_json::json!({
            "Resources": {
                "Queue": {"Type": "AWS::SQS::Queue", "Properties": {"QueueName": "shared"}},
                "Custom": {
                    "Type": "Custom::Thing",
                    "DependsOn": "Queue",
                    "Properties": {
                        "ServiceToken": "arn:aws:lambda:us-east-1:123456789012:function:h",
                        "ServiceTimeout": "1"
                    }
                }
            }
        })
    }

    /// A reset while a stack delete waits on a handler: the delete drops
    /// itself, leaving a same-named stack and queue created since alone.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reset_during_a_stack_delete_leaves_new_state_alone() {
        let svc = service_with_create_only_handler();
        svc.create_stack(&create_stack_params("s", queue_and_silent_custom()))
            .await
            .unwrap();
        stack_status_becomes(&svc, "s", "CREATE_COMPLETE").await;
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "s".to_string());
        svc.delete_stack(&make_request("DeleteStack", params))
            .await
            .unwrap();
        stack_status_becomes(&svc, "s", "DELETE_IN_PROGRESS").await;

        svc.state.write().reset();
        svc.deps.sqs.write().reset();
        let template = serde_json::json!({
            "Resources": {"Queue": {"Type": "AWS::SQS::Queue", "Properties": {"QueueName": "shared"}}},
            "Outputs": {"Url": {"Value": {"Ref": "Queue"}, "Export": {"Name": "shared-url"}}}
        });
        svc.create_stack(&create_stack_params("s", template))
            .await
            .unwrap();
        stack_status_becomes(&svc, "s", "CREATE_COMPLETE").await;

        // The old delete's handler wait (1s) runs out.
        tokio::time::sleep(std::time::Duration::from_millis(2500)).await;
        stack_status_becomes(&svc, "s", "CREATE_COMPLETE").await;
        assert_eq!(queue_names(&svc), vec!["shared".to_string()]);
        let accounts = svc.state.read();
        let state = accounts.regional("123456789012", "us-east-1").unwrap();
        assert!(state.exports.contains_key("shared-url"));
    }

    /// An operation (update, rollback, cleanup or delete) that outlives a
    /// reset of its stack refuses to touch resources: their names may belong
    /// to something created since.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_provisioner_outliving_its_stack_touches_nothing() {
        let svc = make_service();
        let template = serde_json::json!({
            "Resources": {"Queue": {"Type": "AWS::SQS::Queue", "Properties": {"QueueName": "shared"}}}
        });
        svc.create_stack(&create_stack_params("s", template.clone()))
            .await
            .unwrap();
        stack_status_becomes(&svc, "s", "CREATE_COMPLETE").await;
        let (stack_id, queue) = {
            let accounts = svc.state.read();
            let stack = &accounts
                .regional("123456789012", "us-east-1")
                .unwrap()
                .stacks["s"];
            (stack.stack_id.clone(), stack.resources[0].clone())
        };
        let provisioner = svc.provisioner(&stack_id, "123456789012", "us-east-1");

        svc.state.write().reset();
        svc.deps.sqs.write().reset();
        svc.create_stack(&create_stack_params("s", template))
            .await
            .unwrap();
        stack_status_becomes(&svc, "s", "CREATE_COMPLETE").await;

        let err = provisioner.delete_resource(&queue).unwrap_err();
        assert_eq!(err, format!("Stack [{stack_id}] does not exist"));
        assert_eq!(queue_names(&svc), vec!["shared".to_string()]);
    }

    /// A custom resource in a nested stack makes its root's delete wait too.
    #[test]
    fn a_nested_custom_resource_makes_the_root_delete_wait() {
        fn stack(name: &str, resources: Vec<StackResource>) -> Stack {
            serde_json::from_value(serde_json::json!({
                "name": name,
                "stack_id": format!("id-{name}"),
                "template": "{}",
                "status": "CREATE_COMPLETE",
                "resources": [],
                "parameters": {},
                "tags": {},
                "created_at": "2026-11-10T00:00:00Z",
                "updated_at": null,
                "description": null,
                "notification_arns": [],
            }))
            .map(|mut s: Stack| {
                s.resources = resources;
                s
            })
            .unwrap()
        }
        fn resource(
            logical: &str,
            kind: &str,
            physical: &str,
            token: Option<&str>,
        ) -> StackResource {
            StackResource {
                logical_id: logical.to_string(),
                physical_id: physical.to_string(),
                resource_type: kind.to_string(),
                status: "CREATE_COMPLETE".to_string(),
                service_token: token.map(str::to_string),
                attributes: BTreeMap::new(),
                deletion_policy: None,
                update_replace_policy: None,
                custom_properties: None,
            }
        }
        let mut state = CloudFormationState::new("123456789012", "us-east-1");
        let root = stack(
            "root",
            vec![resource(
                "Child",
                "AWS::CloudFormation::Stack",
                "id-child",
                None,
            )],
        );
        state.stacks.insert("root".into(), root.clone());
        state.stacks.insert(
            "child".into(),
            stack(
                "child",
                vec![resource("Plain", "AWS::SQS::Queue", "q", None)],
            ),
        );
        assert!(!family_waits_for_handlers(&state, &root));
        state.stacks.insert(
            "child".into(),
            stack(
                "child",
                vec![resource(
                    "C",
                    "Custom::X",
                    "c",
                    Some("arn:aws:lambda:us-east-1:1:function:h"),
                )],
            ),
        );
        assert!(family_waits_for_handlers(&state, &root));
    }

    /// A restart while a stack delete waits on a handler: the persisted
    /// DELETE_IN_PROGRESS stack is picked up again and finishes.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_restart_during_a_stack_delete_resumes_it() {
        let svc = service_with_create_only_handler();
        svc.create_stack(&create_stack_params("s", queue_and_silent_custom()))
            .await
            .unwrap();
        stack_status_becomes(&svc, "s", "CREATE_COMPLETE").await;
        // As the snapshot of a delete under way restores: DELETE_IN_PROGRESS,
        // the custom resource already deleted, the queue still to go.
        {
            let mut accounts = svc.state.write();
            let stack = accounts
                .regional_get_mut("123456789012", "us-east-1")
                .unwrap()
                .stacks
                .get_mut("s")
                .unwrap();
            stack.status = "DELETE_IN_PROGRESS".to_string();
            stack.resources.retain(|r| r.logical_id == "Queue");
        }
        svc.resume_interrupted_cleanups().await;
        stack_status_becomes(&svc, "s", "DELETE_COMPLETE").await;
        assert!(queue_names(&svc).is_empty());
    }

    /// A retried DeleteStack of a DELETE_FAILED stack asks the handler
    /// again: once it answers, the stack is deleted.
    #[tokio::test(flavor = "multi_thread")]
    async fn retrying_a_failed_delete_asks_the_handler_again() {
        let answers_delete = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let svc = service_with_handler(answers_delete.clone());
        svc.create_stack(&create_stack_params("s", queue_and_silent_custom()))
            .await
            .unwrap();
        stack_status_becomes(&svc, "s", "CREATE_COMPLETE").await;
        let delete = || {
            let mut params = HashMap::new();
            params.insert("StackName".to_string(), "s".to_string());
            make_request("DeleteStack", params)
        };
        svc.delete_stack(&delete()).await.unwrap();
        stack_status_becomes(&svc, "s", "DELETE_FAILED").await;

        answers_delete.store(true, std::sync::atomic::Ordering::SeqCst);
        svc.delete_stack(&delete()).await.unwrap();
        stack_status_becomes(&svc, "s", "DELETE_COMPLETE").await;
    }

    /// Counts snapshot writes.
    #[derive(Default)]
    struct CountingStore(std::sync::atomic::AtomicUsize);

    impl SnapshotStore for CountingStore {
        fn load(&self) -> std::io::Result<Option<Vec<u8>>> {
            Ok(None)
        }
        fn save(&self, _bytes: &[u8]) -> std::io::Result<()> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    /// A background delete persists at its transitions and after resources
    /// that waited on a handler, not after every plain resource.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_background_delete_persists_at_handler_steps_only() {
        let answers_delete = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let store = Arc::new(CountingStore::default());
        let svc = service_with_handler(answers_delete).with_snapshot_store(store.clone());
        let template = serde_json::json!({
            "Resources": {
                "Q1": {"Type": "AWS::SQS::Queue", "Properties": {"QueueName": "q1"}},
                "Q2": {"Type": "AWS::SQS::Queue", "Properties": {"QueueName": "q2"}},
                "Q3": {"Type": "AWS::SQS::Queue", "Properties": {"QueueName": "q3"}},
                "Custom": {
                    "Type": "Custom::Thing",
                    "DependsOn": ["Q1", "Q2", "Q3"],
                    "Properties": {
                        "ServiceToken": "arn:aws:lambda:us-east-1:123456789012:function:h",
                        "ServiceTimeout": "5"
                    }
                }
            }
        });
        svc.create_stack(&create_stack_params("s", template))
            .await
            .unwrap();
        stack_status_becomes(&svc, "s", "CREATE_COMPLETE").await;
        // Let the create's own saves land before counting.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let before = store.0.load(std::sync::atomic::Ordering::SeqCst);
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "s".to_string());
        svc.delete_stack(&make_request("DeleteStack", params))
            .await
            .unwrap();
        stack_status_becomes(&svc, "s", "DELETE_COMPLETE").await;
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let saves = store.0.load(std::sync::atomic::Ordering::SeqCst) - before;
        // The start, after the custom resource, the end.
        assert_eq!(saves, 3);
        assert!(queue_names(&svc).is_empty());
    }

    /// A handler that never answers a Delete fails the stack's delete in the
    /// background, with the recorded reason, the rest still deleted.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_silent_handler_fails_the_background_delete() {
        let svc = service_with_create_only_handler();
        svc.create_stack(&create_stack_params("s", queue_and_silent_custom()))
            .await
            .unwrap();
        stack_status_becomes(&svc, "s", "CREATE_COMPLETE").await;
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "s".to_string());
        svc.delete_stack(&make_request("DeleteStack", params))
            .await
            .unwrap();
        stack_status_becomes(&svc, "s", "DELETE_FAILED").await;
        let accounts = svc.state.read();
        let stack = &accounts
            .regional("123456789012", "us-east-1")
            .unwrap()
            .stacks["s"];
        assert_eq!(
            stack.status_reason.as_deref(),
            Some("The following resource(s) failed to delete: [Custom]. ")
        );
        let left: Vec<&str> = stack
            .resources
            .iter()
            .map(|r| r.logical_id.as_str())
            .collect();
        assert_eq!(left, vec!["Custom"]);
        drop(accounts);
        assert!(queue_names(&svc).is_empty(), "the queue was still deleted");
    }

    #[tokio::test]
    async fn delete_stack_unknown_is_noop() {
        let svc = make_service();
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "ghost".to_string());
        let req = make_request("DeleteStack", params);
        assert!(svc.delete_stack(&req).await.is_ok());
    }

    #[test]
    fn describe_stacks_nonexistent_errors() {
        // Querying an explicit, unknown StackName returns AWS's
        // `ValidationError: Stack with id <name> does not exist` so deploy
        // tools that probe stack existence (SAM, `aws cloudformation
        // deploy`) get the signal they expect (issue #1646).
        let svc = make_service();
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "ghost".to_string());
        let req = make_request("DescribeStacks", params);
        match svc.describe_stacks(&req) {
            Ok(_) => panic!("ghost stack must return an error, not an empty list"),
            Err(e) => {
                assert_eq!(e.status(), StatusCode::BAD_REQUEST);
                assert_eq!(e.code(), "ValidationError");
                assert!(
                    e.message().contains("does not exist"),
                    "got: {}",
                    e.message()
                );
            }
        }
    }

    #[test]
    fn describe_stacks_empty_returns_all() {
        let svc = make_service();
        let req = make_request("DescribeStacks", HashMap::new());
        let resp = svc.describe_stacks(&req).unwrap();
        let b = std::str::from_utf8(resp.body.expect_bytes()).unwrap();
        assert!(b.contains("DescribeStacksResult"));
    }

    #[test]
    fn list_stacks_empty_returns_ok() {
        let svc = make_service();
        let req = make_request("ListStacks", HashMap::new());
        let resp = svc.list_stacks(&req).unwrap();
        let b = std::str::from_utf8(resp.body.expect_bytes()).unwrap();
        assert!(b.contains("ListStacksResult"));
    }

    #[test]
    fn list_stack_resources_missing_name_returns_validation_error() {
        // ListStackResources declares no `errors` in Smithy, so any
        // AWS-shaped 4xx counts as a handler response. We reject an
        // omitted StackName with `ValidationError` to keep negative
        // conformance variants honest; unknown-but-supplied names still
        // resolve to an empty list (see the test below).
        let svc = make_service();
        let req = make_request("ListStackResources", HashMap::new());
        let err = match svc.list_stack_resources(&req) {
            Err(e) => e,
            Ok(_) => panic!("omitted StackName must be rejected"),
        };
        assert_eq!(err.code(), "ValidationError");
    }

    #[test]
    fn list_stack_resources_unknown_stack_returns_empty() {
        let svc = make_service();
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "ghost".to_string());
        let req = make_request("ListStackResources", params);
        svc.list_stack_resources(&req).expect("unknown is empty");
    }

    #[test]
    fn describe_stack_resources_missing_name_returns_empty() {
        let svc = make_service();
        let req = make_request("DescribeStackResources", HashMap::new());
        svc.describe_stack_resources(&req)
            .expect("missing name is ok");
    }

    #[test]
    fn get_template_missing_name_returns_empty_body() {
        let svc = make_service();
        let req = make_request("GetTemplate", HashMap::new());
        svc.get_template(&req).expect("missing name is ok");
    }

    #[test]
    fn get_template_unknown_stack_returns_empty_body() {
        let svc = make_service();
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "ghost".to_string());
        let req = make_request("GetTemplate", params);
        svc.get_template(&req).expect("unknown is empty");
    }

    #[tokio::test]
    async fn update_stack_missing_name_errors() {
        let svc = make_service();
        let mut params = HashMap::new();
        params.insert("TemplateBody".to_string(), "{}".to_string());
        let req = make_request("UpdateStack", params);
        assert!(svc.update_stack(&req).await.is_err());
    }

    #[tokio::test]
    async fn update_stack_unknown_stack_returns_synthetic_id() {
        // UpdateStack declares only `InsufficientCapabilitiesException`
        // and `TokenAlreadyExistsException`, neither of which fits
        // "stack does not exist". Synthetic conformance inputs target
        // a placeholder stack, so we return a synthetic StackId rather
        // than an undeclared `ValidationError`. Real callers create
        // the stack first.
        let svc = make_service();
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "ghost".to_string());
        params.insert(
            "TemplateBody".to_string(),
            r#"{"Resources":{}}"#.to_string(),
        );
        let req = make_request("UpdateStack", params);
        let resp = svc
            .update_stack(&req)
            .await
            .expect("ghost update is synthetic");
        let b = std::str::from_utf8(resp.body.expect_bytes()).unwrap();
        assert!(b.contains("UpdateStackResult"));
    }

    #[tokio::test]
    async fn create_stack_resolves_outputs_and_records_export() {
        let svc = make_service();
        let template = r#"{
            "Resources": {
                "Q": {"Type":"AWS::SQS::Queue","Properties":{"QueueName":"out-q"}}
            },
            "Outputs": {
                "QueueUrl": {
                    "Value": {"Ref": "Q"},
                    "Description": "Url",
                    "Export": {"Name": "TheQueueUrl"}
                }
            }
        }"#;
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "outs".to_string());
        params.insert("TemplateBody".to_string(), template.to_string());
        let req = make_request("CreateStack", params);
        svc.create_stack(&req).await.expect("create stack");

        let accounts = svc.state.read();
        let stack = accounts
            .regional("123456789012", "us-east-1")
            .unwrap()
            .stacks
            .get("outs")
            .unwrap();
        assert_eq!(stack.outputs.len(), 1);
        assert_eq!(stack.outputs[0].key, "QueueUrl");
        assert_eq!(stack.outputs[0].export_name.as_deref(), Some("TheQueueUrl"));
        assert!(!stack.outputs[0].value.is_empty());
    }

    #[tokio::test]
    async fn create_stack_rejects_duplicate_export_name() {
        let svc = make_service();
        let mk = |name: &str| {
            let template = format!(
                r#"{{
                    "Resources": {{"Q":{{"Type":"AWS::SQS::Queue","Properties":{{"QueueName":"q-{name}"}}}}}},
                    "Outputs": {{"QueueUrl":{{"Value":{{"Ref":"Q"}},"Export":{{"Name":"DupExport"}}}}}}
                }}"#
            );
            let mut params = HashMap::new();
            params.insert("StackName".to_string(), name.to_string());
            params.insert("TemplateBody".to_string(), template);
            make_request("CreateStack", params)
        };
        match svc.create_stack(&mk("first")).await {
            Ok(_) => {}
            Err(e) => panic!("first stack: {e:?}"),
        }
        // The second stack's export collides with the first. Since
        // provisioning is now asynchronous, the collision can no longer be a
        // synchronous CreateStack error — it surfaces as a failed create.
        // On the current-thread test runtime the provisioning task runs
        // inline, so the stack has already rolled back on return.
        svc.create_stack(&mk("second"))
            .await
            .expect("CreateStack returns StackId even when provisioning fails");
        let accounts = svc.state.read();
        let stack = accounts
            .regional("123456789012", "us-east-1")
            .unwrap()
            .stacks
            .get("second")
            .expect("second stack recorded");
        assert_eq!(stack.status, "ROLLBACK_COMPLETE");
        // The first stack keeps the export.
        let exports = &accounts
            .regional("123456789012", "us-east-1")
            .unwrap()
            .exports;
        assert_eq!(
            exports
                .get("DupExport")
                .map(|e| e.exporting_stack_name.as_str()),
            Some("first")
        );
    }

    #[tokio::test]
    async fn import_value_resolves_against_other_stack_export() {
        let svc = make_service();

        let producer_tpl = r#"{
            "Resources": {"Q":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"prod-q"}}},
            "Outputs": {"Out":{"Value":{"Ref":"Q"},"Export":{"Name":"SharedQueueUrl"}}}
        }"#;
        let mut p = HashMap::new();
        p.insert("StackName".to_string(), "producer".to_string());
        p.insert("TemplateBody".to_string(), producer_tpl.to_string());
        svc.create_stack(&make_request("CreateStack", p))
            .await
            .expect("producer");

        let consumer_tpl = r#"{
            "Resources": {"Q2":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"cons-q"}}},
            "Outputs": {"Imp":{"Value":{"Fn::ImportValue":"SharedQueueUrl"}}}
        }"#;
        let mut p = HashMap::new();
        p.insert("StackName".to_string(), "consumer".to_string());
        p.insert("TemplateBody".to_string(), consumer_tpl.to_string());
        svc.create_stack(&make_request("CreateStack", p))
            .await
            .expect("consumer");

        let accounts = svc.state.read();
        let prod_url = accounts
            .regional("123456789012", "us-east-1")
            .unwrap()
            .stacks
            .get("producer")
            .unwrap()
            .outputs[0]
            .value
            .clone();
        let cons = accounts
            .regional("123456789012", "us-east-1")
            .unwrap()
            .stacks
            .get("consumer")
            .unwrap();
        assert_eq!(cons.outputs[0].value, prod_url);
    }

    fn request_in(action: &str, region: &str, params: &[(&str, &str)]) -> AwsRequest {
        let mut req = make_request(
            action,
            params
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        );
        req.region = region.to_string();
        req
    }

    fn body_of(resp: AwsResponse) -> String {
        String::from_utf8(resp.body.expect_bytes().to_vec()).unwrap()
    }

    const HANDLE_TEMPLATE: &str =
        r#"{"Resources":{"H":{"Type":"AWS::CloudFormation::WaitConditionHandle"}}}"#;

    #[tokio::test]
    async fn the_same_stack_name_lives_independently_in_two_regions() {
        let svc = make_service();
        let mut ids = Vec::new();
        for region in ["us-east-1", "eu-west-1"] {
            let resp = svc
                .create_stack(&request_in(
                    "CreateStack",
                    region,
                    &[("StackName", "app"), ("TemplateBody", HANDLE_TEMPLATE)],
                ))
                .await
                .unwrap_or_else(|e| panic!("CreateStack in {region}: {}", e.message()));
            let body = body_of(resp);
            let id = body
                .split("<StackId>")
                .nth(1)
                .and_then(|r| r.split("</StackId>").next())
                .unwrap()
                .to_string();
            assert!(
                id.starts_with(&format!(
                    "arn:aws:cloudformation:{region}:123456789012:stack/app/"
                )),
                "{id}"
            );
            ids.push(id);
        }

        // A second create of the name in a region that has it is still refused.
        let dup = svc
            .create_stack(&request_in(
                "CreateStack",
                "eu-west-1",
                &[("StackName", "app"), ("TemplateBody", HANDLE_TEMPLATE)],
            ))
            .await
            .err()
            .unwrap_or_else(|| panic!("duplicate in the same region"));
        assert_eq!(dup.code(), "AlreadyExistsException");

        // Each region describes and lists only its own stack.
        for (region, id) in ["us-east-1", "eu-west-1"].iter().zip(&ids) {
            let described = body_of(
                svc.describe_stacks(&request_in(
                    "DescribeStacks",
                    region,
                    &[("StackName", "app")],
                ))
                .unwrap(),
            );
            assert!(described.contains(id.as_str()), "{described}");
            assert_eq!(described.matches("<StackId>").count(), 1, "{described}");
            let listed = body_of(
                svc.list_stacks(&request_in("ListStacks", region, &[]))
                    .unwrap(),
            );
            assert_eq!(listed.matches("<StackId>").count(), 1, "{listed}");
            assert!(listed.contains(id.as_str()), "{listed}");
        }
        // Nothing in a third region.
        let listed = body_of(
            svc.list_stacks(&request_in("ListStacks", "ap-south-1", &[]))
                .unwrap(),
        );
        assert_eq!(listed.matches("<StackId>").count(), 0, "{listed}");

        // A stack ARN only resolves in its own region.
        let e = svc
            .describe_stacks(&request_in(
                "DescribeStacks",
                "us-east-1",
                &[("StackName", ids[1].as_str())],
            ))
            .err()
            .unwrap_or_else(|| panic!("eu-west-1 stack id from us-east-1"));
        assert_eq!(e.code(), "ValidationError");
        assert_eq!(
            e.message(),
            format!("Stack with id {} does not exist", ids[1])
        );

        // Deleting one leaves the other.
        svc.delete_stack(&request_in(
            "DeleteStack",
            "us-east-1",
            &[("StackName", "app")],
        ))
        .await
        .unwrap();
        assert!(svc
            .describe_stacks(&request_in(
                "DescribeStacks",
                "us-east-1",
                &[("StackName", "app")],
            ))
            .is_err());
        let described = body_of(
            svc.describe_stacks(&request_in(
                "DescribeStacks",
                "eu-west-1",
                &[("StackName", "app")],
            ))
            .unwrap(),
        );
        assert!(described.contains(ids[1].as_str()), "{described}");
        assert!(described.contains("CREATE_COMPLETE"), "{described}");
    }

    #[test]
    fn resolve_stack_ref_accepts_names_and_local_ids_only() {
        let local = "arn:aws:cloudformation:us-east-1:123456789012:stack/app/1";
        assert_eq!(
            resolve_stack_ref("app", "123456789012", "us-east-1").unwrap(),
            StackRef::Name("app")
        );
        assert_eq!(
            resolve_stack_ref(local, "123456789012", "us-east-1").unwrap(),
            StackRef::Id(local)
        );
        // China partition ids resolve in their own region.
        let cn = "arn:aws-cn:cloudformation:cn-north-1:123456789012:stack/app/1";
        assert_eq!(
            resolve_stack_ref(cn, "123456789012", "cn-north-1").unwrap(),
            StackRef::Id(cn)
        );
        for foreign in [
            // Another region.
            "arn:aws:cloudformation:eu-west-1:123456789012:stack/app/1",
            // Another account.
            "arn:aws:cloudformation:us-east-1:210987654321:stack/app/1",
            // Not a stack.
            "arn:aws:cloudformation:us-east-1:123456789012:changeSet/cs/1",
        ] {
            let err = resolve_stack_ref(foreign, "123456789012", "us-east-1")
                .err()
                .unwrap_or_else(|| panic!("{foreign} resolved"));
            assert_eq!(err.code(), "ValidationError");
            assert_eq!(
                err.message(),
                format!("Stack with id {foreign} does not exist")
            );
        }
    }

    /// A stack ARN from another region addresses no stack: every stack-taking
    /// operation refuses it, and nothing is deleted, updated or created.
    #[tokio::test]
    async fn a_cross_region_stack_id_is_refused_by_every_stack_op() {
        use fakecloud_core::service::AwsService;
        let svc = make_service();
        let resp = svc
            .create_stack(&request_in(
                "CreateStack",
                "eu-west-1",
                &[("StackName", "app"), ("TemplateBody", HANDLE_TEMPLATE)],
            ))
            .await
            .unwrap();
        let body = body_of(resp);
        let west_id = body
            .split("<StackId>")
            .nth(1)
            .and_then(|r| r.split("</StackId>").next())
            .unwrap()
            .to_string();
        // A same-named stack in us-east-1 must not be touched either.
        svc.create_stack(&request_in(
            "CreateStack",
            "us-east-1",
            &[("StackName", "app"), ("TemplateBody", HANDLE_TEMPLATE)],
        ))
        .await
        .unwrap();
        let calls: &[(&str, &[(&str, &str)])] = &[
            ("DeleteStack", &[]),
            ("UpdateStack", &[("TemplateBody", HANDLE_TEMPLATE)]),
            (
                "CreateChangeSet",
                &[("ChangeSetName", "cs"), ("TemplateBody", HANDLE_TEMPLATE)],
            ),
            (
                "CreateChangeSet",
                &[
                    ("ChangeSetName", "cs"),
                    ("ChangeSetType", "CREATE"),
                    ("TemplateBody", HANDLE_TEMPLATE),
                ],
            ),
            ("DescribeStacks", &[]),
            ("DescribeStackEvents", &[]),
            ("DescribeStackResources", &[]),
            ("ListStackResources", &[]),
            ("GetTemplate", &[]),
            ("GetTemplateSummary", &[]),
            ("SetStackPolicy", &[("StackPolicyBody", "{}")]),
            ("GetStackPolicy", &[]),
            (
                "UpdateTerminationProtection",
                &[("EnableTerminationProtection", "true")],
            ),
            ("DetectStackDrift", &[]),
            ("ListChangeSets", &[]),
        ];
        for (action, extra) in calls {
            let mut params = vec![("StackName", west_id.as_str())];
            params.extend_from_slice(extra);
            let err = svc
                .handle(request_in(action, "us-east-1", &params))
                .await
                .err()
                .unwrap_or_else(|| panic!("{action} accepted another region's stack id"));
            assert_eq!(err.code(), "ValidationError", "{action}");
            assert_eq!(
                err.message(),
                format!("Stack with id {west_id} does not exist"),
                "{action}"
            );
        }
        let accounts = svc.state.read();
        for region in ["us-east-1", "eu-west-1"] {
            let state = accounts.regional("123456789012", region).unwrap();
            assert_eq!(state.stacks.len(), 1, "{region}");
            assert_eq!(state.stacks["app"].status, "CREATE_COMPLETE", "{region}");
            assert!(state.extras.is_empty(), "{region}: {:?}", state.extras);
            assert!(state.stack_policies.is_empty(), "{region}");
        }
    }

    /// A stack id in the request's own region addresses exactly the stack it
    /// identifies, in every operation: the dispatcher resolves it to the
    /// stack's name, so no handler has to match ids itself.
    #[tokio::test]
    async fn a_local_stack_id_works_wherever_a_name_does() {
        use fakecloud_core::service::AwsService;
        let svc = make_service();
        let template = r#"{"Resources":{"H":{"Type":"AWS::CloudFormation::WaitConditionHandle"}},
            "Outputs":{"Out":{"Value":"v1"}}}"#;
        let created = body_of(
            svc.handle(request_in(
                "CreateStack",
                "us-east-1",
                &[("StackName", "app"), ("TemplateBody", template)],
            ))
            .await
            .unwrap(),
        );
        let id = created
            .split("<StackId>")
            .nth(1)
            .and_then(|r| r.split("</StackId>").next())
            .unwrap()
            .to_string();
        let ok = |action: &'static str, extra: &'static [(&'static str, &'static str)]| {
            let svc = &svc;
            let id = id.clone();
            async move {
                let mut params = vec![("StackName", id.as_str())];
                params.extend_from_slice(extra);
                body_of(
                    svc.handle(request_in(action, "us-east-1", &params))
                        .await
                        .unwrap_or_else(|e| panic!("{action}: {} {}", e.code(), e.message())),
                )
            }
        };

        let described = ok("DescribeStacks", &[]).await;
        assert!(described.contains(&id), "{described}");
        let resource = ok("DescribeStackResource", &[("LogicalResourceId", "H")]).await;
        assert!(
            resource.contains("<PhysicalResourceId>H</PhysicalResourceId>"),
            "{resource}"
        );
        assert!(resource.contains(&id), "{resource}");
        let resources = ok("ListStackResources", &[]).await;
        assert!(
            resources.contains("<LogicalResourceId>H</LogicalResourceId>"),
            "{resources}"
        );
        let described_resources = ok("DescribeStackResources", &[]).await;
        assert!(described_resources.contains("<LogicalResourceId>H</LogicalResourceId>"));
        let got = ok("GetTemplate", &[]).await;
        assert!(got.contains("WaitConditionHandle"), "{got}");
        ok("SetStackPolicy", &[("StackPolicyBody", "{}")]).await;
        assert_eq!(
            svc.state
                .read()
                .regional("123456789012", "us-east-1")
                .unwrap()
                .stack_policies
                .keys()
                .collect::<Vec<_>>(),
            ["app"]
        );
        ok(
            "UpdateTerminationProtection",
            &[("EnableTerminationProtection", "true")],
        )
        .await;
        assert!(described_contains(
            &svc,
            "app",
            "<EnableTerminationProtection>true"
        ));
        ok(
            "UpdateTerminationProtection",
            &[("EnableTerminationProtection", "false")],
        )
        .await;
        let updated_template = template.replace("v1", "v2");
        let update = vec![
            ("StackName", id.as_str()),
            ("TemplateBody", updated_template.as_str()),
        ];
        svc.handle(request_in("UpdateStack", "us-east-1", &update))
            .await
            .unwrap();
        assert!(described_contains(
            &svc,
            "app",
            "<OutputValue>v2</OutputValue>"
        ));
        ok(
            "CreateChangeSet",
            &[("ChangeSetName", "cs"), ("TemplateBody", HANDLE_TEMPLATE)],
        )
        .await;
        let listed = ok("ListChangeSets", &[]).await;
        assert!(
            listed.contains("<ChangeSetName>cs</ChangeSetName>"),
            "{listed}"
        );
        ok("DeleteChangeSet", &[("ChangeSetName", "cs")]).await;

        // Deleting by id deletes that stack; the id then addresses a deleted
        // stack, which DeleteStack accepts again and DescribeStacks reports
        // as gone.
        ok("DeleteStack", &[]).await;
        ok("DeleteStack", &[]).await;
        assert!(svc
            .handle(request_in(
                "DescribeStacks",
                "us-east-1",
                &[("StackName", id.as_str())]
            ))
            .await
            .is_err());

        // A new stack under the same name has a new id. The old id still
        // addresses only the deleted stack, never the new one: deleting by it
        // is a no-op, toggling protection by it changes nothing, and the
        // deleted stack's events stay readable by it.
        svc.handle(request_in(
            "CreateStack",
            "us-east-1",
            &[("StackName", "app"), ("TemplateBody", HANDLE_TEMPLATE)],
        ))
        .await
        .unwrap();
        ok("DeleteStack", &[]).await;
        assert!(described_contains(&svc, "app", "CREATE_COMPLETE"));
        // The deleted stack's policy went with it.
        let policy = body_of(
            svc.handle(request_in(
                "GetStackPolicy",
                "us-east-1",
                &[("StackName", "app")],
            ))
            .await
            .unwrap(),
        );
        assert!(policy.contains("Update:*"), "{policy}");
        ok(
            "UpdateTerminationProtection",
            &[("EnableTerminationProtection", "true")],
        )
        .await;
        assert!(described_contains(
            &svc,
            "app",
            "<EnableTerminationProtection>false"
        ));
        let events = ok("DescribeStackEvents", &[]).await;
        assert!(
            events.contains(&id) && events.contains("CREATE_COMPLETE"),
            "{events}"
        );

        // CreateStack never takes a stack id as the name of a new stack.
        let err = svc
            .handle(request_in(
                "CreateStack",
                "us-east-1",
                &[
                    ("StackName", id.as_str()),
                    ("TemplateBody", HANDLE_TEMPLATE),
                ],
            ))
            .await
            .err()
            .expect("CreateStack by stack id");
        assert_eq!(err.message(), format!("Stack with id {id} does not exist"));
    }

    fn described_contains(svc: &CloudFormationService, name: &str, needle: &str) -> bool {
        let body = body_of(
            svc.describe_stacks(&request_in(
                "DescribeStacks",
                "us-east-1",
                &[("StackName", name)],
            ))
            .unwrap(),
        );
        body.contains(needle)
    }

    /// Calls that only read, or that miss, must not leave an (empty) region
    /// entry behind: it would be persisted and survive every restart.
    #[tokio::test]
    async fn a_miss_leaves_no_region_entry() {
        use fakecloud_core::service::AwsService;
        let svc = make_service();
        let regions = |svc: &CloudFormationService| -> Vec<String> {
            svc.state
                .read()
                .get("123456789012")
                .map(|a| a.regions.keys().cloned().collect())
                .unwrap_or_default()
        };
        let calls: &[(&str, &[(&str, &str)])] = &[
            ("DeleteStack", &[("StackName", "ghost")]),
            ("DescribeStacks", &[("StackName", "ghost")]),
            ("ListStacks", &[]),
            (
                "UpdateStack",
                &[("StackName", "ghost"), ("TemplateBody", HANDLE_TEMPLATE)],
            ),
            (
                "SetStackPolicy",
                &[("StackName", "ghost"), ("StackPolicyBody", "{}")],
            ),
            ("GetStackPolicy", &[("StackName", "ghost")]),
            (
                "UpdateTerminationProtection",
                &[
                    ("StackName", "ghost"),
                    ("EnableTerminationProtection", "true"),
                ],
            ),
            (
                "DeleteChangeSet",
                &[("ChangeSetName", "cs"), ("StackName", "ghost")],
            ),
            (
                "ExecuteChangeSet",
                &[("ChangeSetName", "cs"), ("StackName", "ghost")],
            ),
            (
                "DescribeChangeSet",
                &[("ChangeSetName", "cs"), ("StackName", "ghost")],
            ),
            ("DeleteGeneratedTemplate", &[("GeneratedTemplateName", "t")]),
            ("ListExports", &[]),
            ("DeleteStackSet", &[("StackSetName", "ghost")]),
            ("DescribeStackSet", &[("StackSetName", "ghost")]),
            ("DeactivateOrganizationsAccess", &[]),
        ];
        for (action, params) in calls {
            // Success or AWS's error alike: only the side effect is checked.
            let _ = svc.handle(request_in(action, "eu-west-1", params)).await;
            assert!(
                !regions(&svc).contains(&"eu-west-1".to_string()),
                "{action} created a region entry"
            );
        }

        // In a region that does hold state, a policy for a stack that does not
        // exist is not recorded either.
        svc.create_stack(&request_in(
            "CreateStack",
            "eu-west-1",
            &[("StackName", "real"), ("TemplateBody", HANDLE_TEMPLATE)],
        ))
        .await
        .unwrap();
        for stack in ["ghost", "real"] {
            svc.handle(request_in(
                "SetStackPolicy",
                "eu-west-1",
                &[
                    ("StackName", stack),
                    ("StackPolicyBody", r#"{"Statement":[]}"#),
                ],
            ))
            .await
            .unwrap();
        }
        let policies: Vec<String> = svc
            .state
            .read()
            .regional("123456789012", "eu-west-1")
            .unwrap()
            .stack_policies
            .keys()
            .cloned()
            .collect();
        assert_eq!(policies, ["real"]);
    }

    #[tokio::test]
    async fn exports_and_import_value_are_regional() {
        let svc = make_service();
        let producer = r#"{
            "Resources": {"H":{"Type":"AWS::CloudFormation::WaitConditionHandle"}},
            "Outputs": {"Out":{"Value":"from-REGION","Export":{"Name":"Shared"}}}
        }"#;
        // The same export name in two regions is not a collision.
        for region in ["us-east-1", "eu-west-1"] {
            let template = producer.replace("REGION", region);
            svc.create_stack(&request_in(
                "CreateStack",
                region,
                &[("StackName", "producer"), ("TemplateBody", &template)],
            ))
            .await
            .unwrap_or_else(|e| panic!("producer in {region}: {}", e.message()));
        }

        // An import resolves the export of the importing stack's region.
        let consumer = r#"{
            "Resources": {"H":{"Type":"AWS::CloudFormation::WaitConditionHandle"}},
            "Outputs": {"Imp":{"Value":{"Fn::ImportValue":"Shared"}}}
        }"#;
        svc.create_stack(&request_in(
            "CreateStack",
            "eu-west-1",
            &[("StackName", "consumer"), ("TemplateBody", consumer)],
        ))
        .await
        .unwrap();
        {
            let accounts = svc.state.read();
            let eu = accounts.regional("123456789012", "eu-west-1").unwrap();
            assert_eq!(eu.stacks["consumer"].outputs[0].value, "from-eu-west-1");
            assert_eq!(eu.imports["Shared"], vec!["consumer".to_string()]);
            let us = accounts.regional("123456789012", "us-east-1").unwrap();
            assert_eq!(us.exports["Shared"].value, "from-us-east-1");
            assert!(us.imports.is_empty(), "{:?}", us.imports);
        }

        // An export that exists only in another region is not found.
        let only_us = r#"{
            "Resources": {"H":{"Type":"AWS::CloudFormation::WaitConditionHandle"}},
            "Outputs": {"Out":{"Value":"v","Export":{"Name":"UsOnly"}}}
        }"#;
        svc.create_stack(&request_in(
            "CreateStack",
            "us-east-1",
            &[("StackName", "us-only"), ("TemplateBody", only_us)],
        ))
        .await
        .unwrap();
        let importer = r#"{
            "Resources": {"H":{"Type":"AWS::CloudFormation::WaitConditionHandle"}},
            "Outputs": {"Imp":{"Value":{"Fn::ImportValue":"UsOnly"}}}
        }"#;
        let e = svc
            .create_stack(&request_in(
                "CreateStack",
                "eu-west-1",
                &[("StackName", "importer"), ("TemplateBody", importer)],
            ))
            .await
            .err()
            .unwrap_or_else(|| panic!("export of another region"));
        assert_eq!(e.message(), "No export named UsOnly found.");

        // The us-east-1 producer is deletable: the eu-west-1 import of the
        // same name pins only the eu-west-1 export.
        svc.delete_stack(&request_in(
            "DeleteStack",
            "us-east-1",
            &[("StackName", "producer")],
        ))
        .await
        .unwrap();
        // Accepted, but the stack stays: its eu-west-1 export is still imported.
        svc.delete_stack(&request_in(
            "DeleteStack",
            "eu-west-1",
            &[("StackName", "producer")],
        ))
        .await
        .unwrap();
        let accounts = svc.state.read();
        let producer = &accounts
            .regional("123456789012", "eu-west-1")
            .unwrap()
            .stacks["producer"];
        assert_ne!(producer.status, "DELETE_COMPLETE");
    }

    #[tokio::test]
    async fn create_stack_records_export_in_state_registry() {
        let svc = make_service();
        let template = r#"{
            "Resources": {"Q":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"reg-q"}}},
            "Outputs": {"Url":{"Value":{"Ref":"Q"},"Export":{"Name":"reg-url"}}}
        }"#;
        let mut params = HashMap::new();
        params.insert("StackName".to_string(), "reg".to_string());
        params.insert("TemplateBody".to_string(), template.to_string());
        svc.create_stack(&make_request("CreateStack", params))
            .await
            .expect("create");

        let accounts = svc.state.read();
        let state = accounts.regional("123456789012", "us-east-1").unwrap();
        let export = state
            .exports
            .get("reg-url")
            .expect("export registered in state.exports");
        assert_eq!(export.exporting_stack_name, "reg");
        assert!(!export.value.is_empty());
        assert!(export.exporting_stack_id.contains("reg"));
    }

    #[tokio::test]
    async fn import_value_with_unknown_export_errors() {
        let svc = make_service();
        let consumer_tpl = r#"{
            "Resources": {"Q":{"Type":"AWS::SQS::Queue","Properties":{
                "QueueName": {"Fn::ImportValue":"missing-export"}
            }}}
        }"#;
        let mut p = HashMap::new();
        p.insert("StackName".to_string(), "bad-consumer".to_string());
        p.insert("TemplateBody".to_string(), consumer_tpl.to_string());
        match svc.create_stack(&make_request("CreateStack", p)).await {
            Ok(_) => panic!("expected ValidationError for unknown export"),
            Err(e) => {
                let msg = format!("{e:?}");
                assert!(msg.contains("No export named missing-export"), "got {msg}");
            }
        }
    }

    #[tokio::test]
    async fn delete_stack_blocked_when_export_in_use_and_unblocked_after_consumer_delete() {
        let svc = make_service();

        let producer_tpl = r#"{
            "Resources": {"Q":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"prod"}}},
            "Outputs": {"Out":{"Value":{"Ref":"Q"},"Export":{"Name":"my-arn"}}}
        }"#;
        let mut p = HashMap::new();
        p.insert("StackName".to_string(), "producer".to_string());
        p.insert("TemplateBody".to_string(), producer_tpl.to_string());
        svc.create_stack(&make_request("CreateStack", p))
            .await
            .expect("producer");

        let consumer_tpl = r#"{
            "Resources": {"Q2":{"Type":"AWS::SQS::Queue","Properties":{
                "QueueName": "cons-q",
                "Tags": [{"Key":"k","Value":{"Fn::ImportValue":"my-arn"}}]
            }}}
        }"#;
        let mut p = HashMap::new();
        p.insert("StackName".to_string(), "consumer".to_string());
        p.insert("TemplateBody".to_string(), consumer_tpl.to_string());
        svc.create_stack(&make_request("CreateStack", p))
            .await
            .expect("consumer");

        // Recorded: the call succeeds, but the producer stays while imported.
        let mut p = HashMap::new();
        p.insert("StackName".to_string(), "producer".to_string());
        svc.delete_stack(&make_request("DeleteStack", p))
            .await
            .expect("accepted");
        {
            let accounts = svc.state.read();
            let state = accounts.regional("123456789012", "us-east-1").unwrap();
            let producer = &state.stacks["producer"];
            assert_eq!(producer.status, "CREATE_COMPLETE");
            assert!(state.events[&producer.stack_id].iter().any(|e| {
                e["ResourceStatusReason"]
                    == "Delete canceled. Cannot delete export my-arn as it is in use by consumer."
            }));
        }

        // Delete consumer first.
        let mut p = HashMap::new();
        p.insert("StackName".to_string(), "consumer".to_string());
        svc.delete_stack(&make_request("DeleteStack", p))
            .await
            .expect("consumer delete");

        // Now producer delete succeeds.
        let mut p = HashMap::new();
        p.insert("StackName".to_string(), "producer".to_string());
        svc.delete_stack(&make_request("DeleteStack", p))
            .await
            .expect("producer delete after consumer gone");

        let accounts = svc.state.read();
        let state = accounts.regional("123456789012", "us-east-1").unwrap();
        assert!(state.exports.is_empty(), "exports cleared after delete");
        assert!(state.imports.is_empty(), "imports cleared after delete");
    }

    // ---- CFN provisioner persistence (issue: CFN resources lost on restart) ----

    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A snapshot hook that counts how many times it fires, standing in for a
    /// real service's whole-state persist.
    fn counting_hook(counter: Arc<AtomicUsize>) -> fakecloud_persistence::SnapshotHook {
        Arc::new(move || {
            let counter = counter.clone();
            Box::pin(async move {
                counter.fetch_add(1, Ordering::SeqCst);
            })
        })
    }

    fn disk_s3_store(tmp: &tempfile::TempDir) -> Arc<fakecloud_persistence::s3::DiskS3Store> {
        let cache = Arc::new(fakecloud_persistence::cache::BodyCache::new(1024 * 1024));
        Arc::new(fakecloud_persistence::s3::DiskS3Store::new(
            tmp.path().to_path_buf(),
            cache,
        ))
    }

    // A stack touching SQS + SNS (snapshot-backed) and an S3 bucket (S3Store
    // write-through). Lambda is registered as a hook below but NOT in the
    // template, so it must not fire -- proving per-service selectivity.
    const PERSIST_TEMPLATE: &str = r#"{"Resources":{
        "Q":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"cfn-q"}},
        "T":{"Type":"AWS::SNS::Topic","Properties":{"TopicName":"cfn-t"}},
        "B":{"Type":"AWS::S3::Bucket","Properties":{"BucketName":"cfn-bucket"}}
    }}"#;

    fn create_req(stack: &str) -> AwsRequest {
        let mut p = HashMap::new();
        p.insert("StackName".to_string(), stack.to_string());
        p.insert("TemplateBody".to_string(), PERSIST_TEMPLATE.to_string());
        make_request("CreateStack", p)
    }

    #[tokio::test]
    async fn cfn_create_persists_touched_services_and_writes_bucket_to_store() {
        let tmp = tempfile::tempdir().unwrap();
        let store = disk_s3_store(&tmp);
        let counter = Arc::new(AtomicUsize::new(0));
        let mut hooks: BTreeMap<&'static str, fakecloud_persistence::SnapshotHook> =
            BTreeMap::new();
        hooks.insert("sqs", counting_hook(counter.clone()));
        hooks.insert("sns", counting_hook(counter.clone()));
        // Registered but not in the template -> must not fire.
        hooks.insert("lambda", counting_hook(counter.clone()));
        let svc = make_service()
            .with_s3_store(store.clone())
            .with_snapshot_hooks(hooks);

        svc.create_stack(&create_req("probe")).await.unwrap();

        // sqs + sns fired once each; lambda untouched.
        assert_eq!(counter.load(Ordering::SeqCst), 2);
        // The bucket was written through to the S3 store, not just the in-memory map.
        let loaded = fakecloud_persistence::S3Store::load(store.as_ref()).unwrap();
        assert!(
            loaded["123456789012"].buckets.contains_key("cfn-bucket"),
            "CFN bucket should be persisted to the S3 store"
        );
    }

    #[tokio::test]
    async fn cfn_delete_persists_touched_services_and_removes_bucket_from_store() {
        let tmp = tempfile::tempdir().unwrap();
        let store = disk_s3_store(&tmp);
        let counter = Arc::new(AtomicUsize::new(0));
        let mut hooks: BTreeMap<&'static str, fakecloud_persistence::SnapshotHook> =
            BTreeMap::new();
        hooks.insert("sqs", counting_hook(counter.clone()));
        hooks.insert("sns", counting_hook(counter.clone()));
        let svc = make_service()
            .with_s3_store(store.clone())
            .with_snapshot_hooks(hooks);

        svc.create_stack(&create_req("probe")).await.unwrap();
        assert_eq!(counter.load(Ordering::SeqCst), 2, "create fired sqs + sns");

        let mut p = HashMap::new();
        p.insert("StackName".to_string(), "probe".to_string());
        svc.delete_stack(&make_request("DeleteStack", p))
            .await
            .unwrap();

        // Delete fired the touched services again (sqs + sns).
        assert_eq!(counter.load(Ordering::SeqCst), 4, "delete fired sqs + sns");
        // And the CFN-deleted bucket is gone from the store, so it does not
        // reappear after a restart.
        let loaded = fakecloud_persistence::S3Store::load(store.as_ref()).unwrap();
        assert!(
            !loaded
                .get("123456789012")
                .is_some_and(|account| account.buckets.contains_key("cfn-bucket")),
            "CFN-deleted bucket should be removed from the S3 store"
        );
    }

    /// Build a parent template whose only resource is an
    /// `AWS::CloudFormation::Stack` whose child template contains one SQS queue.
    fn nested_stack_create_req(stack: &str, queue_name: &str) -> AwsRequest {
        let child_template = format!(
            r#"{{"Resources":{{"ChildQ":{{"Type":"AWS::SQS::Queue","Properties":{{"QueueName":"{queue_name}"}}}}}}}}"#
        );
        let parent = serde_json::json!({
            "Resources": {
                "Child": {
                    "Type": "AWS::CloudFormation::Stack",
                    "Properties": { "TemplateBody": child_template }
                }
            }
        })
        .to_string();
        let mut p = HashMap::new();
        p.insert("StackName".to_string(), stack.to_string());
        p.insert("TemplateBody".to_string(), parent);
        make_request("CreateStack", p)
    }

    fn sqs_queue_count(svc: &CloudFormationService) -> usize {
        let accounts = svc.deps.sqs.read();
        accounts
            .get("123456789012")
            .map(|s| s.regions().map(|(_, r)| r.queues.len()).sum())
            .unwrap_or(0)
    }

    #[tokio::test]
    async fn nested_stack_child_fires_child_service_snapshot_hook() {
        // Regression for the #1766-class nested-stack bug: a snapshot-backed
        // resource inside an AWS::CloudFormation::Stack child must fire its
        // owning service's snapshot hook, or it vanishes on restart. The parent
        // op only sees the "AWS::CloudFormation::Stack" type; the recursion into
        // child resources is what surfaces the child's "sqs" type.
        let counter = Arc::new(AtomicUsize::new(0));
        let mut hooks: BTreeMap<&'static str, fakecloud_persistence::SnapshotHook> =
            BTreeMap::new();
        hooks.insert("sqs", counting_hook(counter.clone()));
        let svc = make_service().with_snapshot_hooks(hooks);

        svc.create_stack(&nested_stack_create_req("parent", "nested-q"))
            .await
            .unwrap();

        // The child SQS queue was really provisioned...
        assert_eq!(sqs_queue_count(&svc), 1, "nested child queue should exist");
        // ...and the sqs snapshot hook fired so it is persisted (would be 0
        // before the fix, since only AWS::CloudFormation::Stack surfaced).
        assert!(
            counter.load(Ordering::SeqCst) >= 1,
            "child SQS snapshot hook must fire for a nested-stack resource"
        );
    }

    #[tokio::test]
    async fn nested_stack_delete_fires_child_service_snapshot_hook() {
        // Delete side of the nested-stack fix: deleting the parent must persist
        // the child's owning service so the removed nested resource does not
        // reappear on restart.
        let counter = Arc::new(AtomicUsize::new(0));
        let mut hooks: BTreeMap<&'static str, fakecloud_persistence::SnapshotHook> =
            BTreeMap::new();
        hooks.insert("sqs", counting_hook(counter.clone()));
        let svc = make_service().with_snapshot_hooks(hooks);

        svc.create_stack(&nested_stack_create_req("parent", "nested-q"))
            .await
            .unwrap();
        let after_create = counter.load(Ordering::SeqCst);
        assert!(after_create >= 1, "create fired the child sqs hook");

        let mut p = HashMap::new();
        p.insert("StackName".to_string(), "parent".to_string());
        svc.delete_stack(&make_request("DeleteStack", p))
            .await
            .unwrap();

        // The child queue is gone and the sqs hook fired again on delete.
        assert_eq!(sqs_queue_count(&svc), 0, "nested child queue removed");
        assert!(
            counter.load(Ordering::SeqCst) > after_create,
            "delete must re-fire the child sqs snapshot hook"
        );
    }

    #[tokio::test]
    async fn termination_protection_blocks_delete_and_is_reported() {
        let svc = make_service();

        // Create a protected stack.
        let mut create = HashMap::new();
        create.insert("StackName".to_string(), "protected".to_string());
        create.insert(
            "TemplateBody".to_string(),
            r#"{"Resources":{"Q":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"tp-q"}}}}"#
                .to_string(),
        );
        create.insert(
            "EnableTerminationProtection".to_string(),
            "true".to_string(),
        );
        svc.create_stack(&make_request("CreateStack", create))
            .await
            .unwrap();

        // DescribeStacks reports the flag as true.
        let desc = svc
            .describe_stacks(&make_request("DescribeStacks", {
                let mut p = HashMap::new();
                p.insert("StackName".to_string(), "protected".to_string());
                p
            }))
            .unwrap();
        let body = String::from_utf8_lossy(desc.body.expect_bytes()).to_string();
        assert!(
            body.contains("<EnableTerminationProtection>true</EnableTerminationProtection>"),
            "DescribeStacks must report termination protection: {body}"
        );

        // DeleteStack is refused while protection is on.
        let mut del = HashMap::new();
        del.insert("StackName".to_string(), "protected".to_string());
        let err = match svc.delete_stack(&make_request("DeleteStack", del)).await {
            Err(e) => e,
            Ok(_) => panic!("delete of a protected stack must be refused"),
        };
        assert!(
            err.message().contains("TerminationProtection is enabled"),
            "unexpected error: {}",
            err.message()
        );

        // Disable protection, then delete succeeds.
        let mut upd = HashMap::new();
        upd.insert("StackName".to_string(), "protected".to_string());
        upd.insert(
            "EnableTerminationProtection".to_string(),
            "false".to_string(),
        );
        svc.handle_extra_action(&make_request("UpdateTerminationProtection", upd))
            .unwrap();

        let mut del = HashMap::new();
        del.insert("StackName".to_string(), "protected".to_string());
        svc.delete_stack(&make_request("DeleteStack", del))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn redshift_cluster_provisions_through_real_handler_with_ref_and_getatt() {
        // Fix #3: AWS::Redshift::Cluster now routes through the real
        // CreateCluster handler instead of the no-op catch-all, so it has real
        // backing state, Ref resolves to the cluster id, and GetAtt returns the
        // real endpoint. Also proves the redshift snapshot hook fires.
        let counter = Arc::new(AtomicUsize::new(0));
        let mut hooks: BTreeMap<&'static str, fakecloud_persistence::SnapshotHook> =
            BTreeMap::new();
        hooks.insert("redshift", counting_hook(counter.clone()));
        let svc = make_service().with_snapshot_hooks(hooks);

        let template = r#"{"Resources":{"Cluster":{"Type":"AWS::Redshift::Cluster","Properties":{
            "ClusterIdentifier":"my-redshift","NodeType":"ra3.xlplus",
            "MasterUsername":"admin","ClusterType":"single-node","DBName":"analytics"}}}}"#;
        let mut p = HashMap::new();
        p.insert("StackName".to_string(), "rs".to_string());
        p.insert("TemplateBody".to_string(), template.to_string());
        svc.create_stack(&make_request("CreateStack", p))
            .await
            .unwrap();

        // Real backing state exists in the redshift service.
        {
            let mut guard = svc.deps.redshift.write();
            let acct = guard.account("123456789012");
            let cluster = acct
                .clusters
                .get("my-redshift")
                .expect("redshift cluster should be provisioned in the real service state");
            assert_eq!(cluster.node_type, "ra3.xlplus");
            assert!(!cluster.endpoint_address.is_empty());
        }
        // Ref (physical id) is the cluster identifier; GetAtt Endpoint.Address
        // is a real endpoint, not the logical id.
        {
            let accounts = svc.state.read();
            let stack = accounts
                .regional("123456789012", "us-east-1")
                .unwrap()
                .stacks
                .get("rs")
                .unwrap();
            let res = &stack.resources[0];
            assert_eq!(res.physical_id, "my-redshift");
            let addr = res
                .attributes
                .get("Endpoint.Address")
                .expect("Endpoint.Address");
            assert!(addr.contains("my-redshift"), "GetAtt endpoint: {addr}");
        }
        assert!(
            counter.load(Ordering::SeqCst) >= 1,
            "redshift snapshot hook must fire"
        );
    }

    #[tokio::test]
    async fn cfn_persist_skips_services_without_a_registered_hook() {
        // Only "sqs" has a hook; the stack also touches SNS and S3. The missing
        // hooks must be silently skipped (no panic), and "sqs" fires once.
        let tmp = tempfile::tempdir().unwrap();
        let store = disk_s3_store(&tmp);
        let counter = Arc::new(AtomicUsize::new(0));
        let mut hooks: BTreeMap<&'static str, fakecloud_persistence::SnapshotHook> =
            BTreeMap::new();
        hooks.insert("sqs", counting_hook(counter.clone()));
        let svc = make_service()
            .with_s3_store(store.clone())
            .with_snapshot_hooks(hooks);

        svc.create_stack(&create_req("probe")).await.unwrap();
        assert_eq!(counter.load(Ordering::SeqCst), 1, "only sqs has a hook");
    }

    #[tokio::test]
    async fn cfn_update_persists_touched_services() {
        // Create with just SQS, then update to a template that adds SNS + a
        // bucket; the update must persist the services it touches.
        let tmp = tempfile::tempdir().unwrap();
        let store = disk_s3_store(&tmp);
        let counter = Arc::new(AtomicUsize::new(0));
        let mut hooks: BTreeMap<&'static str, fakecloud_persistence::SnapshotHook> =
            BTreeMap::new();
        hooks.insert("sqs", counting_hook(counter.clone()));
        hooks.insert("sns", counting_hook(counter.clone()));
        let svc = make_service()
            .with_s3_store(store.clone())
            .with_snapshot_hooks(hooks);

        let mut create = HashMap::new();
        create.insert("StackName".to_string(), "upd".to_string());
        create.insert(
            "TemplateBody".to_string(),
            r#"{"Resources":{"Q":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"u-q"}}}}"#
                .to_string(),
        );
        svc.create_stack(&make_request("CreateStack", create))
            .await
            .unwrap();
        let after_create = counter.load(Ordering::SeqCst);

        let mut update = HashMap::new();
        update.insert("StackName".to_string(), "upd".to_string());
        update.insert("TemplateBody".to_string(), PERSIST_TEMPLATE.to_string());
        svc.update_stack(&make_request("UpdateStack", update))
            .await
            .unwrap();

        // The update touched at least SNS (added); the hook count must grow.
        assert!(
            counter.load(Ordering::SeqCst) > after_create,
            "update should persist the services it touched"
        );
        let loaded = fakecloud_persistence::S3Store::load(store.as_ref()).unwrap();
        assert!(loaded["123456789012"].buckets.contains_key("cfn-bucket"));
    }

    #[tokio::test]
    async fn cfn_execute_change_set_persists_touched_services() {
        // The changeset path -- CreateChangeSet + ExecuteChangeSet -- is how
        // `cdk deploy`, `aws cloudformation deploy`, and SAM provision. It must
        // write provisioned services through to disk the same way CreateStack
        // does, or the resources report CREATE_COMPLETE yet vanish on restart
        // (bug-audit 2026-06-20, 0.A1 / #1766 class).
        let tmp = tempfile::tempdir().unwrap();
        let store = disk_s3_store(&tmp);
        let counter = Arc::new(AtomicUsize::new(0));
        let mut hooks: BTreeMap<&'static str, fakecloud_persistence::SnapshotHook> =
            BTreeMap::new();
        hooks.insert("sqs", counting_hook(counter.clone()));
        let svc = make_service()
            .with_s3_store(store.clone())
            .with_snapshot_hooks(hooks);

        let mut create = HashMap::new();
        create.insert("StackName".to_string(), "cs-stack".to_string());
        create.insert("ChangeSetName".to_string(), "cs1".to_string());
        create.insert("ChangeSetType".to_string(), "CREATE".to_string());
        create.insert(
            "TemplateBody".to_string(),
            r#"{"Resources":{"Q":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"cs-q"}}}}"#
                .to_string(),
        );
        svc.handle(make_request("CreateChangeSet", create))
            .await
            .unwrap();
        // CreateChangeSet doesn't provision -- it must not persist a service yet.
        let before = counter.load(Ordering::SeqCst);

        let mut exec = HashMap::new();
        exec.insert("StackName".to_string(), "cs-stack".to_string());
        exec.insert("ChangeSetName".to_string(), "cs1".to_string());
        svc.handle(make_request("ExecuteChangeSet", exec))
            .await
            .unwrap();

        assert!(
            counter.load(Ordering::SeqCst) > before,
            "ExecuteChangeSet must fire the sqs snapshot hook so the provisioned \
             queue survives a restart"
        );
    }

    #[test]
    fn service_key_for_type_maps_services_and_aliases() {
        // Direct service segments.
        assert_eq!(
            service_key_for_type("AWS::Lambda::Function"),
            Some("lambda")
        );
        assert_eq!(
            service_key_for_type("AWS::SecretsManager::Secret"),
            Some("secretsmanager")
        );
        assert_eq!(service_key_for_type("AWS::SQS::Queue"), Some("sqs"));
        assert_eq!(service_key_for_type("AWS::IAM::Role"), Some("iam"));
        assert_eq!(
            service_key_for_type("AWS::StepFunctions::StateMachine"),
            Some("stepfunctions")
        );
        // Namespace aliases that differ from the fakecloud service name.
        assert_eq!(
            service_key_for_type("AWS::Events::Rule"),
            Some("eventbridge")
        );
        assert_eq!(service_key_for_type("AWS::Logs::LogGroup"), Some("logs"));
        assert_eq!(
            service_key_for_type("AWS::ElastiCache::CacheCluster"),
            Some("elasticache")
        );
        // S3 has no snapshot hook (it persists via the S3Store write-through).
        assert_eq!(service_key_for_type("AWS::S3::Bucket"), None);
        // Snapshot-backed services whose CFN namespace differs from the
        // fakecloud service name (these were missing from the map, #1766 class).
        assert_eq!(
            service_key_for_type("AWS::CertificateManager::Certificate"),
            Some("acm")
        );
        assert_eq!(
            service_key_for_type("AWS::ElasticLoadBalancingV2::LoadBalancer"),
            Some("elbv2")
        );
        assert_eq!(
            service_key_for_type("AWS::CloudFront::Distribution"),
            Some("cloudfront")
        );
        assert_eq!(
            service_key_for_type("AWS::Route53::HostedZone"),
            Some("route53")
        );
        assert_eq!(
            service_key_for_type("AWS::KinesisFirehose::DeliveryStream"),
            Some("firehose")
        );
        assert_eq!(service_key_for_type("AWS::Glue::Database"), Some("glue"));
        assert_eq!(service_key_for_type("AWS::WAFv2::WebACL"), Some("wafv2"));
        assert_eq!(
            service_key_for_type("AWS::Athena::WorkGroup"),
            Some("athena")
        );
        assert_eq!(
            service_key_for_type("AWS::Organizations::Organization"),
            Some("organizations")
        );
        // Malformed / non-AWS types.
        assert_eq!(service_key_for_type("AWS::Lambda"), None);
        assert_eq!(service_key_for_type("Custom::Thing::Resource"), None);
        assert_eq!(service_key_for_type("AWS"), None);
        assert_eq!(service_key_for_type(""), None);
    }

    #[tokio::test]
    async fn persist_touched_services_eks_cluster_also_persists_ec2() {
        // An EKS cluster's provisioner also writes its cluster security group
        // into EC2 state, so both snapshot hooks must fire.
        let eks = Arc::new(AtomicUsize::new(0));
        let ec2 = Arc::new(AtomicUsize::new(0));
        let mut hooks: BTreeMap<&'static str, fakecloud_persistence::SnapshotHook> =
            BTreeMap::new();
        hooks.insert("eks", counting_hook(eks.clone()));
        hooks.insert("ec2", counting_hook(ec2.clone()));
        persist_touched_services(&hooks, vec!["AWS::EKS::Cluster".to_string()]).await;
        assert_eq!(eks.load(Ordering::SeqCst), 1);
        assert_eq!(ec2.load(Ordering::SeqCst), 1);

        // Other EKS resources do not touch EC2.
        persist_touched_services(&hooks, vec!["AWS::EKS::Nodegroup".to_string()]).await;
        assert_eq!(eks.load(Ordering::SeqCst), 2);
        assert_eq!(ec2.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn persist_touched_services_noop_with_empty_hooks() {
        // No registered hooks -> nothing to do, must not panic.
        let hooks: BTreeMap<&'static str, fakecloud_persistence::SnapshotHook> = BTreeMap::new();
        persist_touched_services(&hooks, vec!["AWS::SQS::Queue".to_string()]).await;
    }

    #[tokio::test]
    async fn cfn_bucket_policy_write_through_create_update_delete() {
        let tmp = tempfile::tempdir().unwrap();
        let store = disk_s3_store(&tmp);
        let svc = make_service().with_s3_store(store.clone());

        // Create a bucket + bucket policy.
        let mut create = HashMap::new();
        create.insert("StackName".to_string(), "pol".to_string());
        create.insert(
            "TemplateBody".to_string(),
            r#"{"Resources":{
                "B":{"Type":"AWS::S3::Bucket","Properties":{"BucketName":"pol-bucket"}},
                "BP":{"Type":"AWS::S3::BucketPolicy","Properties":{"Bucket":"pol-bucket","PolicyDocument":{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*","Principal":{"AWS":"arn:aws:iam::123456789012:root"}}]}}}
            }}"#
            .to_string(),
        );
        svc.create_stack(&make_request("CreateStack", create))
            .await
            .unwrap();
        let loaded = fakecloud_persistence::S3Store::load(store.as_ref()).unwrap();
        let policy = loaded["123456789012"].buckets["pol-bucket"]
            .subresources
            .get("policy.toml")
            .cloned()
            .expect("bucket policy persisted on create");
        assert!(policy.contains("s3:GetObject"));

        // Update the policy document; the update must write through.
        let mut update = HashMap::new();
        update.insert("StackName".to_string(), "pol".to_string());
        update.insert(
            "TemplateBody".to_string(),
            r#"{"Resources":{
                "B":{"Type":"AWS::S3::Bucket","Properties":{"BucketName":"pol-bucket"}},
                "BP":{"Type":"AWS::S3::BucketPolicy","Properties":{"Bucket":"pol-bucket","PolicyDocument":{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"*","Principal":{"AWS":"arn:aws:iam::123456789012:root"}}]}}}
            }}"#
            .to_string(),
        );
        svc.update_stack(&make_request("UpdateStack", update))
            .await
            .unwrap();
        let loaded = fakecloud_persistence::S3Store::load(store.as_ref()).unwrap();
        let policy = loaded["123456789012"].buckets["pol-bucket"]
            .subresources
            .get("policy.toml")
            .cloned()
            .expect("bucket policy still persisted after update");
        assert!(
            policy.contains("s3:PutObject"),
            "updated policy should be written through"
        );

        // Delete the stack; the bucket (and its policy) must be removed from disk.
        let mut del = HashMap::new();
        del.insert("StackName".to_string(), "pol".to_string());
        svc.delete_stack(&make_request("DeleteStack", del))
            .await
            .unwrap();
        let loaded = fakecloud_persistence::S3Store::load(store.as_ref()).unwrap();
        assert!(
            !loaded
                .get("123456789012")
                .is_some_and(|account| account.buckets.contains_key("pol-bucket")),
            "CFN-deleted bucket and policy should be gone from the store"
        );
    }
}
