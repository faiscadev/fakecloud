mod helpers;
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
async fn test_create_api() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let result = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    assert_eq!(result.name(), Some("test-api"));
    assert_eq!(
        result.protocol_type(),
        Some(&aws_sdk_apigatewayv2::types::ProtocolType::Http)
    );
    assert!(result.api_id().is_some());
    assert!(result.api_endpoint().is_some());
}

#[tokio::test]
async fn test_get_api() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let created = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = created.api_id().unwrap();

    let result = client.get_api().api_id(api_id).send().await.unwrap();

    assert_eq!(result.api_id(), Some(api_id));
    assert_eq!(result.name(), Some("test-api"));
}

#[tokio::test]
async fn test_get_apis() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    client
        .create_api()
        .name("api-1")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    client
        .create_api()
        .name("api-2")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let result = client.get_apis().send().await.unwrap();

    let items = result.items();
    assert_eq!(items.len(), 2);
}

#[tokio::test]
async fn test_update_api() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let created = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = created.api_id().unwrap();

    let result = client
        .update_api()
        .api_id(api_id)
        .name("updated-api")
        .description("Updated description")
        .send()
        .await
        .unwrap();

    assert_eq!(result.name(), Some("updated-api"));
    assert_eq!(result.description(), Some("Updated description"));
}

#[tokio::test]
async fn test_delete_api() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let created = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = created.api_id().unwrap();

    client.delete_api().api_id(api_id).send().await.unwrap();

    let result = client.get_api().api_id(api_id).send().await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_api_with_tags() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let result = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .tags("env", "test")
        .tags("team", "platform")
        .send()
        .await
        .unwrap();

    assert!(result.tags().is_some());
    let tags = result.tags().unwrap();
    assert_eq!(tags.get("env"), Some(&"test".to_string()));
    assert_eq!(tags.get("team"), Some(&"platform".to_string()));
}

/// bug-hunt: CreateApi wrote inline tags onto `HttpApi.tags`, while
/// TagResource/GetTags used a separate ARN-keyed store — the two never
/// synced, so create-time tags were invisible to GetTags and TagResource
/// tags invisible to GetApi (permanent Terraform tag drift). All tag verbs
/// must now round-trip through a single source of truth.
#[tokio::test]
async fn test_api_tags_single_source_of_truth_round_trip() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let created = client
        .create_api()
        .name("tagged-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .tags("env", "test")
        .send()
        .await
        .unwrap();
    let api_id = created.api_id().unwrap().to_string();
    let arn = format!("arn:aws:apigateway:us-east-1::/apis/{api_id}");

    // Create-time inline tags must be visible to GetTags.
    let gt = client.get_tags().resource_arn(&arn).send().await.unwrap();
    assert_eq!(gt.tags().unwrap().get("env"), Some(&"test".to_string()));

    // TagResource tags must be visible to GetApi.
    client
        .tag_resource()
        .resource_arn(&arn)
        .tags("team", "platform")
        .send()
        .await
        .unwrap();
    let ga = client.get_api().api_id(&api_id).send().await.unwrap();
    let ga_tags = ga.tags().expect("GetApi must surface tags");
    assert_eq!(ga_tags.get("env"), Some(&"test".to_string()));
    assert_eq!(ga_tags.get("team"), Some(&"platform".to_string()));

    // GetTags reflects both create-time and TagResource tags.
    let gt2 = client.get_tags().resource_arn(&arn).send().await.unwrap();
    assert_eq!(
        gt2.tags().unwrap().get("team"),
        Some(&"platform".to_string())
    );

    // UntagResource round-trips through both read paths.
    client
        .untag_resource()
        .resource_arn(&arn)
        .tag_keys("env")
        .send()
        .await
        .unwrap();
    let ga2 = client.get_api().api_id(&api_id).send().await.unwrap();
    let ga2_tags = ga2.tags().unwrap();
    assert_eq!(ga2_tags.get("env"), None);
    assert_eq!(ga2_tags.get("team"), Some(&"platform".to_string()));
    let gt3 = client.get_tags().resource_arn(&arn).send().await.unwrap();
    assert_eq!(gt3.tags().unwrap().get("env"), None);
    assert_eq!(
        gt3.tags().unwrap().get("team"),
        Some(&"platform".to_string())
    );
}

/// Stages exhibit the identical create-vs-TagResource tag split as APIs;
/// verify they now share one source of truth too.
#[tokio::test]
async fn test_stage_tags_single_source_of_truth_round_trip() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("stage-tag-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();
    let api_id = api.api_id().unwrap().to_string();

    client
        .create_stage()
        .api_id(&api_id)
        .stage_name("prod")
        .tags("env", "test")
        .send()
        .await
        .unwrap();
    let arn = format!("arn:aws:apigateway:us-east-1::/apis/{api_id}/stages/prod");

    // Create-time stage tags visible to GetTags.
    let gt = client.get_tags().resource_arn(&arn).send().await.unwrap();
    assert_eq!(gt.tags().unwrap().get("env"), Some(&"test".to_string()));

    // TagResource visible to GetStage.
    client
        .tag_resource()
        .resource_arn(&arn)
        .tags("team", "platform")
        .send()
        .await
        .unwrap();
    let gs = client
        .get_stage()
        .api_id(&api_id)
        .stage_name("prod")
        .send()
        .await
        .unwrap();
    let gs_tags = gs.tags().expect("GetStage must surface tags");
    assert_eq!(gs_tags.get("env"), Some(&"test".to_string()));
    assert_eq!(gs_tags.get("team"), Some(&"platform".to_string()));
}

#[tokio::test]
async fn test_create_route() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    let route = client
        .create_route()
        .api_id(api_id)
        .route_key("GET /pets")
        .send()
        .await
        .unwrap();

    assert!(route.route_id().is_some());
    assert_eq!(route.route_key(), Some("GET /pets"));
}

#[tokio::test]
async fn test_get_route() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    let created = client
        .create_route()
        .api_id(api_id)
        .route_key("GET /pets")
        .send()
        .await
        .unwrap();

    let route_id = created.route_id().unwrap();

    let result = client
        .get_route()
        .api_id(api_id)
        .route_id(route_id)
        .send()
        .await
        .unwrap();

    assert_eq!(result.route_id(), Some(route_id));
    assert_eq!(result.route_key(), Some("GET /pets"));
}

#[tokio::test]
async fn test_get_routes() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    client
        .create_route()
        .api_id(api_id)
        .route_key("GET /pets")
        .send()
        .await
        .unwrap();

    client
        .create_route()
        .api_id(api_id)
        .route_key("POST /pets")
        .send()
        .await
        .unwrap();

    let result = client.get_routes().api_id(api_id).send().await.unwrap();

    let items = result.items();
    assert_eq!(items.len(), 2);
}

#[tokio::test]
async fn test_update_route() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    let created = client
        .create_route()
        .api_id(api_id)
        .route_key("GET /pets")
        .send()
        .await
        .unwrap();

    let route_id = created.route_id().unwrap();

    let result = client
        .update_route()
        .api_id(api_id)
        .route_id(route_id)
        .route_key("GET /pets/{id}")
        .send()
        .await
        .unwrap();

    assert_eq!(result.route_key(), Some("GET /pets/{id}"));
}

#[tokio::test]
async fn test_delete_route() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    let created = client
        .create_route()
        .api_id(api_id)
        .route_key("GET /pets")
        .send()
        .await
        .unwrap();

    let route_id = created.route_id().unwrap();

    client
        .delete_route()
        .api_id(api_id)
        .route_id(route_id)
        .send()
        .await
        .unwrap();

    let result = client
        .get_route()
        .api_id(api_id)
        .route_id(route_id)
        .send()
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_create_integration() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    let integration = client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::AwsProxy)
        .integration_uri("arn:aws:lambda:us-east-1:123456789012:function:my-function")
        .payload_format_version("2.0")
        .send()
        .await
        .unwrap();

    assert!(integration.integration_id().is_some());
    assert_eq!(
        integration.integration_type(),
        Some(&aws_sdk_apigatewayv2::types::IntegrationType::AwsProxy)
    );
    assert_eq!(
        integration.integration_uri(),
        Some("arn:aws:lambda:us-east-1:123456789012:function:my-function")
    );
}

#[tokio::test]
async fn integration_http_api_defaults() {
    // An HTTP API integration with no timeout reports AWS's 30000ms default and
    // round-trips integration_method; the WebSocket-only fields stay unset.
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("http-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();
    let api_id = api.api_id().unwrap();

    let integration = client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::HttpProxy)
        .integration_method("GET")
        .integration_uri("https://example.com")
        .send()
        .await
        .unwrap();

    assert_eq!(integration.timeout_in_millis(), Some(30000));
    assert_eq!(integration.integration_method(), Some("GET"));
    assert_eq!(
        integration.integration_response_selection_expression(),
        None
    );
    assert_eq!(integration.passthrough_behavior(), None);
}

#[tokio::test]
async fn integration_websocket_api_defaults() {
    // A WebSocket API integration defaults timeout to 29000ms and is reported
    // with the response-selection-expression and passthrough-behavior defaults.
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("ws-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Websocket)
        .route_selection_expression("$request.body.action")
        .send()
        .await
        .unwrap();
    let api_id = api.api_id().unwrap();

    let integration = client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::Mock)
        .send()
        .await
        .unwrap();

    assert_eq!(integration.timeout_in_millis(), Some(29000));
    assert_eq!(
        integration.integration_response_selection_expression(),
        Some("${integration.response.statuscode}")
    );
    assert_eq!(
        integration.passthrough_behavior(),
        Some(&aws_sdk_apigatewayv2::types::PassthroughBehavior::WhenNoMatch)
    );
}

#[tokio::test]
async fn test_get_integration() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    let created = client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::AwsProxy)
        .integration_uri("arn:aws:lambda:us-east-1:123456789012:function:my-function")
        .send()
        .await
        .unwrap();

    let integration_id = created.integration_id().unwrap();

    let result = client
        .get_integration()
        .api_id(api_id)
        .integration_id(integration_id)
        .send()
        .await
        .unwrap();

    assert_eq!(result.integration_id(), Some(integration_id));
    assert_eq!(
        result.integration_type(),
        Some(&aws_sdk_apigatewayv2::types::IntegrationType::AwsProxy)
    );
}

#[tokio::test]
async fn test_get_integrations() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::AwsProxy)
        .integration_uri("arn:aws:lambda:us-east-1:123456789012:function:fn1")
        .send()
        .await
        .unwrap();

    client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::HttpProxy)
        .integration_uri("https://example.com")
        .send()
        .await
        .unwrap();

    let result = client
        .get_integrations()
        .api_id(api_id)
        .send()
        .await
        .unwrap();

    let items = result.items();
    assert_eq!(items.len(), 2);
}

#[tokio::test]
async fn test_update_integration() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    let created = client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::AwsProxy)
        .integration_uri("arn:aws:lambda:us-east-1:123456789012:function:fn1")
        .send()
        .await
        .unwrap();

    let integration_id = created.integration_id().unwrap();

    let result = client
        .update_integration()
        .api_id(api_id)
        .integration_id(integration_id)
        .integration_uri("arn:aws:lambda:us-east-1:123456789012:function:fn2")
        .payload_format_version("2.0")
        .send()
        .await
        .unwrap();

    assert_eq!(
        result.integration_uri(),
        Some("arn:aws:lambda:us-east-1:123456789012:function:fn2")
    );
    assert_eq!(result.payload_format_version(), Some("2.0"));
}

#[tokio::test]
async fn test_delete_integration() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    let created = client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::AwsProxy)
        .integration_uri("arn:aws:lambda:us-east-1:123456789012:function:my-function")
        .send()
        .await
        .unwrap();

    let integration_id = created.integration_id().unwrap();

    client
        .delete_integration()
        .api_id(api_id)
        .integration_id(integration_id)
        .send()
        .await
        .unwrap();

    let result = client
        .get_integration()
        .api_id(api_id)
        .integration_id(integration_id)
        .send()
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_route_with_target_integration() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    let integration = client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::AwsProxy)
        .integration_uri("arn:aws:lambda:us-east-1:123456789012:function:my-function")
        .send()
        .await
        .unwrap();

    let integration_id = integration.integration_id().unwrap();

    let route = client
        .create_route()
        .api_id(api_id)
        .route_key("GET /pets")
        .target(format!("integrations/{}", integration_id))
        .send()
        .await
        .unwrap();

    assert_eq!(
        route.target(),
        Some(format!("integrations/{}", integration_id).as_str())
    );
}

#[tokio::test]
async fn test_create_stage() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    let stage = client
        .create_stage()
        .api_id(api_id)
        .stage_name("prod")
        .send()
        .await
        .unwrap();

    assert_eq!(stage.stage_name(), Some("prod"));
    assert!(stage.created_date().is_some());
}

#[tokio::test]
async fn test_get_stage() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    client
        .create_stage()
        .api_id(api_id)
        .stage_name("prod")
        .send()
        .await
        .unwrap();

    let result = client
        .get_stage()
        .api_id(api_id)
        .stage_name("prod")
        .send()
        .await
        .unwrap();

    assert_eq!(result.stage_name(), Some("prod"));
}

#[tokio::test]
async fn test_get_stages() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    client
        .create_stage()
        .api_id(api_id)
        .stage_name("prod")
        .send()
        .await
        .unwrap();

    client
        .create_stage()
        .api_id(api_id)
        .stage_name("dev")
        .send()
        .await
        .unwrap();

    let result = client.get_stages().api_id(api_id).send().await.unwrap();

    let items = result.items();
    assert_eq!(items.len(), 2);
}

#[tokio::test]
async fn test_update_stage() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    client
        .create_stage()
        .api_id(api_id)
        .stage_name("prod")
        .send()
        .await
        .unwrap();

    let result = client
        .update_stage()
        .api_id(api_id)
        .stage_name("prod")
        .description("Production stage")
        .send()
        .await
        .unwrap();

    assert_eq!(result.description(), Some("Production stage"));
}

#[tokio::test]
async fn test_delete_stage() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    client
        .create_stage()
        .api_id(api_id)
        .stage_name("prod")
        .send()
        .await
        .unwrap();

    client
        .delete_stage()
        .api_id(api_id)
        .stage_name("prod")
        .send()
        .await
        .unwrap();

    let result = client
        .get_stage()
        .api_id(api_id)
        .stage_name("prod")
        .send()
        .await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_create_deployment() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    let deployment = client
        .create_deployment()
        .api_id(api_id)
        .description("Initial deployment")
        .send()
        .await
        .unwrap();

    assert!(deployment.deployment_id().is_some());
    assert_eq!(deployment.description(), Some("Initial deployment"));
}

#[tokio::test]
async fn test_get_deployment() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    let created = client
        .create_deployment()
        .api_id(api_id)
        .send()
        .await
        .unwrap();

    let deployment_id = created.deployment_id().unwrap();

    let result = client
        .get_deployment()
        .api_id(api_id)
        .deployment_id(deployment_id)
        .send()
        .await
        .unwrap();

    assert_eq!(result.deployment_id(), Some(deployment_id));
}

#[tokio::test]
async fn test_get_deployments() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    client
        .create_deployment()
        .api_id(api_id)
        .description("Deployment 1")
        .send()
        .await
        .unwrap();

    client
        .create_deployment()
        .api_id(api_id)
        .description("Deployment 2")
        .send()
        .await
        .unwrap();

    let result = client
        .get_deployments()
        .api_id(api_id)
        .send()
        .await
        .unwrap();

    let items = result.items();
    assert_eq!(items.len(), 2);
}

#[tokio::test]
async fn test_deployment_with_stage() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    let stage = client
        .create_stage()
        .api_id(api_id)
        .stage_name("prod")
        .send()
        .await
        .unwrap();

    assert_eq!(stage.stage_name(), Some("prod"));
    assert_eq!(stage.deployment_id(), None);

    let deployment = client
        .create_deployment()
        .api_id(api_id)
        .stage_name("prod")
        .send()
        .await
        .unwrap();

    let deployment_id = deployment.deployment_id().unwrap();

    let updated_stage = client
        .get_stage()
        .api_id(api_id)
        .stage_name("prod")
        .send()
        .await
        .unwrap();

    assert_eq!(updated_stage.deployment_id(), Some(deployment_id));
}

#[tokio::test]
async fn test_lambda_proxy_integration() {
    if !require_docker_or_skip("test_lambda_proxy_integration") {
        return;
    }
    use aws_sdk_lambda::primitives::Blob;
    use std::io::Write;

    let server = TestServer::start().await;
    let lambda_client = server.lambda_client().await;
    let apigw_client = server.apigatewayv2_client().await;

    // Create a Lambda function
    let function_code = r#"
exports.handler = async (event) => {
    return {
        statusCode: 200,
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
            message: "Hello from Lambda",
            routeKey: event.routeKey,
            path: event.rawPath,
            pathParams: event.pathParameters,
            queryParams: event.queryStringParameters
        })
    };
};
    "#;

    // Create zip file
    let buf = Vec::new();
    let cursor = std::io::Cursor::new(buf);
    let mut writer = zip::ZipWriter::new(cursor);
    let options = zip::write::SimpleFileOptions::default();
    writer.start_file("index.js", options).unwrap();
    writer.write_all(function_code.as_bytes()).unwrap();
    let cursor = writer.finish().unwrap();
    let zip_bytes = cursor.into_inner();

    lambda_client
        .create_function()
        .function_name("test-apigw-function")
        .runtime(aws_sdk_lambda::types::Runtime::Nodejs20x)
        .role("arn:aws:iam::123456789012:role/lambda-role")
        .handler("index.handler")
        .code(
            aws_sdk_lambda::types::FunctionCode::builder()
                .zip_file(Blob::new(zip_bytes))
                .build(),
        )
        .send()
        .await
        .unwrap();

    // Create API Gateway API
    let api = apigw_client
        .create_api()
        .name("test-lambda-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();

    let api_id = api.api_id().unwrap();

    // Create integration with Lambda
    let integration = apigw_client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::AwsProxy)
        .integration_uri("arn:aws:lambda:us-east-1:123456789012:function:test-apigw-function")
        .payload_format_version("2.0")
        .send()
        .await
        .unwrap();

    let integration_id = integration.integration_id().unwrap();

    // Create route
    apigw_client
        .create_route()
        .api_id(api_id)
        .route_key("GET /hello/{name}")
        .target(format!("integrations/{}", integration_id))
        .send()
        .await
        .unwrap();

    // Create stage
    apigw_client
        .create_stage()
        .api_id(api_id)
        .stage_name("prod")
        .send()
        .await
        .unwrap();

    // Invoke the API via HTTP
    let http_client = reqwest::Client::new();
    let response = http_client
        .get(format!(
            "{}/prod/hello/world?greeting=hi",
            server.endpoint()
        ))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 200);

    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["message"], "Hello from Lambda");
    assert_eq!(body["routeKey"], "GET /hello/{name}");
    assert_eq!(body["path"], "/prod/hello/world");
    assert_eq!(body["pathParams"]["name"], "world");
    assert_eq!(body["queryParams"]["greeting"], "hi");
}

/// Zip a single-file `index.js` Node handler for Lambda create_function.
fn zip_node_handler(source: &str) -> Vec<u8> {
    use std::io::Write;
    let cursor = std::io::Cursor::new(Vec::new());
    let mut writer = zip::ZipWriter::new(cursor);
    let options = zip::write::SimpleFileOptions::default();
    writer.start_file("index.js", options).unwrap();
    writer.write_all(source.as_bytes()).unwrap();
    writer.finish().unwrap().into_inner()
}

/// Stand up an HTTP API (v2) whose `GET /hello` route proxies to a Lambda
/// created from `handler_source`, returning its invoke URL.
async fn provision_v2_lambda_api(
    server: &TestServer,
    fn_name: &str,
    handler_source: &str,
    payload_format_version: &str,
) -> String {
    let integration_uri = format!("arn:aws:lambda:us-east-1:123456789012:function:{fn_name}");
    provision_v2_lambda_api_with_integration_uri(
        server,
        fn_name,
        handler_source,
        payload_format_version,
        &integration_uri,
    )
    .await
}

/// Like [`provision_v2_lambda_api`], with an explicit integration URI.
async fn provision_v2_lambda_api_with_integration_uri(
    server: &TestServer,
    fn_name: &str,
    handler_source: &str,
    payload_format_version: &str,
    integration_uri: &str,
) -> String {
    use aws_sdk_lambda::primitives::Blob;
    let lambda_client = server.lambda_client().await;
    let apigw_client = server.apigatewayv2_client().await;

    lambda_client
        .create_function()
        .function_name(fn_name)
        .runtime(aws_sdk_lambda::types::Runtime::Nodejs20x)
        .role("arn:aws:iam::123456789012:role/lambda-role")
        .handler("index.handler")
        .code(
            aws_sdk_lambda::types::FunctionCode::builder()
                .zip_file(Blob::new(zip_node_handler(handler_source)))
                .build(),
        )
        .send()
        .await
        .unwrap();

    let api = apigw_client
        .create_api()
        .name(format!("{fn_name}-api"))
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();
    let api_id = api.api_id().unwrap();

    let integration = apigw_client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::AwsProxy)
        .integration_uri(integration_uri)
        .payload_format_version(payload_format_version)
        .send()
        .await
        .unwrap();
    let integration_id = integration.integration_id().unwrap();

    apigw_client
        .create_route()
        .api_id(api_id)
        .route_key("GET /hello")
        .target(format!("integrations/{}", integration_id))
        .send()
        .await
        .unwrap();

    apigw_client
        .create_stage()
        .api_id(api_id)
        .stage_name("prod")
        .send()
        .await
        .unwrap();

    format!("{}/prod/hello", server.endpoint())
}

/// An `AWS_PROXY` integration accepts the standard API Gateway Lambda
/// invocation URI and routes it to the embedded function.
#[tokio::test]
async fn v2_lambda_proxy_accepts_invoke_uri() {
    if !require_docker_or_skip("v2_lambda_proxy_accepts_invoke_uri") {
        return;
    }
    let server = TestServer::start().await;
    let function_arn = "arn:aws:lambda:us-east-1:123456789012:function:v2-invoke-uri-fn";
    let integration_uri = format!(
        "arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/{function_arn}/invocations"
    );
    let url = provision_v2_lambda_api_with_integration_uri(
        &server,
        "v2-invoke-uri-fn",
        "exports.handler = async () => ({ statusCode: 200, body: JSON.stringify({ message: 'ok' }) });",
        "2.0",
        &integration_uri,
    )
    .await;

    let resp = reqwest::Client::new().get(&url).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body, serde_json::json!({"message": "ok"}));
}

/// A Lambda handler that throws surfaces as HTTP 500
/// `{"message":"Internal Server Error"}`, not a 200 echoing the raw error
/// envelope. Recorded on AWS: `apigateway_http.throw` in
/// fakecloud-lambda/tests/fixtures/function-errors/aws-recordings.json.
#[tokio::test]
async fn v2_lambda_function_error_returns_500() {
    if !require_docker_or_skip("v2_lambda_function_error_returns_500") {
        return;
    }
    let server = TestServer::start().await;
    let url = provision_v2_lambda_api(
        &server,
        "v2-throwing-fn",
        "exports.handler = async () => { throw new Error('boom'); };",
        "2.0",
    )
    .await;

    let resp = reqwest::Client::new().get(&url).send().await.unwrap();
    assert_eq!(resp.status(), 500);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(
        body,
        serde_json::json!({"message": "Internal Server Error"})
    );
}

/// Payload format 2.0 "simple response": a plain object with no statusCode
/// -> HTTP 200 with the whole return value serialized as the JSON body.
#[tokio::test]
async fn v2_simple_response_serializes_whole_value() {
    if !require_docker_or_skip("v2_simple_response_serializes_whole_value") {
        return;
    }
    let server = TestServer::start().await;
    let url = provision_v2_lambda_api(
        &server,
        "v2-simple-fn",
        "exports.handler = async () => ({ message: 'hi' });",
        "2.0",
    )
    .await;

    let resp = reqwest::Client::new().get(&url).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        resp.headers()
            .get("content-type")
            .map(|v| v.to_str().unwrap().to_string()),
        Some("application/json".to_string())
    );
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["message"], "hi");
}

/// Regression: a normal proxy response (statusCode + body) still passes
/// through, AND a success whose body string merely mentions `errorMessage`
/// (but sets statusCode) is NOT mistaken for a function error.
#[tokio::test]
async fn v2_success_with_error_message_in_body_not_502() {
    if !require_docker_or_skip("v2_success_with_error_message_in_body_not_502") {
        return;
    }
    let server = TestServer::start().await;
    let url = provision_v2_lambda_api(
        &server,
        "v2-legit-fn",
        r#"exports.handler = async () => ({ statusCode: 200, body: JSON.stringify({ errorMessage: 'x' }) });"#,
        "2.0",
    )
    .await;

    let resp = reqwest::Client::new().get(&url).send().await.unwrap();
    assert_eq!(resp.status(), 200);
    let body: serde_json::Value = resp.json().await.unwrap();
    assert_eq!(body["errorMessage"], "x");
}

#[tokio::test]
async fn test_cors_actual_request() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    // Create API with CORS configuration
    let api = client
        .create_api()
        .name("test-api-cors-actual")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .cors_configuration(
            aws_sdk_apigatewayv2::types::Cors::builder()
                .allow_origins("*")
                .expose_headers("X-Custom-Header")
                .build(),
        )
        .send()
        .await
        .unwrap();
    let api_id = api.api_id.as_ref().unwrap();

    // Create integration
    let integration = client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::Mock)
        .send()
        .await
        .unwrap();
    let integration_id = integration.integration_id.as_ref().unwrap();

    // Create route
    client
        .create_route()
        .api_id(api_id)
        .route_key("GET /test")
        .target(format!("integrations/{}", integration_id))
        .send()
        .await
        .unwrap();

    // Create stage
    client
        .create_stage()
        .api_id(api_id)
        .stage_name("prod")
        .auto_deploy(true)
        .send()
        .await
        .unwrap();

    // Send actual request
    let http_client = reqwest::Client::new();
    let response = http_client
        .get(format!("{}/prod/test", server.endpoint()))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 200);
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .unwrap(),
        "*"
    );
    assert_eq!(
        response
            .headers()
            .get("access-control-expose-headers")
            .unwrap(),
        "X-Custom-Header"
    );
}

#[tokio::test]
async fn test_mock_integration() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    // Create API
    let api = client
        .create_api()
        .name("test-api-mock")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();
    let api_id = api.api_id.as_ref().unwrap();

    // Create mock integration
    let integration = client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::Mock)
        .send()
        .await
        .unwrap();
    let integration_id = integration.integration_id.as_ref().unwrap();

    // Create route
    client
        .create_route()
        .api_id(api_id)
        .route_key("GET /mock")
        .target(format!("integrations/{}", integration_id))
        .send()
        .await
        .unwrap();

    // Create stage
    client
        .create_stage()
        .api_id(api_id)
        .stage_name("prod")
        .auto_deploy(true)
        .send()
        .await
        .unwrap();

    // Invoke the mock endpoint
    let http_client = reqwest::Client::new();
    let response = http_client
        .get(format!("{}/prod/mock", server.endpoint()))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 200);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["message"], "This is a mock response");
}

#[tokio::test]
async fn request_authorizer_roundtrips_lambda_fields() {
    // A REQUEST (Lambda) authorizer round-trips the payload-format-version, the
    // result TTL, and enable_simple_responses through create -> get -> update,
    // so the Terraform resource's update step does not re-plan.
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("auth-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();
    let api_id = api.api_id().unwrap();

    let created = client
        .create_authorizer()
        .api_id(api_id)
        .authorizer_type(aws_sdk_apigatewayv2::types::AuthorizerType::Request)
        .name("lambda-auth")
        .authorizer_uri("arn:aws:lambda:us-east-1:123456789012:function:authz")
        .identity_source("$request.header.Authorization")
        .authorizer_payload_format_version("2.0")
        .authorizer_result_ttl_in_seconds(300)
        .enable_simple_responses(false)
        .send()
        .await
        .unwrap();
    let auth_id = created.authorizer_id().unwrap();
    assert_eq!(created.authorizer_payload_format_version(), Some("2.0"));
    assert_eq!(created.authorizer_result_ttl_in_seconds(), Some(300));
    assert_eq!(created.enable_simple_responses(), Some(false));

    // Flip enable_simple_responses; the read reflects the new value.
    let updated = client
        .update_authorizer()
        .api_id(api_id)
        .authorizer_id(auth_id)
        .enable_simple_responses(true)
        .send()
        .await
        .unwrap();
    assert_eq!(updated.enable_simple_responses(), Some(true));

    let got = client
        .get_authorizer()
        .api_id(api_id)
        .authorizer_id(auth_id)
        .send()
        .await
        .unwrap();
    assert_eq!(got.enable_simple_responses(), Some(true));
    assert_eq!(got.authorizer_payload_format_version(), Some("2.0"));
    assert_eq!(got.authorizer_result_ttl_in_seconds(), Some(300));
}

#[tokio::test]
async fn test_authorizer_crud() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    // Create API
    let api = client
        .create_api()
        .name("test-api-authorizers")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();
    let api_id = api.api_id.as_ref().unwrap();

    // Create JWT authorizer
    let jwt_auth = client
        .create_authorizer()
        .api_id(api_id)
        .authorizer_type(aws_sdk_apigatewayv2::types::AuthorizerType::Jwt)
        .name("jwt-authorizer")
        .identity_source("$request.header.Authorization")
        .jwt_configuration(
            aws_sdk_apigatewayv2::types::JwtConfiguration::builder()
                .audience("https://api.example.com")
                .issuer("https://auth.example.com")
                .build(),
        )
        .send()
        .await
        .unwrap();
    let jwt_auth_id = jwt_auth.authorizer_id.as_ref().unwrap();

    assert_eq!(jwt_auth.name.as_ref().unwrap(), "jwt-authorizer");
    assert_eq!(
        jwt_auth.authorizer_type.as_ref().unwrap(),
        &aws_sdk_apigatewayv2::types::AuthorizerType::Jwt
    );

    // Create REQUEST authorizer
    let request_auth = client
        .create_authorizer()
        .api_id(api_id)
        .authorizer_type(aws_sdk_apigatewayv2::types::AuthorizerType::Request)
        .name("lambda-authorizer")
        .authorizer_uri("arn:aws:lambda:us-east-1:000000000000:function:my-authorizer")
        .identity_source("$request.header.Authorization")
        .send()
        .await
        .unwrap();
    let request_auth_id = request_auth.authorizer_id.as_ref().unwrap();

    assert_eq!(request_auth.name.as_ref().unwrap(), "lambda-authorizer");
    assert_eq!(
        request_auth.authorizer_type.as_ref().unwrap(),
        &aws_sdk_apigatewayv2::types::AuthorizerType::Request
    );

    // Get authorizer
    let get_result = client
        .get_authorizer()
        .api_id(api_id)
        .authorizer_id(jwt_auth_id)
        .send()
        .await
        .unwrap();

    assert_eq!(get_result.name.as_ref().unwrap(), "jwt-authorizer");

    // List authorizers
    let list_result = client
        .get_authorizers()
        .api_id(api_id)
        .send()
        .await
        .unwrap();

    assert_eq!(list_result.items.as_ref().unwrap().len(), 2);

    // Update authorizer
    let update_result = client
        .update_authorizer()
        .api_id(api_id)
        .authorizer_id(jwt_auth_id)
        .name("updated-jwt-authorizer")
        .send()
        .await
        .unwrap();

    assert_eq!(
        update_result.name.as_ref().unwrap(),
        "updated-jwt-authorizer"
    );

    // Delete authorizer
    client
        .delete_authorizer()
        .api_id(api_id)
        .authorizer_id(request_auth_id)
        .send()
        .await
        .unwrap();

    // Verify deletion
    let list_after_delete = client
        .get_authorizers()
        .api_id(api_id)
        .send()
        .await
        .unwrap();

    assert_eq!(list_after_delete.items.as_ref().unwrap().len(), 1);
}

#[tokio::test]
async fn test_simulation_endpoint() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    // Create API with Lambda integration
    let api = client
        .create_api()
        .name("test-api-simulation")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();
    let api_id = api.api_id.as_ref().unwrap();

    // Create mock integration
    let integration = client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::Mock)
        .send()
        .await
        .unwrap();
    let integration_id = integration.integration_id.as_ref().unwrap();

    // Create route
    client
        .create_route()
        .api_id(api_id)
        .route_key("GET /test")
        .target(format!("integrations/{}", integration_id))
        .send()
        .await
        .unwrap();

    // Create stage
    client
        .create_stage()
        .api_id(api_id)
        .stage_name("prod")
        .auto_deploy(true)
        .send()
        .await
        .unwrap();

    // Make a request to the API
    let http_client = reqwest::Client::new();
    let response = http_client
        .get(format!("{}/prod/test?param1=value1", server.endpoint()))
        .header("X-Custom-Header", "test-value")
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), 200);

    // Check simulation endpoint
    let history_response = http_client
        .get(format!(
            "{}/_fakecloud/apigatewayv2/requests",
            server.endpoint()
        ))
        .send()
        .await
        .unwrap();

    assert_eq!(history_response.status(), 200);
    let history: serde_json::Value = history_response.json().await.unwrap();
    let requests = history["requests"].as_array().unwrap();

    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["method"].as_str().unwrap(), "GET");
    assert_eq!(requests[0]["path"].as_str().unwrap(), "/test");
    assert_eq!(requests[0]["stage"].as_str().unwrap(), "prod");
    assert_eq!(requests[0]["apiId"].as_str().unwrap(), api_id);
    assert_eq!(
        requests[0]["headers"]["x-custom-header"].as_str().unwrap(),
        "test-value"
    );
    assert_eq!(
        requests[0]["queryParams"]["param1"].as_str().unwrap(),
        "value1"
    );
    assert_eq!(requests[0]["statusCode"].as_u64().unwrap(), 200);
}

#[tokio::test]
async fn apigatewayv2_create_api_returns_default_metadata_fields() {
    // Regression guard for `TestAccAPIGatewayV2API_basicHTTP`. Real AWS
    // GetApi always returns `apiKeySelectionExpression`,
    // `routeSelectionExpression`, `disableExecuteApiEndpoint`, and
    // `ipAddressType` — Terraform's `aws_apigatewayv2_api` provider
    // asserts on each of them on every refresh.
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("metadata-defaults")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();
    assert_eq!(
        api.api_key_selection_expression().unwrap(),
        "$request.header.x-api-key"
    );
    assert_eq!(
        api.route_selection_expression().unwrap(),
        "$request.method $request.path"
    );
    assert_eq!(api.disable_execute_api_endpoint(), Some(false));
    assert_eq!(
        api.ip_address_type(),
        Some(&aws_sdk_apigatewayv2::types::IpAddressType::Ipv4)
    );
}

#[tokio::test]
async fn update_model_partial_preserves_other_fields() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api_id = client
        .create_api()
        .name("model-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap()
        .api_id()
        .unwrap()
        .to_string();

    let model_id = client
        .create_model()
        .api_id(&api_id)
        .name("Pet")
        .content_type("application/json")
        .schema(r#"{"type":"object"}"#)
        .send()
        .await
        .unwrap()
        .model_id()
        .unwrap()
        .to_string();

    // Update only the Schema — Name and ContentType must be preserved, not
    // clobbered to defaults.
    client
        .update_model()
        .api_id(&api_id)
        .model_id(&model_id)
        .schema(r#"{"type":"object","properties":{}}"#)
        .send()
        .await
        .unwrap();

    let got = client
        .get_model()
        .api_id(&api_id)
        .model_id(&model_id)
        .send()
        .await
        .unwrap();
    assert_eq!(
        got.name(),
        Some("Pet"),
        "Name must survive a partial update"
    );
    assert_eq!(got.content_type(), Some("application/json"));
}

#[tokio::test]
async fn update_api_changes_route_selection_expression() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api_id = client
        .create_api()
        .name("ws-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Websocket)
        .route_selection_expression("$request.body.action")
        .send()
        .await
        .unwrap()
        .api_id()
        .unwrap()
        .to_string();

    client
        .update_api()
        .api_id(&api_id)
        .route_selection_expression("$request.body.kind")
        .send()
        .await
        .unwrap();

    let got = client.get_api().api_id(&api_id).send().await.unwrap();
    assert_eq!(got.route_selection_expression(), Some("$request.body.kind"));
}

#[tokio::test]
async fn update_route_response_merges_fields() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api_id = client
        .create_api()
        .name("rr-api")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Websocket)
        .route_selection_expression("$request.body.action")
        .send()
        .await
        .unwrap()
        .api_id()
        .unwrap()
        .to_string();

    let route_id = client
        .create_route()
        .api_id(&api_id)
        .route_key("$default")
        .send()
        .await
        .unwrap()
        .route_id()
        .unwrap()
        .to_string();

    // Create a route response carrying two independent fields.
    let created = client
        .create_route_response()
        .api_id(&api_id)
        .route_id(&route_id)
        .route_response_key("$default")
        .model_selection_expression("$request.body.kind")
        .send()
        .await
        .expect("create_route_response");
    let rr_id = created.route_response_id().unwrap().to_string();
    assert_eq!(
        created.model_selection_expression(),
        Some("$request.body.kind")
    );

    // Update ONLY the route response key. The previously-set
    // modelSelectionExpression must survive the merge (before the fix, update
    // wholesale-replaced the record and dropped it).
    client
        .update_route_response()
        .api_id(&api_id)
        .route_id(&route_id)
        .route_response_id(&rr_id)
        .route_response_key("$default")
        .send()
        .await
        .expect("update_route_response");

    let got = client
        .get_route_response()
        .api_id(&api_id)
        .route_id(&route_id)
        .route_response_id(&rr_id)
        .send()
        .await
        .expect("get_route_response");
    assert_eq!(
        got.model_selection_expression(),
        Some("$request.body.kind"),
        "modelSelectionExpression must persist across a partial update"
    );
}

#[tokio::test]
async fn http_api_invocable_via_aws_execute_api_path() {
    // LocalStack's path-style invocation URL names the API in the path, so a
    // client needs no execute-api Host. Two HTTP APIs share the `prod` stage;
    // each URL reaches its own API.
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;
    let mut ids = Vec::new();
    for route in ["GET /one", "GET /two"] {
        let api_id = client
            .create_api()
            .name(format!("path-style-{}", ids.len()))
            .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
            .send()
            .await
            .unwrap()
            .api_id
            .unwrap();
        let integration_id = client
            .create_integration()
            .api_id(&api_id)
            .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::Mock)
            .send()
            .await
            .unwrap()
            .integration_id
            .unwrap();
        client
            .create_route()
            .api_id(&api_id)
            .route_key(route)
            .target(format!("integrations/{integration_id}"))
            .send()
            .await
            .unwrap();
        client
            .create_stage()
            .api_id(&api_id)
            .stage_name("prod")
            .auto_deploy(true)
            .send()
            .await
            .unwrap();
        ids.push(api_id);
    }
    let http = reqwest::Client::new();
    let base = server.endpoint();
    let status = |url: String| {
        let http = http.clone();
        async move { http.get(url).send().await.unwrap().status().as_u16() }
    };
    assert_eq!(
        status(format!("{base}/_aws/execute-api/{}/prod/one", ids[0])).await,
        200
    );
    assert_eq!(
        status(format!("{base}/_aws/execute-api/{}/prod/two", ids[1])).await,
        200
    );
    // The route lives on the other API only.
    assert_eq!(
        status(format!("{base}/_aws/execute-api/{}/prod/two", ids[0])).await,
        404
    );
}

#[tokio::test]
async fn http_api_custom_domain_mapping_resolves_with_host_port() {
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;
    let api_id = client
        .create_api()
        .name("mapped-http")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap()
        .api_id
        .unwrap();
    let integration_id = client
        .create_integration()
        .api_id(&api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::Mock)
        .send()
        .await
        .unwrap()
        .integration_id
        .unwrap();
    client
        .create_route()
        .api_id(&api_id)
        .route_key("GET /one")
        .target(format!("integrations/{integration_id}"))
        .send()
        .await
        .unwrap();
    client
        .create_stage()
        .api_id(&api_id)
        .stage_name("prod")
        .auto_deploy(true)
        .send()
        .await
        .unwrap();
    client
        .create_domain_name()
        .domain_name("http.example.com")
        .send()
        .await
        .unwrap();
    client
        .create_api_mapping()
        .domain_name("http.example.com")
        .api_id(&api_id)
        .stage("prod")
        .api_mapping_key("hello")
        .send()
        .await
        .unwrap();

    let http = reqwest::Client::new();
    let ok = http
        .get(format!("{}/hello/one", server.endpoint()))
        .header("host", "HTTP.example.com:4566")
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), 200);
    // The mapping key is required: without it the route doesn't match.
    let miss = http
        .get(format!("{}/one", server.endpoint()))
        .header("host", "http.example.com:4566")
        .send()
        .await
        .unwrap();
    assert_eq!(miss.status(), 404);
}

#[tokio::test]
async fn product_rest_endpoint_page_try_it_state_round_trips() {
    use aws_sdk_apigatewayv2::types::{IdentifierParts, RestEndpointIdentifier, TryItState};
    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let product = client
        .create_portal_product()
        .display_name("Payments")
        .send()
        .await
        .unwrap();
    let product_id = product.portal_product_id().unwrap().to_string();
    let endpoint = RestEndpointIdentifier::builder()
        .identifier_parts(
            IdentifierParts::builder()
                .rest_api_id("abc123")
                .stage("prod")
                .method("GET")
                .path("/pets")
                .build(),
        )
        .build();

    // Without TryItState the page defaults to DISABLED.
    let default_page = client
        .create_product_rest_endpoint_page()
        .portal_product_id(&product_id)
        .rest_endpoint_identifier(endpoint.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(default_page.try_it_state(), Some(&TryItState::Disabled));

    let page = client
        .create_product_rest_endpoint_page()
        .portal_product_id(&product_id)
        .rest_endpoint_identifier(endpoint)
        .try_it_state(TryItState::Enabled)
        .send()
        .await
        .unwrap();
    assert_eq!(page.try_it_state(), Some(&TryItState::Enabled));
    let page_id = page.product_rest_endpoint_page_id().unwrap().to_string();

    // An update that omits TryItState keeps it; one that sets it applies it.
    let kept = client
        .update_product_rest_endpoint_page()
        .portal_product_id(&product_id)
        .product_rest_endpoint_page_id(&page_id)
        .send()
        .await
        .unwrap();
    assert_eq!(kept.try_it_state(), Some(&TryItState::Enabled));
    assert!(kept.rest_endpoint_identifier().is_some());
    client
        .update_product_rest_endpoint_page()
        .portal_product_id(&product_id)
        .product_rest_endpoint_page_id(&page_id)
        .try_it_state(TryItState::Disabled)
        .send()
        .await
        .unwrap();
    let got = client
        .get_product_rest_endpoint_page()
        .portal_product_id(&product_id)
        .product_rest_endpoint_page_id(&page_id)
        .send()
        .await
        .unwrap();
    assert_eq!(got.try_it_state(), Some(&TryItState::Disabled));

    // Updating a page that doesn't exist is NotFound, not an upsert.
    let err = client
        .update_product_rest_endpoint_page()
        .portal_product_id(&product_id)
        .product_rest_endpoint_page_id("missingpage1")
        .try_it_state(TryItState::Enabled)
        .send()
        .await
        .unwrap_err();
    assert!(err.into_service_error().is_not_found_exception());
}

#[tokio::test]
async fn test_simulation_endpoint_records_binary_body_base64() {
    use base64::prelude::*;

    let server = TestServer::start().await;
    let client = server.apigatewayv2_client().await;

    let api = client
        .create_api()
        .name("test-api-binary-body")
        .protocol_type(aws_sdk_apigatewayv2::types::ProtocolType::Http)
        .send()
        .await
        .unwrap();
    let api_id = api.api_id.as_ref().unwrap();
    let integration = client
        .create_integration()
        .api_id(api_id)
        .integration_type(aws_sdk_apigatewayv2::types::IntegrationType::Mock)
        .send()
        .await
        .unwrap();
    client
        .create_route()
        .api_id(api_id)
        .route_key("POST /upload")
        .target(format!(
            "integrations/{}",
            integration.integration_id.as_ref().unwrap()
        ))
        .send()
        .await
        .unwrap();
    client
        .create_stage()
        .api_id(api_id)
        .stage_name("prod")
        .auto_deploy(true)
        .send()
        .await
        .unwrap();

    let http_client = reqwest::Client::new();
    let binary: Vec<u8> = vec![0x89, b'P', b'N', b'G', 0x00, 0xff, 0xfe];
    for (body, content_type) in [
        (binary.clone(), "text/plain"),
        (b"plain text".to_vec(), "text/plain"),
        // A binary content type is base64-encoded even when the bytes are
        // valid UTF-8, as in the Lambda proxy event.
        (b"GIF89a".to_vec(), "image/gif"),
    ] {
        let resp = http_client
            .post(format!("{}/prod/upload", server.endpoint()))
            .header("content-type", content_type)
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
    }

    let history: serde_json::Value = http_client
        .get(format!(
            "{}/_fakecloud/apigatewayv2/requests",
            server.endpoint()
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let requests = history["requests"].as_array().unwrap();
    assert_eq!(requests.len(), 3, "{history}");
    assert_eq!(requests[0]["isBase64Encoded"], true, "{history}");
    assert_eq!(
        BASE64_STANDARD
            .decode(requests[0]["body"].as_str().unwrap())
            .unwrap(),
        binary
    );
    assert_eq!(requests[1]["isBase64Encoded"], false, "{history}");
    assert_eq!(requests[1]["body"], "plain text");
    assert_eq!(requests[2]["isBase64Encoded"], true, "{history}");
    assert_eq!(requests[2]["body"], BASE64_STANDARD.encode(b"GIF89a"));

    let typed = fakecloud_sdk::FakeCloud::new(server.endpoint())
        .apigatewayv2()
        .get_requests()
        .await
        .expect("sdk requests");
    assert!(typed.requests[0].is_base64_encoded);
    assert!(!typed.requests[1].is_base64_encoded);
}
