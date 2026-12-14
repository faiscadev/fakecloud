use super::*;

use crate::state::{
    default_schema_attributes, AccessTokenData, AuthEvent, AuthorizationCodeData, ChallengeResult,
    SessionData,
};
use crate::triggers;

/// Helper to run an async fn in sync test context.
///
/// Uses a current-thread runtime, not the default multi-threaded one.
/// libtest runs these ~320 unit tests in parallel; a multi-threaded
/// `Runtime::new()` per call spawns a worker-thread pool each time, and
/// hundreds of those at once exhaust the runner's thread/fd limits,
/// which intermittently hangs a random test until the 6h CI ceiling
/// kills the job. A current-thread runtime drives the future on the
/// calling thread with no extra workers.
fn block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

#[test]
fn pool_id_format() {
    let id = generate_pool_id("us-east-1");
    assert!(
        id.starts_with("us-east-1_"),
        "ID should start with region prefix: {id}"
    );
    let suffix = id.strip_prefix("us-east-1_").unwrap();
    assert_eq!(suffix.len(), 9, "Suffix should be 9 chars: {suffix}");
    assert!(
        suffix.chars().all(|c| c.is_alphanumeric()),
        "Suffix should be alphanumeric: {suffix}"
    );
}

#[test]
fn pool_id_format_other_region() {
    let id = generate_pool_id("eu-west-1");
    assert!(id.starts_with("eu-west-1_"));
    let suffix = id.strip_prefix("eu-west-1_").unwrap();
    assert_eq!(suffix.len(), 9);
}

#[test]
fn default_password_policy_values() {
    let policy = PasswordPolicy::default();
    assert_eq!(policy.minimum_length, 8);
    assert!(policy.require_uppercase);
    assert!(policy.require_lowercase);
    assert!(policy.require_numbers);
    assert!(policy.require_symbols);
    assert_eq!(policy.temporary_password_validity_days, 7);
}

#[test]
fn parse_password_policy_from_json() {
    let val = json!({
        "MinimumLength": 12,
        "RequireUppercase": false,
        "RequireLowercase": true,
        "RequireNumbers": true,
        "RequireSymbols": false,
        "TemporaryPasswordValidityDays": 3,
    });
    let policy = parse_password_policy(&val);
    assert_eq!(policy.minimum_length, 12);
    assert!(!policy.require_uppercase);
    assert!(policy.require_lowercase);
    assert!(policy.require_numbers);
    assert!(!policy.require_symbols);
    assert_eq!(policy.temporary_password_validity_days, 3);
}

#[test]
fn parse_password_policy_null_returns_default() {
    let policy = parse_password_policy(&Value::Null);
    assert_eq!(policy.minimum_length, 8);
    assert!(policy.require_uppercase);
}

#[test]
fn default_schema_has_expected_attributes() {
    let attrs = default_schema_attributes();
    let names: Vec<&str> = attrs.iter().map(|a| a.name.as_str()).collect();
    assert!(names.contains(&"sub"));
    assert!(names.contains(&"email"));
    assert!(names.contains(&"phone_number"));
    assert!(names.contains(&"email_verified"));
    assert!(names.contains(&"phone_number_verified"));
    assert!(names.contains(&"updated_at"));
}

#[test]
fn create_user_pool_missing_name() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state);
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateUserPool".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(r#"{}"#),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    match block_on(svc.create_user_pool(&req)) {
        Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
        Ok(_) => panic!("Expected InvalidParameterException error"),
    }
}

#[test]
fn client_id_format() {
    let id = generate_client_id();
    assert_eq!(id.len(), 26, "Client ID should be 26 chars: {id}");
    assert!(
        id.chars().all(|c| c.is_ascii_alphanumeric()),
        "Client ID should be alphanumeric: {id}"
    );
    assert!(
        id.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit()),
        "Client ID should be lowercase: {id}"
    );
}

#[test]
fn client_id_uniqueness() {
    let id1 = generate_client_id();
    let id2 = generate_client_id();
    assert_ne!(id1, id2, "Client IDs should be unique");
}

#[test]
fn client_secret_format() {
    let secret = generate_client_secret();
    assert_eq!(
        secret.len(),
        51,
        "Client secret should be 51 chars: {secret}"
    );
}

#[test]
fn client_secret_not_generated_by_default() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // First create a pool
    let create_pool_req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateUserPool".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(r#"{"PoolName":"test"}"#),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let pool_resp = block_on(svc.create_user_pool(&create_pool_req)).unwrap();
    let pool_json: Value =
        serde_json::from_str(core::str::from_utf8(pool_resp.body.expect_bytes()).unwrap()).unwrap();
    let pool_id = pool_json["UserPool"]["Id"].as_str().unwrap();

    // Create client without GenerateSecret
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateUserPoolClient".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_id,
                "ClientName": "test-client"
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let resp = svc.create_user_pool_client(&req).unwrap();
    let resp_json: Value =
        serde_json::from_str(core::str::from_utf8(resp.body.expect_bytes()).unwrap()).unwrap();
    assert!(resp_json["UserPoolClient"]["ClientSecret"].is_null());
}

#[test]
fn client_secret_generated_when_requested() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create a pool
    let create_pool_req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateUserPool".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(r#"{"PoolName":"test"}"#),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let pool_resp = block_on(svc.create_user_pool(&create_pool_req)).unwrap();
    let pool_json: Value =
        serde_json::from_str(core::str::from_utf8(pool_resp.body.expect_bytes()).unwrap()).unwrap();
    let pool_id = pool_json["UserPool"]["Id"].as_str().unwrap();

    // Create client with GenerateSecret=true
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateUserPoolClient".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_id,
                "ClientName": "secret-client",
                "GenerateSecret": true
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let resp = svc.create_user_pool_client(&req).unwrap();
    let resp_json: Value =
        serde_json::from_str(core::str::from_utf8(resp.body.expect_bytes()).unwrap()).unwrap();
    let secret = resp_json["UserPoolClient"]["ClientSecret"]
        .as_str()
        .unwrap();
    assert_eq!(secret.len(), 51);
}

#[test]
fn client_belongs_to_correct_pool() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create two pools
    for name in &["pool-a", "pool-b"] {
        let req = AwsRequest {
            service: "cognito-idp".to_string(),
            action: "CreateUserPool".to_string(),
            region: "us-east-1".to_string(),
            account_id: "123456789012".to_string(),
            request_id: "test".to_string(),
            headers: http::HeaderMap::new(),
            query_params: std::collections::HashMap::new(),
            body: bytes::Bytes::from(serde_json::to_string(&json!({"PoolName": name})).unwrap()),
            body_stream: parking_lot::Mutex::new(None),
            path_segments: vec![],
            raw_path: "/".to_string(),
            raw_query: String::new(),
            method: http::Method::POST,
            is_query_protocol: false,
            access_key_id: None,
            principal: None,
        };
        block_on(svc.create_user_pool(&req)).unwrap();
    }

    let _mas = state.read();
    let s = _mas.default_ref();
    let pool_ids: Vec<String> = s.user_pools.keys().cloned().collect();
    drop(_mas);

    // Create client in pool A
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateUserPoolClient".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_ids[0],
                "ClientName": "client-a"
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let resp = svc.create_user_pool_client(&req).unwrap();
    let resp_json: Value =
        serde_json::from_str(core::str::from_utf8(resp.body.expect_bytes()).unwrap()).unwrap();
    let client_id = resp_json["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    // Describe client with pool B should fail
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "DescribeUserPoolClient".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_ids[1],
                "ClientId": client_id
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    match svc.describe_user_pool_client(&req) {
        Err(e) => assert_eq!(e.code(), "ResourceNotFoundException"),
        Ok(_) => panic!("Expected ResourceNotFoundException"),
    }
}

#[test]
fn parse_user_attributes_from_json() {
    let val = json!([
        { "Name": "email", "Value": "test@example.com" },
        { "Name": "name", "Value": "Test User" }
    ]);
    let attrs = parse_user_attributes(&val);
    assert_eq!(attrs.len(), 2);
    assert_eq!(attrs[0].name, "email");
    assert_eq!(attrs[0].value, "test@example.com");
    assert_eq!(attrs[1].name, "name");
    assert_eq!(attrs[1].value, "Test User");
}

#[test]
fn parse_user_attributes_null() {
    let attrs = parse_user_attributes(&Value::Null);
    assert!(attrs.is_empty());
}

#[test]
fn parse_filter_expression_equals() {
    let filter = parse_filter_expression(r#"email = "test@example.com""#).unwrap();
    assert_eq!(filter.attribute, "email");
    assert_eq!(filter.value, "test@example.com");
    assert!(matches!(filter.operator, FilterOp::Equals));
}

#[test]
fn parse_filter_expression_starts_with() {
    let filter = parse_filter_expression(r#"email ^= "test""#).unwrap();
    assert_eq!(filter.attribute, "email");
    assert_eq!(filter.value, "test");
    assert!(matches!(filter.operator, FilterOp::StartsWith));
}

#[test]
fn filter_matches_username() {
    let user = User {
        username: "testuser".to_string(),
        sub: Uuid::new_v4().to_string(),
        attributes: vec![],
        enabled: true,
        user_status: "CONFIRMED".to_string(),
        user_create_date: Utc::now(),
        user_last_modified_date: Utc::now(),
        password: None,
        temporary_password: None,
        confirmation_code: None,
        attribute_verification_codes: BTreeMap::new(),
        mfa_preferences: None,
        totp_secret: None,
        totp_verified: false,
        devices: BTreeMap::new(),
        linked_providers: Vec::new(),
        mfa_options: Vec::new(),
    };

    let filter = parse_filter_expression(r#"username = "testuser""#).unwrap();
    assert!(matches_filter(&user, &filter));

    let filter = parse_filter_expression(r#"username = "other""#).unwrap();
    assert!(!matches_filter(&user, &filter));

    let filter = parse_filter_expression(r#"username ^= "test""#).unwrap();
    assert!(matches_filter(&user, &filter));
}

#[test]
fn filter_matches_attribute() {
    let user = User {
        username: "testuser".to_string(),
        sub: Uuid::new_v4().to_string(),
        attributes: vec![UserAttribute {
            name: "email".to_string(),
            value: "test@example.com".to_string(),
        }],
        enabled: true,
        user_status: "CONFIRMED".to_string(),
        user_create_date: Utc::now(),
        user_last_modified_date: Utc::now(),
        password: None,
        temporary_password: None,
        confirmation_code: None,
        attribute_verification_codes: BTreeMap::new(),
        mfa_preferences: None,
        totp_secret: None,
        totp_verified: false,
        devices: BTreeMap::new(),
        linked_providers: Vec::new(),
        mfa_options: Vec::new(),
    };

    let filter = parse_filter_expression(r#"email = "test@example.com""#).unwrap();
    assert!(matches_filter(&user, &filter));

    let filter = parse_filter_expression(r#"email ^= "test@""#).unwrap();
    assert!(matches_filter(&user, &filter));

    let filter = parse_filter_expression(r#"email = "other@example.com""#).unwrap();
    assert!(!matches_filter(&user, &filter));
}

#[test]
fn filter_matches_user_status() {
    let user = User {
        username: "testuser".to_string(),
        sub: Uuid::new_v4().to_string(),
        attributes: vec![],
        enabled: true,
        user_status: "FORCE_CHANGE_PASSWORD".to_string(),
        user_create_date: Utc::now(),
        user_last_modified_date: Utc::now(),
        password: None,
        temporary_password: None,
        confirmation_code: None,
        attribute_verification_codes: BTreeMap::new(),
        mfa_preferences: None,
        totp_secret: None,
        totp_verified: false,
        devices: BTreeMap::new(),
        linked_providers: Vec::new(),
        mfa_options: Vec::new(),
    };

    // `cognito:user_status` filters the confirmation status.
    let filter =
        parse_filter_expression(r#"cognito:user_status = "FORCE_CHANGE_PASSWORD""#).unwrap();
    assert!(matches_filter(&user, &filter));

    // `status` filters Enabled/Disabled, NOT the confirmation status
    // (bug-hunt batch 4, finding 5): an enabled user matches "Enabled" and
    // must NOT match a confirmation-status value.
    let filter = parse_filter_expression(r#"status = "Enabled""#).unwrap();
    assert!(matches_filter(&user, &filter));

    let filter = parse_filter_expression(r#"status = "FORCE_CHANGE_PASSWORD""#).unwrap();
    assert!(!matches_filter(&user, &filter));
}

#[test]
fn user_default_status_is_force_change_password() {
    // When a user is admin-created, the status should be FORCE_CHANGE_PASSWORD
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create a pool
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateUserPool".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(r#"{"PoolName":"test"}"#),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let pool_resp = block_on(svc.create_user_pool(&req)).unwrap();
    let pool_json: Value =
        serde_json::from_str(core::str::from_utf8(pool_resp.body.expect_bytes()).unwrap()).unwrap();
    let pool_id = pool_json["UserPool"]["Id"].as_str().unwrap();

    // Admin create user
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "AdminCreateUser".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_id,
                "Username": "testuser"
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let resp = block_on(svc.admin_create_user(&req)).unwrap();
    let resp_json: Value =
        serde_json::from_str(core::str::from_utf8(resp.body.expect_bytes()).unwrap()).unwrap();

    assert_eq!(
        resp_json["User"]["UserStatus"].as_str().unwrap(),
        "FORCE_CHANGE_PASSWORD"
    );
    assert!(resp_json["User"]["Enabled"].as_bool().unwrap());

    // Verify sub is in attributes
    let attrs = resp_json["User"]["Attributes"].as_array().unwrap();
    let sub_attr = attrs.iter().find(|a| a["Name"] == "sub").unwrap();
    assert!(!sub_attr["Value"].as_str().unwrap().is_empty());
}

#[test]
fn jwt_format_three_base64url_segments() {
    let tokens = generate_tokens(
        "us-east-1_abc123456",
        "client123",
        "sub-uuid",
        "user1",
        "us-east-1",
        None,
        &TokenClaims::default(),
    );
    // Each token should have 3 dot-separated segments
    for (name, token) in [("id", &tokens.id_token), ("access", &tokens.access_token)] {
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(
            parts.len(),
            3,
            "{name} token should have 3 segments, got {}",
            parts.len()
        );
        // Each segment should be valid base64url (no padding, no + or /)
        for (i, part) in parts.iter().enumerate() {
            assert!(
                !part.is_empty(),
                "{name} token segment {i} should not be empty"
            );
            assert!(
                !part.contains('+'),
                "{name} token segment {i} should not contain '+'"
            );
            assert!(
                !part.contains('/'),
                "{name} token segment {i} should not contain '/'"
            );
            assert!(
                !part.contains('='),
                "{name} token segment {i} should not contain '='"
            );
        }
    }
    // Refresh token is just a random base64url string (no dots)
    assert!(
        !tokens.refresh_token.is_empty(),
        "refresh token should not be empty"
    );
    assert!(
        tokens.refresh_token.len() >= 96,
        "refresh token should be at least 96 chars, got {}",
        tokens.refresh_token.len()
    );
}

#[test]
fn jwt_id_token_payload_contains_required_fields() {
    let b64url = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let tokens = generate_tokens(
        "us-east-1_abc123456",
        "client123",
        "sub-uuid",
        "user1",
        "us-east-1",
        None,
        &TokenClaims::default(),
    );
    let parts: Vec<&str> = tokens.id_token.split('.').collect();
    let header: Value = serde_json::from_slice(&b64url.decode(parts[0]).unwrap()).unwrap();
    let payload: Value = serde_json::from_slice(&b64url.decode(parts[1]).unwrap()).unwrap();

    assert_eq!(header["alg"], "RS256");
    // No `signing` was passed, so generate_tokens synthesized a fresh
    // keypair on the fly. The kid is the deterministic 16-hex-char
    // SHA-256 prefix of the public key's SPKI DER.
    let kid = header["kid"].as_str().unwrap();
    assert_eq!(kid.len(), 16, "kid must be 16 hex chars: {kid}");
    assert!(
        kid.chars().all(|c| c.is_ascii_hexdigit()),
        "kid must be lowercase hex: {kid}"
    );
    assert_eq!(payload["sub"], "sub-uuid");
    assert_eq!(payload["aud"], "client123");
    assert_eq!(payload["cognito:username"], "user1");
    assert_eq!(payload["token_use"], "id");
    assert!(payload["iss"]
        .as_str()
        .unwrap()
        .contains("us-east-1_abc123456"));
    assert!(payload["exp"].is_number());
    assert!(payload["iat"].is_number());
    assert!(payload["jti"].is_string());
}

#[test]
fn jwt_access_token_payload_contains_required_fields() {
    let b64url = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let tokens = generate_tokens(
        "us-east-1_abc123456",
        "client123",
        "sub-uuid",
        "user1",
        "us-east-1",
        None,
        &TokenClaims::default(),
    );
    let parts: Vec<&str> = tokens.access_token.split('.').collect();
    let payload: Value = serde_json::from_slice(&b64url.decode(parts[1]).unwrap()).unwrap();

    assert_eq!(payload["sub"], "sub-uuid");
    assert_eq!(payload["client_id"], "client123");
    assert_eq!(payload["token_use"], "access");
    assert_eq!(payload["scope"], "aws.cognito.signin.user.admin");
    assert!(payload["exp"].is_number());
    assert!(payload["iat"].is_number());
}

#[test]
fn password_policy_rejects_short_password() {
    let policy = PasswordPolicy {
        minimum_length: 8,
        require_uppercase: false,
        require_lowercase: false,
        require_numbers: false,
        require_symbols: false,
        temporary_password_validity_days: 7,
    };
    let err = validate_password("short", &policy).unwrap_err();
    assert_eq!(err.code(), "InvalidPasswordException");
}

#[test]
fn password_policy_rejects_missing_uppercase() {
    let policy = PasswordPolicy {
        minimum_length: 1,
        require_uppercase: true,
        require_lowercase: false,
        require_numbers: false,
        require_symbols: false,
        temporary_password_validity_days: 7,
    };
    let err = validate_password("lowercase", &policy).unwrap_err();
    assert_eq!(err.code(), "InvalidPasswordException");
    assert!(validate_password("Uppercase", &policy).is_ok());
}

#[test]
fn password_policy_rejects_missing_numbers() {
    let policy = PasswordPolicy {
        minimum_length: 1,
        require_uppercase: false,
        require_lowercase: false,
        require_numbers: true,
        require_symbols: false,
        temporary_password_validity_days: 7,
    };
    let err = validate_password("nodigits", &policy).unwrap_err();
    assert_eq!(err.code(), "InvalidPasswordException");
    assert!(validate_password("has1digit", &policy).is_ok());
}

#[test]
fn password_policy_rejects_missing_symbols() {
    let policy = PasswordPolicy {
        minimum_length: 1,
        require_uppercase: false,
        require_lowercase: false,
        require_numbers: false,
        require_symbols: true,
        temporary_password_validity_days: 7,
    };
    let err = validate_password("nosymbols", &policy).unwrap_err();
    assert_eq!(err.code(), "InvalidPasswordException");
    assert!(validate_password("has!symbol", &policy).is_ok());
}

#[test]
fn session_token_is_uuid_format() {
    let session = Uuid::new_v4().to_string();
    // UUID v4 format: 8-4-4-4-12 hex chars
    assert_eq!(session.len(), 36);
    let parts: Vec<&str> = session.split('-').collect();
    assert_eq!(parts.len(), 5);
}

#[test]
fn confirmation_code_is_six_digits() {
    for _ in 0..100 {
        let code = generate_confirmation_code();
        assert_eq!(code.len(), 6, "Code should be 6 chars: {code}");
        assert!(
            code.chars().all(|c| c.is_ascii_digit()),
            "Code should be all digits: {code}"
        );
    }
}

#[test]
fn confirmation_code_uniqueness() {
    let code1 = generate_confirmation_code();
    // Generate many codes and check we get at least some different ones
    let mut found_different = false;
    for _ in 0..20 {
        if generate_confirmation_code() != code1 {
            found_different = true;
            break;
        }
    }
    assert!(found_different, "Codes should vary across calls");
}

#[test]
fn access_token_lookup() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    {
        let mut _mas_w = state.write();
        let s: &mut crate::state::CognitoState = _mas_w.default_mut();
        s.access_tokens.insert(
            "test-access-token".to_string(),
            AccessTokenData {
                user_pool_id: "us-east-1_TestPool1".to_string(),
                username: "testuser".to_string(),
                client_id: "testclient123".to_string(),
                issued_at: Utc::now(),
                expires_at: None,
                auth_context: None,
            },
        );
    }

    let _mas = state.read();
    let s = _mas.default_ref();
    let token_data = s.access_tokens.get("test-access-token");
    assert!(token_data.is_some());
    let data = token_data.unwrap();
    assert_eq!(data.user_pool_id, "us-east-1_TestPool1");
    assert_eq!(data.username, "testuser");
    assert_eq!(data.client_id, "testclient123");

    // Non-existent token returns None
    assert!(!s.access_tokens.contains_key("nonexistent"));
}

#[test]
fn group_name_uniqueness() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create a pool first
    let create_pool_req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateUserPool".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({ "PoolName": "test-pool" })).unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let resp = block_on(svc.create_user_pool(&create_pool_req)).unwrap();
    let resp_json: Value =
        serde_json::from_str(core::str::from_utf8(resp.body.expect_bytes()).unwrap()).unwrap();
    let pool_id = resp_json["UserPool"]["Id"].as_str().unwrap().to_string();

    // Create a group
    let create_group_req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateGroup".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_id,
                "GroupName": "admins"
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let result = svc.create_group(&create_group_req);
    assert!(result.is_ok());

    // Creating the same group again should fail with GroupExistsException
    let result = svc.create_group(&create_group_req);
    match result {
        Err(e) => {
            let msg = format!("{e:?}");
            assert!(
                msg.contains("GroupExistsException"),
                "Should be GroupExistsException: {msg}"
            );
        }
        Ok(_) => panic!("Expected GroupExistsException"),
    }
}

#[test]
fn user_group_association() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create a pool
    let create_pool_req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateUserPool".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({ "PoolName": "test-pool" })).unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let resp = block_on(svc.create_user_pool(&create_pool_req)).unwrap();
    let resp_json: Value =
        serde_json::from_str(core::str::from_utf8(resp.body.expect_bytes()).unwrap()).unwrap();
    let pool_id = resp_json["UserPool"]["Id"].as_str().unwrap().to_string();

    // Create a user
    let create_user_req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "AdminCreateUser".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_id,
                "Username": "testuser"
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    block_on(svc.admin_create_user(&create_user_req)).unwrap();

    // Create a group
    let create_group_req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateGroup".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_id,
                "GroupName": "admins"
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    svc.create_group(&create_group_req).unwrap();

    // Add user to group
    let add_req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "AdminAddUserToGroup".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_id,
                "Username": "testuser",
                "GroupName": "admins"
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    svc.admin_add_user_to_group(&add_req).unwrap();

    // Verify membership via state
    {
        let _mas = state.read();
        let s = _mas.default_ref();
        let groups = s.user_groups.get(&pool_id).unwrap();
        let user_groups = groups.get("testuser").unwrap();
        assert!(user_groups.contains(&"admins".to_string()));
    }

    // Remove user from group
    let remove_req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "AdminRemoveUserFromGroup".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_id,
                "Username": "testuser",
                "GroupName": "admins"
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    svc.admin_remove_user_from_group(&remove_req).unwrap();

    // Verify no longer in group
    {
        let _mas = state.read();
        let s = _mas.default_ref();
        let groups = s.user_groups.get(&pool_id).unwrap();
        let user_groups = groups.get("testuser").unwrap();
        assert!(!user_groups.contains(&"admins".to_string()));
    }
}

#[test]
fn self_service_get_user_via_access_token() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create pool
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateUserPool".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(r#"{"PoolName":"test"}"#),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let pool_resp = block_on(svc.create_user_pool(&req)).unwrap();
    let pool_json: Value =
        serde_json::from_str(core::str::from_utf8(pool_resp.body.expect_bytes()).unwrap()).unwrap();
    let pool_id = pool_json["UserPool"]["Id"].as_str().unwrap().to_string();

    // Create user
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "AdminCreateUser".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_id,
                "Username": "selfuser",
                "UserAttributes": [
                    {"Name": "email", "Value": "self@example.com"}
                ]
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    block_on(svc.admin_create_user(&req)).unwrap();

    // Manually insert an access token
    {
        let mut _mas_w = state.write();
        let s = _mas_w.default_mut();
        s.access_tokens.insert(
            "test-access-token".to_string(),
            crate::state::AccessTokenData {
                user_pool_id: pool_id.clone(),
                username: "selfuser".to_string(),
                client_id: "test-client".to_string(),
                issued_at: Utc::now(),
                expires_at: None,
                auth_context: None,
            },
        );
    }

    // GetUser with valid token
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "GetUser".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({"AccessToken": "test-access-token"})).unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let resp = svc.get_user(&req).unwrap();
    let resp_json: Value =
        serde_json::from_str(core::str::from_utf8(resp.body.expect_bytes()).unwrap()).unwrap();
    assert_eq!(resp_json["Username"], "selfuser");

    // GetUser with invalid token
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "GetUser".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({"AccessToken": "invalid-token"})).unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    match svc.get_user(&req) {
        Err(e) => assert_eq!(e.code(), "NotAuthorizedException"),
        Ok(_) => panic!("Expected NotAuthorizedException"),
    }
}

#[test]
fn self_service_delete_user_cleans_up_tokens() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create pool
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateUserPool".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(r#"{"PoolName":"test"}"#),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let pool_resp = block_on(svc.create_user_pool(&req)).unwrap();
    let pool_json: Value =
        serde_json::from_str(core::str::from_utf8(pool_resp.body.expect_bytes()).unwrap()).unwrap();
    let pool_id = pool_json["UserPool"]["Id"].as_str().unwrap().to_string();

    // Create user
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "AdminCreateUser".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_id,
                "Username": "deluser"
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    block_on(svc.admin_create_user(&req)).unwrap();

    // Insert access token and refresh token
    {
        let mut _mas_w = state.write();
        let s = _mas_w.default_mut();
        s.access_tokens.insert(
            "del-token".to_string(),
            crate::state::AccessTokenData {
                user_pool_id: pool_id.clone(),
                username: "deluser".to_string(),
                client_id: "test-client".to_string(),
                issued_at: Utc::now(),
                expires_at: None,
                auth_context: None,
            },
        );
        s.refresh_tokens.insert(
            "del-refresh".to_string(),
            crate::state::RefreshTokenData {
                user_pool_id: pool_id.clone(),
                username: "deluser".to_string(),
                client_id: "test-client".to_string(),
                issued_at: Utc::now(),
                auth_context: None,
            },
        );
    }

    // Delete user via self-service
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "DeleteUser".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({"AccessToken": "del-token"})).unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    svc.delete_user(&req).unwrap();

    // Verify cleanup
    let _mas = state.read();
    let s = _mas.default_ref();
    assert!(s.access_tokens.is_empty());
    assert!(s.refresh_tokens.is_empty());
    assert!(s
        .users
        .get(&pool_id)
        .and_then(|u| u.get("deluser"))
        .is_none());
}

#[test]
fn verify_user_attribute_with_correct_code() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create pool
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateUserPool".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(r#"{"PoolName":"test"}"#),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let pool_resp = block_on(svc.create_user_pool(&req)).unwrap();
    let pool_json: Value =
        serde_json::from_str(core::str::from_utf8(pool_resp.body.expect_bytes()).unwrap()).unwrap();
    let pool_id = pool_json["UserPool"]["Id"].as_str().unwrap().to_string();

    // Create user with email
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "AdminCreateUser".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_id,
                "Username": "verifyuser",
                "UserAttributes": [{"Name": "email", "Value": "verify@example.com"}]
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    block_on(svc.admin_create_user(&req)).unwrap();

    // Insert access token
    {
        let mut _mas_w = state.write();
        let s = _mas_w.default_mut();
        s.access_tokens.insert(
            "verify-token".to_string(),
            crate::state::AccessTokenData {
                user_pool_id: pool_id.clone(),
                username: "verifyuser".to_string(),
                client_id: "test-client".to_string(),
                issued_at: Utc::now(),
                expires_at: None,
                auth_context: None,
            },
        );
    }

    // Get verification code
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "GetUserAttributeVerificationCode".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "AccessToken": "verify-token",
                "AttributeName": "email"
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let resp = block_on(svc.get_user_attribute_verification_code(&req)).unwrap();
    let resp_json: Value =
        serde_json::from_str(core::str::from_utf8(resp.body.expect_bytes()).unwrap()).unwrap();
    assert_eq!(resp_json["CodeDeliveryDetails"]["DeliveryMedium"], "EMAIL");
    assert_eq!(resp_json["CodeDeliveryDetails"]["AttributeName"], "email");

    // Read the code from state
    let code = {
        let _mas = state.read();
        let s = _mas.default_ref();
        let user = s.users.get(&pool_id).unwrap().get("verifyuser").unwrap();
        user.attribute_verification_codes
            .get("email")
            .unwrap()
            .clone()
    };

    // Verify with correct code
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "VerifyUserAttribute".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "AccessToken": "verify-token",
                "AttributeName": "email",
                "Code": code
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    svc.verify_user_attribute(&req).unwrap();

    // Verify email_verified is set
    let _mas = state.read();
    let s = _mas.default_ref();
    let user = s.users.get(&pool_id).unwrap().get("verifyuser").unwrap();
    let email_verified = user
        .attributes
        .iter()
        .find(|a| a.name == "email_verified")
        .unwrap();
    assert_eq!(email_verified.value, "true");

    // Verify with wrong code should fail
    drop(_mas);
    // First get a new code
    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "GetUserAttributeVerificationCode".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "AccessToken": "verify-token",
                "AttributeName": "email"
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    block_on(svc.get_user_attribute_verification_code(&req)).unwrap();

    let req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "VerifyUserAttribute".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "AccessToken": "verify-token",
                "AttributeName": "email",
                "Code": "000000"
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    match svc.verify_user_attribute(&req) {
        Err(e) => assert_eq!(e.code(), "CodeMismatchException"),
        Ok(_) => panic!("Expected CodeMismatchException"),
    }
}

#[test]
fn totp_secret_format() {
    let secret = generate_totp_secret();
    assert_eq!(secret.len(), 32, "TOTP secret should be 32 chars: {secret}");
    assert!(
        secret
            .chars()
            .all(|c| "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567".contains(c)),
        "TOTP secret should be base32: {secret}"
    );
}

#[test]
fn totp_secret_uniqueness() {
    let s1 = generate_totp_secret();
    let s2 = generate_totp_secret();
    assert_ne!(s1, s2, "TOTP secrets should be unique");
}

#[test]
fn mfa_preference_storage() {
    use std::sync::Arc;

    let state = Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create a pool and user first
    let create_pool_req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "CreateUserPool".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({ "PoolName": "mfa-pool" })).unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    let pool_resp = block_on(svc.create_user_pool(&create_pool_req)).unwrap();
    let pool_body: Value = serde_json::from_slice(pool_resp.body.expect_bytes()).unwrap();
    let pool_id = pool_body["UserPool"]["Id"].as_str().unwrap().to_string();

    let create_user_req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "AdminCreateUser".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_id,
                "Username": "mfauser"
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    block_on(svc.admin_create_user(&create_user_req)).unwrap();

    // Set MFA preference via admin
    let set_pref_req = AwsRequest {
        service: "cognito-idp".to_string(),
        action: "AdminSetUserMFAPreference".to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(
            serde_json::to_string(&json!({
                "UserPoolId": pool_id,
                "Username": "mfauser",
                "SoftwareTokenMfaSettings": {
                    "Enabled": true,
                    "PreferredMfa": true
                },
                "SMSMfaSettings": {
                    "Enabled": false,
                    "PreferredMfa": false
                }
            }))
            .unwrap(),
        ),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    };
    svc.admin_set_user_mfa_preference(&set_pref_req).unwrap();

    // Verify preferences were stored
    let _mas = state.read();
    let st = _mas.default_ref();
    let user = st.users.get(&pool_id).unwrap().get("mfauser").unwrap();
    let prefs = user.mfa_preferences.as_ref().unwrap();
    assert!(prefs.software_token_enabled);
    assert!(prefs.software_token_preferred);
    assert!(!prefs.sms_enabled);
    assert!(!prefs.sms_preferred);
}

fn make_req(action: &str, body: &str) -> AwsRequest {
    AwsRequest {
        service: "cognito-idp".to_string(),
        action: action.to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(body.to_string()),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    }
}

fn setup_svc_with_pool() -> (CognitoService, String) {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state);
    let req = make_req("CreateUserPool", r#"{"PoolName":"test"}"#);
    let resp = block_on(svc.create_user_pool(&req)).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let pool_id = resp_body["UserPool"]["Id"].as_str().unwrap().to_string();
    (svc, pool_id)
}

#[test]
fn list_groups_stale_token_does_not_restart_at_page_one() {
    // A NextToken whose group was deleted between calls must end the listing,
    // not silently restart at page 1 (bug-audit 2026-06-20, 1.14).
    let (svc, pool_id) = setup_svc_with_pool();
    for name in ["aaa", "bbb", "ccc"] {
        let body = format!(r#"{{"UserPoolId":"{pool_id}","GroupName":"{name}"}}"#);
        svc.create_group(&make_req("CreateGroup", &body)).unwrap();
    }

    // Page 1 of 2 -> aaa, bbb with NextToken pointing at ccc.
    let body = format!(r#"{{"UserPoolId":"{pool_id}","Limit":2}}"#);
    let resp = svc.list_groups(&make_req("ListGroups", &body)).unwrap();
    let b: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert_eq!(b["Groups"].as_array().unwrap().len(), 2);
    let token = b["NextToken"]
        .as_str()
        .expect("NextToken present")
        .to_string();

    // Delete the group the token points at, then resume with the now-stale
    // token: the page must be empty, NOT a restart that re-returns aaa/bbb.
    let del = format!(r#"{{"UserPoolId":"{pool_id}","GroupName":"{token}"}}"#);
    svc.delete_group(&make_req("DeleteGroup", &del)).unwrap();

    let body = format!(r#"{{"UserPoolId":"{pool_id}","Limit":2,"NextToken":"{token}"}}"#);
    let resp = svc.list_groups(&make_req("ListGroups", &body)).unwrap();
    let b: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert_eq!(
        b["Groups"].as_array().unwrap().len(),
        0,
        "stale token must yield an empty page, not page 1: {b}"
    );
    assert!(b.get("NextToken").is_none());
}

#[test]
fn list_groups_paginates_completely_with_tied_creation_dates() {
    // Groups created in the same instant share a creation_date; paging through
    // them one at a time must still return every group exactly once (a
    // non-deterministic sort would skip or duplicate one — the count drift the
    // aws_cognito_user_groups data source caught under load).
    let (svc, pool_id) = setup_svc_with_pool();
    let names = ["g1", "g2", "g3", "g4", "g5"];
    for n in names {
        let body = format!(r#"{{"UserPoolId":"{pool_id}","GroupName":"{n}"}}"#);
        svc.create_group(&make_req("CreateGroup", &body)).unwrap();
    }

    let mut seen: Vec<String> = Vec::new();
    let mut token: Option<String> = None;
    for _ in 0..10 {
        let body = match &token {
            Some(t) => format!(r#"{{"UserPoolId":"{pool_id}","Limit":1,"NextToken":"{t}"}}"#),
            None => format!(r#"{{"UserPoolId":"{pool_id}","Limit":1}}"#),
        };
        let resp = svc.list_groups(&make_req("ListGroups", &body)).unwrap();
        let b: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        for g in b["Groups"].as_array().unwrap() {
            seen.push(g["GroupName"].as_str().unwrap().to_string());
        }
        match b.get("NextToken").and_then(|v| v.as_str()) {
            Some(t) => token = Some(t.to_string()),
            None => break,
        }
    }
    seen.sort();
    seen.dedup();
    assert_eq!(
        seen.len(),
        names.len(),
        "every group must be paged exactly once"
    );
}

#[test]
fn list_users_requires_user_pool_id() {
    let (svc, _) = setup_svc_with_pool();

    for body in [r#"{}"#, ""] {
        let req = make_req("ListUsers", body);
        match svc.list_users(&req) {
            Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
            Ok(_) => panic!("Expected InvalidParameterException for body {body:?}"),
        }
    }
}

#[test]
fn list_users_validates_limit_bounds() {
    let (svc, pool_id) = setup_svc_with_pool();

    for limit in [0, 61] {
        let body = serde_json::to_string(&json!({
            "UserPoolId": pool_id,
            "Limit": limit,
        }))
        .unwrap();
        let req = make_req("ListUsers", &body);
        match svc.list_users(&req) {
            Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
            Ok(_) => panic!("Expected InvalidParameterException for limit {limit}"),
        }
    }
}

#[test]
fn list_users_validates_optional_field_lengths() {
    let (svc, pool_id) = setup_svc_with_pool();

    let long_filter = "a".repeat(257);
    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Filter": long_filter,
    }))
    .unwrap();
    let req = make_req("ListUsers", &body);
    match svc.list_users(&req) {
        Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
        Ok(_) => panic!("Expected InvalidParameterException for oversized filter"),
    }

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "PaginationToken": "",
    }))
    .unwrap();
    let req = make_req("ListUsers", &body);
    match svc.list_users(&req) {
        Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
        Ok(_) => panic!("Expected InvalidParameterException for empty pagination token"),
    }
}

#[test]
fn list_users_validates_user_pool_id_length() {
    let (svc, _) = setup_svc_with_pool();

    let body = serde_json::to_string(&json!({
        "UserPoolId": "",
    }))
    .unwrap();
    let req = make_req("ListUsers", &body);
    match svc.list_users(&req) {
        Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
        Ok(_) => panic!("Expected InvalidParameterException for empty UserPoolId"),
    }

    let long_pool_id = format!("{}suffix", "a".repeat(50));
    let body = serde_json::to_string(&json!({
        "UserPoolId": long_pool_id,
    }))
    .unwrap();
    let req = make_req("ListUsers", &body);
    match svc.list_users(&req) {
        Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
        Ok(_) => panic!("Expected InvalidParameterException for oversized UserPoolId"),
    }
}

#[test]
fn identity_provider_name_uniqueness() {
    let (svc, pool_id) = setup_svc_with_pool();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "ProviderName": "MyGoogle",
        "ProviderType": "Google",
        "ProviderDetails": {"client_id": "123", "client_secret": "secret"}
    }))
    .unwrap();
    let req = make_req("CreateIdentityProvider", &body);
    svc.create_identity_provider(&req).unwrap();

    // Duplicate name should fail
    let req2 = make_req("CreateIdentityProvider", &body);
    match svc.create_identity_provider(&req2) {
        Err(e) => assert_eq!(e.code(), "DuplicateProviderException"),
        Ok(_) => panic!("Expected DuplicateProviderException"),
    }
}

#[test]
fn identity_provider_type_validation() {
    let (svc, pool_id) = setup_svc_with_pool();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "ProviderName": "MyInvalid",
        "ProviderType": "InvalidType",
        "ProviderDetails": {}
    }))
    .unwrap();
    let req = make_req("CreateIdentityProvider", &body);
    match svc.create_identity_provider(&req) {
        Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
        Ok(_) => panic!("Expected InvalidParameterException"),
    }

    // Valid types should all work
    for provider_type in &[
        "SAML",
        "Facebook",
        "Google",
        "LoginWithAmazon",
        "SignInWithApple",
        "OIDC",
    ] {
        let body = serde_json::to_string(&json!({
            "UserPoolId": pool_id,
            "ProviderName": format!("prov_{provider_type}"),
            "ProviderType": provider_type,
            "ProviderDetails": {}
        }))
        .unwrap();
        let req = make_req("CreateIdentityProvider", &body);
        assert!(
            svc.create_identity_provider(&req).is_ok(),
            "ProviderType {provider_type} should be valid"
        );
    }
}

#[test]
fn resource_server_identifier_uniqueness() {
    let (svc, pool_id) = setup_svc_with_pool();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Identifier": "https://api.example.com",
        "Name": "My API",
        "Scopes": [{"ScopeName": "read", "ScopeDescription": "Read access"}]
    }))
    .unwrap();
    let req = make_req("CreateResourceServer", &body);
    svc.create_resource_server(&req).unwrap();

    // Duplicate identifier should fail
    let body2 = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Identifier": "https://api.example.com",
        "Name": "My API 2",
        "Scopes": []
    }))
    .unwrap();
    let req2 = make_req("CreateResourceServer", &body2);
    match svc.create_resource_server(&req2) {
        Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
        Ok(_) => panic!("Expected InvalidParameterException for duplicate identifier"),
    }
}

#[test]
fn domain_uniqueness() {
    let (svc, pool_id) = setup_svc_with_pool();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Domain": "my-unique-domain"
    }))
    .unwrap();
    let req = make_req("CreateUserPoolDomain", &body);
    svc.create_user_pool_domain(&req).unwrap();

    // Duplicate domain should fail
    let body2 = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Domain": "my-unique-domain"
    }))
    .unwrap();
    let req2 = make_req("CreateUserPoolDomain", &body2);
    match svc.create_user_pool_domain(&req2) {
        Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
        Ok(_) => panic!("Expected InvalidParameterException for duplicate domain"),
    }
}

fn setup_svc_with_pool_and_user() -> (CognitoService, String, String) {
    let (svc, pool_id) = setup_svc_with_pool();
    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Username": "deviceuser",
        "TemporaryPassword": "Temp1234!"
    }))
    .unwrap();
    let req = make_req("AdminCreateUser", &body);
    block_on(svc.admin_create_user(&req)).unwrap();
    (svc, pool_id, "deviceuser".to_string())
}

#[test]
fn device_key_storage() {
    let (svc, pool_id, username) = setup_svc_with_pool_and_user();

    // Directly insert a device into the user's devices map
    {
        let mut mas = svc.state.write();
        let state = mas.default_mut();
        let user = state
            .users
            .get_mut(&pool_id)
            .unwrap()
            .get_mut(&username)
            .unwrap();
        user.devices.insert(
            "dev-key-1".to_string(),
            Device {
                device_key: "dev-key-1".to_string(),
                device_attributes: BTreeMap::new(),
                device_create_date: Utc::now(),
                device_last_modified_date: Utc::now(),
                device_last_authenticated_date: None,
                device_remembered_status: None,
            },
        );
    }

    // AdminGetDevice
    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Username": username,
        "DeviceKey": "dev-key-1"
    }))
    .unwrap();
    let req = make_req("AdminGetDevice", &body);
    let resp = svc.admin_get_device(&req).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert_eq!(resp_body["Device"]["DeviceKey"], "dev-key-1");

    // AdminForgetDevice
    let req = make_req("AdminForgetDevice", &body);
    svc.admin_forget_device(&req).unwrap();

    // Device should be gone
    let req = make_req("AdminGetDevice", &body);
    match svc.admin_get_device(&req) {
        Err(e) => assert_eq!(e.code(), "ResourceNotFoundException"),
        Ok(_) => panic!("Expected ResourceNotFoundException"),
    }
}

#[test]
fn tag_management() {
    let (svc, pool_id) = setup_svc_with_pool();
    let arn = {
        let mas = svc.state.read();
        mas.default_ref()
            .user_pools
            .get(&pool_id)
            .unwrap()
            .arn
            .clone()
    };

    // Tag
    let body = serde_json::to_string(&json!({
        "ResourceArn": arn,
        "Tags": {"env": "test", "team": "core"}
    }))
    .unwrap();
    let req = make_req("TagResource", &body);
    svc.tag_resource(&req).unwrap();

    // List
    let body = serde_json::to_string(&json!({"ResourceArn": arn})).unwrap();
    let req = make_req("ListTagsForResource", &body);
    let resp = svc.list_tags_for_resource(&req).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert_eq!(resp_body["Tags"]["env"], "test");
    assert_eq!(resp_body["Tags"]["team"], "core");

    // Untag
    let body = serde_json::to_string(&json!({
        "ResourceArn": arn,
        "TagKeys": ["team"]
    }))
    .unwrap();
    let req = make_req("UntagResource", &body);
    svc.untag_resource(&req).unwrap();

    // Verify
    let body = serde_json::to_string(&json!({"ResourceArn": arn})).unwrap();
    let req = make_req("ListTagsForResource", &body);
    let resp = svc.list_tags_for_resource(&req).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert_eq!(resp_body["Tags"]["env"], "test");
    assert!(resp_body["Tags"]["team"].is_null());
}

#[test]
fn import_job_creation() {
    let (svc, pool_id) = setup_svc_with_pool();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "JobName": "my-import",
        "CloudWatchLogsRoleArn": "arn:aws:iam::123456789012:role/CognitoImport"
    }))
    .unwrap();
    let req = make_req("CreateUserImportJob", &body);
    let resp = svc.create_user_import_job(&req).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let job = &resp_body["UserImportJob"];
    assert_eq!(job["JobName"], "my-import");
    assert_eq!(job["Status"], "Created");
    assert!(job["JobId"].as_str().unwrap().starts_with("import-"));
    assert!(job["PreSignedUrl"].as_str().is_some());

    // Describe
    let job_id = job["JobId"].as_str().unwrap();
    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "JobId": job_id
    }))
    .unwrap();
    let req = make_req("DescribeUserImportJob", &body);
    let resp = svc.describe_user_import_job(&req).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert_eq!(resp_body["UserImportJob"]["JobName"], "my-import");

    // List
    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "MaxResults": 10
    }))
    .unwrap();
    let req = make_req("ListUserImportJobs", &body);
    let resp = svc.list_user_import_jobs(&req).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert_eq!(resp_body["UserImportJobs"].as_array().unwrap().len(), 1);
}

#[test]
fn auth_events_recorded_on_sign_up() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create pool and client
    let req = make_req("CreateUserPool", r#"{"PoolName": "evpool"}"#);
    let resp = block_on(svc.create_user_pool(&req)).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let pool_id = resp_body["UserPool"]["Id"].as_str().unwrap().to_string();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "ClientName": "evclient",
        "ExplicitAuthFlows": ["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
    }))
    .unwrap();
    let req = make_req("CreateUserPoolClient", &body);
    let resp = svc.create_user_pool_client(&req).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let client_id = resp_body["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    // Sign up
    let body = serde_json::to_string(&json!({
        "ClientId": client_id,
        "Username": "testevuser",
        "Password": "P@ssw0rd!",
        "UserAttributes": [{"Name": "email", "Value": "test@example.com"}]
    }))
    .unwrap();
    let req = make_req("SignUp", &body);
    block_on(svc.sign_up(&req)).unwrap();

    // Check auth events
    let _mas = state.read();
    let st = _mas.default_ref();
    assert_eq!(st.auth_events.len(), 1);
    assert_eq!(st.auth_events[0].event_type, "SIGN_UP");
    assert_eq!(st.auth_events[0].username, "testevuser");
    assert!(st.auth_events[0].success);
}

#[test]
fn user_pool_client_reports_aws_defaults() {
    // A client created without token-validity / ASF options must still report
    // the AWS defaults the Terraform provider asserts: AuthSessionValidity = 3,
    // RefreshTokenValidity = 30, EnablePropagateAdditionalUserContextData =
    // false (and access/id token validity left at 0).
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state);

    let resp =
        block_on(svc.create_user_pool(&make_req("CreateUserPool", r#"{"PoolName":"p"}"#))).unwrap();
    let pool: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let pool_id = pool["UserPool"]["Id"].as_str().unwrap().to_string();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "ClientName": "c",
        "ExplicitAuthFlows": ["ADMIN_NO_SRP_AUTH"]
    }))
    .unwrap();
    let resp = svc
        .create_user_pool_client(&make_req("CreateUserPoolClient", &body))
        .unwrap();
    let c: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let client = &c["UserPoolClient"];
    assert_eq!(client["AuthSessionValidity"], json!(3));
    assert_eq!(client["RefreshTokenValidity"], json!(30));
    assert_eq!(
        client["EnablePropagateAdditionalUserContextData"],
        json!(false)
    );
}

/// 1.27: SignUp + InitiateAuth must enforce SECRET_HASH for app clients
/// that have a secret.
#[test]
fn secret_hash_enforced_for_clients_with_secret() {
    let (svc, pool_id) = setup_svc_with_pool();

    // Client WITH a secret + USER_PASSWORD_AUTH.
    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "ClientName": "sec",
        "GenerateSecret": true,
        "ExplicitAuthFlows": ["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
    }))
    .unwrap();
    let resp = svc
        .create_user_pool_client(&make_req("CreateUserPoolClient", &body))
        .unwrap();
    let rb: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let client_id = rb["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();
    let client_secret = rb["UserPoolClient"]["ClientSecret"]
        .as_str()
        .unwrap()
        .to_string();

    // SignUp WITHOUT SecretHash -> NotAuthorizedException.
    let su = json!({"ClientId": client_id, "Username": "u1", "Password": "P@ssw0rd!"});
    let err = block_on(svc.sign_up(&make_req("SignUp", &su.to_string())))
        .err()
        .expect("missing secret hash rejected");
    assert_eq!(err.code(), "NotAuthorizedException");
    assert_eq!(
        err.message(),
        format!("Client {client_id} is configured for secret but secret was not received")
    );

    // SignUp WITH the wrong SecretHash -> NotAuthorizedException.
    let su = json!({
        "ClientId": client_id, "Username": "u1", "Password": "P@ssw0rd!",
        "SecretHash": "definitely-wrong",
    });
    let err = block_on(svc.sign_up(&make_req("SignUp", &su.to_string())))
        .err()
        .expect("wrong secret hash rejected");
    assert_eq!(err.code(), "NotAuthorizedException");

    // SignUp WITH the correct SecretHash -> success.
    let correct = crate::service::compute_secret_hash("u1", &client_id, &client_secret);
    let su = json!({
        "ClientId": client_id, "Username": "u1", "Password": "P@ssw0rd!",
        "SecretHash": correct,
    });
    block_on(svc.sign_up(&make_req("SignUp", &su.to_string()))).unwrap();

    // Set a permanent password so InitiateAuth can authenticate.
    svc.admin_set_user_password(&make_req(
        "AdminSetUserPassword",
        &json!({"UserPoolId": pool_id, "Username": "u1", "Password": "P@ssw0rd!", "Permanent": true})
            .to_string(),
    ))
    .unwrap();

    // InitiateAuth WITHOUT SECRET_HASH -> rejected.
    let ia = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "u1", "PASSWORD": "P@ssw0rd!"},
    });
    let err = block_on(svc.initiate_auth(&make_req("InitiateAuth", &ia.to_string())))
        .err()
        .expect("InitiateAuth without SECRET_HASH rejected");
    assert_eq!(err.code(), "NotAuthorizedException");

    // InitiateAuth WITH correct SECRET_HASH -> success.
    let ia = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {
            "USERNAME": "u1", "PASSWORD": "P@ssw0rd!",
            "SECRET_HASH": crate::service::compute_secret_hash("u1", &client_id, &client_secret),
        },
    });
    block_on(svc.initiate_auth(&make_req("InitiateAuth", &ia.to_string()))).unwrap();
}

/// USER_SRP_AUTH end to end: InitiateAuth returns a PASSWORD_VERIFIER
/// challenge, and a faithful client SRP proof passes RespondToAuthChallenge and
/// mints tokens. A wrong password's proof is rejected.
#[test]
fn user_srp_auth_full_flow() {
    use base64::Engine;
    let (svc, pool_id) = setup_svc_with_pool();

    let body = json!({
        "UserPoolId": pool_id,
        "ClientName": "srp-client",
        "ExplicitAuthFlows": ["ALLOW_USER_SRP_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
    });
    let resp = svc
        .create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
        .unwrap();
    let client_id = resp_json(&resp)["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    let password = "S3cretP@ss!";
    block_on(svc.sign_up(&make_req(
        "SignUp",
        &json!({"ClientId": client_id, "Username": "srpuser", "Password": password}).to_string(),
    )))
    .unwrap();
    svc.admin_set_user_password(&make_req(
        "AdminSetUserPassword",
        &json!({"UserPoolId": pool_id, "Username": "srpuser", "Password": password, "Permanent": true})
            .to_string(),
    ))
    .unwrap();

    // InitiateAuth(USER_SRP_AUTH) with a real client A.
    let (a_priv, a_pub) = crate::srp::test_client_keypair();
    let ia = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_SRP_AUTH",
        "AuthParameters": {"USERNAME": "srpuser", "SRP_A": crate::srp::to_hex(&a_pub)},
    });
    let challenge = resp_json(
        &block_on(svc.initiate_auth(&make_req("InitiateAuth", &ia.to_string()))).unwrap(),
    );
    assert_eq!(challenge["ChallengeName"], "PASSWORD_VERIFIER");
    let session = challenge["Session"].as_str().unwrap().to_string();
    let cp = &challenge["ChallengeParameters"];
    let salt = crate::srp::parse_hex(cp["SALT"].as_str().unwrap()).unwrap();
    let server_b = crate::srp::parse_hex(cp["SRP_B"].as_str().unwrap()).unwrap();
    let secret_block_b64 = cp["SECRET_BLOCK"].as_str().unwrap().to_string();
    let user_id = cp["USER_ID_FOR_SRP"].as_str().unwrap().to_string();
    let pool_name = crate::srp::pool_short_name(&pool_id).to_string();
    let secret_block = base64::engine::general_purpose::STANDARD
        .decode(&secret_block_b64)
        .unwrap();
    let timestamp = "Wed Mar 6 12:34:56 UTC 2024";

    // Correct password -> tokens.
    let sig = crate::srp::test_client_signature(
        &pool_name,
        &user_id,
        password,
        &salt,
        &server_b,
        &a_priv,
        &secret_block,
        timestamp,
    );
    let rc = json!({
        "ClientId": client_id,
        "ChallengeName": "PASSWORD_VERIFIER",
        "Session": session,
        "ChallengeResponses": {
            "USERNAME": "srpuser",
            "PASSWORD_CLAIM_SIGNATURE": sig,
            "PASSWORD_CLAIM_SECRET_BLOCK": secret_block_b64,
            "TIMESTAMP": timestamp,
        },
    });
    let auth = resp_json(
        &block_on(
            svc.respond_to_auth_challenge(&make_req("RespondToAuthChallenge", &rc.to_string())),
        )
        .unwrap(),
    );
    assert!(auth["AuthenticationResult"]["AccessToken"]
        .as_str()
        .is_some());
    assert!(auth["AuthenticationResult"]["IdToken"].as_str().is_some());

    // Wrong password's proof must be rejected (fresh handshake).
    let (a2, a2_pub) = crate::srp::test_client_keypair();
    let ia2 = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_SRP_AUTH",
        "AuthParameters": {"USERNAME": "srpuser", "SRP_A": crate::srp::to_hex(&a2_pub)},
    });
    let ch2 = resp_json(
        &block_on(svc.initiate_auth(&make_req("InitiateAuth", &ia2.to_string()))).unwrap(),
    );
    let cp2 = &ch2["ChallengeParameters"];
    let salt2 = crate::srp::parse_hex(cp2["SALT"].as_str().unwrap()).unwrap();
    let sb2 = crate::srp::parse_hex(cp2["SRP_B"].as_str().unwrap()).unwrap();
    let block2 = base64::engine::general_purpose::STANDARD
        .decode(cp2["SECRET_BLOCK"].as_str().unwrap())
        .unwrap();
    let bad_sig = crate::srp::test_client_signature(
        &pool_name,
        &user_id,
        "WrongPassword!",
        &salt2,
        &sb2,
        &a2,
        &block2,
        timestamp,
    );
    let rc2 = json!({
        "ClientId": client_id,
        "ChallengeName": "PASSWORD_VERIFIER",
        "Session": ch2["Session"].as_str().unwrap(),
        "ChallengeResponses": {
            "USERNAME": "srpuser",
            "PASSWORD_CLAIM_SIGNATURE": bad_sig,
            "PASSWORD_CLAIM_SECRET_BLOCK": cp2["SECRET_BLOCK"].as_str().unwrap(),
            "TIMESTAMP": timestamp,
        },
    });
    let err = block_on(
        svc.respond_to_auth_challenge(&make_req("RespondToAuthChallenge", &rc2.to_string())),
    )
    .err()
    .expect("wrong password rejected");
    assert_eq!(err.code(), "NotAuthorizedException");
}

/// A USER_SRP_AUTH login by an admin-created user whose status is still
/// FORCE_CHANGE_PASSWORD must, after a valid SRP proof of the *temporary*
/// password, return a NEW_PASSWORD_REQUIRED challenge rather than minting
/// tokens (matching real Cognito and the USER_PASSWORD_AUTH path).
#[test]
fn user_srp_auth_force_change_password_returns_challenge() {
    use base64::Engine;
    let (svc, pool_id) = setup_svc_with_pool();

    let body = json!({
        "UserPoolId": pool_id,
        "ClientName": "srp-fcp-client",
        "ExplicitAuthFlows": ["ALLOW_USER_SRP_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
    });
    let client_id = resp_json(
        &svc.create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
            .unwrap(),
    )["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    // Admin-create the user with a temporary password -> FORCE_CHANGE_PASSWORD.
    let temp_password = "TempP@ss1!";
    block_on(svc.admin_create_user(&make_req(
        "AdminCreateUser",
        &json!({"UserPoolId": pool_id, "Username": "fcpuser", "TemporaryPassword": temp_password})
            .to_string(),
    )))
    .unwrap();

    // SRP handshake using the temporary password.
    let (a_priv, a_pub) = crate::srp::test_client_keypair();
    let challenge = resp_json(
        &block_on(
            svc.initiate_auth(&make_req(
                "InitiateAuth",
                &json!({
                    "ClientId": client_id,
                    "AuthFlow": "USER_SRP_AUTH",
                    "AuthParameters": {"USERNAME": "fcpuser", "SRP_A": crate::srp::to_hex(&a_pub)},
                })
                .to_string(),
            )),
        )
        .unwrap(),
    );
    assert_eq!(challenge["ChallengeName"], "PASSWORD_VERIFIER");
    let session = challenge["Session"].as_str().unwrap().to_string();
    let cp = &challenge["ChallengeParameters"];
    let salt = crate::srp::parse_hex(cp["SALT"].as_str().unwrap()).unwrap();
    let server_b = crate::srp::parse_hex(cp["SRP_B"].as_str().unwrap()).unwrap();
    let secret_block_b64 = cp["SECRET_BLOCK"].as_str().unwrap().to_string();
    let user_id = cp["USER_ID_FOR_SRP"].as_str().unwrap().to_string();
    let pool_name = crate::srp::pool_short_name(&pool_id).to_string();
    let secret_block = base64::engine::general_purpose::STANDARD
        .decode(&secret_block_b64)
        .unwrap();
    let ts = "Wed Mar 6 12:34:56 UTC 2024";
    let sig = crate::srp::test_client_signature(
        &pool_name,
        &user_id,
        temp_password,
        &salt,
        &server_b,
        &a_priv,
        &secret_block,
        ts,
    );

    // Valid proof of the temporary password -> NEW_PASSWORD_REQUIRED, no tokens.
    let resp = resp_json(
        &block_on(svc.respond_to_auth_challenge(&make_req(
            "RespondToAuthChallenge",
            &json!({
                "ClientId": client_id,
                "ChallengeName": "PASSWORD_VERIFIER",
                "Session": session,
                "ChallengeResponses": {"USERNAME": "fcpuser", "PASSWORD_CLAIM_SIGNATURE": sig, "PASSWORD_CLAIM_SECRET_BLOCK": secret_block_b64, "TIMESTAMP": ts},
            })
            .to_string(),
        )))
        .unwrap(),
    );
    assert_eq!(resp["ChallengeName"], "NEW_PASSWORD_REQUIRED");
    assert!(resp["AuthenticationResult"].is_null());
    let new_pw_session = resp["Session"].as_str().unwrap().to_string();

    // Completing NEW_PASSWORD_REQUIRED then mints tokens.
    let final_auth = resp_json(
        &block_on(
            svc.respond_to_auth_challenge(&make_req(
                "RespondToAuthChallenge",
                &json!({
                    "ClientId": client_id,
                    "ChallengeName": "NEW_PASSWORD_REQUIRED",
                    "Session": new_pw_session,
                    "ChallengeResponses": {"USERNAME": "fcpuser", "NEW_PASSWORD": "Perm@nent99!"},
                })
                .to_string(),
            )),
        )
        .unwrap(),
    );
    assert!(final_auth["AuthenticationResult"]["AccessToken"]
        .as_str()
        .is_some());
}

/// A PASSWORD_VERIFIER challenge is bound to the app client that started the
/// SRP handshake: responding with a different ClientId is rejected even with
/// an otherwise-valid proof.
#[test]
fn user_srp_auth_wrong_client_id_rejected() {
    use base64::Engine;
    let (svc, pool_id) = setup_svc_with_pool();

    let mk_client = |name: &str| {
        resp_json(
            &svc.create_user_pool_client(&make_req(
                "CreateUserPoolClient",
                &json!({
                    "UserPoolId": pool_id,
                    "ClientName": name,
                    "ExplicitAuthFlows": ["ALLOW_USER_SRP_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
                })
                .to_string(),
            ))
            .unwrap(),
        )["UserPoolClient"]["ClientId"]
            .as_str()
            .unwrap()
            .to_string()
    };
    let client_a = mk_client("srp-a");
    let client_b = mk_client("srp-b");

    let password = "S3cretP@ss!";
    block_on(svc.sign_up(&make_req(
        "SignUp",
        &json!({"ClientId": client_a, "Username": "binduser", "Password": password}).to_string(),
    )))
    .unwrap();
    svc.admin_set_user_password(&make_req(
        "AdminSetUserPassword",
        &json!({"UserPoolId": pool_id, "Username": "binduser", "Password": password, "Permanent": true})
            .to_string(),
    ))
    .unwrap();

    let (a_priv, a_pub) = crate::srp::test_client_keypair();
    let challenge = resp_json(
        &block_on(
            svc.initiate_auth(&make_req(
                "InitiateAuth",
                &json!({
                    "ClientId": client_a,
                    "AuthFlow": "USER_SRP_AUTH",
                    "AuthParameters": {"USERNAME": "binduser", "SRP_A": crate::srp::to_hex(&a_pub)},
                })
                .to_string(),
            )),
        )
        .unwrap(),
    );
    let session = challenge["Session"].as_str().unwrap().to_string();
    let cp = &challenge["ChallengeParameters"];
    let salt = crate::srp::parse_hex(cp["SALT"].as_str().unwrap()).unwrap();
    let server_b = crate::srp::parse_hex(cp["SRP_B"].as_str().unwrap()).unwrap();
    let secret_block_b64 = cp["SECRET_BLOCK"].as_str().unwrap().to_string();
    let user_id = cp["USER_ID_FOR_SRP"].as_str().unwrap().to_string();
    let pool_name = crate::srp::pool_short_name(&pool_id).to_string();
    let secret_block = base64::engine::general_purpose::STANDARD
        .decode(&secret_block_b64)
        .unwrap();
    let ts = "Wed Mar 6 12:34:56 UTC 2024";
    let sig = crate::srp::test_client_signature(
        &pool_name,
        &user_id,
        password,
        &salt,
        &server_b,
        &a_priv,
        &secret_block,
        ts,
    );

    // Respond with a DIFFERENT client id -> rejected.
    let err = block_on(svc.respond_to_auth_challenge(&make_req(
        "RespondToAuthChallenge",
        &json!({
            "ClientId": client_b,
            "ChallengeName": "PASSWORD_VERIFIER",
            "Session": session,
            "ChallengeResponses": {"USERNAME": "binduser", "PASSWORD_CLAIM_SIGNATURE": sig, "PASSWORD_CLAIM_SECRET_BLOCK": secret_block_b64, "TIMESTAMP": ts},
        })
        .to_string(),
    )))
    .err()
    .expect("wrong client id rejected");
    assert_eq!(err.code(), "NotAuthorizedException");
}

/// An oversized SRP_A is rejected up front rather than burning CPU on a
/// modpow over an attacker-sized public value (DoS guard).
#[test]
fn user_srp_auth_rejects_oversized_srp_a() {
    let (svc, pool_id) = setup_svc_with_pool();
    let client_id = resp_json(
        &svc.create_user_pool_client(&make_req(
            "CreateUserPoolClient",
            &json!({
                "UserPoolId": pool_id,
                "ClientName": "srp-big",
                "ExplicitAuthFlows": ["ALLOW_USER_SRP_AUTH"]
            })
            .to_string(),
        ))
        .unwrap(),
    )["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();
    block_on(
        svc.sign_up(&make_req(
            "SignUp",
            &json!({"ClientId": client_id, "Username": "biguser", "Password": "S3cretP@ss!"})
                .to_string(),
        )),
    )
    .unwrap();

    let huge = "f".repeat(crate::srp::MAX_PUBLIC_HEX_LEN + 1);
    let err = block_on(
        svc.initiate_auth(&make_req(
            "InitiateAuth",
            &json!({
                "ClientId": client_id,
                "AuthFlow": "USER_SRP_AUTH",
                "AuthParameters": {"USERNAME": "biguser", "SRP_A": huge},
            })
            .to_string(),
        )),
    )
    .err()
    .expect("oversized SRP_A rejected");
    assert_eq!(err.code(), "InvalidParameterException");
}

/// USER_AUTH choice-based flow: InitiateAuth returns SELECT_CHALLENGE; the
/// client selects PASSWORD_SRP (-> SRP handshake -> tokens) or PASSWORD
/// (-> direct verify -> tokens).
#[test]
fn user_auth_select_challenge_flow() {
    use base64::Engine;
    let (svc, pool_id) = setup_svc_with_pool();

    let body = json!({
        "UserPoolId": pool_id,
        "ClientName": "ua-client",
        "ExplicitAuthFlows": ["ALLOW_USER_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
    });
    let client_id = resp_json(
        &svc.create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
            .unwrap(),
    )["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    let password = "Ch0ice!Pass";
    block_on(svc.sign_up(&make_req(
        "SignUp",
        &json!({"ClientId": client_id, "Username": "uauser", "Password": password}).to_string(),
    )))
    .unwrap();
    svc.admin_set_user_password(&make_req(
        "AdminSetUserPassword",
        &json!({"UserPoolId": pool_id, "Username": "uauser", "Password": password, "Permanent": true})
            .to_string(),
    ))
    .unwrap();

    // --- PASSWORD_SRP path ---
    let select = resp_json(
        &block_on(svc.initiate_auth(&make_req(
            "InitiateAuth",
            &json!({"ClientId": client_id, "AuthFlow": "USER_AUTH", "AuthParameters": {"USERNAME": "uauser"}}).to_string(),
        )))
        .unwrap(),
    );
    assert_eq!(select["ChallengeName"], "SELECT_CHALLENGE");
    assert!(select["AvailableChallenges"]
        .as_array()
        .unwrap()
        .iter()
        .any(|c| c == "PASSWORD_SRP"));
    let select_session = select["Session"].as_str().unwrap().to_string();

    let (a_priv, a_pub) = crate::srp::test_client_keypair();
    let pv = resp_json(
        &block_on(svc.respond_to_auth_challenge(&make_req(
            "RespondToAuthChallenge",
            &json!({
                "ClientId": client_id,
                "ChallengeName": "SELECT_CHALLENGE",
                "Session": select_session,
                "ChallengeResponses": {"ANSWER": "PASSWORD_SRP", "USERNAME": "uauser", "SRP_A": crate::srp::to_hex(&a_pub)},
            })
            .to_string(),
        )))
        .unwrap(),
    );
    assert_eq!(pv["ChallengeName"], "PASSWORD_VERIFIER");
    let cp = &pv["ChallengeParameters"];
    let salt = crate::srp::parse_hex(cp["SALT"].as_str().unwrap()).unwrap();
    let server_b = crate::srp::parse_hex(cp["SRP_B"].as_str().unwrap()).unwrap();
    let secret_block_b64 = cp["SECRET_BLOCK"].as_str().unwrap().to_string();
    let user_id = cp["USER_ID_FOR_SRP"].as_str().unwrap().to_string();
    let pool_name = crate::srp::pool_short_name(&pool_id).to_string();
    let secret_block = base64::engine::general_purpose::STANDARD
        .decode(&secret_block_b64)
        .unwrap();
    let ts = "Wed Mar 6 12:34:56 UTC 2024";
    let sig = crate::srp::test_client_signature(
        &pool_name,
        &user_id,
        password,
        &salt,
        &server_b,
        &a_priv,
        &secret_block,
        ts,
    );
    let auth = resp_json(
        &block_on(svc.respond_to_auth_challenge(&make_req(
            "RespondToAuthChallenge",
            &json!({
                "ClientId": client_id,
                "ChallengeName": "PASSWORD_VERIFIER",
                "Session": pv["Session"].as_str().unwrap(),
                "ChallengeResponses": {"USERNAME": "uauser", "PASSWORD_CLAIM_SIGNATURE": sig, "PASSWORD_CLAIM_SECRET_BLOCK": secret_block_b64, "TIMESTAMP": ts},
            })
            .to_string(),
        )))
        .unwrap(),
    );
    assert!(auth["AuthenticationResult"]["AccessToken"]
        .as_str()
        .is_some());

    // --- PASSWORD path ---
    let select2 = resp_json(
        &block_on(svc.initiate_auth(&make_req(
            "InitiateAuth",
            &json!({"ClientId": client_id, "AuthFlow": "USER_AUTH", "AuthParameters": {"USERNAME": "uauser"}}).to_string(),
        )))
        .unwrap(),
    );
    let pw_auth = resp_json(
        &block_on(svc.respond_to_auth_challenge(&make_req(
            "RespondToAuthChallenge",
            &json!({
                "ClientId": client_id,
                "ChallengeName": "SELECT_CHALLENGE",
                "Session": select2["Session"].as_str().unwrap(),
                "ChallengeResponses": {"ANSWER": "PASSWORD", "USERNAME": "uauser", "PASSWORD": password},
            })
            .to_string(),
        )))
        .unwrap(),
    );
    assert!(pw_auth["AuthenticationResult"]["AccessToken"]
        .as_str()
        .is_some());
}

/// 1.27: a client WITHOUT a secret must not require SECRET_HASH.
#[test]
fn secret_hash_not_required_for_clients_without_secret() {
    let (svc, pool_id) = setup_svc_with_pool();
    let body = json!({
        "UserPoolId": pool_id, "ClientName": "nosec",
        "ExplicitAuthFlows": ["ALLOW_USER_PASSWORD_AUTH"]
    });
    let resp = svc
        .create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
        .unwrap();
    let rb: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let client_id = rb["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    let su = json!({"ClientId": client_id, "Username": "u2", "Password": "P@ssw0rd!"});
    block_on(svc.sign_up(&make_req("SignUp", &su.to_string()))).unwrap();
}

/// 1.28: ListUsers must honor AttributesToGet, restricting each user's
/// Attributes array to the requested names.
#[test]
fn list_users_honors_attributes_to_get() {
    let (svc, pool_id) = setup_svc_with_pool();
    block_on(
        svc.admin_create_user(&make_req(
            "AdminCreateUser",
            &json!({
                "UserPoolId": pool_id,
                "Username": "lu1",
                "UserAttributes": [
                    {"Name": "email", "Value": "a@b.com"},
                    {"Name": "phone_number", "Value": "+15551112222"},
                ],
            })
            .to_string(),
        )),
    )
    .unwrap();

    let resp = svc
        .list_users(&make_req(
            "ListUsers",
            &json!({"UserPoolId": pool_id, "AttributesToGet": ["email"]}).to_string(),
        ))
        .unwrap();
    let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let attrs = body["Users"][0]["Attributes"].as_array().unwrap();
    let names: Vec<&str> = attrs.iter().filter_map(|a| a["Name"].as_str()).collect();
    assert!(names.contains(&"email"));
    assert!(
        !names.contains(&"phone_number"),
        "AttributesToGet must drop unrequested attrs"
    );
    assert!(!names.contains(&"sub"));
}

#[test]
fn auth_events_recorded_on_sign_in_and_failure() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create pool, client, user
    let req = make_req("CreateUserPool", r#"{"PoolName": "authpool"}"#);
    let resp = block_on(svc.create_user_pool(&req)).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let pool_id = resp_body["UserPool"]["Id"].as_str().unwrap().to_string();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "ClientName": "authclient",
        "ExplicitAuthFlows": ["ALLOW_ADMIN_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
    }))
    .unwrap();
    let req = make_req("CreateUserPoolClient", &body);
    let resp = svc.create_user_pool_client(&req).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let client_id = resp_body["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    // Create user and set permanent password
    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Username": "authuser",
        "TemporaryPassword": "TempP@ss1!"
    }))
    .unwrap();
    let req = make_req("AdminCreateUser", &body);
    block_on(svc.admin_create_user(&req)).unwrap();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Username": "authuser",
        "Password": "P@ssw0rd!",
        "Permanent": true
    }))
    .unwrap();
    let req = make_req("AdminSetUserPassword", &body);
    svc.admin_set_user_password(&req).unwrap();

    // Successful auth
    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "authuser", "PASSWORD": "P@ssw0rd!"}
    }))
    .unwrap();
    let req = make_req("AdminInitiateAuth", &body);
    block_on(svc.admin_initiate_auth(&req)).unwrap();

    // Failed auth
    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "authuser", "PASSWORD": "WrongPass!"}
    }))
    .unwrap();
    let req = make_req("AdminInitiateAuth", &body);
    let _ = block_on(svc.admin_initiate_auth(&req));

    // Check events
    let _mas = state.read();
    let st = _mas.default_ref();
    assert_eq!(st.auth_events.len(), 2);
    assert_eq!(st.auth_events[0].event_type, "SIGN_IN");
    assert!(st.auth_events[0].success);
    assert_eq!(st.auth_events[1].event_type, "SIGN_IN_FAILURE");
    assert!(!st.auth_events[1].success);
}

#[test]
fn auth_events_cleared_on_reset() {
    let state: crate::state::SharedCognitoState = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    state.write().default_mut().auth_events.push(AuthEvent {
        event_id: Uuid::new_v4().to_string(),
        event_type: "SIGN_UP".to_string(),
        username: "test".to_string(),
        user_pool_id: "pool".to_string(),
        client_id: None,
        timestamp: Utc::now(),
        success: true,
        feedback_value: None,
    });
    assert_eq!(state.read().default_ref().auth_events.len(), 1);
    state.write().default_mut().reset();
    assert!(state.read().default_ref().auth_events.is_empty());
}

#[test]
fn custom_auth_rejected_when_not_in_explicit_auth_flows() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create pool
    let req = make_req("CreateUserPool", r#"{"PoolName": "capool"}"#);
    let resp = block_on(svc.create_user_pool(&req)).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let pool_id = resp_body["UserPool"]["Id"].as_str().unwrap().to_string();

    // Create client WITHOUT ALLOW_CUSTOM_AUTH
    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "ClientName": "caclient",
        "ExplicitAuthFlows": ["ALLOW_USER_PASSWORD_AUTH"]
    }))
    .unwrap();
    let req = make_req("CreateUserPoolClient", &body);
    let resp = svc.create_user_pool_client(&req).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let client_id = resp_body["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    // Try CUSTOM_AUTH — should fail
    let body = serde_json::to_string(&json!({
        "ClientId": client_id,
        "AuthFlow": "CUSTOM_AUTH",
        "AuthParameters": {"USERNAME": "someuser"}
    }))
    .unwrap();
    let req = make_req("InitiateAuth", &body);
    let result = block_on(svc.initiate_auth(&req));
    let err = result.err().expect("Expected error for CUSTOM_AUTH");
    let err_str = format!("{err}");
    assert!(
        err_str.contains("CUSTOM_AUTH flow is not enabled"),
        "Expected CUSTOM_AUTH rejection, got: {err_str}"
    );
}

#[test]
fn custom_auth_fails_without_delivery_context() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    // No delivery context — no Lambda support
    let svc = CognitoService::new(state.clone());

    // Create pool and client
    let req = make_req("CreateUserPool", r#"{"PoolName": "capool2"}"#);
    let resp = block_on(svc.create_user_pool(&req)).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let pool_id = resp_body["UserPool"]["Id"].as_str().unwrap().to_string();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "ClientName": "caclient2",
        "ExplicitAuthFlows": ["ALLOW_CUSTOM_AUTH"]
    }))
    .unwrap();
    let req = make_req("CreateUserPoolClient", &body);
    let resp = svc.create_user_pool_client(&req).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let client_id = resp_body["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    // Create user
    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Username": "customuser",
        "TemporaryPassword": "TempP@ss1!"
    }))
    .unwrap();
    let req = make_req("AdminCreateUser", &body);
    block_on(svc.admin_create_user(&req)).unwrap();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Username": "customuser",
        "Password": "P@ssw0rd!",
        "Permanent": true
    }))
    .unwrap();
    let req = make_req("AdminSetUserPassword", &body);
    svc.admin_set_user_password(&req).unwrap();

    // Try CUSTOM_AUTH without delivery context
    let body = serde_json::to_string(&json!({
        "ClientId": client_id,
        "AuthFlow": "CUSTOM_AUTH",
        "AuthParameters": {"USERNAME": "customuser"}
    }))
    .unwrap();
    let req = make_req("InitiateAuth", &body);
    let err = block_on(svc.initiate_auth(&req))
        .err()
        .expect("Expected error for missing delivery context");
    let err_str = format!("{err}");
    assert!(
        err_str.contains("InvalidLambdaResponseException")
            || err_str.contains("DefineAuthChallenge"),
        "Expected Lambda error, got: {err_str}"
    );
}

#[test]
fn custom_auth_fails_without_define_trigger_configured() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let delivery_bus = std::sync::Arc::new(fakecloud_core::delivery::DeliveryBus::new());
    let ctx = triggers::CognitoDeliveryContext::new(delivery_bus.clone());
    let svc = CognitoService::new(state.clone()).with_delivery(ctx);

    // Create pool WITHOUT DefineAuthChallenge Lambda configured
    let req = make_req("CreateUserPool", r#"{"PoolName": "capool3"}"#);
    let resp = block_on(svc.create_user_pool(&req)).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let pool_id = resp_body["UserPool"]["Id"].as_str().unwrap().to_string();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "ClientName": "caclient3",
        "ExplicitAuthFlows": ["ALLOW_CUSTOM_AUTH"]
    }))
    .unwrap();
    let req = make_req("CreateUserPoolClient", &body);
    let resp = svc.create_user_pool_client(&req).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let client_id = resp_body["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    // Create user
    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Username": "customuser2",
        "TemporaryPassword": "TempP@ss1!"
    }))
    .unwrap();
    let req = make_req("AdminCreateUser", &body);
    block_on(svc.admin_create_user(&req)).unwrap();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Username": "customuser2",
        "Password": "P@ssw0rd!",
        "Permanent": true
    }))
    .unwrap();
    let req = make_req("AdminSetUserPassword", &body);
    svc.admin_set_user_password(&req).unwrap();

    // CUSTOM_AUTH — has delivery context but no DefineAuthChallenge Lambda
    let body = serde_json::to_string(&json!({
        "ClientId": client_id,
        "AuthFlow": "CUSTOM_AUTH",
        "AuthParameters": {"USERNAME": "customuser2"}
    }))
    .unwrap();
    let req = make_req("InitiateAuth", &body);
    let err = block_on(svc.initiate_auth(&req))
        .err()
        .expect("Expected error for missing DefineAuthChallenge trigger");
    let err_str = format!("{err}");
    assert!(
        err_str.contains("DefineAuthChallenge"),
        "Expected DefineAuthChallenge error, got: {err_str}"
    );
}

#[test]
fn custom_challenge_response_fails_without_delivery_context() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create pool, client, and user so we get past user lookup
    let req = make_req("CreateUserPool", r#"{"PoolName": "ccpool"}"#);
    let resp = block_on(svc.create_user_pool(&req)).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let pool_id = resp_body["UserPool"]["Id"].as_str().unwrap().to_string();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "ClientName": "ccclient",
        "ExplicitAuthFlows": ["ALLOW_CUSTOM_AUTH"]
    }))
    .unwrap();
    let req = make_req("CreateUserPoolClient", &body);
    let resp = svc.create_user_pool_client(&req).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let client_id = resp_body["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Username": "ccuser",
        "TemporaryPassword": "TempP@ss1!"
    }))
    .unwrap();
    let req = make_req("AdminCreateUser", &body);
    block_on(svc.admin_create_user(&req)).unwrap();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "Username": "ccuser",
        "Password": "P@ssw0rd!",
        "Permanent": true
    }))
    .unwrap();
    let req = make_req("AdminSetUserPassword", &body);
    svc.admin_set_user_password(&req).unwrap();

    // Manually insert a CUSTOM_CHALLENGE session
    let session_token = "test-session-123".to_string();
    {
        let mut _mas_w = state.write();
        let st = _mas_w.default_mut();
        st.sessions.insert(
            session_token.clone(),
            SessionData {
                user_pool_id: pool_id,
                username: "ccuser".to_string(),
                client_id: client_id.clone(),
                challenge_name: "CUSTOM_CHALLENGE".to_string(),
                challenge_results: vec![],
                challenge_metadata: None,
                step_up: None,
                sign_in_identifier: None,
            },
        );
    }

    let body = serde_json::to_string(&json!({
        "ClientId": client_id,
        "ChallengeName": "CUSTOM_CHALLENGE",
        "Session": session_token,
        "ChallengeResponses": {"ANSWER": "my-answer"}
    }))
    .unwrap();
    let req = make_req("RespondToAuthChallenge", &body);
    let err = block_on(svc.respond_to_auth_challenge(&req))
        .err()
        .expect("Expected error for missing VerifyAuthChallengeResponse trigger");
    let err_str = format!("{err}");
    assert!(
        err_str.contains("InvalidLambdaResponseException")
            || err_str.contains("VerifyAuthChallengeResponse"),
        "Expected Lambda error, got: {err_str}"
    );
}

#[test]
fn custom_challenge_response_requires_answer() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());

    // Create pool and client so we have valid IDs
    let req = make_req("CreateUserPool", r#"{"PoolName": "anspool"}"#);
    let resp = block_on(svc.create_user_pool(&req)).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let pool_id = resp_body["UserPool"]["Id"].as_str().unwrap().to_string();

    let body = serde_json::to_string(&json!({
        "UserPoolId": pool_id,
        "ClientName": "ansclient",
        "ExplicitAuthFlows": ["ALLOW_CUSTOM_AUTH"]
    }))
    .unwrap();
    let req = make_req("CreateUserPoolClient", &body);
    let resp = svc.create_user_pool_client(&req).unwrap();
    let resp_body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let client_id = resp_body["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    let session_token = "test-session-456".to_string();
    {
        let mut _mas_w = state.write();
        let st = _mas_w.default_mut();
        st.sessions.insert(
            session_token.clone(),
            SessionData {
                user_pool_id: pool_id,
                username: "testuser".to_string(),
                client_id: client_id.clone(),
                challenge_name: "CUSTOM_CHALLENGE".to_string(),
                challenge_results: vec![],
                challenge_metadata: None,
                step_up: None,
                sign_in_identifier: None,
            },
        );
    }

    // Missing ANSWER
    let body = serde_json::to_string(&json!({
        "ClientId": client_id,
        "ChallengeName": "CUSTOM_CHALLENGE",
        "Session": session_token,
        "ChallengeResponses": {}
    }))
    .unwrap();
    let req = make_req("RespondToAuthChallenge", &body);
    let err = block_on(svc.respond_to_auth_challenge(&req))
        .err()
        .expect("Expected error for missing ANSWER");
    let err_str = format!("{err}");
    assert!(
        err_str.contains("ANSWER"),
        "Expected ANSWER required error, got: {err_str}"
    );
}

#[test]
fn session_data_stores_challenge_results() {
    let cr = ChallengeResult {
        challenge_name: "CUSTOM_CHALLENGE".to_string(),
        challenge_result: true,
        challenge_metadata: None,
    };
    let session = SessionData {
        user_pool_id: "pool-1".to_string(),
        username: "user1".to_string(),
        client_id: "client-1".to_string(),
        challenge_name: "CUSTOM_CHALLENGE".to_string(),
        challenge_results: vec![cr.clone()],
        challenge_metadata: Some("meta".to_string()),
        step_up: None,
        sign_in_identifier: None,
    };
    assert_eq!(session.challenge_results.len(), 1);
    assert!(session.challenge_results[0].challenge_result);
    assert_eq!(session.challenge_metadata.as_deref(), Some("meta"));
}

// ── Helpers for auth/user tests ──

fn make_svc() -> (CognitoService, crate::state::SharedCognitoState) {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state.clone());
    (svc, state)
}

fn expect_err(result: Result<AwsResponse, AwsServiceError>) -> AwsServiceError {
    match result {
        Err(e) => e,
        Ok(_) => panic!("expected error, got Ok"),
    }
}

fn resp_json(resp: &AwsResponse) -> Value {
    serde_json::from_slice(resp.body.expect_bytes()).unwrap()
}

/// Create a user pool and return the pool ID.
fn create_pool(svc: &CognitoService) -> String {
    let req = make_req("CreateUserPool", r#"{"PoolName":"test-pool"}"#);
    let resp = block_on(svc.create_user_pool(&req)).unwrap();
    let b = resp_json(&resp);
    b["UserPool"]["Id"].as_str().unwrap().to_string()
}

/// Create a user pool client and return the client ID.
fn create_client(svc: &CognitoService, pool_id: &str) -> String {
    let body = json!({
        "UserPoolId": pool_id,
        "ClientName": "test-client",
        "ExplicitAuthFlows": ["ADMIN_NO_SRP_AUTH", "ALLOW_USER_PASSWORD_AUTH"],
    });
    let req = make_req("CreateUserPoolClient", &body.to_string());
    let resp = svc.create_user_pool_client(&req).unwrap();
    let b = resp_json(&resp);
    b["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string()
}

/// Admin-create a user with a temporary password.
fn admin_create_user_helper(svc: &CognitoService, pool_id: &str, username: &str) {
    let body = json!({
        "UserPoolId": pool_id,
        "Username": username,
        "TemporaryPassword": "TempPass1!",
        "UserAttributes": [
            {"Name": "email", "Value": format!("{username}@example.com")},
        ],
    });
    let req = make_req("AdminCreateUser", &body.to_string());
    block_on(svc.admin_create_user(&req)).unwrap();
}

/// Set a confirmed password for a user.
fn set_user_password(svc: &CognitoService, pool_id: &str, username: &str, password: &str) {
    let body = json!({
        "UserPoolId": pool_id,
        "Username": username,
        "Password": password,
        "Permanent": true,
    });
    let req = make_req("AdminSetUserPassword", &body.to_string());
    svc.admin_set_user_password(&req).unwrap();
}

// ── AdminCreateUser ──

#[test]
fn admin_create_user_basic() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({
        "UserPoolId": pool_id,
        "Username": "alice",
        "TemporaryPassword": "TempPass1!",
        "UserAttributes": [{"Name": "email", "Value": "alice@example.com"}],
    });
    let req = make_req("AdminCreateUser", &body.to_string());
    let resp = block_on(svc.admin_create_user(&req)).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["User"]["Username"], "alice");
    assert_eq!(b["User"]["UserStatus"], "FORCE_CHANGE_PASSWORD");
    assert!(b["User"]["Enabled"].as_bool().unwrap());
}

#[test]
fn admin_create_user_duplicate_fails() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "bob");

    let body = json!({
        "UserPoolId": pool_id,
        "Username": "bob",
    });
    let req = make_req("AdminCreateUser", &body.to_string());
    let err = expect_err(block_on(svc.admin_create_user(&req)));
    assert_eq!(err.code(), "UsernameExistsException");
}

#[test]
fn admin_create_user_missing_pool() {
    let (svc, _) = make_svc();

    let body = json!({
        "UserPoolId": "us-east-1_NONEXIST",
        "Username": "alice",
    });
    let req = make_req("AdminCreateUser", &body.to_string());
    let err = expect_err(block_on(svc.admin_create_user(&req)));
    assert_eq!(err.code(), "ResourceNotFoundException");
}

#[test]
fn admin_create_user_missing_username() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({"UserPoolId": pool_id});
    let req = make_req("AdminCreateUser", &body.to_string());
    let err = expect_err(block_on(svc.admin_create_user(&req)));
    assert_eq!(err.code(), "InvalidParameterException");
}

// ── AdminGetUser ──

#[test]
fn admin_get_user_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "carol");

    let body = json!({"UserPoolId": pool_id, "Username": "carol"});
    let req = make_req("AdminGetUser", &body.to_string());
    let resp = svc.admin_get_user(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["Username"], "carol");
    assert_eq!(b["UserStatus"], "FORCE_CHANGE_PASSWORD");
    // Has email attribute
    let attrs = b["UserAttributes"].as_array().unwrap();
    assert!(attrs.iter().any(|a| a["Name"] == "email"));
}

#[test]
fn admin_get_user_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({"UserPoolId": pool_id, "Username": "ghost"});
    let req = make_req("AdminGetUser", &body.to_string());
    let err = expect_err(svc.admin_get_user(&req));
    assert_eq!(err.code(), "UserNotFoundException");
}

/// AdminGetUser must render the MFA preferences AdminSetUserMFAPreference
/// persisted (UserMFASettingList / PreferredMfaSetting), like real Cognito and
/// the access-token GetUser (bug-hunt 1.23).
#[test]
fn admin_get_user_reports_mfa_preferences() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "mfauser");

    // Before setting a preference, the fields are absent (empty list omitted),
    // but MFAOptions is always present.
    let req = make_req(
        "AdminGetUser",
        &json!({"UserPoolId": pool_id, "Username": "mfauser"}).to_string(),
    );
    let b = resp_json(&svc.admin_get_user(&req).unwrap());
    assert!(b.get("UserMFASettingList").is_none());
    assert!(b.get("MFAOptions").is_some());

    // Enable software-token MFA as the preferred method.
    let set_req = make_req(
        "AdminSetUserMFAPreference",
        &json!({
            "UserPoolId": pool_id,
            "Username": "mfauser",
            "SoftwareTokenMfaSettings": {"Enabled": true, "PreferredMfa": true},
            "SMSMfaSettings": {"Enabled": false, "PreferredMfa": false},
        })
        .to_string(),
    );
    svc.admin_set_user_mfa_preference(&set_req).unwrap();

    // AdminGetUser now surfaces the setting + preferred method.
    let req = make_req(
        "AdminGetUser",
        &json!({"UserPoolId": pool_id, "Username": "mfauser"}).to_string(),
    );
    let b = resp_json(&svc.admin_get_user(&req).unwrap());
    let list = b["UserMFASettingList"].as_array().unwrap();
    assert!(list.iter().any(|v| v == "SOFTWARE_TOKEN_MFA"));
    assert_eq!(b["PreferredMfaSetting"], "SOFTWARE_TOKEN_MFA");
}

// ── AdminDeleteUser ──

#[test]
fn admin_delete_user_removes_user() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "dave");

    let body = json!({"UserPoolId": pool_id, "Username": "dave"});
    let req = make_req("AdminDeleteUser", &body.to_string());
    svc.admin_delete_user(&req).unwrap();

    // Get should fail
    let body = json!({"UserPoolId": pool_id, "Username": "dave"});
    let req = make_req("AdminGetUser", &body.to_string());
    let err = expect_err(svc.admin_get_user(&req));
    assert_eq!(err.code(), "UserNotFoundException");
}

#[test]
fn admin_delete_user_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({"UserPoolId": pool_id, "Username": "ghost"});
    let req = make_req("AdminDeleteUser", &body.to_string());
    let err = expect_err(svc.admin_delete_user(&req));
    assert_eq!(err.code(), "UserNotFoundException");
}

// ── AdminUpdateUserAttributes ──

#[test]
fn admin_update_user_attributes() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "eve");

    let body = json!({
        "UserPoolId": pool_id,
        "Username": "eve",
        "UserAttributes": [
            {"Name": "custom:role", "Value": "admin"},
            {"Name": "email", "Value": "eve-new@example.com"},
        ],
    });
    let req = make_req("AdminUpdateUserAttributes", &body.to_string());
    svc.admin_update_user_attributes(&req).unwrap();

    // Verify
    let body = json!({"UserPoolId": pool_id, "Username": "eve"});
    let req = make_req("AdminGetUser", &body.to_string());
    let resp = svc.admin_get_user(&req).unwrap();
    let b = resp_json(&resp);
    let attrs = b["UserAttributes"].as_array().unwrap();
    assert!(attrs
        .iter()
        .any(|a| a["Name"] == "custom:role" && a["Value"] == "admin"));
    assert!(attrs
        .iter()
        .any(|a| a["Name"] == "email" && a["Value"] == "eve-new@example.com"));
}

// ── AdminDisableUser / AdminEnableUser ──

#[test]
fn admin_disable_and_enable_user() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "frank");

    // Disable
    let body = json!({"UserPoolId": pool_id, "Username": "frank"});
    let req = make_req("AdminDisableUser", &body.to_string());
    svc.admin_disable_user(&req).unwrap();

    let body = json!({"UserPoolId": pool_id, "Username": "frank"});
    let req = make_req("AdminGetUser", &body.to_string());
    let resp = svc.admin_get_user(&req).unwrap();
    let b = resp_json(&resp);
    assert!(!b["Enabled"].as_bool().unwrap());

    // Enable
    let body = json!({"UserPoolId": pool_id, "Username": "frank"});
    let req = make_req("AdminEnableUser", &body.to_string());
    svc.admin_enable_user(&req).unwrap();

    let body = json!({"UserPoolId": pool_id, "Username": "frank"});
    let req = make_req("AdminGetUser", &body.to_string());
    let resp = svc.admin_get_user(&req).unwrap();
    let b = resp_json(&resp);
    assert!(b["Enabled"].as_bool().unwrap());
}

// ── AdminSetUserPassword ──

#[test]
fn admin_set_user_password_permanent() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "gina");

    set_user_password(&svc, &pool_id, "gina", "NewPass1!");

    let body = json!({"UserPoolId": pool_id, "Username": "gina"});
    let req = make_req("AdminGetUser", &body.to_string());
    let resp = svc.admin_get_user(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UserStatus"], "CONFIRMED");
}

#[test]
fn admin_set_user_password_temporary() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "hank");

    let body = json!({
        "UserPoolId": pool_id,
        "Username": "hank",
        "Password": "TempNew1!",
        "Permanent": false,
    });
    let req = make_req("AdminSetUserPassword", &body.to_string());
    svc.admin_set_user_password(&req).unwrap();

    let body = json!({"UserPoolId": pool_id, "Username": "hank"});
    let req = make_req("AdminGetUser", &body.to_string());
    let resp = svc.admin_get_user(&req).unwrap();
    let b = resp_json(&resp);
    // Temporary password keeps FORCE_CHANGE_PASSWORD
    assert_eq!(b["UserStatus"], "FORCE_CHANGE_PASSWORD");
}

// ── AdminInitiateAuth ──

#[test]
fn admin_initiate_auth_success() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "ivan");
    set_user_password(&svc, &pool_id, "ivan", "SecurePass1!");

    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {
            "USERNAME": "ivan",
            "PASSWORD": "SecurePass1!",
        },
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    let resp = block_on(svc.admin_initiate_auth(&req)).unwrap();
    let b = resp_json(&resp);
    assert!(b["AuthenticationResult"]["AccessToken"].as_str().is_some());
    assert!(b["AuthenticationResult"]["IdToken"].as_str().is_some());
    assert!(b["AuthenticationResult"]["RefreshToken"].as_str().is_some());
}

#[test]
fn admin_initiate_auth_wrong_password() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "judy");
    set_user_password(&svc, &pool_id, "judy", "CorrectPass1!");

    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {
            "USERNAME": "judy",
            "PASSWORD": "WrongPass1!",
        },
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    let err = expect_err(block_on(svc.admin_initiate_auth(&req)));
    assert_eq!(err.code(), "NotAuthorizedException");
}

#[test]
fn admin_initiate_auth_user_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {
            "USERNAME": "nobody",
            "PASSWORD": "Password1!",
        },
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    let err = expect_err(block_on(svc.admin_initiate_auth(&req)));
    assert_eq!(err.code(), "UserNotFoundException");
}

#[test]
fn admin_initiate_auth_new_password_required() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "karl");
    // Don't set permanent password -> user is FORCE_CHANGE_PASSWORD

    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {
            "USERNAME": "karl",
            "PASSWORD": "TempPass1!",
        },
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    let resp = block_on(svc.admin_initiate_auth(&req)).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["ChallengeName"], "NEW_PASSWORD_REQUIRED");
    assert!(b["Session"].as_str().is_some());
}

#[test]
fn admin_initiate_auth_unsupported_flow() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "USER_SRP_AUTH",
        "AuthParameters": {
            "USERNAME": "x",
            "PASSWORD": "x",
        },
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    let err = expect_err(block_on(svc.admin_initiate_auth(&req)));
    assert_eq!(err.code(), "InvalidParameterException");
}

// ── SignUp ──

#[test]
fn sign_up_and_confirm() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({
        "ClientId": client_id,
        "Username": "selfuser",
        "Password": "MyPass1!",
        "UserAttributes": [{"Name": "email", "Value": "self@example.com"}],
    });
    let req = make_req("SignUp", &body.to_string());
    let resp = block_on(svc.sign_up(&req)).unwrap();
    let b = resp_json(&resp);
    assert!(!b["UserConfirmed"].as_bool().unwrap());
    assert!(b["UserSub"].as_str().is_some());

    // Confirm with wrong code first — should be rejected with CodeMismatchException.
    let body = json!({
        "ClientId": client_id,
        "Username": "selfuser",
        "ConfirmationCode": "wrong",
    });
    let req = make_req("ConfirmSignUp", &body.to_string());
    let err = expect_err(block_on(svc.confirm_sign_up(&req)));
    assert_eq!(err.code(), "CodeMismatchException");

    // Read stored code via state to drive a successful confirmation.
    let code = {
        let accounts = state.read();
        accounts
            .get("123456789012")
            .unwrap()
            .users
            .get(&pool_id)
            .unwrap()
            .get("selfuser")
            .unwrap()
            .confirmation_code
            .clone()
            .expect("SignUp should have stored a confirmation code")
    };
    let body = json!({
        "ClientId": client_id,
        "Username": "selfuser",
        "ConfirmationCode": code,
    });
    let req = make_req("ConfirmSignUp", &body.to_string());
    block_on(svc.confirm_sign_up(&req)).unwrap();

    // User should be confirmed
    let body = json!({"UserPoolId": pool_id, "Username": "selfuser"});
    let req = make_req("AdminGetUser", &body.to_string());
    let resp = svc.admin_get_user(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UserStatus"], "CONFIRMED");
}

#[test]
fn sign_up_duplicate_username() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({
        "ClientId": client_id,
        "Username": "dupuser",
        "Password": "MyPass1!",
    });
    let req = make_req("SignUp", &body.to_string());
    block_on(svc.sign_up(&req)).unwrap();

    // Same username again -> error
    let req = make_req("SignUp", &body.to_string());
    let err = expect_err(block_on(svc.sign_up(&req)));
    assert_eq!(err.code(), "UsernameExistsException");
}

// ── AdminConfirmSignUp ──

#[test]
fn admin_confirm_sign_up() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({
        "ClientId": client_id,
        "Username": "unconfirmed",
        "Password": "MyPass1!",
    });
    let req = make_req("SignUp", &body.to_string());
    block_on(svc.sign_up(&req)).unwrap();

    let body = json!({
        "UserPoolId": pool_id,
        "Username": "unconfirmed",
    });
    let req = make_req("AdminConfirmSignUp", &body.to_string());
    block_on(svc.admin_confirm_sign_up(&req)).unwrap();

    let body = json!({"UserPoolId": pool_id, "Username": "unconfirmed"});
    let req = make_req("AdminGetUser", &body.to_string());
    let resp = svc.admin_get_user(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UserStatus"], "CONFIRMED");
}

// ── AdminResetUserPassword ──

#[test]
fn admin_reset_user_password() {
    let (svc, _state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "resetme");
    set_user_password(&svc, &pool_id, "resetme", "OldPass1!");

    let body = json!({"UserPoolId": pool_id, "Username": "resetme"});
    let req = make_req("AdminResetUserPassword", &body.to_string());
    svc.admin_reset_user_password(&req).unwrap();

    let body = json!({"UserPoolId": pool_id, "Username": "resetme"});
    let req = make_req("AdminGetUser", &body.to_string());
    let resp = svc.admin_get_user(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UserStatus"], "RESET_REQUIRED");
}

// ── ListUsers ──

#[test]
fn list_users_returns_created_users() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "user-a");
    admin_create_user_helper(&svc, &pool_id, "user-b");

    let body = json!({"UserPoolId": pool_id});
    let req = make_req("ListUsers", &body.to_string());
    let resp = svc.list_users(&req).unwrap();
    let b = resp_json(&resp);
    let users = b["Users"].as_array().unwrap();
    assert_eq!(users.len(), 2);
}

#[test]
fn list_users_with_filter() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "alice");
    admin_create_user_helper(&svc, &pool_id, "bob");

    let body = json!({
        "UserPoolId": pool_id,
        "Filter": r#"username = "alice""#,
    });
    let req = make_req("ListUsers", &body.to_string());
    let resp = svc.list_users(&req).unwrap();
    let b = resp_json(&resp);
    let users = b["Users"].as_array().unwrap();
    assert_eq!(users.len(), 1);
    assert_eq!(users[0]["Username"], "alice");
}

#[test]
fn list_users_with_limit() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    for i in 0..5 {
        admin_create_user_helper(&svc, &pool_id, &format!("u{i}"));
    }

    let body = json!({"UserPoolId": pool_id, "Limit": 2});
    let req = make_req("ListUsers", &body.to_string());
    let resp = svc.list_users(&req).unwrap();
    let b = resp_json(&resp);
    let users = b["Users"].as_array().unwrap();
    assert_eq!(users.len(), 2);
    assert!(b["PaginationToken"].as_str().is_some());
}

// ── AdminAddUserToGroup / AdminRemoveUserFromGroup ──

#[test]
fn admin_add_and_remove_user_from_group() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "groupuser");

    // Create group
    let body = json!({
        "UserPoolId": pool_id,
        "GroupName": "admins",
    });
    let req = make_req("CreateGroup", &body.to_string());
    svc.create_group(&req).unwrap();

    // Add to group
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "groupuser",
        "GroupName": "admins",
    });
    let req = make_req("AdminAddUserToGroup", &body.to_string());
    svc.admin_add_user_to_group(&req).unwrap();

    // List groups for user
    let body = json!({"UserPoolId": pool_id, "Username": "groupuser"});
    let req = make_req("AdminListGroupsForUser", &body.to_string());
    let resp = svc.admin_list_groups_for_user(&req).unwrap();
    let b = resp_json(&resp);
    let groups = b["Groups"].as_array().unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0]["GroupName"], "admins");

    // Remove from group
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "groupuser",
        "GroupName": "admins",
    });
    let req = make_req("AdminRemoveUserFromGroup", &body.to_string());
    svc.admin_remove_user_from_group(&req).unwrap();

    // Verify removal
    let body = json!({"UserPoolId": pool_id, "Username": "groupuser"});
    let req = make_req("AdminListGroupsForUser", &body.to_string());
    let resp = svc.admin_list_groups_for_user(&req).unwrap();
    let b = resp_json(&resp);
    let groups = b["Groups"].as_array().unwrap();
    assert!(groups.is_empty());
}

// ── AdminRespondToAuthChallenge ──

#[test]
fn admin_respond_to_auth_challenge_new_password() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "challenge");

    // Auth -> NEW_PASSWORD_REQUIRED
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {
            "USERNAME": "challenge",
            "PASSWORD": "TempPass1!",
        },
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    let resp = block_on(svc.admin_initiate_auth(&req)).unwrap();
    let b = resp_json(&resp);
    let session = b["Session"].as_str().unwrap().to_string();

    // Respond with new password
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "ChallengeName": "NEW_PASSWORD_REQUIRED",
        "Session": session,
        "ChallengeResponses": {
            "USERNAME": "challenge",
            "NEW_PASSWORD": "Permanent1!",
        },
    });
    let req = make_req("AdminRespondToAuthChallenge", &body.to_string());
    let resp = block_on(svc.admin_respond_to_auth_challenge(&req)).unwrap();
    let b = resp_json(&resp);
    assert!(b["AuthenticationResult"]["AccessToken"].as_str().is_some());

    // User should now be CONFIRMED
    let body = json!({"UserPoolId": pool_id, "Username": "challenge"});
    let req = make_req("AdminGetUser", &body.to_string());
    let resp = svc.admin_get_user(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UserStatus"], "CONFIRMED");
}

// ── User Pool CRUD ──

#[test]
fn describe_user_pool() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let req = make_req(
        "DescribeUserPool",
        &json!({"UserPoolId": pool_id}).to_string(),
    );
    let resp = svc.describe_user_pool(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UserPool"]["Id"], pool_id);
    assert_eq!(b["UserPool"]["Name"], "test-pool");
    // `UserPoolType` has no `Endpoint` member — it models `Domain` and
    // `CustomDomain` only, and Terraform derives the OIDC issuer / JWKS URL
    // from the region and pool id rather than reading it off the response.
    assert!(
        b["UserPool"].get("Endpoint").is_none(),
        "UserPoolType models no Endpoint member"
    );
}

#[test]
fn china_region_user_pool_arn_uses_aws_cn_and_is_taggable() {
    let (svc, state) = make_svc();
    let in_cn = |action: &str, body: &str| {
        let mut r = make_req(action, body);
        r.region = "cn-north-1".to_string();
        r
    };
    let resp =
        block_on(svc.create_user_pool(&in_cn("CreateUserPool", r#"{"PoolName":"cn-pool"}"#)))
            .unwrap();
    let b = resp_json(&resp);
    let pool_id = b["UserPool"]["Id"].as_str().unwrap().to_string();
    let arn = b["UserPool"]["Arn"].as_str().unwrap().to_string();
    assert_eq!(
        arn,
        format!("arn:aws-cn:cognito-idp:cn-north-1:123456789012:userpool/{pool_id}")
    );

    let body = json!({ "ResourceArn": arn, "Tags": { "team": "id" } }).to_string();
    svc.tag_resource(&in_cn("TagResource", &body)).unwrap();
    assert!(state
        .read()
        .get("123456789012")
        .unwrap()
        .tags
        .contains_key(&arn));

    let body = json!({ "UserPoolId": pool_id }).to_string();
    svc.delete_user_pool(&in_cn("DeleteUserPool", &body))
        .unwrap();
    assert!(
        !state
            .read()
            .get("123456789012")
            .unwrap()
            .tags
            .contains_key(&arn),
        "deleting the pool drops the tags stored under its ARN"
    );
}

#[test]
fn delete_user_pool_drops_tags_under_the_stored_arn() {
    // A pool restored from a snapshot keeps the ARN it was minted with, which
    // need not be what the current builder would produce for its id.
    let (svc, state) = make_svc();
    let mut create = make_req("CreateUserPool", r#"{"PoolName":"old-pool"}"#);
    create.region = "cn-north-1".to_string();
    let resp = block_on(svc.create_user_pool(&create)).unwrap();
    let pool_id = resp_json(&resp)["UserPool"]["Id"]
        .as_str()
        .unwrap()
        .to_string();
    let stored_arn = format!("arn:aws:cognito-idp:cn-north-1:123456789012:userpool/{pool_id}");
    {
        let mut accounts = state.write();
        let acct = accounts.get_mut("123456789012").unwrap();
        acct.user_pools.get_mut(&pool_id).unwrap().arn = stored_arn.clone();
        acct.tags.insert(
            stored_arn.clone(),
            [("k".to_string(), "v".to_string())].into(),
        );
    }
    let body = json!({ "UserPoolId": pool_id }).to_string();
    svc.delete_user_pool(&make_req("DeleteUserPool", &body))
        .unwrap();
    assert!(!state
        .read()
        .get("123456789012")
        .unwrap()
        .tags
        .contains_key(&stored_arn));
}

#[test]
fn update_user_pool() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({
        "UserPoolId": pool_id,
        "AdminCreateUserConfig": {"AllowAdminCreateUserOnly": true},
    });
    let req = make_req("UpdateUserPool", &body.to_string());
    svc.update_user_pool(&req).unwrap();

    let req = make_req(
        "DescribeUserPool",
        &json!({"UserPoolId": pool_id}).to_string(),
    );
    let resp = svc.describe_user_pool(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(
        b["UserPool"]["AdminCreateUserConfig"]["AllowAdminCreateUserOnly"],
        true
    );
}

#[test]
fn update_user_pool_applies_verification_and_device_config() {
    // The custom verification copy + device/add-ons configs were silently
    // dropped by UpdateUserPool (bug-audit 2026-06-20, 1.16).
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({
        "UserPoolId": pool_id,
        "EmailVerificationMessage": "Your code is {####}",
        "SmsVerificationMessage": "SMS {####}",
        "DeviceConfiguration": { "ChallengeRequiredOnNewDevice": true },
        "UserPoolAddOns": { "AdvancedSecurityMode": "AUDIT" },
    });
    svc.update_user_pool(&make_req("UpdateUserPool", &body.to_string()))
        .unwrap();

    let resp = svc
        .describe_user_pool(&make_req(
            "DescribeUserPool",
            &json!({ "UserPoolId": pool_id }).to_string(),
        ))
        .unwrap();
    let b = resp_json(&resp);
    assert_eq!(
        b["UserPool"]["EmailVerificationMessage"],
        "Your code is {####}"
    );
    assert_eq!(b["UserPool"]["SmsVerificationMessage"], "SMS {####}");
    assert_eq!(
        b["UserPool"]["DeviceConfiguration"]["ChallengeRequiredOnNewDevice"],
        true
    );
    assert_eq!(
        b["UserPool"]["UserPoolAddOns"]["AdvancedSecurityMode"],
        "AUDIT"
    );
}

#[test]
fn delete_user_pool() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let req = make_req(
        "DeleteUserPool",
        &json!({"UserPoolId": pool_id}).to_string(),
    );
    svc.delete_user_pool(&req).unwrap();

    let req = make_req(
        "DescribeUserPool",
        &json!({"UserPoolId": pool_id}).to_string(),
    );
    assert!(svc.describe_user_pool(&req).is_err());
}

#[test]
fn list_user_pools() {
    let (svc, _) = make_svc();
    create_pool(&svc);

    let req = make_req("ListUserPools", &json!({"MaxResults": 10}).to_string());
    let resp = svc.list_user_pools(&req).unwrap();
    let b = resp_json(&resp);
    assert!(!b["UserPools"].as_array().unwrap().is_empty());
}

// ── User Pool Client CRUD ──

#[test]
fn describe_user_pool_client() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({"UserPoolId": pool_id, "ClientId": client_id});
    let req = make_req("DescribeUserPoolClient", &body.to_string());
    let resp = svc.describe_user_pool_client(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UserPoolClient"]["ClientId"], client_id);
}

#[test]
fn update_user_pool_client() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "ClientName": "renamed-client",
    });
    let req = make_req("UpdateUserPoolClient", &body.to_string());
    let resp = svc.update_user_pool_client(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UserPoolClient"]["ClientName"], "renamed-client");
}

#[test]
fn update_user_pool_client_resets_omitted_settings_to_defaults() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "ClientName": "configured",
        "ExplicitAuthFlows": ["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
        "CallbackURLs": ["https://example.com/cb"],
        "LogoutURLs": ["https://example.com/out"],
        "AllowedOAuthFlows": ["code"],
        "AllowedOAuthScopes": ["openid"],
        "AllowedOAuthFlowsUserPoolClient": true,
        "SupportedIdentityProviders": ["COGNITO"],
        "ReadAttributes": ["email"],
        "WriteAttributes": ["email"],
        "RefreshTokenValidity": 10,
        "AccessTokenValidity": 2,
        "EnableTokenRevocation": false,
        "AuthSessionValidity": 10,
    });
    let req = make_req("UpdateUserPoolClient", &body.to_string());
    let b = resp_json(&svc.update_user_pool_client(&req).unwrap());
    assert_eq!(
        b["UserPoolClient"]["CallbackURLs"][0],
        "https://example.com/cb"
    );
    assert_eq!(b["UserPoolClient"]["RefreshTokenValidity"], 10);

    // A second update that sends only the name puts every other setting back
    // to its default, as AWS does (it is not a merge).
    let body = json!({"UserPoolId": pool_id, "ClientId": client_id, "ClientName": "bare"});
    let req = make_req("UpdateUserPoolClient", &body.to_string());
    let c = resp_json(&svc.update_user_pool_client(&req).unwrap())["UserPoolClient"].clone();
    assert_eq!(c["ClientName"], "bare");
    for key in [
        "ExplicitAuthFlows",
        "CallbackURLs",
        "LogoutURLs",
        "AllowedOAuthFlows",
        "AllowedOAuthScopes",
        "SupportedIdentityProviders",
        "ReadAttributes",
        "WriteAttributes",
    ] {
        assert!(
            c.get(key)
                .is_none_or(|v| v.as_array().is_some_and(|a| a.is_empty())),
            "{key} should be reset: {c}"
        );
    }
    assert_eq!(c["AllowedOAuthFlowsUserPoolClient"], false);
    assert_eq!(c["RefreshTokenValidity"], 30);
    assert!(c
        .get("AccessTokenValidity")
        .is_none_or(|v| v.is_null() || v == 0));
    assert_eq!(c["EnableTokenRevocation"], true);
    assert_eq!(c["AuthSessionValidity"], 3);
}

#[test]
fn delete_user_pool_client() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({"UserPoolId": pool_id, "ClientId": client_id});
    let req = make_req("DeleteUserPoolClient", &body.to_string());
    svc.delete_user_pool_client(&req).unwrap();

    // Describe should fail
    let body = json!({"UserPoolId": pool_id, "ClientId": client_id});
    let req = make_req("DescribeUserPoolClient", &body.to_string());
    assert!(svc.describe_user_pool_client(&req).is_err());
}

#[test]
fn list_user_pool_clients() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    create_client(&svc, &pool_id);

    let body = json!({"UserPoolId": pool_id});
    let req = make_req("ListUserPoolClients", &body.to_string());
    let resp = svc.list_user_pool_clients(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UserPoolClients"].as_array().unwrap().len(), 1);
}

// ── Group CRUD (extended) ──

#[test]
fn group_crud_full() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    // Create
    let body = json!({
        "UserPoolId": pool_id,
        "GroupName": "editors",
        "Description": "Editor group",
        "Precedence": 5,
    });
    let req = make_req("CreateGroup", &body.to_string());
    let resp = svc.create_group(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["Group"]["GroupName"], "editors");

    // Get
    let body = json!({"UserPoolId": pool_id, "GroupName": "editors"});
    let req = make_req("GetGroup", &body.to_string());
    let resp = svc.get_group(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["Group"]["Description"], "Editor group");

    // List
    let body = json!({"UserPoolId": pool_id});
    let req = make_req("ListGroups", &body.to_string());
    let resp = svc.list_groups(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["Groups"].as_array().unwrap().len(), 1);

    // Update
    let body = json!({
        "UserPoolId": pool_id,
        "GroupName": "editors",
        "Description": "Updated desc",
    });
    let req = make_req("UpdateGroup", &body.to_string());
    let resp = svc.update_group(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["Group"]["Description"], "Updated desc");

    // Delete
    let body = json!({"UserPoolId": pool_id, "GroupName": "editors"});
    let req = make_req("DeleteGroup", &body.to_string());
    svc.delete_group(&req).unwrap();

    // Get should fail
    let body = json!({"UserPoolId": pool_id, "GroupName": "editors"});
    let req = make_req("GetGroup", &body.to_string());
    assert!(svc.get_group(&req).is_err());
}

#[test]
fn list_users_in_group() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "grp-member");

    let body = json!({"UserPoolId": pool_id, "GroupName": "team"});
    let req = make_req("CreateGroup", &body.to_string());
    svc.create_group(&req).unwrap();

    svc.admin_add_user_to_group(&make_req(
        "AdminAddUserToGroup",
        &json!({"UserPoolId": pool_id, "Username": "grp-member", "GroupName": "team"}).to_string(),
    ))
    .unwrap();

    let body = json!({"UserPoolId": pool_id, "GroupName": "team"});
    let req = make_req("ListUsersInGroup", &body.to_string());
    let resp = svc.list_users_in_group(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["Users"].as_array().unwrap().len(), 1);
}

// ── Identity Provider CRUD ──

#[test]
fn identity_provider_crud() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    // Create
    let body = json!({
        "UserPoolId": pool_id,
        "ProviderName": "Google",
        "ProviderType": "Google",
        "ProviderDetails": {"client_id": "gid", "client_secret": "gsec", "authorize_scopes": "openid"},
    });
    let req = make_req("CreateIdentityProvider", &body.to_string());
    svc.create_identity_provider(&req).unwrap();

    // Describe
    let body = json!({"UserPoolId": pool_id, "ProviderName": "Google"});
    let req = make_req("DescribeIdentityProvider", &body.to_string());
    let resp = svc.describe_identity_provider(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["IdentityProvider"]["ProviderName"], "Google");

    // List
    let body = json!({"UserPoolId": pool_id});
    let req = make_req("ListIdentityProviders", &body.to_string());
    let resp = svc.list_identity_providers(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["Providers"].as_array().unwrap().len(), 1);

    // Update
    let body = json!({
        "UserPoolId": pool_id,
        "ProviderName": "Google",
        "ProviderDetails": {"client_id": "new-gid", "client_secret": "gsec", "authorize_scopes": "openid email"},
    });
    let req = make_req("UpdateIdentityProvider", &body.to_string());
    svc.update_identity_provider(&req).unwrap();

    // Delete
    let body = json!({"UserPoolId": pool_id, "ProviderName": "Google"});
    let req = make_req("DeleteIdentityProvider", &body.to_string());
    svc.delete_identity_provider(&req).unwrap();

    // List should be empty
    let body = json!({"UserPoolId": pool_id});
    let req = make_req("ListIdentityProviders", &body.to_string());
    let resp = svc.list_identity_providers(&req).unwrap();
    let b = resp_json(&resp);
    assert!(b["Providers"].as_array().unwrap().is_empty());
}

// ── Resource Server CRUD ──

#[test]
fn resource_server_crud() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    // Create
    let body = json!({
        "UserPoolId": pool_id,
        "Identifier": "https://api.example.com",
        "Name": "My API",
        "Scopes": [{"ScopeName": "read", "ScopeDescription": "Read access"}],
    });
    let req = make_req("CreateResourceServer", &body.to_string());
    svc.create_resource_server(&req).unwrap();

    // Describe
    let body = json!({"UserPoolId": pool_id, "Identifier": "https://api.example.com"});
    let req = make_req("DescribeResourceServer", &body.to_string());
    let resp = svc.describe_resource_server(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["ResourceServer"]["Name"], "My API");

    // List
    let body = json!({"UserPoolId": pool_id});
    let req = make_req("ListResourceServers", &body.to_string());
    let resp = svc.list_resource_servers(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["ResourceServers"].as_array().unwrap().len(), 1);

    // Update
    let body = json!({
        "UserPoolId": pool_id,
        "Identifier": "https://api.example.com",
        "Name": "Updated API",
        "Scopes": [
            {"ScopeName": "read", "ScopeDescription": "Read"},
            {"ScopeName": "write", "ScopeDescription": "Write"},
        ],
    });
    let req = make_req("UpdateResourceServer", &body.to_string());
    svc.update_resource_server(&req).unwrap();

    // Delete
    let body = json!({"UserPoolId": pool_id, "Identifier": "https://api.example.com"});
    let req = make_req("DeleteResourceServer", &body.to_string());
    svc.delete_resource_server(&req).unwrap();
}

// ── MFA Config ──

#[test]
fn mfa_config_set_and_get() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({
        "UserPoolId": pool_id,
        "MfaConfiguration": "OPTIONAL",
        "SoftwareTokenMfaConfiguration": {"Enabled": true},
    });
    let req = make_req("SetUserPoolMfaConfig", &body.to_string());
    svc.set_user_pool_mfa_config(&req).unwrap();

    let body = json!({"UserPoolId": pool_id});
    let req = make_req("GetUserPoolMfaConfig", &body.to_string());
    let resp = svc.get_user_pool_mfa_config(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["MfaConfiguration"], "OPTIONAL");
    assert_eq!(b["SoftwareTokenMfaConfiguration"]["Enabled"], true);
}

// ── Domain CRUD ──

#[test]
fn user_pool_domain_crud() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    // Create
    let body = json!({"UserPoolId": pool_id, "Domain": "my-auth-domain"});
    let req = make_req("CreateUserPoolDomain", &body.to_string());
    svc.create_user_pool_domain(&req).unwrap();

    // Describe
    let body = json!({"Domain": "my-auth-domain"});
    let req = make_req("DescribeUserPoolDomain", &body.to_string());
    let resp = svc.describe_user_pool_domain(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["DomainDescription"]["Domain"], "my-auth-domain");

    // Delete
    let body = json!({"UserPoolId": pool_id, "Domain": "my-auth-domain"});
    let req = make_req("DeleteUserPoolDomain", &body.to_string());
    svc.delete_user_pool_domain(&req).unwrap();
}

// ── UI Customization ──

#[test]
fn ui_customization_set_and_get() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({
        "UserPoolId": pool_id,
        "CSS": ".banner { background: red; }",
    });
    let req = make_req("SetUICustomization", &body.to_string());
    svc.set_ui_customization(&req).unwrap();

    let body = json!({"UserPoolId": pool_id});
    let req = make_req("GetUICustomization", &body.to_string());
    let resp = svc.get_ui_customization(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UICustomization"]["CSS"], ".banner { background: red; }");
}

// ── Device management ──

#[test]
fn device_management_admin() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "devuser");
    set_user_password(&svc, &pool_id, "devuser", "Pass123!");

    // Auth to get a device key
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {"USERNAME": "devuser", "PASSWORD": "Pass123!"},
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    block_on(svc.admin_initiate_auth(&req)).unwrap();

    // AdminListDevices - should return empty initially
    let body = json!({"UserPoolId": pool_id, "Username": "devuser"});
    let req = make_req("AdminListDevices", &body.to_string());
    let resp = svc.admin_list_devices(&req).unwrap();
    let b = resp_json(&resp);
    assert!(b["Devices"].as_array().unwrap().is_empty());
}

// ── AdminDeleteUserAttributes ──

#[test]
fn admin_delete_user_attributes() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "delattr");

    // Add custom attribute
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "delattr",
        "UserAttributes": [{"Name": "custom:role", "Value": "admin"}],
    });
    let req = make_req("AdminUpdateUserAttributes", &body.to_string());
    svc.admin_update_user_attributes(&req).unwrap();

    // Delete it
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "delattr",
        "UserAttributeNames": ["custom:role"],
    });
    let req = make_req("AdminDeleteUserAttributes", &body.to_string());
    svc.admin_delete_user_attributes(&req).unwrap();

    // Verify removed
    let req = make_req(
        "AdminGetUser",
        &json!({"UserPoolId": pool_id, "Username": "delattr"}).to_string(),
    );
    let resp = svc.admin_get_user(&req).unwrap();
    let b = resp_json(&resp);
    let attrs = b["UserAttributes"].as_array().unwrap();
    assert!(!attrs.iter().any(|a| a["Name"] == "custom:role"));
}

// ── Managed Login Branding ──

#[test]
fn managed_login_branding_crud() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    // Create
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "UseCognitoProvidedValues": true,
        "Settings": {"theme": "dark"},
    });
    let req = make_req("CreateManagedLoginBranding", &body.to_string());
    let resp = svc.create_managed_login_branding(&req).unwrap();
    let b = resp_json(&resp);
    let branding_id = b["ManagedLoginBranding"]["ManagedLoginBrandingId"]
        .as_str()
        .unwrap()
        .to_string();

    // Describe
    let body = json!({
        "ManagedLoginBrandingId": branding_id,
        "UserPoolId": pool_id,
    });
    let req = make_req("DescribeManagedLoginBranding", &body.to_string());
    let resp = svc.describe_managed_login_branding(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["ManagedLoginBranding"]["UseCognitoProvidedValues"], true);

    // Describe by client
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
    });
    let req = make_req("DescribeManagedLoginBrandingByClient", &body.to_string());
    let resp = svc.describe_managed_login_branding_by_client(&req).unwrap();
    let b = resp_json(&resp);
    assert!(b["ManagedLoginBranding"]["ManagedLoginBrandingId"].is_string());

    // Update
    let body = json!({
        "ManagedLoginBrandingId": branding_id,
        "UserPoolId": pool_id,
        "Settings": {"theme": "light"},
    });
    let req = make_req("UpdateManagedLoginBranding", &body.to_string());
    svc.update_managed_login_branding(&req).unwrap();

    // Delete
    let body = json!({
        "ManagedLoginBrandingId": branding_id,
        "UserPoolId": pool_id,
    });
    let req = make_req("DeleteManagedLoginBranding", &body.to_string());
    svc.delete_managed_login_branding(&req).unwrap();
}

#[test]
fn managed_login_branding_missing_client() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": "nonexistent-client",
    });
    let req = make_req("CreateManagedLoginBranding", &body.to_string());
    let err = expect_err(svc.create_managed_login_branding(&req));
    assert_eq!(err.code(), "ResourceNotFoundException");
}

// ── Terms of Service ──

#[test]
fn terms_crud() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    // Create
    let body = json!({
        "UserPoolId": pool_id,
        "TermsName": "tos-v1",
    });
    let req = make_req("CreateTerms", &body.to_string());
    let resp = svc.create_terms(&req).unwrap();
    let b = resp_json(&resp);
    assert!(b["Terms"]["TermsId"].is_string());

    // List
    let body = json!({"UserPoolId": pool_id});
    let req = make_req("ListTerms", &body.to_string());
    let resp = svc.list_terms(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["Terms"].as_array().unwrap().len(), 1);

    // Describe
    let terms_id = {
        let _mas = svc.state.read();
        let s = _mas.default_ref();
        s.terms.keys().next().unwrap().clone()
    };
    let body = json!({"UserPoolId": pool_id, "TermsId": terms_id});
    let req = make_req("DescribeTerms", &body.to_string());
    svc.describe_terms(&req).unwrap();

    // Update
    let body = json!({
        "UserPoolId": pool_id,
        "TermsId": terms_id,
        "TermsContent": "Updated terms",
    });
    let req = make_req("UpdateTerms", &body.to_string());
    svc.update_terms(&req).unwrap();

    // Delete
    let body = json!({"UserPoolId": pool_id, "TermsId": terms_id});
    let req = make_req("DeleteTerms", &body.to_string());
    svc.delete_terms(&req).unwrap();
}

// ── WebAuthn Credentials ──

#[test]
fn web_authn_registration_and_list() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "webauthn-user");
    set_user_password(&svc, &pool_id, "webauthn-user", "Pass123!");

    // Auth to get access token
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {"USERNAME": "webauthn-user", "PASSWORD": "Pass123!"},
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    let resp = block_on(svc.admin_initiate_auth(&req)).unwrap();
    let b = resp_json(&resp);
    let token = b["AuthenticationResult"]["AccessToken"]
        .as_str()
        .unwrap()
        .to_string();

    // Start registration
    let body = json!({"AccessToken": token});
    let req = make_req("StartWebAuthnRegistration", &body.to_string());
    let resp = svc.start_web_authn_registration(&req).unwrap();
    let b = resp_json(&resp);
    assert!(b["CredentialCreationOptions"].is_object());

    // List (should be empty before completion)
    let body = json!({"AccessToken": token});
    let req = make_req("ListWebAuthnCredentials", &body.to_string());
    let resp = svc.list_web_authn_credentials(&req).unwrap();
    let b = resp_json(&resp);
    assert!(b["Credentials"].as_array().unwrap().is_empty());
}

// ── Legacy Operations ──

#[test]
fn admin_set_user_settings_legacy() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "legacy-user");

    let body = json!({
        "UserPoolId": pool_id,
        "Username": "legacy-user",
        "MFAOptions": [{"DeliveryMedium": "SMS", "AttributeName": "phone_number"}],
    });
    let req = make_req("AdminSetUserSettings", &body.to_string());
    svc.admin_set_user_settings(&req).unwrap();
}

#[test]
fn admin_set_user_settings_pool_not_found() {
    let (svc, _) = make_svc();

    let body = json!({
        "UserPoolId": "us-east-1_NONEXIST",
        "Username": "ghost",
        "MFAOptions": [],
    });
    let req = make_req("AdminSetUserSettings", &body.to_string());
    let err = expect_err(svc.admin_set_user_settings(&req));
    assert_eq!(err.code(), "ResourceNotFoundException");
}

#[test]
fn admin_set_user_settings_user_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    // Add a user so the pool has a users entry, then test with a different username
    admin_create_user_helper(&svc, &pool_id, "exists");

    let body = json!({
        "UserPoolId": pool_id,
        "Username": "ghost",
        "MFAOptions": [],
    });
    let req = make_req("AdminSetUserSettings", &body.to_string());
    let err = expect_err(svc.admin_set_user_settings(&req));
    assert_eq!(err.code(), "UserNotFoundException");
}

#[test]
fn admin_link_provider_for_user() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "link-user");

    let body = json!({
        "UserPoolId": pool_id,
        "DestinationUser": {"ProviderName": "Cognito", "ProviderAttributeValue": "link-user"},
        "SourceUser": {"ProviderName": "Google", "ProviderAttributeName": "Cognito_Subject", "ProviderAttributeValue": "google-sub-123"},
    });
    let req = make_req("AdminLinkProviderForUser", &body.to_string());
    svc.admin_link_provider_for_user(&req).unwrap();
}

#[test]
fn admin_disable_provider_for_user() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "prov-user");

    // Link a provider first
    let body = json!({
        "UserPoolId": pool_id,
        "DestinationUser": {"ProviderName": "Cognito", "ProviderAttributeValue": "prov-user"},
        "SourceUser": {"ProviderName": "Facebook", "ProviderAttributeName": "Cognito_Subject", "ProviderAttributeValue": "fb-123"},
    });
    let req = make_req("AdminLinkProviderForUser", &body.to_string());
    svc.admin_link_provider_for_user(&req).unwrap();

    // Disable
    let body = json!({
        "UserPoolId": pool_id,
        "User": {"ProviderName": "Facebook", "ProviderAttributeName": "Cognito_Subject", "ProviderAttributeValue": "fb-123"},
    });
    let req = make_req("AdminDisableProviderForUser", &body.to_string());
    svc.admin_disable_provider_for_user(&req).unwrap();
}

#[test]
fn admin_list_user_auth_events() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "event-user");

    let body = json!({
        "UserPoolId": pool_id,
        "Username": "event-user",
    });
    let req = make_req("AdminListUserAuthEvents", &body.to_string());
    let resp = svc.admin_list_user_auth_events(&req).unwrap();
    let b = resp_json(&resp);
    assert!(b["AuthEvents"].as_array().is_some());
}

#[test]
fn admin_update_auth_event_feedback_user_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({
        "UserPoolId": pool_id,
        "Username": "nope",
        "EventId": "fake-event-id",
        "FeedbackValue": "Valid",
    });
    let req = make_req("AdminUpdateAuthEventFeedback", &body.to_string());
    let err = expect_err(svc.admin_update_auth_event_feedback(&req));
    assert_eq!(err.code(), "UserNotFoundException");
}

#[test]
fn admin_update_auth_event_feedback_event_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "feedback-user");

    let body = json!({
        "UserPoolId": pool_id,
        "Username": "feedback-user",
        "EventId": "fake-event-id",
        "FeedbackValue": "Valid",
    });
    let req = make_req("AdminUpdateAuthEventFeedback", &body.to_string());
    let err = expect_err(svc.admin_update_auth_event_feedback(&req));
    assert_eq!(err.code(), "ResourceNotFoundException");
}

#[test]
fn set_user_settings_legacy_invalid_token() {
    let (svc, _) = make_svc();

    let body = json!({
        "AccessToken": "invalid-token",
        "MFAOptions": [],
    });
    let req = make_req("SetUserSettings", &body.to_string());
    let err = expect_err(svc.set_user_settings(&req));
    assert_eq!(err.code(), "NotAuthorizedException");
}

// ── Auth flow: forgot password + confirm ──

#[test]
fn forgot_password_and_confirm() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "forgot-user");
    set_user_password(&svc, &pool_id, "forgot-user", "OldPass1!");

    // ForgotPassword
    let body = json!({
        "ClientId": client_id,
        "Username": "forgot-user",
    });
    let req = make_req("ForgotPassword", &body.to_string());
    let resp = block_on(svc.forgot_password(&req)).unwrap();
    let b = resp_json(&resp);
    assert!(b["CodeDeliveryDetails"]["Destination"].as_str().is_some());

    // Get confirmation code from state
    let code = {
        let _mas = state.read();
        let s = _mas.default_ref();
        let users = s.users.get(&pool_id).unwrap();
        users
            .get("forgot-user")
            .unwrap()
            .confirmation_code
            .clone()
            .unwrap()
    };

    // ConfirmForgotPassword
    let body = json!({
        "ClientId": client_id,
        "Username": "forgot-user",
        "ConfirmationCode": code,
        "Password": "NewPass1!",
    });
    let req = make_req("ConfirmForgotPassword", &body.to_string());
    svc.confirm_forgot_password(&req).unwrap();

    // Verify can auth with new password
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {"USERNAME": "forgot-user", "PASSWORD": "NewPass1!"},
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    let resp = block_on(svc.admin_initiate_auth(&req)).unwrap();
    let b = resp_json(&resp);
    assert!(b["AuthenticationResult"]["AccessToken"].as_str().is_some());
}

#[test]
fn forgot_password_user_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({"ClientId": client_id, "Username": "ghost"});
    let req = make_req("ForgotPassword", &body.to_string());
    let err = expect_err(block_on(svc.forgot_password(&req)));
    assert_eq!(err.code(), "UserNotFoundException");
}

#[test]
fn confirm_forgot_password_wrong_code() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "badcode");
    set_user_password(&svc, &pool_id, "badcode", "OldPass1!");

    block_on(svc.forgot_password(&make_req(
        "ForgotPassword",
        &json!({"ClientId": client_id, "Username": "badcode"}).to_string(),
    )))
    .unwrap();

    let body = json!({
        "ClientId": client_id,
        "Username": "badcode",
        "ConfirmationCode": "000000",
        "Password": "NewPass1!",
    });
    let req = make_req("ConfirmForgotPassword", &body.to_string());
    let err = expect_err(svc.confirm_forgot_password(&req));
    assert_eq!(err.code(), "CodeMismatchException");
}

// ── Change password ──

#[test]
fn change_password_success() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "chpw");
    set_user_password(&svc, &pool_id, "chpw", "OldPass1!");

    // Auth to get access token
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {"USERNAME": "chpw", "PASSWORD": "OldPass1!"},
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    let resp = block_on(svc.admin_initiate_auth(&req)).unwrap();
    let b = resp_json(&resp);
    let token = b["AuthenticationResult"]["AccessToken"]
        .as_str()
        .unwrap()
        .to_string();

    // Change password
    let body = json!({
        "AccessToken": token,
        "PreviousPassword": "OldPass1!",
        "ProposedPassword": "NewPass1!",
    });
    let req = make_req("ChangePassword", &body.to_string());
    svc.change_password(&req).unwrap();
}

#[test]
fn change_password_wrong_old_password() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "chpw2");
    set_user_password(&svc, &pool_id, "chpw2", "OldPass1!");

    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {"USERNAME": "chpw2", "PASSWORD": "OldPass1!"},
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    let resp = block_on(svc.admin_initiate_auth(&req)).unwrap();
    let b = resp_json(&resp);
    let token = b["AuthenticationResult"]["AccessToken"]
        .as_str()
        .unwrap()
        .to_string();

    let body = json!({
        "AccessToken": token,
        "PreviousPassword": "WrongPass1!",
        "ProposedPassword": "NewPass1!",
    });
    let req = make_req("ChangePassword", &body.to_string());
    let err = expect_err(svc.change_password(&req));
    assert_eq!(err.code(), "NotAuthorizedException");
}

#[test]
fn change_password_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({
        "AccessToken": "bad-token",
        "PreviousPassword": "Old1!",
        "ProposedPassword": "New1!",
    });
    let req = make_req("ChangePassword", &body.to_string());
    let err = expect_err(svc.change_password(&req));
    assert_eq!(err.code(), "NotAuthorizedException");
}

// ── Global sign out ──

#[test]
fn global_sign_out_success() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "signout");
    set_user_password(&svc, &pool_id, "signout", "Password1!");

    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {"USERNAME": "signout", "PASSWORD": "Password1!"},
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    let resp = block_on(svc.admin_initiate_auth(&req)).unwrap();
    let b = resp_json(&resp);
    let token = b["AuthenticationResult"]["AccessToken"]
        .as_str()
        .unwrap()
        .to_string();

    let body = json!({"AccessToken": token});
    let req = make_req("GlobalSignOut", &body.to_string());
    svc.global_sign_out(&req).unwrap();
}

#[test]
fn global_sign_out_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({"AccessToken": "bad-token"});
    let req = make_req("GlobalSignOut", &body.to_string());
    let err = expect_err(svc.global_sign_out(&req));
    assert_eq!(err.code(), "NotAuthorizedException");
}

#[test]
fn admin_user_global_sign_out() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "adm-signout");

    let body = json!({"UserPoolId": pool_id, "Username": "adm-signout"});
    let req = make_req("AdminUserGlobalSignOut", &body.to_string());
    svc.admin_user_global_sign_out(&req).unwrap();
}

#[test]
fn admin_user_global_sign_out_user_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({"UserPoolId": pool_id, "Username": "ghost"});
    let req = make_req("AdminUserGlobalSignOut", &body.to_string());
    let err = expect_err(svc.admin_user_global_sign_out(&req));
    assert_eq!(err.code(), "UserNotFoundException");
}

// ── InitiateAuth (user-facing, not admin) ──

#[test]
fn initiate_auth_user_password() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "userauth");
    set_user_password(&svc, &pool_id, "userauth", "Password1!");

    let body = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "userauth", "PASSWORD": "Password1!"},
    });
    let req = make_req("InitiateAuth", &body.to_string());
    let resp = block_on(svc.initiate_auth(&req)).unwrap();
    let b = resp_json(&resp);
    assert!(b["AuthenticationResult"]["AccessToken"].as_str().is_some());
}

#[test]
fn initiate_auth_wrong_password() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "badpw");
    set_user_password(&svc, &pool_id, "badpw", "Password1!");

    let body = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "badpw", "PASSWORD": "Wrong1!"},
    });
    let req = make_req("InitiateAuth", &body.to_string());
    let err = expect_err(block_on(svc.initiate_auth(&req)));
    assert_eq!(err.code(), "NotAuthorizedException");
}

#[test]
fn initiate_auth_user_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "ghost", "PASSWORD": "Password1!"},
    });
    let req = make_req("InitiateAuth", &body.to_string());
    let err = expect_err(block_on(svc.initiate_auth(&req)));
    assert_eq!(err.code(), "NotAuthorizedException");
}

// ── Helper: auth and get token ──

fn auth_get_token(
    svc: &CognitoService,
    pool_id: &str,
    client_id: &str,
    username: &str,
    password: &str,
) -> String {
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {"USERNAME": username, "PASSWORD": password},
    });
    let resp = block_on(svc.admin_initiate_auth(&make_req("AdminInitiateAuth", &body.to_string())))
        .unwrap();
    let b = resp_json(&resp);
    b["AuthenticationResult"]["AccessToken"]
        .as_str()
        .unwrap()
        .to_string()
}

// ── cognito/misc.rs coverage ──

#[test]
fn revoke_token_invalid() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({"Token": "invalid-refresh-token", "ClientId": client_id});
    let req = make_req("RevokeToken", &body.to_string());
    // RevokeToken should handle gracefully
    let _ = svc.revoke_token(&req);
}

#[test]
fn get_tokens_from_refresh_token_invalid() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({
        "ClientId": client_id,
        "AuthFlow": "REFRESH_TOKEN_AUTH",
        "AuthParameters": {"REFRESH_TOKEN": "invalid-token"},
    });
    let req = make_req("InitiateAuth", &body.to_string());
    let err = expect_err(block_on(svc.initiate_auth(&req)));
    assert_eq!(err.code(), "NotAuthorizedException");
}

#[test]
fn get_csv_header() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({"UserPoolId": pool_id});
    let req = make_req("GetCSVHeader", &body.to_string());
    let resp = svc.get_csv_header(&req).unwrap();
    let b = resp_json(&resp);
    assert!(b["CSVHeader"].as_array().is_some());
    assert!(b["UserPoolId"].as_str().is_some());
}

#[test]
fn start_and_stop_user_import_job() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    // Create import job
    let body = json!({
        "UserPoolId": pool_id,
        "JobName": "import-1",
        "CloudWatchLogsRoleArn": "arn:aws:iam::123456789012:role/CognitoImport",
    });
    let req = make_req("CreateUserImportJob", &body.to_string());
    let resp = svc.create_user_import_job(&req).unwrap();
    let b = resp_json(&resp);
    let job_id = b["UserImportJob"]["JobId"].as_str().unwrap().to_string();

    // Start
    let body = json!({"UserPoolId": pool_id, "JobId": job_id});
    let req = make_req("StartUserImportJob", &body.to_string());
    svc.start_user_import_job(&req).unwrap();

    // Stop
    let body = json!({"UserPoolId": pool_id, "JobId": job_id});
    let req = make_req("StopUserImportJob", &body.to_string());
    svc.stop_user_import_job(&req).unwrap();
}

#[test]
fn confirm_device_and_list() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "devuser");
    set_user_password(&svc, &pool_id, "devuser", "Password1!");
    let token = auth_get_token(&svc, &pool_id, &client_id, "devuser", "Password1!");

    // ConfirmDevice
    let body = json!({
        "AccessToken": token,
        "DeviceKey": "us-east-1_device-abc",
        "DeviceName": "My Phone",
    });
    let req = make_req("ConfirmDevice", &body.to_string());
    svc.confirm_device(&req).unwrap();

    // ListDevices
    let body = json!({"AccessToken": token});
    let req = make_req("ListDevices", &body.to_string());
    let resp = svc.list_devices(&req).unwrap();
    let b = resp_json(&resp);
    assert!(!b["Devices"].as_array().unwrap().is_empty());

    // GetDevice
    let body = json!({"AccessToken": token, "DeviceKey": "us-east-1_device-abc"});
    let req = make_req("GetDevice", &body.to_string());
    let resp = svc.get_device(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["Device"]["DeviceKey"], "us-east-1_device-abc");

    // UpdateDeviceStatus
    let body = json!({
        "AccessToken": token,
        "DeviceKey": "us-east-1_device-abc",
        "DeviceRememberedStatus": "remembered",
    });
    let req = make_req("UpdateDeviceStatus", &body.to_string());
    svc.update_device_status(&req).unwrap();

    // ForgetDevice
    let body = json!({"AccessToken": token, "DeviceKey": "us-east-1_device-abc"});
    let req = make_req("ForgetDevice", &body.to_string());
    svc.forget_device(&req).unwrap();
}

#[test]
fn update_user_pool_domain() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    svc.create_user_pool_domain(&make_req(
        "CreateUserPoolDomain",
        &json!({"UserPoolId": pool_id, "Domain": "upd-domain"}).to_string(),
    ))
    .unwrap();

    let body = json!({
        "UserPoolId": pool_id,
        "Domain": "upd-domain",
        "CustomDomainConfig": {"CertificateArn": "arn:aws:acm:us-east-1:123:cert/abc"},
    });
    let req = make_req("UpdateUserPoolDomain", &body.to_string());
    svc.update_user_pool_domain(&req).unwrap();
}

#[test]
fn device_operations_invalid_token() {
    let (svc, _) = make_svc();

    let body = json!({"AccessToken": "bad", "DeviceKey": "dk"});
    let req = make_req("GetDevice", &body.to_string());
    let err = expect_err(svc.get_device(&req));
    assert_eq!(err.code(), "NotAuthorizedException");

    let body = json!({"AccessToken": "bad"});
    let req = make_req("ListDevices", &body.to_string());
    let err = expect_err(svc.list_devices(&req));
    assert_eq!(err.code(), "NotAuthorizedException");

    let body = json!({"AccessToken": "bad", "DeviceKey": "dk"});
    let req = make_req("ForgetDevice", &body.to_string());
    let err = expect_err(svc.forget_device(&req));
    assert_eq!(err.code(), "NotAuthorizedException");
}

#[test]
fn admin_update_device_status() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "admdev");
    set_user_password(&svc, &pool_id, "admdev", "Password1!");
    let token = auth_get_token(&svc, &pool_id, &client_id, "admdev", "Password1!");

    // Confirm a device first
    svc.confirm_device(&make_req(
        "ConfirmDevice",
        &json!({"AccessToken": token, "DeviceKey": "dk-1"}).to_string(),
    ))
    .unwrap();

    // AdminUpdateDeviceStatus
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "admdev",
        "DeviceKey": "dk-1",
        "DeviceRememberedStatus": "not_remembered",
    });
    let req = make_req("AdminUpdateDeviceStatus", &body.to_string());
    svc.admin_update_device_status(&req).unwrap();
}

// ── auth.rs additional coverage ──

#[test]
fn admin_initiate_auth_missing_username_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {"PASSWORD": "Pass1!"}
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    assert!(block_on(svc.admin_initiate_auth(&req)).is_err());
}

#[test]
fn admin_initiate_auth_missing_password_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "nopass");
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {"USERNAME": "nopass"}
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    assert!(block_on(svc.admin_initiate_auth(&req)).is_err());
}

#[test]
fn initiate_auth_refresh_token_errors_on_invalid() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let _ = pool_id;
    let body = json!({
        "ClientId": client_id,
        "AuthFlow": "REFRESH_TOKEN_AUTH",
        "AuthParameters": {"REFRESH_TOKEN": "bad-token"}
    });
    let req = make_req("InitiateAuth", &body.to_string());
    assert!(block_on(svc.initiate_auth(&req)).is_err());
}

#[test]
fn initiate_auth_missing_client_id_errors() {
    let (svc, _) = make_svc();
    let body = json!({
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "u", "PASSWORD": "p"}
    });
    let req = make_req("InitiateAuth", &body.to_string());
    assert!(block_on(svc.initiate_auth(&req)).is_err());
}

#[test]
fn initiate_auth_unknown_client_errors() {
    let (svc, _) = make_svc();
    let body = json!({
        "ClientId": "ghost-client",
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "u", "PASSWORD": "p"}
    });
    let req = make_req("InitiateAuth", &body.to_string());
    assert!(block_on(svc.initiate_auth(&req)).is_err());
}

#[test]
fn sign_up_missing_username_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let body = json!({
        "ClientId": client_id,
        "Password": "Password1!"
    });
    let req = make_req("SignUp", &body.to_string());
    assert!(block_on(svc.sign_up(&req)).is_err());
}

#[test]
fn sign_up_missing_password_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let body = json!({
        "ClientId": client_id,
        "Username": "u"
    });
    let req = make_req("SignUp", &body.to_string());
    assert!(block_on(svc.sign_up(&req)).is_err());
}

#[test]
fn sign_up_weak_password_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let body = json!({
        "ClientId": client_id,
        "Username": "weak",
        "Password": "weak"
    });
    let req = make_req("SignUp", &body.to_string());
    assert!(block_on(svc.sign_up(&req)).is_err());
}

#[test]
fn confirm_sign_up_unknown_user_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let _ = pool_id;
    let body = json!({
        "ClientId": client_id,
        "Username": "ghost",
        "ConfirmationCode": "123456"
    });
    let req = make_req("ConfirmSignUp", &body.to_string());
    assert!(block_on(svc.confirm_sign_up(&req)).is_err());
}

#[test]
fn admin_confirm_sign_up_unknown_user_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "ghost"
    });
    let req = make_req("AdminConfirmSignUp", &body.to_string());
    assert!(block_on(svc.admin_confirm_sign_up(&req)).is_err());
}

#[test]
fn admin_reset_user_password_missing_user_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "Username": "ghost"});
    let req = make_req("AdminResetUserPassword", &body.to_string());
    assert!(svc.admin_reset_user_password(&req).is_err());
}

#[test]
fn forgot_password_missing_client_errors() {
    let (svc, _) = make_svc();
    let body = json!({"Username": "u"});
    let req = make_req("ForgotPassword", &body.to_string());
    assert!(block_on(svc.forgot_password(&req)).is_err());
}

#[test]
fn confirm_forgot_password_unknown_user_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let _ = pool_id;
    let body = json!({
        "ClientId": client_id,
        "Username": "ghost",
        "ConfirmationCode": "123456",
        "Password": "NewPass1!"
    });
    let req = make_req("ConfirmForgotPassword", &body.to_string());
    assert!(svc.confirm_forgot_password(&req).is_err());
}

#[test]
fn change_password_missing_access_token_errors() {
    let (svc, _) = make_svc();
    let body = json!({
        "PreviousPassword": "p1",
        "ProposedPassword": "p2"
    });
    let req = make_req("ChangePassword", &body.to_string());
    assert!(svc.change_password(&req).is_err());
}

#[test]
fn global_sign_out_missing_token_errors() {
    let (svc, _) = make_svc();
    let body = json!({});
    let req = make_req("GlobalSignOut", &body.to_string());
    assert!(svc.global_sign_out(&req).is_err());
}

// ── groups.rs error branches ──

#[test]
fn create_group_duplicate_errors_g() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "GroupName": "dup"});
    let req = make_req("CreateGroup", &body.to_string());
    svc.create_group(&req).unwrap();
    let req = make_req("CreateGroup", &body.to_string());
    assert!(svc.create_group(&req).is_err());
}

#[test]
fn get_group_not_found_g() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "GroupName": "ghost"});
    let req = make_req("GetGroup", &body.to_string());
    assert!(svc.get_group(&req).is_err());
}

#[test]
fn update_group_not_found_g() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "GroupName": "ghost"});
    let req = make_req("UpdateGroup", &body.to_string());
    assert!(svc.update_group(&req).is_err());
}

#[test]
fn delete_group_not_found_g() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "GroupName": "ghost"});
    let req = make_req("DeleteGroup", &body.to_string());
    assert!(svc.delete_group(&req).is_err());
}

#[test]
fn admin_add_user_to_unknown_group_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "u1");
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "u1",
        "GroupName": "ghost"
    });
    let req = make_req("AdminAddUserToGroup", &body.to_string());
    assert!(svc.admin_add_user_to_group(&req).is_err());
}

#[test]
fn admin_add_unknown_user_to_group_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    svc.create_group(&make_req(
        "CreateGroup",
        &json!({"UserPoolId": pool_id, "GroupName": "g1"}).to_string(),
    ))
    .unwrap();
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "ghost",
        "GroupName": "g1"
    });
    let req = make_req("AdminAddUserToGroup", &body.to_string());
    assert!(svc.admin_add_user_to_group(&req).is_err());
}

#[test]
fn admin_remove_user_from_group_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "ghost",
        "GroupName": "ghost"
    });
    let req = make_req("AdminRemoveUserFromGroup", &body.to_string());
    assert!(svc.admin_remove_user_from_group(&req).is_err());
}

// ── identity_providers.rs ──

#[test]
fn create_identity_provider_duplicate_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "ProviderName": "dup",
        "ProviderType": "Google",
        "ProviderDetails": {}
    });
    svc.create_identity_provider(&make_req("CreateIdentityProvider", &body.to_string()))
        .unwrap();
    assert!(svc
        .create_identity_provider(&make_req("CreateIdentityProvider", &body.to_string()))
        .is_err());
}

#[test]
fn describe_identity_provider_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "ProviderName": "ghost"});
    let req = make_req("DescribeIdentityProvider", &body.to_string());
    assert!(svc.describe_identity_provider(&req).is_err());
}

#[test]
fn delete_identity_provider_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "ProviderName": "ghost"});
    let req = make_req("DeleteIdentityProvider", &body.to_string());
    assert!(svc.delete_identity_provider(&req).is_err());
}

#[test]
fn update_identity_provider_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "ProviderName": "ghost",
        "ProviderDetails": {}
    });
    let req = make_req("UpdateIdentityProvider", &body.to_string());
    assert!(svc.update_identity_provider(&req).is_err());
}

// ── resource_servers.rs ──

#[test]
fn describe_resource_server_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "Identifier": "ghost"});
    let req = make_req("DescribeResourceServer", &body.to_string());
    assert!(svc.describe_resource_server(&req).is_err());
}

#[test]
fn update_resource_server_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "Identifier": "ghost",
        "Name": "x",
        "Scopes": []
    });
    let req = make_req("UpdateResourceServer", &body.to_string());
    assert!(svc.update_resource_server(&req).is_err());
}

#[test]
fn delete_resource_server_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "Identifier": "ghost"});
    let req = make_req("DeleteResourceServer", &body.to_string());
    assert!(svc.delete_resource_server(&req).is_err());
}

// ── user_pools.rs error branches ──

#[test]
fn describe_user_pool_not_found() {
    let (svc, _) = make_svc();
    let body = json!({"UserPoolId": "us-east-1_ghost000"});
    let req = make_req("DescribeUserPool", &body.to_string());
    assert!(svc.describe_user_pool(&req).is_err());
}

#[test]
fn delete_user_pool_not_found() {
    let (svc, _) = make_svc();
    let body = json!({"UserPoolId": "us-east-1_ghost000"});
    let req = make_req("DeleteUserPool", &body.to_string());
    assert!(svc.delete_user_pool(&req).is_err());
}

#[test]
fn update_user_pool_not_found() {
    let (svc, _) = make_svc();
    let body = json!({"UserPoolId": "us-east-1_ghost000"});
    let req = make_req("UpdateUserPool", &body.to_string());
    assert!(svc.update_user_pool(&req).is_err());
}

#[test]
fn describe_user_pool_client_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "ClientId": "ghost"});
    let req = make_req("DescribeUserPoolClient", &body.to_string());
    assert!(svc.describe_user_pool_client(&req).is_err());
}

#[test]
fn delete_user_pool_client_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "ClientId": "ghost"});
    let req = make_req("DeleteUserPoolClient", &body.to_string());
    assert!(svc.delete_user_pool_client(&req).is_err());
}

#[test]
fn update_user_pool_client_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "ClientId": "ghost"});
    let req = make_req("UpdateUserPoolClient", &body.to_string());
    assert!(svc.update_user_pool_client(&req).is_err());
}

#[test]
fn admin_get_device_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "ghost",
        "DeviceKey": "dk-ghost"
    });
    let req = make_req("AdminGetDevice", &body.to_string());
    assert!(svc.admin_get_device(&req).is_err());
}

#[test]
fn admin_list_devices_unknown_user_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "Username": "ghost"});
    let req = make_req("AdminListDevices", &body.to_string());
    assert!(svc.admin_list_devices(&req).is_err());
}

#[test]
fn admin_forget_device_unknown_user_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "ghost",
        "DeviceKey": "dk"
    });
    let req = make_req("AdminForgetDevice", &body.to_string());
    assert!(svc.admin_forget_device(&req).is_err());
}

#[test]
fn revoke_token_invalid_errors() {
    let (svc, _) = make_svc();
    let body = json!({"ClientId": "c", "Token": "bogus"});
    let req = make_req("RevokeToken", &body.to_string());
    assert!(svc.revoke_token(&req).is_err());
}

#[test]
fn describe_user_import_job_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "JobId": "ghost"});
    let req = make_req("DescribeUserImportJob", &body.to_string());
    assert!(svc.describe_user_import_job(&req).is_err());
}

#[test]
fn start_user_import_job_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "JobId": "ghost"});
    let req = make_req("StartUserImportJob", &body.to_string());
    assert!(svc.start_user_import_job(&req).is_err());
}

#[test]
fn stop_user_import_job_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "JobId": "ghost"});
    let req = make_req("StopUserImportJob", &body.to_string());
    assert!(svc.stop_user_import_job(&req).is_err());
}

#[test]
fn get_csv_header_basic() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id});
    let req = make_req("GetCSVHeader", &body.to_string());
    let resp = svc.get_csv_header(&req).unwrap();
    let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert!(body["CSVHeader"].is_array());
}

#[test]
fn admin_disable_user_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "Username": "ghost"});
    let req = make_req("AdminDisableUser", &body.to_string());
    assert!(svc.admin_disable_user(&req).is_err());
}

#[test]
fn admin_enable_user_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "Username": "ghost"});
    let req = make_req("AdminEnableUser", &body.to_string());
    assert!(svc.admin_enable_user(&req).is_err());
}

#[test]
fn admin_update_user_attributes_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "ghost",
        "UserAttributes": [{"Name": "email", "Value": "x@y.com"}]
    });
    let req = make_req("AdminUpdateUserAttributes", &body.to_string());
    assert!(svc.admin_update_user_attributes(&req).is_err());
}

#[test]
fn admin_delete_user_attributes_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "ghost",
        "UserAttributeNames": ["email"]
    });
    let req = make_req("AdminDeleteUserAttributes", &body.to_string());
    assert!(svc.admin_delete_user_attributes(&req).is_err());
}

#[test]
fn admin_set_user_password_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "ghost",
        "Password": "Pass1!",
        "Permanent": true
    });
    let req = make_req("AdminSetUserPassword", &body.to_string());
    assert!(svc.admin_set_user_password(&req).is_err());
}

#[test]
fn list_users_pool_not_found() {
    let (svc, _) = make_svc();
    let body = json!({"UserPoolId": "us-east-1_ghost000"});
    let req = make_req("ListUsers", &body.to_string());
    assert!(svc.list_users(&req).is_err());
}

#[test]
fn get_user_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({"AccessToken": "bogus"});
    let req = make_req("GetUser", &body.to_string());
    assert!(svc.get_user(&req).is_err());
}

#[test]
fn delete_user_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({"AccessToken": "bogus"});
    let req = make_req("DeleteUser", &body.to_string());
    assert!(svc.delete_user(&req).is_err());
}

#[test]
fn update_user_attributes_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({
        "AccessToken": "bogus",
        "UserAttributes": [{"Name": "email", "Value": "x@y.com"}]
    });
    let req = make_req("UpdateUserAttributes", &body.to_string());
    assert!(svc.update_user_attributes(&req).is_err());
}

#[test]
fn delete_user_attributes_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({
        "AccessToken": "bogus",
        "UserAttributeNames": ["email"]
    });
    let req = make_req("DeleteUserAttributes", &body.to_string());
    assert!(svc.delete_user_attributes(&req).is_err());
}

// ── UI / Log / Risk configuration (config.rs) ──

#[test]
fn ui_customization_client_specific_falls_back_to_pool_level() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    // Set pool-level customization (empty ClientId).
    let body = json!({
        "UserPoolId": pool_id,
        "CSS": ".banner { color: blue; }",
        "ImageFile": "base64imagedata==",
    });
    let req = make_req("SetUICustomization", &body.to_string());
    let resp = svc.set_ui_customization(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UICustomization"]["ClientId"], "ALL");
    assert!(b["UICustomization"]["ImageUrl"]
        .as_str()
        .unwrap()
        .ends_with("/logo.png"));

    // Get client-specific -> falls back to pool-level CSS.
    let body = json!({"UserPoolId": pool_id, "ClientId": "client-123"});
    let req = make_req("GetUICustomization", &body.to_string());
    let resp = svc.get_ui_customization(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UICustomization"]["CSS"], ".banner { color: blue; }");
}

#[test]
fn ui_customization_default_when_not_set() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id});
    let req = make_req("GetUICustomization", &body.to_string());
    let resp = svc.get_ui_customization(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UICustomization"]["UserPoolId"], pool_id);
    assert_eq!(b["UICustomization"]["ClientId"], "ALL");
    assert!(b["UICustomization"]["CSS"].is_null());
}

#[test]
fn ui_customization_rejects_unknown_pool() {
    let (svc, _) = make_svc();
    let body = json!({"UserPoolId": "us-east-1_nosuch"});
    let req = make_req("GetUICustomization", &body.to_string());
    assert!(svc.get_ui_customization(&req).is_err());
}

#[test]
fn log_delivery_configuration_set_and_get() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({
        "UserPoolId": pool_id,
        "LogConfigurations": [
            {"LogLevel": "INFO", "EventSource": "userNotification",
             "CloudWatchLogsConfiguration": {"LogGroupArn": "arn:aws:logs:us-east-1:123:log-group:g"}}
        ]
    });
    let req = make_req("SetLogDeliveryConfiguration", &body.to_string());
    svc.set_log_delivery_configuration(&req).unwrap();

    let body = json!({"UserPoolId": pool_id});
    let req = make_req("GetLogDeliveryConfiguration", &body.to_string());
    let resp = svc.get_log_delivery_configuration(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(
        b["LogDeliveryConfiguration"]["LogConfigurations"][0]["LogLevel"],
        "INFO"
    );
}

#[test]
fn log_delivery_configuration_default_when_absent() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id});
    let req = make_req("GetLogDeliveryConfiguration", &body.to_string());
    let resp = svc.get_log_delivery_configuration(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(
        b["LogDeliveryConfiguration"]["LogConfigurations"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
}

#[test]
fn risk_configuration_set_and_describe_pool_level() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({
        "UserPoolId": pool_id,
        "CompromisedCredentialsRiskConfiguration": {"EventFilter": ["SIGN_IN"], "Actions": {"EventAction": "BLOCK"}},
        "AccountTakeoverRiskConfiguration": {"NotifyConfiguration": {"From": "no-reply@x"}},
        "RiskExceptionConfiguration": {"BlockedIPRangeList": ["10.0.0.0/24"]}
    });
    let req = make_req("SetRiskConfiguration", &body.to_string());
    svc.set_risk_configuration(&req).unwrap();

    let body = json!({"UserPoolId": pool_id});
    let req = make_req("DescribeRiskConfiguration", &body.to_string());
    let resp = svc.describe_risk_configuration(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(
        b["RiskConfiguration"]["CompromisedCredentialsRiskConfiguration"]["Actions"]["EventAction"],
        "BLOCK"
    );
}

#[test]
fn risk_configuration_client_specific_falls_back_to_pool_level() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    // Pool-level config
    let body = json!({
        "UserPoolId": pool_id,
        "RiskExceptionConfiguration": {"BlockedIPRangeList": ["10.0.0.0/24"]}
    });
    let req = make_req("SetRiskConfiguration", &body.to_string());
    svc.set_risk_configuration(&req).unwrap();

    // Describe for specific client -> falls back to pool level
    let body = json!({"UserPoolId": pool_id, "ClientId": "abc"});
    let req = make_req("DescribeRiskConfiguration", &body.to_string());
    let resp = svc.describe_risk_configuration(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(
        b["RiskConfiguration"]["RiskExceptionConfiguration"]["BlockedIPRangeList"][0],
        "10.0.0.0/24"
    );
}

#[test]
fn risk_configuration_default_when_absent() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "ClientId": "c1"});
    let req = make_req("DescribeRiskConfiguration", &body.to_string());
    let resp = svc.describe_risk_configuration(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["RiskConfiguration"]["UserPoolId"], pool_id);
    assert_eq!(b["RiskConfiguration"]["ClientId"], "c1");
}

// ── MFA (mfa.rs) coverage ─────────────────────────────────────────

fn issue_access_token(
    state: &crate::state::SharedCognitoState,
    pool_id: &str,
    username: &str,
    client_id: &str,
) -> String {
    let token = format!("access-{}", uuid::Uuid::new_v4());
    let mut st = state.write();
    let acct = st.get_or_create("123456789012");
    acct.access_tokens.insert(
        token.clone(),
        AccessTokenData {
            user_pool_id: pool_id.to_string(),
            username: username.to_string(),
            client_id: client_id.to_string(),
            issued_at: chrono::Utc::now(),
            expires_at: None,
            auth_context: None,
        },
    );
    token
}

#[test]
fn set_user_pool_mfa_config_full_shape() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "MfaConfiguration": "ON",
        "SoftwareTokenMfaConfiguration": {"Enabled": true},
        "SmsMfaConfiguration": {
            "Enabled": true,
            "SmsConfiguration": {
                "SnsCallerArn": "arn:aws:iam::123:role/sms",
                "ExternalId": "eid",
                "SnsRegion": "us-east-1"
            }
        }
    });
    let req = make_req("SetUserPoolMfaConfig", &body.to_string());
    let resp = svc.set_user_pool_mfa_config(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["MfaConfiguration"], "ON");
    assert_eq!(b["SoftwareTokenMfaConfiguration"]["Enabled"], true);
    assert_eq!(b["SmsMfaConfiguration"]["Enabled"], true);
    assert_eq!(
        b["SmsMfaConfiguration"]["SmsConfiguration"]["SnsCallerArn"],
        "arn:aws:iam::123:role/sms"
    );
}

#[test]
fn set_user_pool_mfa_config_unknown_pool() {
    let (svc, _) = make_svc();
    let body = json!({"UserPoolId": "us-east-1_no", "MfaConfiguration": "ON"});
    let req = make_req("SetUserPoolMfaConfig", &body.to_string());
    assert!(svc.set_user_pool_mfa_config(&req).is_err());
}

#[test]
fn get_user_pool_mfa_config_unknown_pool() {
    let (svc, _) = make_svc();
    let body = json!({"UserPoolId": "us-east-1_no"});
    let req = make_req("GetUserPoolMfaConfig", &body.to_string());
    assert!(svc.get_user_pool_mfa_config(&req).is_err());
}

#[test]
fn get_user_pool_mfa_config_returns_stored_shape() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "MfaConfiguration": "OPTIONAL",
        "SoftwareTokenMfaConfiguration": {"Enabled": true},
        "SmsMfaConfiguration": {"Enabled": true}
    });
    let req = make_req("SetUserPoolMfaConfig", &body.to_string());
    svc.set_user_pool_mfa_config(&req).unwrap();

    let req = make_req(
        "GetUserPoolMfaConfig",
        &json!({"UserPoolId": pool_id}).to_string(),
    );
    let resp = svc.get_user_pool_mfa_config(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["MfaConfiguration"], "OPTIONAL");
    assert_eq!(b["SoftwareTokenMfaConfiguration"]["Enabled"], true);
}

#[test]
fn admin_set_user_mfa_preference_unknown_user() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "ghost",
        "SMSMfaSettings": {"Enabled": true, "PreferredMfa": true}
    });
    let req = make_req("AdminSetUserMFAPreference", &body.to_string());
    assert!(svc.admin_set_user_mfa_preference(&req).is_err());
}

#[test]
fn admin_set_user_mfa_preference_updates_prefs() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "alice");
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "alice",
        "SMSMfaSettings": {"Enabled": true, "PreferredMfa": false},
        "SoftwareTokenMfaSettings": {"Enabled": true, "PreferredMfa": true},
    });
    let req = make_req("AdminSetUserMFAPreference", &body.to_string());
    svc.admin_set_user_mfa_preference(&req).unwrap();
}

#[test]
fn set_user_mfa_preference_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({
        "AccessToken": "bad",
        "SMSMfaSettings": {"Enabled": true}
    });
    let req = make_req("SetUserMFAPreference", &body.to_string());
    assert!(svc.set_user_mfa_preference(&req).is_err());
}

#[test]
fn set_user_mfa_preference_valid_token() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "alice");
    let token = issue_access_token(&state, &pool_id, "alice", "client-id");
    let body = json!({
        "AccessToken": token,
        "SMSMfaSettings": {"Enabled": true, "PreferredMfa": true},
        "SoftwareTokenMfaSettings": {"Enabled": true, "PreferredMfa": false},
    });
    let req = make_req("SetUserMFAPreference", &body.to_string());
    svc.set_user_mfa_preference(&req).unwrap();
}

#[test]
fn associate_software_token_requires_token_or_session() {
    let (svc, _) = make_svc();
    let req = make_req("AssociateSoftwareToken", "{}");
    assert!(svc.associate_software_token(&req).is_err());
}

#[test]
fn associate_software_token_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({"AccessToken": "nope"});
    let req = make_req("AssociateSoftwareToken", &body.to_string());
    assert!(svc.associate_software_token(&req).is_err());
}

#[test]
fn associate_software_token_returns_secret() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "bob");
    let token = issue_access_token(&state, &pool_id, "bob", "client-id");
    let body = json!({"AccessToken": token});
    let req = make_req("AssociateSoftwareToken", &body.to_string());
    let resp = svc.associate_software_token(&req).unwrap();
    let b = resp_json(&resp);
    assert!(!b["SecretCode"].as_str().unwrap().is_empty());
    assert!(!b["Session"].as_str().unwrap().is_empty());
}

#[test]
fn verify_software_token_invalid_code_format() {
    let (svc, _) = make_svc();
    let body = json!({"UserCode": "abcdef", "AccessToken": "t"});
    let req = make_req("VerifySoftwareToken", &body.to_string());
    assert!(svc.verify_software_token(&req).is_err());
}

#[test]
fn verify_software_token_requires_token_or_session() {
    let (svc, _) = make_svc();
    let body = json!({"UserCode": "123456"});
    let req = make_req("VerifySoftwareToken", &body.to_string());
    assert!(svc.verify_software_token(&req).is_err());
}

#[test]
fn verify_software_token_without_associated_secret() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "carl");
    let token = issue_access_token(&state, &pool_id, "carl", "client-id");
    let body = json!({"UserCode": "123456", "AccessToken": token});
    let req = make_req("VerifySoftwareToken", &body.to_string());
    assert!(svc.verify_software_token(&req).is_err());
}

#[test]
fn verify_software_token_after_associate_succeeds() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "dave");
    let token = issue_access_token(&state, &pool_id, "dave", "client-id");
    let body = json!({"AccessToken": token});
    let req = make_req("AssociateSoftwareToken", &body.to_string());
    let assoc = svc.associate_software_token(&req).unwrap();
    // VerifySoftwareToken now validates a real RFC 6238 TOTP against the secret
    // AssociateSoftwareToken handed out, so compute the current code.
    let secret = resp_json(&assoc)["SecretCode"]
        .as_str()
        .unwrap()
        .to_string();
    let code = crate::totp::compute_totp_now(&secret).unwrap();
    let body = json!({"UserCode": code, "AccessToken": token});
    let req = make_req("VerifySoftwareToken", &body.to_string());
    let resp = svc.verify_software_token(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["Status"], "SUCCESS");
}

#[test]
fn get_user_auth_factors_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({"AccessToken": "none"});
    let req = make_req("GetUserAuthFactors", &body.to_string());
    assert!(svc.get_user_auth_factors(&req).is_err());
}

#[test]
fn get_user_auth_factors_returns_factors() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "eve");
    let token = issue_access_token(&state, &pool_id, "eve", "client-id");
    let body = json!({"AccessToken": token});
    let req = make_req("GetUserAuthFactors", &body.to_string());
    let resp = svc.get_user_auth_factors(&req).unwrap();
    let b = resp_json(&resp);
    assert!(b["ConfiguredUserAuthFactors"].is_array());
}

// ── Legacy operations (legacy.rs) coverage ─────────────────────────

fn issue_access_token_for(
    state: &crate::state::SharedCognitoState,
    pool_id: &str,
    username: &str,
    client_id: &str,
) -> String {
    let token = format!("access-{}", uuid::Uuid::new_v4());
    let mut st = state.write();
    let acct = st.get_or_create("123456789012");
    acct.access_tokens.insert(
        token.clone(),
        AccessTokenData {
            user_pool_id: pool_id.to_string(),
            username: username.to_string(),
            client_id: client_id.to_string(),
            issued_at: chrono::Utc::now(),
            expires_at: None,
            auth_context: None,
        },
    );
    token
}

#[test]
fn set_user_settings_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({"AccessToken": "nope", "MFAOptions": []});
    let req = make_req("SetUserSettings", &body.to_string());
    assert!(svc.set_user_settings(&req).is_err());
}

#[test]
fn set_user_settings_valid_token() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "alice");
    let token = issue_access_token_for(&state, &pool_id, "alice", "c1");
    let body = json!({
        "AccessToken": token,
        "MFAOptions": [{"DeliveryMedium": "SMS", "AttributeName": "phone_number"}]
    });
    let req = make_req("SetUserSettings", &body.to_string());
    svc.set_user_settings(&req).unwrap();

    // GetUser must echo the MFA options that were just set, not a hardcoded
    // empty list (bug-hunt 2026-06-24, 1.13).
    let get_req = make_req("GetUser", &json!({ "AccessToken": token }).to_string());
    let resp = svc.get_user(&get_req).unwrap();
    let json: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let opts = json["MFAOptions"].as_array().unwrap();
    assert_eq!(opts.len(), 1);
    assert_eq!(opts[0]["DeliveryMedium"], "SMS");
    assert_eq!(opts[0]["AttributeName"], "phone_number");
}

#[test]
fn admin_link_and_disable_provider_for_user() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "eve");
    let body = json!({
        "UserPoolId": pool_id,
        "DestinationUser": {"ProviderName": "Cognito", "ProviderAttributeValue": "eve"},
        "SourceUser": {
            "ProviderName": "Google",
            "ProviderAttributeName": "Cognito_Subject",
            "ProviderAttributeValue": "google-sub-123"
        }
    });
    let req = make_req("AdminLinkProviderForUser", &body.to_string());
    svc.admin_link_provider_for_user(&req).unwrap();

    let body = json!({
        "UserPoolId": pool_id,
        "User": {"ProviderName": "Google", "ProviderAttributeValue": "google-sub-123"}
    });
    let req = make_req("AdminDisableProviderForUser", &body.to_string());
    svc.admin_disable_provider_for_user(&req).unwrap();
}

#[test]
fn admin_link_provider_pool_not_found() {
    let (svc, _) = make_svc();
    let body = json!({
        "UserPoolId": "us-east-1_no",
        "DestinationUser": {"ProviderName": "Cognito", "ProviderAttributeValue": "x"},
        "SourceUser": {"ProviderName": "Google", "ProviderAttributeValue": "v"}
    });
    let req = make_req("AdminLinkProviderForUser", &body.to_string());
    assert!(svc.admin_link_provider_for_user(&req).is_err());
}

#[test]
fn admin_link_provider_destination_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "DestinationUser": {"ProviderName": "Cognito", "ProviderAttributeValue": "ghost"},
        "SourceUser": {"ProviderName": "Google", "ProviderAttributeValue": "v"}
    });
    let req = make_req("AdminLinkProviderForUser", &body.to_string());
    assert!(svc.admin_link_provider_for_user(&req).is_err());
}

#[test]
fn admin_disable_provider_user_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "User": {"ProviderName": "Google", "ProviderAttributeValue": "missing"}
    });
    let req = make_req("AdminDisableProviderForUser", &body.to_string());
    assert!(svc.admin_disable_provider_for_user(&req).is_err());
}

#[test]
fn admin_list_user_auth_events_empty() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "alice");
    let body = json!({"UserPoolId": pool_id, "Username": "alice"});
    let req = make_req("AdminListUserAuthEvents", &body.to_string());
    let resp = svc.admin_list_user_auth_events(&req).unwrap();
    let b = resp_json(&resp);
    assert!(b["AuthEvents"].as_array().unwrap().is_empty());
}

#[test]
fn admin_list_user_auth_events_returns_stored() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "alice");
    {
        let mut st = state.write();
        let acct = st.get_or_create("123456789012");
        acct.auth_events.push(AuthEvent {
            event_id: "ev-1".to_string(),
            event_type: "SignIn".to_string(),
            username: "alice".to_string(),
            user_pool_id: pool_id.clone(),
            client_id: None,
            timestamp: chrono::Utc::now(),
            success: true,
            feedback_value: Some("Valid".to_string()),
        });
    }
    let body = json!({"UserPoolId": pool_id, "Username": "alice"});
    let req = make_req("AdminListUserAuthEvents", &body.to_string());
    let resp = svc.admin_list_user_auth_events(&req).unwrap();
    let b = resp_json(&resp);
    let events = b["AuthEvents"].as_array().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["EventResponse"], "Pass");
    assert_eq!(events[0]["EventFeedback"]["FeedbackValue"], "Valid");
}

#[test]
fn admin_list_user_auth_events_user_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "Username": "ghost"});
    let req = make_req("AdminListUserAuthEvents", &body.to_string());
    assert!(svc.admin_list_user_auth_events(&req).is_err());
}

#[test]
fn admin_update_auth_event_feedback_updates_event() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "alice");
    {
        let mut st = state.write();
        let acct = st.get_or_create("123456789012");
        acct.auth_events.push(AuthEvent {
            event_id: "ev-7".to_string(),
            event_type: "SignIn".to_string(),
            username: "alice".to_string(),
            user_pool_id: pool_id.clone(),
            client_id: None,
            timestamp: chrono::Utc::now(),
            success: false,
            feedback_value: None,
        });
    }
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "alice",
        "EventId": "ev-7",
        "FeedbackValue": "Invalid"
    });
    let req = make_req("AdminUpdateAuthEventFeedback", &body.to_string());
    svc.admin_update_auth_event_feedback(&req).unwrap();
    let st = state.read();
    assert_eq!(
        st.default_ref().auth_events[0].feedback_value.as_deref(),
        Some("Invalid")
    );
}

#[test]
fn admin_update_auth_event_feedback_missing_event_id() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "alice2");
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "alice2",
        "EventId": "missing",
        "FeedbackValue": "Invalid"
    });
    let req = make_req("AdminUpdateAuthEventFeedback", &body.to_string());
    assert!(svc.admin_update_auth_event_feedback(&req).is_err());
}

#[test]
fn update_auth_event_feedback_updates_event() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "alice");
    {
        let mut st = state.write();
        let acct = st.get_or_create("123456789012");
        acct.auth_events.push(AuthEvent {
            event_id: "ev-9".to_string(),
            event_type: "SignIn".to_string(),
            username: "alice".to_string(),
            user_pool_id: pool_id.clone(),
            client_id: None,
            timestamp: chrono::Utc::now(),
            success: true,
            feedback_value: None,
        });
    }
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "alice",
        "EventId": "ev-9",
        "FeedbackToken": "ft",
        "FeedbackValue": "Valid"
    });
    let req = make_req("UpdateAuthEventFeedback", &body.to_string());
    svc.update_auth_event_feedback(&req).unwrap();
}

#[test]
fn update_auth_event_feedback_user_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "ghost",
        "EventId": "ev",
        "FeedbackToken": "t",
        "FeedbackValue": "Valid"
    });
    let req = make_req("UpdateAuthEventFeedback", &body.to_string());
    assert!(svc.update_auth_event_feedback(&req).is_err());
}

// ── RespondToAuthChallenge coverage (auth.rs) ─────────────────────

#[test]
fn respond_to_auth_challenge_new_password_flow_completes_user() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "alex");

    let body = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "alex", "PASSWORD": "TempPass1!"}
    });
    let req = make_req("InitiateAuth", &body.to_string());
    let resp = block_on(svc.initiate_auth(&req)).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["ChallengeName"], "NEW_PASSWORD_REQUIRED");
    let session = b["Session"].as_str().unwrap().to_string();

    let body = json!({
        "ClientId": client_id,
        "ChallengeName": "NEW_PASSWORD_REQUIRED",
        "Session": session,
        "ChallengeResponses": {
            "USERNAME": "alex",
            "NEW_PASSWORD": "Permanent1!"
        }
    });
    let req = make_req("RespondToAuthChallenge", &body.to_string());
    let resp = block_on(svc.respond_to_auth_challenge(&req)).unwrap();
    let b = resp_json(&resp);
    assert!(b["AuthenticationResult"]["AccessToken"].as_str().is_some());
}

#[test]
fn respond_to_auth_challenge_unsupported_challenge() {
    let (svc, _) = make_svc();
    let _pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &_pool_id);
    let body = json!({
        "ClientId": client_id,
        "ChallengeName": "UNKNOWN_CHALLENGE",
        "Session": "some-session",
        "ChallengeResponses": {}
    });
    let req = make_req("RespondToAuthChallenge", &body.to_string());
    assert!(block_on(svc.respond_to_auth_challenge(&req)).is_err());
}

#[test]
fn respond_to_auth_challenge_invalid_session() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let body = json!({
        "ClientId": client_id,
        "ChallengeName": "NEW_PASSWORD_REQUIRED",
        "Session": "bogus",
        "ChallengeResponses": {"USERNAME": "u", "NEW_PASSWORD": "Permanent1!"}
    });
    let req = make_req("RespondToAuthChallenge", &body.to_string());
    assert!(block_on(svc.respond_to_auth_challenge(&req)).is_err());
}

#[test]
fn respond_new_password_missing_new_password_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "joy");

    let body = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "joy", "PASSWORD": "TempPass1!"}
    });
    let req = make_req("InitiateAuth", &body.to_string());
    let resp = block_on(svc.initiate_auth(&req)).unwrap();
    let b = resp_json(&resp);
    let session = b["Session"].as_str().unwrap().to_string();

    let body = json!({
        "ClientId": client_id,
        "ChallengeName": "NEW_PASSWORD_REQUIRED",
        "Session": session,
        "ChallengeResponses": {"USERNAME": "joy"}
    });
    let req = make_req("RespondToAuthChallenge", &body.to_string());
    assert!(block_on(svc.respond_to_auth_challenge(&req)).is_err());
}

#[test]
fn admin_respond_to_auth_challenge_missing_challenge_responses() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "ChallengeName": "NEW_PASSWORD_REQUIRED",
        "Session": "s",
    });
    let req = make_req("AdminRespondToAuthChallenge", &body.to_string());
    assert!(block_on(svc.admin_respond_to_auth_challenge(&req)).is_err());
}

// ── Identity provider extra coverage ──────────────────────────────

fn make_idp_request(pool_id: &str, name: &str, ptype: &str) -> AwsRequest {
    let body = json!({
        "UserPoolId": pool_id,
        "ProviderName": name,
        "ProviderType": ptype,
        "ProviderDetails": {"client_id": "cid", "client_secret": "sec"},
        "AttributeMapping": {"email": "email"},
        "IdpIdentifiers": ["id-a", "id-b"]
    });
    make_req("CreateIdentityProvider", &body.to_string())
}

#[test]
fn describe_identity_provider_unknown_provider_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "ProviderName": "ghost"});
    let req = make_req("DescribeIdentityProvider", &body.to_string());
    assert!(svc.describe_identity_provider(&req).is_err());
}

#[test]
fn update_identity_provider_updates_and_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let req = make_idp_request(&pool_id, "Google", "Google");
    svc.create_identity_provider(&req).unwrap();

    let update_body = json!({
        "UserPoolId": pool_id,
        "ProviderName": "Google",
        "ProviderDetails": {"client_id": "new-cid"},
        "AttributeMapping": {"sub": "sub"},
        "IdpIdentifiers": ["new-id"]
    });
    let req = make_req("UpdateIdentityProvider", &update_body.to_string());
    svc.update_identity_provider(&req).unwrap();

    let miss_body = json!({"UserPoolId": pool_id, "ProviderName": "missing"});
    let req = make_req("UpdateIdentityProvider", &miss_body.to_string());
    assert!(svc.update_identity_provider(&req).is_err());
}

#[test]
fn delete_identity_provider_unknown_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "ProviderName": "ghost"});
    let req = make_req("DeleteIdentityProvider", &body.to_string());
    assert!(svc.delete_identity_provider(&req).is_err());
}

#[test]
fn list_identity_providers_paginates() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    for (idx, ptype) in ["Google", "Facebook", "SAML"].iter().enumerate() {
        let req = make_idp_request(&pool_id, &format!("p{idx}"), ptype);
        svc.create_identity_provider(&req).unwrap();
    }
    let body = json!({"UserPoolId": pool_id, "MaxResults": 2});
    let req = make_req("ListIdentityProviders", &body.to_string());
    let resp = svc.list_identity_providers(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["Providers"].as_array().unwrap().len(), 2);
    assert!(b["NextToken"].is_string());
}

#[test]
fn get_identity_provider_by_identifier_hits_and_misses() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let req = make_idp_request(&pool_id, "Google", "Google");
    svc.create_identity_provider(&req).unwrap();

    let body = json!({"UserPoolId": pool_id, "IdpIdentifier": "id-a"});
    let req = make_req("GetIdentityProviderByIdentifier", &body.to_string());
    let resp = svc.get_identity_provider_by_identifier(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["IdentityProvider"]["ProviderName"], "Google");

    let body = json!({"UserPoolId": pool_id, "IdpIdentifier": "missing"});
    let req = make_req("GetIdentityProviderByIdentifier", &body.to_string());
    assert!(svc.get_identity_provider_by_identifier(&req).is_err());
}

// ── users.rs extra coverage ──────────────────────────────────────

fn issue_at_for_users(
    state: &crate::state::SharedCognitoState,
    pool_id: &str,
    username: &str,
    client_id: &str,
) -> String {
    let token = format!("access-{}", uuid::Uuid::new_v4());
    let mut st = state.write();
    let acct = st.get_or_create("123456789012");
    acct.access_tokens.insert(
        token.clone(),
        AccessTokenData {
            user_pool_id: pool_id.to_string(),
            username: username.to_string(),
            client_id: client_id.to_string(),
            issued_at: chrono::Utc::now(),
            expires_at: None,
            auth_context: None,
        },
    );
    token
}

#[test]
fn resend_confirmation_code_unknown_client_errors() {
    let (svc, _) = make_svc();
    let body = json!({"ClientId": "ghost", "Username": "u"});
    let req = make_req("ResendConfirmationCode", &body.to_string());
    assert!(block_on(svc.resend_confirmation_code(&req)).is_err());
}

#[test]
fn resend_confirmation_code_unknown_user_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let body = json!({"ClientId": client_id, "Username": "ghost"});
    let req = make_req("ResendConfirmationCode", &body.to_string());
    assert!(block_on(svc.resend_confirmation_code(&req)).is_err());
}

#[test]
fn resend_confirmation_code_returns_masked_email() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "steve");
    let body = json!({"ClientId": client_id, "Username": "steve"});
    let req = make_req("ResendConfirmationCode", &body.to_string());
    let resp = block_on(svc.resend_confirmation_code(&req)).unwrap();
    let b = resp_json(&resp);
    let dest = b["CodeDeliveryDetails"]["Destination"].as_str().unwrap();
    assert!(dest.contains("***"));
    assert!(dest.contains("@example.com"));
}

#[test]
fn get_user_attribute_verification_code_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({"AccessToken": "bad", "AttributeName": "email"});
    let req = make_req("GetUserAttributeVerificationCode", &body.to_string());
    assert!(block_on(svc.get_user_attribute_verification_code(&req)).is_err());
}

#[test]
fn get_user_attribute_verification_code_email_path() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "kim");
    let token = issue_at_for_users(&state, &pool_id, "kim", "c");

    let body = json!({"AccessToken": token, "AttributeName": "email"});
    let req = make_req("GetUserAttributeVerificationCode", &body.to_string());
    let resp = block_on(svc.get_user_attribute_verification_code(&req)).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["CodeDeliveryDetails"]["DeliveryMedium"], "EMAIL");
}

#[test]
fn get_user_attribute_verification_code_phone_path() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "lee");

    {
        let mut st = state.write();
        let acct = st.get_or_create("123456789012");
        let user = acct
            .users
            .get_mut(&pool_id)
            .unwrap()
            .get_mut("lee")
            .unwrap();
        user.attributes.push(crate::state::UserAttribute {
            name: "phone_number".to_string(),
            value: "+15551234567".to_string(),
        });
    }

    let token = issue_at_for_users(&state, &pool_id, "lee", "c");
    let body = json!({"AccessToken": token, "AttributeName": "phone_number"});
    let req = make_req("GetUserAttributeVerificationCode", &body.to_string());
    let resp = block_on(svc.get_user_attribute_verification_code(&req)).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["CodeDeliveryDetails"]["DeliveryMedium"], "SMS");
    let dest = b["CodeDeliveryDetails"]["Destination"].as_str().unwrap();
    assert!(dest.contains("***"));
}

#[test]
fn verify_user_attribute_no_code_set() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "meg");
    let token = issue_at_for_users(&state, &pool_id, "meg", "c");

    let body = json!({"AccessToken": token, "AttributeName": "email", "Code": "123456"});
    let req = make_req("VerifyUserAttribute", &body.to_string());
    assert!(svc.verify_user_attribute(&req).is_err());
}

#[test]
fn verify_user_attribute_wrong_code() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "nin");
    let token = issue_at_for_users(&state, &pool_id, "nin", "c");

    let body = json!({"AccessToken": token, "AttributeName": "email"});
    let req = make_req("GetUserAttributeVerificationCode", &body.to_string());
    block_on(svc.get_user_attribute_verification_code(&req)).unwrap();

    let body = json!({"AccessToken": token, "AttributeName": "email", "Code": "000000"});
    let req = make_req("VerifyUserAttribute", &body.to_string());
    assert!(svc.verify_user_attribute(&req).is_err());
}

// ── User pool custom attributes + client secrets ───────────────────

#[test]
fn add_custom_attributes_adds_with_prefix() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "CustomAttributes": [
            {"Name": "tier", "AttributeDataType": "String"},
            {"Name": "custom:ready", "AttributeDataType": "Boolean"}
        ]
    });
    let req = make_req("AddCustomAttributes", &body.to_string());
    svc.add_custom_attributes(&req).unwrap();

    let req = make_req(
        "DescribeUserPool",
        &json!({"UserPoolId": pool_id}).to_string(),
    );
    let resp = svc.describe_user_pool(&req).unwrap();
    let b = resp_json(&resp);
    let schema = b["UserPool"]["SchemaAttributes"].as_array().unwrap();
    assert!(schema.iter().any(|s| s["Name"] == "custom:tier"));
    assert!(schema.iter().any(|s| s["Name"] == "custom:ready"));
}

#[test]
fn add_custom_attributes_missing_array_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id});
    let req = make_req("AddCustomAttributes", &body.to_string());
    assert!(svc.add_custom_attributes(&req).is_err());
}

#[test]
fn add_custom_attributes_unknown_pool_errors() {
    let (svc, _) = make_svc();
    let body = json!({"UserPoolId": "us-east-1_no", "CustomAttributes": []});
    let req = make_req("AddCustomAttributes", &body.to_string());
    assert!(svc.add_custom_attributes(&req).is_err());
}

#[test]
fn user_pool_client_secret_crud() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, _) = create_m2m_client(&svc, &pool_id, &[]);

    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "ClientSecret": "super_secret_0123456789abcdef"
    });
    let req = make_req("AddUserPoolClientSecret", &body.to_string());
    let resp = svc.add_user_pool_client_secret(&req).unwrap();
    let b = resp_json(&resp);
    let secret_id = b["ClientSecretDescriptor"]["ClientSecretId"]
        .as_str()
        .unwrap()
        .to_string();
    // A caller-supplied secret is never echoed back.
    assert!(b["ClientSecretDescriptor"]
        .get("ClientSecretValue")
        .is_none());
    assert!(b["ClientSecretDescriptor"]["ClientSecretCreateDate"].is_f64());

    assert_eq!(list_client_secrets(&svc, &pool_id, &client_id).len(), 2);

    delete_client_secret(&svc, &pool_id, &client_id, &secret_id).unwrap();
    let listed = list_client_secrets(&svc, &pool_id, &client_id);
    assert_eq!(listed.len(), 1);
    assert_ne!(listed[0]["ClientSecretId"], secret_id.as_str());
}

/// `ListUserPoolClientSecrets` entries for `client_id`.
fn list_client_secrets(svc: &CognitoService, pool_id: &str, client_id: &str) -> Vec<Value> {
    let body = json!({"UserPoolId": pool_id, "ClientId": client_id});
    let req = make_req("ListUserPoolClientSecrets", &body.to_string());
    let b = resp_json(&svc.list_user_pool_client_secrets(&req).unwrap());
    b["ClientSecrets"].as_array().unwrap().clone()
}

/// The primary is a first-class member of the secret set: it lists first,
/// with an id whose epoch matches its create date, and no value is ever
/// listed.
#[test]
fn list_client_secrets_includes_primary_first_without_values() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, _) = create_m2m_client(&svc, &pool_id, &[]);
    let listed = list_client_secrets(&svc, &pool_id, &client_id);
    assert_eq!(listed.len(), 1);
    let primary_id = listed[0]["ClientSecretId"].as_str().unwrap().to_string();

    let (added_id, _) = add_client_secret(&svc, &pool_id, &client_id);
    let listed = list_client_secrets(&svc, &pool_id, &client_id);
    let ids: Vec<&str> = listed
        .iter()
        .map(|e| e["ClientSecretId"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [primary_id.as_str(), added_id.as_str()]);
    for entry in &listed {
        assert!(entry.get("ClientSecretValue").is_none(), "{entry}");
        let id = entry["ClientSecretId"].as_str().unwrap();
        let epoch: i64 = id
            .strip_prefix(&format!("{client_id}--"))
            .unwrap()
            .parse()
            .unwrap();
        let date = entry["ClientSecretCreateDate"].as_f64().unwrap();
        assert_eq!(date, epoch as f64, "{entry}");
    }
}

#[test]
fn add_client_secret_caps_the_set_at_two() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, _) = create_m2m_client(&svc, &pool_id, &[]);
    add_client_secret(&svc, &pool_id, &client_id);
    let body = json!({"UserPoolId": pool_id, "ClientId": client_id});
    let err = expect_err(
        svc.add_user_pool_client_secret(&make_req("AddUserPoolClientSecret", &body.to_string())),
    );
    assert_eq!(err.code(), "LimitExceededException");
    assert_eq!(list_client_secrets(&svc, &pool_id, &client_id).len(), 2);
}

/// Deleting the primary promotes the remaining secret, so
/// DescribeUserPoolClient keeps reporting a valid ClientSecret, and the old
/// primary stops authenticating.
#[test]
fn delete_primary_client_secret_promotes_the_added_one() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, primary) = create_m2m_client(&svc, &pool_id, &[]);
    let primary_id = list_client_secrets(&svc, &pool_id, &client_id)[0]["ClientSecretId"]
        .as_str()
        .unwrap()
        .to_string();
    let (added_id, added) = add_client_secret(&svc, &pool_id, &client_id);

    delete_client_secret(&svc, &pool_id, &client_id, &primary_id).unwrap();

    let listed = list_client_secrets(&svc, &pool_id, &client_id);
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["ClientSecretId"], added_id.as_str());
    let body = json!({"UserPoolId": pool_id, "ClientId": client_id});
    let b = resp_json(
        &svc.describe_user_pool_client(&make_req("DescribeUserPoolClient", &body.to_string()))
            .unwrap(),
    );
    assert_eq!(b["UserPoolClient"]["ClientSecret"], added.as_str());

    let client_token = |secret: &str| {
        let body = json!({ "ClientId": client_id, "Secret": secret });
        block_on(svc.get_client_token(&make_req("GetClientToken", &body.to_string())))
    };
    client_token(&added).unwrap();
    assert_eq!(
        expect_err(client_token(&primary)).code(),
        "NotAuthorizedException"
    );
    // The deleted primary's id is gone for good.
    let err = expect_err(delete_client_secret(
        &svc,
        &pool_id,
        &client_id,
        &primary_id,
    ));
    assert_eq!(err.code(), "ResourceNotFoundException");
}

#[test]
fn delete_last_client_secret_is_rejected() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, primary) = create_m2m_client(&svc, &pool_id, &[]);
    let primary_id = list_client_secrets(&svc, &pool_id, &client_id)[0]["ClientSecretId"]
        .as_str()
        .unwrap()
        .to_string();
    let err = expect_err(delete_client_secret(
        &svc,
        &pool_id,
        &client_id,
        &primary_id,
    ));
    assert_eq!(err.code(), "InvalidParameterException");

    // After rotating, the survivor is the last one and is protected too.
    let (added_id, _) = add_client_secret(&svc, &pool_id, &client_id);
    delete_client_secret(&svc, &pool_id, &client_id, &added_id).unwrap();
    let err = expect_err(delete_client_secret(
        &svc,
        &pool_id,
        &client_id,
        &primary_id,
    ));
    assert_eq!(err.code(), "InvalidParameterException");
    let body = json!({ "ClientId": client_id, "Secret": primary });
    block_on(svc.get_client_token(&make_req("GetClientToken", &body.to_string()))).unwrap();
}

/// Adding or deleting a secret modifies the client, so its
/// LastModifiedDate moves forward.
#[test]
fn client_secret_add_and_delete_bump_last_modified_date() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, _) = create_m2m_client(&svc, &pool_id, &[]);
    let backdate = || {
        let old = chrono::Utc::now() - chrono::Duration::days(1);
        state
            .write()
            .get_or_create("123456789012")
            .user_pool_clients
            .get_mut(&client_id)
            .unwrap()
            .last_modified_date = old;
        old.timestamp() as f64
    };
    let last_modified = || {
        let body = json!({"UserPoolId": pool_id, "ClientId": client_id});
        resp_json(
            &svc.describe_user_pool_client(&make_req("DescribeUserPoolClient", &body.to_string()))
                .unwrap(),
        )["UserPoolClient"]["LastModifiedDate"]
            .as_f64()
            .unwrap()
    };

    let old = backdate();
    let (added_id, _) = add_client_secret(&svc, &pool_id, &client_id);
    assert!(last_modified() > old, "add did not bump LastModifiedDate");

    let old = backdate();
    delete_client_secret(&svc, &pool_id, &client_id, &added_id).unwrap();
    assert!(
        last_modified() > old,
        "delete did not bump LastModifiedDate"
    );
}

/// A delete and re-add in the same instant never reuses an id, and each id
/// stays consistent with its create date.
#[test]
fn client_secret_ids_are_never_reused() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, _) = create_m2m_client(&svc, &pool_id, &[]);
    let mut seen = std::collections::HashSet::new();
    seen.insert(
        list_client_secrets(&svc, &pool_id, &client_id)[0]["ClientSecretId"]
            .as_str()
            .unwrap()
            .to_string(),
    );
    for _ in 0..20 {
        let (id, _) = add_client_secret(&svc, &pool_id, &client_id);
        assert!(seen.insert(id.clone()), "id {id} reused");
        delete_client_secret(&svc, &pool_id, &client_id, &id).unwrap();
    }

    // Same `now` for every issue: still strictly increasing.
    let mut accounts = state.write();
    let client = accounts
        .get_or_create("123456789012")
        .user_pool_clients
        .get_mut(&client_id)
        .unwrap();
    let now = chrono::Utc::now() - chrono::Duration::seconds(5);
    let a = client.issue_secret_meta(now);
    let b = client.issue_secret_meta(now);
    assert_ne!(a.client_secret_id, b.client_secret_id);
    assert!(b.client_secret_create_date > a.client_secret_create_date);
    assert_eq!(
        b.client_secret_id,
        format!("{client_id}--{}", b.client_secret_create_date.timestamp())
    );
}

/// A client persisted before the primary had an id loads with a
/// deterministic id derived from the client's creation date, lists it, and
/// rotates normally.
#[test]
fn legacy_client_without_primary_secret_id_loads_and_rotates() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, primary) = create_m2m_client(&svc, &pool_id, &[]);
    let creation_secs = {
        let mut accounts = state.write();
        let clients = &mut accounts.get_or_create("123456789012").user_pool_clients;
        let mut legacy = serde_json::to_value(&clients[&client_id]).unwrap();
        let obj = legacy.as_object_mut().unwrap();
        obj.remove("primary_secret");
        obj.remove("last_secret_epoch_secs");
        let loaded: crate::state::UserPoolClient = serde_json::from_value(legacy).unwrap();
        assert!(loaded.primary_secret.is_none());
        let secs = loaded.creation_date.timestamp();
        clients.insert(client_id.clone(), loaded);
        secs
    };

    let derived = format!("{client_id}--{creation_secs}");
    let listed = list_client_secrets(&svc, &pool_id, &client_id);
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["ClientSecretId"], derived.as_str());
    // Deterministic across reads.
    assert_eq!(
        list_client_secrets(&svc, &pool_id, &client_id)[0]["ClientSecretId"],
        derived.as_str()
    );

    let (added_id, added) = add_client_secret(&svc, &pool_id, &client_id);
    assert_ne!(added_id, derived);
    delete_client_secret(&svc, &pool_id, &client_id, &derived).unwrap();
    let body = json!({"UserPoolId": pool_id, "ClientId": client_id});
    let b = resp_json(
        &svc.describe_user_pool_client(&make_req("DescribeUserPoolClient", &body.to_string()))
            .unwrap(),
    );
    assert_eq!(b["UserPoolClient"]["ClientSecret"], added.as_str());
    assert_ne!(added, primary);
}

/// Add a secret to `client_id` and return its (id, value).
fn add_client_secret(svc: &CognitoService, pool_id: &str, client_id: &str) -> (String, String) {
    let body = json!({"UserPoolId": pool_id, "ClientId": client_id});
    let req = make_req("AddUserPoolClientSecret", &body.to_string());
    let b = resp_json(&svc.add_user_pool_client_secret(&req).unwrap());
    let d = &b["ClientSecretDescriptor"];
    (
        d["ClientSecretId"].as_str().unwrap().to_string(),
        d["ClientSecretValue"].as_str().unwrap().to_string(),
    )
}

fn delete_client_secret(
    svc: &CognitoService,
    pool_id: &str,
    client_id: &str,
    secret_id: &str,
) -> Result<AwsResponse, AwsServiceError> {
    let body = json!({"UserPoolId": pool_id, "ClientId": client_id, "ClientSecretId": secret_id});
    svc.delete_user_pool_client_secret(&make_req("DeleteUserPoolClientSecret", &body.to_string()))
}

/// A secret added for rotation authenticates SECRET_HASH flows (SignUp,
/// InitiateAuth, AdminInitiateAuth) alongside the primary, and stops working
/// once deleted.
#[test]
fn added_client_secret_authenticates_secret_hash_until_deleted() {
    let (svc, pool_id) = setup_svc_with_pool();
    let body = json!({
        "UserPoolId": pool_id,
        "ClientName": "rotating",
        "GenerateSecret": true,
        "ExplicitAuthFlows": ["ALLOW_USER_PASSWORD_AUTH", "ALLOW_ADMIN_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
    });
    let rb = resp_json(
        &svc.create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
            .unwrap(),
    );
    let client_id = rb["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();
    let primary = rb["UserPoolClient"]["ClientSecret"]
        .as_str()
        .unwrap()
        .to_string();
    let (added_id, added) = add_client_secret(&svc, &pool_id, &client_id);

    let su = json!({
        "ClientId": client_id, "Username": "u1", "Password": "P@ssw0rd!",
        "SecretHash": crate::service::compute_secret_hash("u1", &client_id, &added),
    });
    block_on(svc.sign_up(&make_req("SignUp", &su.to_string()))).unwrap();
    svc.admin_set_user_password(&make_req(
        "AdminSetUserPassword",
        &json!({"UserPoolId": pool_id, "Username": "u1", "Password": "P@ssw0rd!", "Permanent": true})
            .to_string(),
    ))
    .unwrap();

    let initiate = |secret: &str| {
        let ia = json!({
            "ClientId": client_id,
            "AuthFlow": "USER_PASSWORD_AUTH",
            "AuthParameters": {
                "USERNAME": "u1", "PASSWORD": "P@ssw0rd!",
                "SECRET_HASH": crate::service::compute_secret_hash("u1", &client_id, secret),
            },
        });
        block_on(svc.initiate_auth(&make_req("InitiateAuth", &ia.to_string())))
    };
    let admin_initiate = |secret: &str| {
        let ia = json!({
            "UserPoolId": pool_id,
            "ClientId": client_id,
            "AuthFlow": "ADMIN_USER_PASSWORD_AUTH",
            "AuthParameters": {
                "USERNAME": "u1", "PASSWORD": "P@ssw0rd!",
                "SECRET_HASH": crate::service::compute_secret_hash("u1", &client_id, secret),
            },
        });
        block_on(svc.admin_initiate_auth(&make_req("AdminInitiateAuth", &ia.to_string())))
    };

    // Both secrets are valid while both are active.
    initiate(&primary).unwrap();
    initiate(&added).unwrap();
    admin_initiate(&added).unwrap();

    delete_client_secret(&svc, &pool_id, &client_id, &added_id).unwrap();
    let err = expect_err(initiate(&added));
    assert_eq!(err.code(), "NotAuthorizedException");
    let err = expect_err(admin_initiate(&added));
    assert_eq!(err.code(), "NotAuthorizedException");
    initiate(&primary).unwrap();
}

/// Invokes one operation with a request body.
type OpCall<'a> = dyn Fn(&Value) -> Result<AwsResponse, AwsServiceError> + 'a;

/// Run the code-delivery flows a user goes through after SignUp:
/// ResendConfirmationCode, ConfirmSignUp, ForgotPassword and
/// ConfirmForgotPassword. For each, `check` gets the op name and the request
/// body without a SecretHash, and must make the call succeed.
fn run_confirmation_flows(
    svc: &CognitoService,
    state: &crate::state::SharedCognitoState,
    pool_id: &str,
    client_id: &str,
    username: &str,
    check: &dyn Fn(&str, &Value, &OpCall),
) {
    let code = || {
        state.read().default_ref().users[pool_id][username]
            .confirmation_code
            .clone()
            .unwrap()
    };
    let base = json!({"ClientId": client_id, "Username": username});
    check("ResendConfirmationCode", &base, &|b| {
        block_on(svc.resend_confirmation_code(&make_req("ResendConfirmationCode", &b.to_string())))
    });
    let mut body = base.clone();
    body["ConfirmationCode"] = json!(code());
    check("ConfirmSignUp", &body, &|b| {
        block_on(svc.confirm_sign_up(&make_req("ConfirmSignUp", &b.to_string())))
    });
    check("ForgotPassword", &base, &|b| {
        block_on(svc.forgot_password(&make_req("ForgotPassword", &b.to_string())))
    });
    let mut body = base.clone();
    body["ConfirmationCode"] = json!(code());
    body["Password"] = json!("N3wP@ssw0rd!");
    check("ConfirmForgotPassword", &body, &|b| {
        svc.confirm_forgot_password(&make_req("ConfirmForgotPassword", &b.to_string()))
    });
}

/// ConfirmSignUp, ForgotPassword, ConfirmForgotPassword and
/// ResendConfirmationCode demand a valid SecretHash from a confidential
/// client (any of its active secrets), and nothing from a public one.
#[test]
fn confirmation_flows_enforce_secret_hash() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, _) = create_m2m_client(&svc, &pool_id, &[]);
    let (_, added) = add_client_secret(&svc, &pool_id, &client_id);
    let sign_up = |client_id: &str, username: &str, hash: Option<String>| {
        let mut su = json!({
            "ClientId": client_id, "Username": username, "Password": "P@ssw0rd!",
            "UserAttributes": [{"Name": "email", "Value": format!("{username}@example.com")}],
        });
        if let Some(hash) = hash {
            su["SecretHash"] = json!(hash);
        }
        block_on(svc.sign_up(&make_req("SignUp", &su.to_string()))).unwrap();
    };
    sign_up(
        &client_id,
        "u1",
        Some(crate::service::compute_secret_hash(
            "u1", &client_id, &added,
        )),
    );

    run_confirmation_flows(
        &svc,
        &state,
        &pool_id,
        &client_id,
        "u1",
        &|op, body, call| {
            let err = expect_err(call(body));
            assert_eq!(
                err.code(),
                "NotAuthorizedException",
                "{op} without SecretHash"
            );
            let mut wrong = body.clone();
            wrong["SecretHash"] = json!("definitely-wrong");
            let err = expect_err(call(&wrong));
            assert_eq!(
                err.code(),
                "NotAuthorizedException",
                "{op} with a wrong SecretHash"
            );
            let mut ok = body.clone();
            ok["SecretHash"] = json!(crate::service::compute_secret_hash(
                "u1", &client_id, &added
            ));
            call(&ok).unwrap_or_else(|e| panic!("{op} with the added secret: {e:?}"));
        },
    );

    // A public client sends no SecretHash.
    let public = create_client(&svc, &pool_id);
    sign_up(&public, "u2", None);
    run_confirmation_flows(&svc, &state, &pool_id, &public, "u2", &|op, body, call| {
        call(body).unwrap_or_else(|e| panic!("{op} on a public client: {e:?}"));
    });
}

/// GetClientToken and the OAuth `/token` + `/revoke` endpoints accept a
/// secret added for rotation, and reject it once deleted.
#[test]
fn added_client_secret_authenticates_oauth_client_until_deleted() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, primary) = create_m2m_client(&svc, &pool_id, &["api/read"]);
    let (added_id, added) = add_client_secret(&svc, &pool_id, &client_id);

    let client_token = |secret: &str| {
        let body = json!({ "ClientId": client_id, "Secret": secret });
        block_on(svc.get_client_token(&make_req("GetClientToken", &body.to_string())))
    };
    let oauth_token = |basic: Option<(&str, &str)>, form_secret: Option<&str>| {
        let mut params = std::collections::BTreeMap::new();
        params.insert("grant_type".to_string(), "client_credentials".to_string());
        if let Some(secret) = form_secret {
            params.insert("client_id".to_string(), client_id.clone());
            params.insert("client_secret".to_string(), secret.to_string());
        }
        block_on(handle_oauth2_token(
            &state,
            &params,
            basic,
            "us-east-1",
            None,
        ))
    };
    let revoke = |secret: &str| {
        let mut params = std::collections::BTreeMap::new();
        params.insert("token".to_string(), "unknown-token".to_string());
        params.insert("client_id".to_string(), client_id.clone());
        params.insert("client_secret".to_string(), secret.to_string());
        handle_oauth2_revoke(&state, &params, None)
    };

    client_token(&primary).unwrap();
    client_token(&added).unwrap();
    oauth_token(Some((&client_id, &added)), None).unwrap();
    oauth_token(None, Some(&added)).unwrap();
    oauth_token(None, Some(&primary)).unwrap();
    revoke(&added).unwrap();

    delete_client_secret(&svc, &pool_id, &client_id, &added_id).unwrap();
    assert_eq!(
        expect_err(client_token(&added)).code(),
        "NotAuthorizedException"
    );
    assert!(matches!(
        oauth_token(Some((&client_id, &added)), None),
        Err(OAuthTokenError::InvalidClient)
    ));
    assert!(matches!(
        oauth_token(None, Some(&added)),
        Err(OAuthTokenError::InvalidClient)
    ));
    assert!(matches!(
        revoke(&added),
        Err(OAuthRevokeError::InvalidClient)
    ));
    client_token(&primary).unwrap();
    oauth_token(None, Some(&primary)).unwrap();
}

#[test]
fn add_user_pool_client_secret_generates_secret_when_missing() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, _) = create_m2m_client(&svc, &pool_id, &[]);
    let body = json!({"UserPoolId": pool_id, "ClientId": client_id});
    let req = make_req("AddUserPoolClientSecret", &body.to_string());
    let resp = svc.add_user_pool_client_secret(&req).unwrap();
    let b = resp_json(&resp);
    assert!(!b["ClientSecretDescriptor"]["ClientSecretValue"]
        .as_str()
        .unwrap()
        .is_empty());
}

#[test]
fn add_user_pool_client_secret_rejects_secret_outside_client_secret_type() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, _) = create_m2m_client(&svc, &pool_id, &[]);
    for secret in ["too_short", "has-a-dash-0123456789abcdef"] {
        let body = json!({
            "UserPoolId": pool_id,
            "ClientId": client_id,
            "ClientSecret": secret
        });
        let req = make_req("AddUserPoolClientSecret", &body.to_string());
        let err = match svc.add_user_pool_client_secret(&req) {
            Ok(_) => panic!("{secret} must be rejected"),
            Err(err) => err,
        };
        assert_eq!(err.code(), "InvalidParameterException");
        assert!(!err.message().contains(secret));
    }
    // Only the primary remains.
    assert_eq!(list_client_secrets(&svc, &pool_id, &client_id).len(), 1);
}

#[test]
fn add_user_pool_client_secret_unknown_client_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": "missing-client"
    });
    let req = make_req("AddUserPoolClientSecret", &body.to_string());
    assert!(svc.add_user_pool_client_secret(&req).is_err());
}

#[test]
fn delete_user_pool_client_secret_unknown_secret_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "ClientSecretId": "nope"
    });
    let req = make_req("DeleteUserPoolClientSecret", &body.to_string());
    assert!(svc.delete_user_pool_client_secret(&req).is_err());
}

#[test]
fn list_user_pool_client_secrets_unknown_client_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "ClientId": "nope"});
    let req = make_req("ListUserPoolClientSecrets", &body.to_string());
    assert!(svc.list_user_pool_client_secrets(&req).is_err());
}

// ── misc.rs additional coverage (refresh tokens, revoke) ─────────

#[test]
fn revoke_token_unknown_client_errors() {
    let (svc, _) = make_svc();
    let body = json!({"Token": "t", "ClientId": "nope"});
    let req = make_req("RevokeToken", &body.to_string());
    assert!(svc.revoke_token(&req).is_err());
}

#[test]
fn revoke_token_removes_refresh_token() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let token = "rt-abc".to_string();
    {
        let mut st = state.write();
        let acct = st.get_or_create("123456789012");
        acct.refresh_tokens.insert(
            token.clone(),
            crate::state::RefreshTokenData {
                user_pool_id: pool_id.clone(),
                username: "alice".to_string(),
                client_id: client_id.clone(),
                issued_at: chrono::Utc::now(),
                auth_context: None,
            },
        );
    }
    let body = json!({"Token": token, "ClientId": client_id});
    let req = make_req("RevokeToken", &body.to_string());
    svc.revoke_token(&req).unwrap();
    assert!(!state
        .read()
        .default_ref()
        .refresh_tokens
        .contains_key(&token));
}

fn seed_refresh_token(
    state: &crate::state::SharedCognitoState,
    pool_id: &str,
    client_id: &str,
    username: &str,
    token: &str,
) {
    let mut st = state.write();
    st.get_or_create("123456789012").refresh_tokens.insert(
        token.to_string(),
        crate::state::RefreshTokenData {
            user_pool_id: pool_id.to_string(),
            username: username.to_string(),
            client_id: client_id.to_string(),
            issued_at: chrono::Utc::now(),
            auth_context: None,
        },
    );
}

#[test]
fn revoke_token_requires_one_of_the_clients_secrets() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, primary) = create_m2m_client(&svc, &pool_id, &[]);
    let (_, added) = add_client_secret(&svc, &pool_id, &client_id);
    let has_token = |token: &str| {
        state
            .read()
            .default_ref()
            .refresh_tokens
            .contains_key(token)
    };
    let revoke = |token: &str, secret: Option<&str>| {
        let mut body = json!({"Token": token, "ClientId": client_id});
        if let Some(secret) = secret {
            body["ClientSecret"] = json!(secret);
        }
        svc.revoke_token(&make_req("RevokeToken", &body.to_string()))
    };
    seed_refresh_token(&state, &pool_id, &client_id, "alice", "rt-1");

    let err = expect_err(revoke("rt-1", None));
    assert_eq!(err.code(), "UnauthorizedException");
    assert_eq!(
        err.message(),
        format!("Client {client_id} is configured for secret but secret was not received")
    );
    let err = expect_err(revoke("rt-1", Some("wrong_secret_0123456789abcdef")));
    assert_eq!(err.code(), "UnauthorizedException");
    assert!(has_token("rt-1"), "a rejected revoke must keep the token");

    revoke("rt-1", Some(&added)).unwrap();
    assert!(!has_token("rt-1"));
    seed_refresh_token(&state, &pool_id, &client_id, "alice", "rt-2");
    revoke("rt-2", Some(&primary)).unwrap();
    assert!(!has_token("rt-2"));

    // A public client needs no secret.
    let public = create_client(&svc, &pool_id);
    seed_refresh_token(&state, &pool_id, &public, "alice", "rt-3");
    let body = json!({"Token": "rt-3", "ClientId": public});
    svc.revoke_token(&make_req("RevokeToken", &body.to_string()))
        .unwrap();
    assert!(!has_token("rt-3"));
}

/// A public client cannot gain a secret: Add is refused and stores nothing.
/// A stray added secret left on a public client by an older snapshot does
/// not make it confidential: no SECRET_HASH or ClientSecret is demanded and
/// the stray secret authenticates nothing.
#[test]
fn public_client_with_added_secret_stays_public() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let body = json!({"UserPoolId": pool_id, "ClientId": client_id});
    let err = expect_err(
        svc.add_user_pool_client_secret(&make_req("AddUserPoolClientSecret", &body.to_string())),
    );
    assert_eq!(err.code(), "InvalidParameterException");
    assert!(list_client_secrets(&svc, &pool_id, &client_id).is_empty());

    let added = "stray_secret_0123456789abcdef".to_string();
    {
        let mut accounts = state.write();
        let client = accounts
            .get_or_create("123456789012")
            .user_pool_clients
            .get_mut(&client_id)
            .unwrap();
        client
            .client_secrets
            .push(crate::state::ClientSecretDescriptor {
                client_secret_id: format!("{client_id}--1"),
                client_secret_value: added.clone(),
                client_secret_create_date: chrono::Utc::now(),
            });
        assert!(!client.is_confidential());
        assert!(!client.secret_matches(&added));
        assert_eq!(client.secret_values().count(), 0);
    }
    // The stray secret is invisible to List, and so not found by Delete.
    assert!(list_client_secrets(&svc, &pool_id, &client_id).is_empty());
    let err = expect_err(delete_client_secret(
        &svc,
        &pool_id,
        &client_id,
        &format!("{client_id}--1"),
    ));
    assert_eq!(err.code(), "ResourceNotFoundException");

    let su = json!({"ClientId": client_id, "Username": "pub", "Password": "P@ssw0rd!"});
    block_on(svc.sign_up(&make_req("SignUp", &su.to_string()))).unwrap();

    seed_refresh_token(&state, &pool_id, &client_id, "pub", "rt-pub");
    let body = json!({"Token": "rt-pub", "ClientId": client_id});
    svc.revoke_token(&make_req("RevokeToken", &body.to_string()))
        .unwrap();

    let body = json!({ "ClientId": client_id, "Secret": added });
    let err = expect_err(block_on(
        svc.get_client_token(&make_req("GetClientToken", &body.to_string())),
    ));
    assert_eq!(err.code(), "NotAuthorizedException");
}

#[test]
fn client_secret_ops_reject_a_client_of_another_pool() {
    let (svc, _) = make_svc();
    let pool_a = create_pool(&svc);
    let pool_b = create_pool(&svc);
    let (client_id, _) = create_m2m_client(&svc, &pool_a, &[]);
    let (secret_id, _) = add_client_secret(&svc, &pool_a, &client_id);

    let body = json!({"UserPoolId": pool_b, "ClientId": client_id});
    let err = expect_err(
        svc.add_user_pool_client_secret(&make_req("AddUserPoolClientSecret", &body.to_string())),
    );
    assert_eq!(err.code(), "ResourceNotFoundException");
    let err =
        expect_err(svc.list_user_pool_client_secrets(&make_req(
            "ListUserPoolClientSecrets",
            &body.to_string(),
        )));
    assert_eq!(err.code(), "ResourceNotFoundException");
    let err = expect_err(delete_client_secret(&svc, &pool_b, &client_id, &secret_id));
    assert_eq!(err.code(), "ResourceNotFoundException");
    // The secret survived the cross-pool delete.
    delete_client_secret(&svc, &pool_a, &client_id, &secret_id).unwrap();
}

#[test]
fn revoke_token_rejects_another_clients_token_and_drops_derived_access_tokens() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let owner = create_client(&svc, &pool_id);
    let other = create_client(&svc, &pool_id);
    seed_refresh_token(&state, &pool_id, &owner, "alice", "rt-own");
    {
        let mut st = state.write();
        st.get_or_create("123456789012").access_tokens.insert(
            "at-own".to_string(),
            crate::state::AccessTokenData {
                user_pool_id: pool_id.clone(),
                username: "alice".to_string(),
                client_id: owner.clone(),
                issued_at: chrono::Utc::now(),
                expires_at: None,
                auth_context: None,
            },
        );
    }
    let revoke = |client_id: &str| {
        let body = json!({"Token": "rt-own", "ClientId": client_id});
        svc.revoke_token(&make_req("RevokeToken", &body.to_string()))
    };

    let err = expect_err(revoke(&other));
    assert_eq!(err.code(), "UnauthorizedException");
    assert!(state
        .read()
        .default_ref()
        .refresh_tokens
        .contains_key("rt-own"));

    revoke(&owner).unwrap();
    let accounts = state.read();
    let acct = accounts.default_ref();
    assert!(!acct.refresh_tokens.contains_key("rt-own"));
    assert!(
        !acct.access_tokens.contains_key("at-own"),
        "access tokens issued from the refresh token are revoked with it"
    );
}

/// RevokeToken only revokes refresh tokens: an access token passed as
/// `Token` is left alone, as is an unknown token.
#[test]
fn revoke_token_ignores_tokens_that_are_not_refresh_tokens() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    {
        let mut st = state.write();
        st.get_or_create("123456789012").access_tokens.insert(
            "at-only".to_string(),
            crate::state::AccessTokenData {
                user_pool_id: pool_id.clone(),
                username: "alice".to_string(),
                client_id: client_id.clone(),
                issued_at: chrono::Utc::now(),
                expires_at: None,
                auth_context: None,
            },
        );
    }
    for token in ["at-only", "no-such-token"] {
        let body = json!({"Token": token, "ClientId": client_id});
        svc.revoke_token(&make_req("RevokeToken", &body.to_string()))
            .unwrap();
    }
    assert!(state
        .read()
        .default_ref()
        .access_tokens
        .contains_key("at-only"));
}

#[test]
fn revoke_token_honors_disabled_token_revocation() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "ClientName": "no-revoke",
        "EnableTokenRevocation": false,
    });
    let b = resp_json(
        &svc.create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
            .unwrap(),
    );
    let client_id = b["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();
    seed_refresh_token(&state, &pool_id, &client_id, "alice", "rt-keep");
    let body = json!({"Token": "rt-keep", "ClientId": client_id});
    let err = expect_err(svc.revoke_token(&make_req("RevokeToken", &body.to_string())));
    assert_eq!(err.code(), "UnsupportedOperationException");
    assert!(state
        .read()
        .default_ref()
        .refresh_tokens
        .contains_key("rt-keep"));
}

/// `/oauth2/revoke` authenticates the client before looking at the token, so
/// a request with no token and bad credentials is `invalid_client`, and a
/// properly authenticated one is `invalid_request`.
#[test]
fn oauth_revoke_authenticates_before_requiring_a_token() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, secret) = create_m2m_client(&svc, &pool_id, &[]);
    let no_token = std::collections::BTreeMap::new();
    assert!(matches!(
        handle_oauth2_revoke(&state, &no_token, Some((&client_id, "wrong"))),
        Err(OAuthRevokeError::InvalidClient)
    ));
    assert!(matches!(
        handle_oauth2_revoke(&state, &no_token, None),
        Err(OAuthRevokeError::InvalidClient)
    ));
    assert!(matches!(
        handle_oauth2_revoke(&state, &no_token, Some((&client_id, &secret))),
        Err(OAuthRevokeError::InvalidRequest)
    ));
}

#[test]
fn get_tokens_from_refresh_token_requires_one_of_the_clients_secrets() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "alice");
    let (client_id, primary) = create_m2m_client(&svc, &pool_id, &[]);
    let (added_id, added) = add_client_secret(&svc, &pool_id, &client_id);
    seed_refresh_token(&state, &pool_id, &client_id, "alice", "rt-s");
    let refresh = |client_id: &str, secret: Option<&str>| {
        let mut body = json!({"RefreshToken": "rt-s", "ClientId": client_id});
        if let Some(secret) = secret {
            body["ClientSecret"] = json!(secret);
        }
        block_on(svc.get_tokens_from_refresh_token(&make_req(
            "GetTokensFromRefreshToken",
            &body.to_string(),
        )))
    };

    let err = expect_err(refresh(&client_id, None));
    assert_eq!(err.code(), "NotAuthorizedException");
    assert_eq!(
        err.message(),
        format!("Client {client_id} is configured for secret but secret was not received")
    );
    let err = expect_err(refresh(&client_id, Some("wrong_secret_0123456789abcdef")));
    assert_eq!(err.code(), "NotAuthorizedException");
    let b = resp_json(&refresh(&client_id, Some(&added)).unwrap());
    assert!(b["AuthenticationResult"]["AccessToken"].is_string());
    refresh(&client_id, Some(&primary)).unwrap();

    delete_client_secret(&svc, &pool_id, &client_id, &added_id).unwrap();
    let err = expect_err(refresh(&client_id, Some(&added)));
    assert_eq!(err.code(), "NotAuthorizedException");

    // A public client needs no secret.
    let public = create_client(&svc, &pool_id);
    seed_refresh_token(&state, &pool_id, &public, "alice", "rt-p");
    let body = json!({"RefreshToken": "rt-p", "ClientId": public});
    block_on(
        svc.get_tokens_from_refresh_token(&make_req(
            "GetTokensFromRefreshToken",
            &body.to_string(),
        )),
    )
    .unwrap();
}

/// `/oauth2/revoke` authenticates the client from the Basic header as well
/// as the form fields, and rejects the two disagreeing.
#[test]
fn oauth_revoke_accepts_basic_auth_client_credentials() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, primary) = create_m2m_client(&svc, &pool_id, &[]);
    let (_, added) = add_client_secret(&svc, &pool_id, &client_id);
    let has_token = |token: &str| {
        state
            .read()
            .default_ref()
            .refresh_tokens
            .contains_key(token)
    };
    let params = |token: &str, form: &[(&str, &str)]| {
        let mut p = std::collections::BTreeMap::new();
        p.insert("token".to_string(), token.to_string());
        for (k, v) in form {
            p.insert(k.to_string(), v.to_string());
        }
        p
    };

    seed_refresh_token(&state, &pool_id, &client_id, "alice", "rt-b");
    // Wrong secret in the header, or no credentials at all.
    assert!(matches!(
        handle_oauth2_revoke(&state, &params("rt-b", &[]), Some((&client_id, "wrong"))),
        Err(OAuthRevokeError::InvalidClient)
    ));
    assert!(matches!(
        handle_oauth2_revoke(&state, &params("rt-b", &[]), None),
        Err(OAuthRevokeError::InvalidClient)
    ));
    // Header and form naming different secrets.
    assert!(matches!(
        handle_oauth2_revoke(
            &state,
            &params(
                "rt-b",
                &[("client_id", &client_id), ("client_secret", &primary)]
            ),
            Some((&client_id, &added)),
        ),
        Err(OAuthRevokeError::InvalidClient)
    ));
    assert!(has_token("rt-b"));

    // The header alone, with the added secret, authenticates.
    handle_oauth2_revoke(&state, &params("rt-b", &[]), Some((&client_id, &added))).unwrap();
    assert!(!has_token("rt-b"));

    // Header and form agreeing is fine too.
    seed_refresh_token(&state, &pool_id, &client_id, "alice", "rt-c");
    handle_oauth2_revoke(
        &state,
        &params(
            "rt-c",
            &[("client_id", &client_id), ("client_secret", &primary)],
        ),
        Some((&client_id, &primary)),
    )
    .unwrap();
    assert!(!has_token("rt-c"));
}

#[test]
fn get_tokens_from_refresh_token_unknown_client_errors() {
    let (svc, _) = make_svc();
    let body = json!({"RefreshToken": "rt", "ClientId": "nope"});
    let req = make_req("GetTokensFromRefreshToken", &body.to_string());
    assert!(block_on(svc.get_tokens_from_refresh_token(&req)).is_err());
}

#[test]
fn get_tokens_from_refresh_token_invalid_refresh_token() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let body = json!({"RefreshToken": "bogus", "ClientId": client_id});
    let req = make_req("GetTokensFromRefreshToken", &body.to_string());
    assert!(block_on(svc.get_tokens_from_refresh_token(&req)).is_err());
}

#[test]
fn get_tokens_from_refresh_token_client_mismatch_errors() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let client_a = create_client(&svc, &pool_id);
    let client_b = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "may");
    let rt = "rt-x".to_string();
    {
        let mut st = state.write();
        let acct = st.get_or_create("123456789012");
        acct.refresh_tokens.insert(
            rt.clone(),
            crate::state::RefreshTokenData {
                user_pool_id: pool_id.clone(),
                username: "may".to_string(),
                client_id: client_a,
                issued_at: chrono::Utc::now(),
                auth_context: None,
            },
        );
    }
    let body = json!({"RefreshToken": rt, "ClientId": client_b});
    let req = make_req("GetTokensFromRefreshToken", &body.to_string());
    assert!(block_on(svc.get_tokens_from_refresh_token(&req)).is_err());
}

#[test]
fn get_tokens_from_refresh_token_returns_new_tokens() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "oli");
    let rt = "rt-ok".to_string();
    {
        let mut st = state.write();
        let acct = st.get_or_create("123456789012");
        acct.refresh_tokens.insert(
            rt.clone(),
            crate::state::RefreshTokenData {
                user_pool_id: pool_id.clone(),
                username: "oli".to_string(),
                client_id: client_id.clone(),
                issued_at: chrono::Utc::now(),
                auth_context: None,
            },
        );
    }
    let body = json!({"RefreshToken": rt, "ClientId": client_id});
    let req = make_req("GetTokensFromRefreshToken", &body.to_string());
    let resp = block_on(svc.get_tokens_from_refresh_token(&req)).unwrap();
    let b = resp_json(&resp);
    assert!(b["AuthenticationResult"]["AccessToken"].as_str().is_some());
    assert!(b["AuthenticationResult"]["IdToken"].as_str().is_some());
}

/// Fix 2 regression guard: with refresh-token rotation ENABLED, the old token is
/// single-use. The validate + rotation-swap happens atomically under the scope-1
/// write guard (before the guard is released for the trigger await), so the OLD
/// token is invalidated synchronously on first use — a concurrent replay of the
/// same old token can no longer validate. Here we assert the synchronous
/// invalidation: a second call with the old token fails, and the returned new
/// token works.
#[test]
fn get_tokens_from_refresh_token_rotation_makes_old_token_single_use() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "rox");
    let rt_old = "rt-old".to_string();
    {
        let mut st = state.write();
        let acct = st.get_or_create("123456789012");
        // Enable rotation on the client.
        acct.user_pool_clients
            .get_mut(&client_id)
            .unwrap()
            .refresh_token_rotation = Some(crate::state::RefreshTokenRotationConfig {
            feature: "ENABLED".to_string(),
            retry_grace_period_seconds: None,
        });
        acct.refresh_tokens.insert(
            rt_old.clone(),
            crate::state::RefreshTokenData {
                user_pool_id: pool_id.clone(),
                username: "rox".to_string(),
                client_id: client_id.clone(),
                issued_at: chrono::Utc::now(),
                auth_context: None,
            },
        );
    }

    // First use rotates: a fresh refresh token comes back.
    let body = json!({"RefreshToken": rt_old, "ClientId": client_id});
    let req = make_req("GetTokensFromRefreshToken", &body.to_string());
    let resp = block_on(svc.get_tokens_from_refresh_token(&req)).unwrap();
    let b = resp_json(&resp);
    let rt_new = b["AuthenticationResult"]["RefreshToken"]
        .as_str()
        .expect("rotation returns a new refresh token")
        .to_string();
    assert_ne!(rt_new, "rt-old");

    // The old token is now single-use: replaying it is rejected (it was removed
    // synchronously in the same critical section as validation).
    let body = json!({"RefreshToken": "rt-old", "ClientId": client_id});
    let req = make_req("GetTokensFromRefreshToken", &body.to_string());
    assert!(block_on(svc.get_tokens_from_refresh_token(&req)).is_err());

    // The newly issued token works.
    let body = json!({"RefreshToken": rt_new, "ClientId": client_id});
    let req = make_req("GetTokensFromRefreshToken", &body.to_string());
    assert!(block_on(svc.get_tokens_from_refresh_token(&req)).is_ok());
}

// ── Branding + WebAuthn extra coverage (branding.rs) ──────────────

fn issue_at(
    state: &crate::state::SharedCognitoState,
    pool_id: &str,
    username: &str,
    client_id: &str,
) -> String {
    let token = format!("access-{}", uuid::Uuid::new_v4());
    let mut st = state.write();
    let acct = st.get_or_create("123456789012");
    acct.access_tokens.insert(
        token.clone(),
        AccessTokenData {
            user_pool_id: pool_id.to_string(),
            username: username.to_string(),
            client_id: client_id.to_string(),
            issued_at: chrono::Utc::now(),
            expires_at: None,
            auth_context: None,
        },
    );
    token
}

#[test]
fn describe_managed_login_branding_unknown_errors() {
    let (svc, _) = make_svc();
    let body = json!({"ManagedLoginBrandingId": "nope"});
    let req = make_req("DescribeManagedLoginBranding", &body.to_string());
    assert!(svc.describe_managed_login_branding(&req).is_err());
}

#[test]
fn describe_managed_login_branding_by_client_unknown_client() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "ClientId": "ghost"});
    let req = make_req("DescribeManagedLoginBrandingByClient", &body.to_string());
    assert!(svc.describe_managed_login_branding_by_client(&req).is_err());
}

#[test]
fn delete_managed_login_branding_unknown_errors() {
    let (svc, _) = make_svc();
    let body = json!({"UserPoolId": "us-east-1_x", "ManagedLoginBrandingId": "bid"});
    let req = make_req("DeleteManagedLoginBranding", &body.to_string());
    assert!(svc.delete_managed_login_branding(&req).is_err());
}

#[test]
fn update_managed_login_branding_unknown_errors() {
    let (svc, _) = make_svc();
    let body = json!({"UserPoolId": "us-east-1_x", "ManagedLoginBrandingId": "bid"});
    let req = make_req("UpdateManagedLoginBranding", &body.to_string());
    assert!(svc.update_managed_login_branding(&req).is_err());
}

#[test]
fn describe_terms_unknown_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "TermsId": "no-such"});
    let req = make_req("DescribeTerms", &body.to_string());
    assert!(svc.describe_terms(&req).is_err());
}

#[test]
fn delete_terms_unknown_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "TermsId": "no-such"});
    let req = make_req("DeleteTerms", &body.to_string());
    assert!(svc.delete_terms(&req).is_err());
}

#[test]
fn update_terms_unknown_errors() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "TermsId": "no-such", "Links": []});
    let req = make_req("UpdateTerms", &body.to_string());
    assert!(svc.update_terms(&req).is_err());
}

#[test]
fn start_web_authn_registration_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({"AccessToken": "nope"});
    let req = make_req("StartWebAuthnRegistration", &body.to_string());
    assert!(svc.start_web_authn_registration(&req).is_err());
}

#[test]
fn start_web_authn_registration_returns_options() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "bill");
    let token = issue_at(&state, &pool_id, "bill", "c");
    let body = json!({"AccessToken": token});
    let req = make_req("StartWebAuthnRegistration", &body.to_string());
    let resp = svc.start_web_authn_registration(&req).unwrap();
    let b = resp_json(&resp);
    assert!(b["CredentialCreationOptions"]["challenge"].is_string());
}

#[test]
fn complete_web_authn_registration_missing_credential() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "ally");
    let token = issue_at(&state, &pool_id, "ally", "c");
    let body = json!({"AccessToken": token});
    let req = make_req("CompleteWebAuthnRegistration", &body.to_string());
    assert!(svc.complete_web_authn_registration(&req).is_err());
}

#[test]
fn complete_web_authn_registration_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({"AccessToken": "bad", "Credential": {"id": "abc"}});
    let req = make_req("CompleteWebAuthnRegistration", &body.to_string());
    assert!(svc.complete_web_authn_registration(&req).is_err());
}

#[test]
fn delete_web_authn_credential_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({"AccessToken": "bad", "CredentialId": "c"});
    let req = make_req("DeleteWebAuthnCredential", &body.to_string());
    assert!(svc.delete_web_authn_credential(&req).is_err());
}

#[test]
fn delete_web_authn_credential_no_credentials_registered() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "zed");
    let token = issue_at(&state, &pool_id, "zed", "c");
    let body = json!({"AccessToken": token, "CredentialId": "c"});
    let req = make_req("DeleteWebAuthnCredential", &body.to_string());
    assert!(svc.delete_web_authn_credential(&req).is_err());
}

#[test]
fn list_web_authn_credentials_invalid_token() {
    let (svc, _) = make_svc();
    let body = json!({"AccessToken": "bad"});
    let req = make_req("ListWebAuthnCredentials", &body.to_string());
    assert!(svc.list_web_authn_credentials(&req).is_err());
}

#[test]
fn list_web_authn_credentials_empty_when_none() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "fred");
    let token = issue_at(&state, &pool_id, "fred", "c");
    let body = json!({"AccessToken": token});
    let req = make_req("ListWebAuthnCredentials", &body.to_string());
    let resp = svc.list_web_authn_credentials(&req).unwrap();
    let b = resp_json(&resp);
    assert!(b["Credentials"].as_array().unwrap().is_empty());
}

// ── Y1: real RSA-2048 RS256 JWT signing ──

#[test]
fn create_user_pool_generates_rsa_keypair() {
    use rsa::pkcs8::DecodePrivateKey;

    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);

    let pem = {
        let mas = state.read();
        mas.default_ref()
            .user_pools
            .get(&pool_id)
            .unwrap()
            .signing_key_pem
            .clone()
            .expect("signing_key_pem should be set on CreateUserPool")
    };

    let private_key = rsa::RsaPrivateKey::from_pkcs8_pem(&pem)
        .expect("stored PEM should round-trip through RsaPrivateKey::from_pkcs8_pem");
    // Sanity-check 2048-bit modulus.
    use rsa::traits::PublicKeyParts;
    assert_eq!(private_key.n().bits(), 2048);
}

#[test]
fn initiate_auth_returns_real_rs256_signed_id_token() {
    use base64::Engine as _;
    use rsa::pkcs1v15::{Signature, VerifyingKey};
    use rsa::pkcs8::DecodePrivateKey;
    use rsa::sha2::Sha256;
    use rsa::signature::Verifier;

    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "rs256user");
    set_user_password(&svc, &pool_id, "rs256user", "SecurePass1!");

    let body = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {
            "USERNAME": "rs256user",
            "PASSWORD": "SecurePass1!",
        },
    });
    let req = make_req("InitiateAuth", &body.to_string());
    let resp = block_on(svc.initiate_auth(&req)).unwrap();
    let b = resp_json(&resp);
    let id_token = b["AuthenticationResult"]["IdToken"]
        .as_str()
        .expect("IdToken in response")
        .to_string();

    let parts: Vec<&str> = id_token.split('.').collect();
    assert_eq!(parts.len(), 3, "JWT must be three dot-separated segments");

    let b64url = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let header: Value = serde_json::from_slice(&b64url.decode(parts[0]).unwrap()).unwrap();
    assert_eq!(header["alg"], "RS256");
    assert!(
        header["kid"].as_str().is_some_and(|k| !k.is_empty()),
        "kid must be non-empty: {header:?}"
    );

    let pem = {
        let mas = state.read();
        mas.default_ref()
            .user_pools
            .get(&pool_id)
            .unwrap()
            .signing_key_pem
            .clone()
            .unwrap()
    };
    let private_key = rsa::RsaPrivateKey::from_pkcs8_pem(&pem).unwrap();
    let public_key = rsa::RsaPublicKey::from(&private_key);
    let verifying_key = VerifyingKey::<Sha256>::new(public_key);
    let signing_input = format!("{}.{}", parts[0], parts[1]);
    let sig_bytes = b64url.decode(parts[2]).unwrap();
    let signature = Signature::try_from(sig_bytes.as_slice()).unwrap();
    verifying_key
        .verify(signing_input.as_bytes(), &signature)
        .expect("ID token signature must verify against pool's public key");
}

#[test]
fn id_token_signature_changes_with_payload() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "siguser1");
    set_user_password(&svc, &pool_id, "siguser1", "SecurePass1!");
    admin_create_user_helper(&svc, &pool_id, "siguser2");
    set_user_password(&svc, &pool_id, "siguser2", "SecurePass1!");

    let auth = |username: &str| -> String {
        let body = json!({
            "ClientId": client_id,
            "AuthFlow": "USER_PASSWORD_AUTH",
            "AuthParameters": {"USERNAME": username, "PASSWORD": "SecurePass1!"},
        });
        let req = make_req("InitiateAuth", &body.to_string());
        let resp = block_on(svc.initiate_auth(&req)).unwrap();
        resp_json(&resp)["AuthenticationResult"]["IdToken"]
            .as_str()
            .unwrap()
            .to_string()
    };

    let a = auth("siguser1");
    let b = auth("siguser2");
    let sig_a = a.split('.').nth(2).unwrap();
    let sig_b = b.split('.').nth(2).unwrap();
    assert_ne!(
        sig_a, sig_b,
        "two different InitiateAuth payloads should produce distinct signatures"
    );
}

#[test]
fn id_token_signature_invalid_when_tampered() {
    use base64::Engine as _;
    use rsa::pkcs1v15::{Signature, VerifyingKey};
    use rsa::pkcs8::DecodePrivateKey;
    use rsa::sha2::Sha256;
    use rsa::signature::Verifier;

    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "tamperuser");
    set_user_password(&svc, &pool_id, "tamperuser", "SecurePass1!");

    let body = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "tamperuser", "PASSWORD": "SecurePass1!"},
    });
    let req = make_req("InitiateAuth", &body.to_string());
    let resp = block_on(svc.initiate_auth(&req)).unwrap();
    let id_token = resp_json(&resp)["AuthenticationResult"]["IdToken"]
        .as_str()
        .unwrap()
        .to_string();
    let parts: Vec<&str> = id_token.split('.').collect();

    let b64url = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let mut payload: Value = serde_json::from_slice(&b64url.decode(parts[1]).unwrap()).unwrap();
    payload["sub"] = json!("attacker");
    let tampered_payload_b64 = b64url.encode(payload.to_string().as_bytes());
    let tampered_input = format!("{}.{}", parts[0], tampered_payload_b64);

    let pem = {
        let mas = state.read();
        mas.default_ref()
            .user_pools
            .get(&pool_id)
            .unwrap()
            .signing_key_pem
            .clone()
            .unwrap()
    };
    let private_key = rsa::RsaPrivateKey::from_pkcs8_pem(&pem).unwrap();
    let public_key = rsa::RsaPublicKey::from(&private_key);
    let verifying_key = VerifyingKey::<Sha256>::new(public_key);
    let sig_bytes = b64url.decode(parts[2]).unwrap();
    let signature = Signature::try_from(sig_bytes.as_slice()).unwrap();
    verifying_key
        .verify(tampered_input.as_bytes(), &signature)
        .expect_err("tampered payload must not verify with original signature");
}

#[test]
fn two_pools_have_distinct_keys() {
    let (svc, state) = make_svc();
    // create_pool reuses the same name; CreateUserPool happily creates
    // multiple pools with the same name (each gets a unique ID).
    let pool_a = create_pool(&svc);
    let pool_b = create_pool(&svc);
    assert_ne!(pool_a, pool_b);

    let (pem_a, pem_b) = {
        let mas = state.read();
        let pools = &mas.default_ref().user_pools;
        (
            pools.get(&pool_a).unwrap().signing_key_pem.clone().unwrap(),
            pools.get(&pool_b).unwrap().signing_key_pem.clone().unwrap(),
        )
    };
    assert_ne!(
        pem_a, pem_b,
        "two distinct pools must hold distinct RSA keypairs"
    );
}

// ── Y2: JWKS + OIDC discovery endpoints ──

#[test]
fn jwks_endpoint_returns_pool_public_key() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);

    let jwks = block_on(pool_jwks_document(&state, &pool_id))
        .expect("pool_jwks_document should return a JWKS for an existing pool");
    let keys = jwks["keys"].as_array().expect("keys array must be present");
    assert_eq!(keys.len(), 1, "exactly one key per pool");
    let key = &keys[0];
    assert_eq!(key["kty"], "RSA");
    assert_eq!(key["alg"], "RS256");
    assert_eq!(key["use"], "sig");
    assert_eq!(key["e"], "AQAB");
    // kid is the deterministic SHA-256 prefix of the pool's public
    // SubjectPublicKeyInfo DER, not derived from `pool_id`.
    let kid = key["kid"].as_str().expect("kid must be a string");
    assert_eq!(kid.len(), 16, "kid must be 16 hex chars: {kid}");
    assert!(
        kid.chars().all(|c| c.is_ascii_hexdigit()),
        "kid must be lowercase hex: {kid}"
    );
}

#[test]
fn jwks_endpoint_n_is_valid_base64url() {
    use base64::Engine as _;
    use rsa::pkcs8::DecodePrivateKey;
    use rsa::traits::PublicKeyParts;

    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);

    let jwks = block_on(pool_jwks_document(&state, &pool_id)).unwrap();
    let n_b64 = jwks["keys"][0]["n"].as_str().unwrap();
    assert!(
        !n_b64.contains('='),
        "JWK `n` must be base64url-no-pad, got padding: {n_b64}"
    );
    let n_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(n_b64)
        .expect("`n` must decode as base64url-no-pad");

    let pem = {
        let mas = state.read();
        mas.default_ref()
            .user_pools
            .get(&pool_id)
            .unwrap()
            .signing_key_pem
            .clone()
            .unwrap()
    };
    let private_key = rsa::RsaPrivateKey::from_pkcs8_pem(&pem).unwrap();
    let public_key = rsa::RsaPublicKey::from(&private_key);
    assert_eq!(
        n_bytes,
        public_key.n().to_bytes_be(),
        "JWK `n` must match the RSA modulus from the pool's stored private key"
    );
}

#[test]
fn jwks_endpoint_unknown_pool_returns_404() {
    let (_svc, state) = make_svc();
    // pool_jwks_document returns None for unknown pools; the HTTP layer
    // in main.rs maps that to a 404 response.
    let result = block_on(pool_jwks_document(&state, "us-east-1_DOESNOTEXIST"));
    assert!(
        result.is_none(),
        "unknown pool must return None so the HTTP wrapper can emit 404"
    );
}

#[test]
fn openid_configuration_returns_standard_doc() {
    let (svc, _state) = make_svc();
    let pool_id = create_pool(&svc);
    let doc = oidc_discovery_document(
        &pool_id,
        "us-east-1",
        "http://localhost:4569",
        Some("myapp"),
    );

    assert_eq!(
        doc["issuer"],
        format!("https://cognito-idp.us-east-1.amazonaws.com/{pool_id}")
    );
    assert_eq!(
        doc["authorization_endpoint"],
        "http://localhost:4569/oauth2/authorize"
    );
    assert_eq!(doc["token_endpoint"], "http://localhost:4569/oauth2/token");
    assert_eq!(
        doc["userinfo_endpoint"],
        "http://localhost:4569/oauth2/userInfo"
    );
    assert_eq!(
        doc["id_token_signing_alg_values_supported"],
        json!(["RS256"])
    );
    assert_eq!(doc["subject_types_supported"], json!(["public"]));
    let response_types = doc["response_types_supported"].as_array().unwrap();
    assert!(response_types.contains(&json!("code")));
    assert!(response_types.contains(&json!("token")));
    let scopes = doc["scopes_supported"].as_array().unwrap();
    for required in ["openid", "email", "phone", "profile"] {
        assert!(
            scopes.contains(&json!(required)),
            "scopes_supported must include {required}: {scopes:?}"
        );
    }
    let auth_methods = doc["token_endpoint_auth_methods_supported"]
        .as_array()
        .unwrap();
    assert!(auth_methods.contains(&json!("client_secret_basic")));
    assert!(auth_methods.contains(&json!("client_secret_post")));
}

#[test]
fn openid_configuration_jwks_uri_matches_jwks_endpoint() {
    let (svc, _state) = make_svc();
    let pool_id = create_pool(&svc);
    let doc = oidc_discovery_document(&pool_id, "us-east-1", "http://localhost:4569", None);
    assert_eq!(
        doc["jwks_uri"],
        format!("http://localhost:4569/{pool_id}/.well-known/jwks.json"),
        "discovery doc's jwks_uri must point at the same pool's JWKS endpoint"
    );
}

#[test]
fn openid_configuration_omits_oauth_endpoints_without_domain() {
    let (svc, _state) = make_svc();
    let pool_id = create_pool(&svc);
    // Real Cognito only advertises OAuth endpoints once the pool has a
    // hosted-UI domain — until then the URLs literally don't resolve.
    let doc = oidc_discovery_document(&pool_id, "us-east-1", "http://localhost:4569", None);
    assert!(
        doc.get("authorization_endpoint").is_none(),
        "authorization_endpoint must be omitted without a domain: {doc}"
    );
    assert!(
        doc.get("token_endpoint").is_none(),
        "token_endpoint must be omitted without a domain"
    );
    assert!(
        doc.get("userinfo_endpoint").is_none(),
        "userinfo_endpoint must be omitted without a domain"
    );
    assert!(
        doc.get("revocation_endpoint").is_none(),
        "revocation_endpoint must be omitted without a domain"
    );
    // jwks_uri and issuer are still required and unconditional.
    assert!(doc["jwks_uri"].is_string());
    assert!(doc["issuer"].is_string());
}

#[test]
fn id_token_verifies_against_jwks_public_key() {
    use base64::Engine as _;
    use rsa::pkcs1v15::{Signature, VerifyingKey};
    use rsa::sha2::Sha256;
    use rsa::signature::Verifier;
    use rsa::{BigUint, RsaPublicKey};

    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "jwksuser");
    set_user_password(&svc, &pool_id, "jwksuser", "SecurePass1!");

    let body = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "jwksuser", "PASSWORD": "SecurePass1!"},
    });
    let req = make_req("InitiateAuth", &body.to_string());
    let resp = block_on(svc.initiate_auth(&req)).unwrap();
    let id_token = resp_json(&resp)["AuthenticationResult"]["IdToken"]
        .as_str()
        .unwrap()
        .to_string();
    let parts: Vec<&str> = id_token.split('.').collect();

    let b64url = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let header: Value = serde_json::from_slice(&b64url.decode(parts[0]).unwrap()).unwrap();
    let token_kid = header["kid"].as_str().unwrap();

    // Pull the public key strictly from the JWKS document (matches what
    // an SDK would do via the discovery endpoint).
    let jwks = block_on(pool_jwks_document(&state, &pool_id)).unwrap();
    let key = jwks["keys"]
        .as_array()
        .unwrap()
        .iter()
        .find(|k| k["kid"].as_str() == Some(token_kid))
        .expect("JWKS must contain a key with the JWT's kid");

    let n_bytes = b64url.decode(key["n"].as_str().unwrap()).unwrap();
    let e_bytes = b64url.decode(key["e"].as_str().unwrap()).unwrap();
    let n = BigUint::from_bytes_be(&n_bytes);
    let e = BigUint::from_bytes_be(&e_bytes);
    let public_key = RsaPublicKey::new(n, e).unwrap();
    let verifying_key = VerifyingKey::<Sha256>::new(public_key);

    let signing_input = format!("{}.{}", parts[0], parts[1]);
    let sig_bytes = b64url.decode(parts[2]).unwrap();
    let signature = Signature::try_from(sig_bytes.as_slice()).unwrap();
    verifying_key
        .verify(signing_input.as_bytes(), &signature)
        .expect("ID token must verify against the JWKS-published public key");
}

#[test]
fn pretoken_overrides_merge_into_id_and_access_tokens() {
    use crate::service::generate_tokens_with_overrides;
    use base64::Engine;

    let b64url = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let overrides = serde_json::json!({
        "claimsAndScopeOverrideDetails": {
            "idTokenGeneration": {
                "claimsToAddOrOverride": {"custom:tier": "gold", "email": "x@y.z"},
                "claimsToSuppress": ["jti"],
            },
            "accessTokenGeneration": {
                "claimsToAddOrOverride": {"custom:tier": "gold"},
                "scopesToAdd": ["openid", "email"],
            },
            "groupOverrideDetails": {
                "groupsToOverride": ["admins", "beta"],
            },
        }
    });

    let tokens = generate_tokens_with_overrides(
        "us-east-1_abc",
        "client1",
        "sub-1",
        "alice",
        "us-east-1",
        None,
        None,
        None,
        Some(&overrides),
        &crate::service::TokenClaims::default(),
    );

    let parts: Vec<&str> = tokens.id_token.split('.').collect();
    let id_payload: serde_json::Value =
        serde_json::from_slice(&b64url.decode(parts[1]).unwrap()).unwrap();
    assert_eq!(id_payload["custom:tier"], "gold");
    assert_eq!(id_payload["email"], "x@y.z");
    assert!(id_payload.get("jti").is_none(), "jti should be suppressed");
    assert_eq!(
        id_payload["cognito:groups"],
        serde_json::json!(["admins", "beta"])
    );

    let parts: Vec<&str> = tokens.access_token.split('.').collect();
    let access_payload: serde_json::Value =
        serde_json::from_slice(&b64url.decode(parts[1]).unwrap()).unwrap();
    assert_eq!(access_payload["custom:tier"], "gold");
    let scope = access_payload["scope"].as_str().unwrap();
    assert!(scope.contains("openid"));
    assert!(scope.contains("email"));
    assert_eq!(
        access_payload["cognito:groups"],
        serde_json::json!(["admins", "beta"])
    );
}

#[test]
fn pretoken_v1_claims_override_details_shape() {
    use crate::service::generate_tokens_with_overrides;
    use base64::Engine;

    let b64url = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let overrides = serde_json::json!({
        "claimsOverrideDetails": {
            "claimsToAddOrOverride": {"custom:plan": "pro"},
            "claimsToSuppress": ["aud"],
            "groupOverrideDetails": {"groupsToOverride": ["g1"]},
        }
    });

    let tokens = generate_tokens_with_overrides(
        "us-east-1_abc",
        "client1",
        "sub-1",
        "alice",
        "us-east-1",
        None,
        None,
        None,
        Some(&overrides),
        &crate::service::TokenClaims::default(),
    );

    let parts: Vec<&str> = tokens.id_token.split('.').collect();
    let id_payload: serde_json::Value =
        serde_json::from_slice(&b64url.decode(parts[1]).unwrap()).unwrap();
    assert_eq!(id_payload["custom:plan"], "pro");
    assert!(id_payload.get("aud").is_none());
    assert_eq!(id_payload["cognito:groups"], serde_json::json!(["g1"]));
}

#[test]
fn pretoken_lambda_response_applies_v1_group_overrides_to_access_tokens() {
    use crate::service::generate_tokens_with_overrides;
    use base64::Engine;

    let b64url = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let lambda_response = serde_json::json!({
        "response": {
            "claimsOverrideDetails": {
                "groupOverrideDetails": {"groupsToOverride": ["{\\\"id\\\":1}"]},
            }
        }
    });

    let tokens = generate_tokens_with_overrides(
        "us-east-1_abc",
        "client1",
        "sub-1",
        "alice",
        "us-east-1",
        None,
        None,
        None,
        Some(&lambda_response),
        &crate::service::TokenClaims::default(),
    );

    let parts: Vec<&str> = tokens.access_token.split('.').collect();
    let access_payload: serde_json::Value =
        serde_json::from_slice(&b64url.decode(parts[1]).unwrap()).unwrap();
    assert_eq!(
        access_payload["cognito:groups"],
        serde_json::json!(["{\\\"id\\\":1}"])
    );
}

/// A mock Lambda that drives the CUSTOM_AUTH challenge triggers to completion and
/// returns PreTokenGeneration overrides, switching on the event's `triggerSource`.
struct SwitchingTriggerLambda;

impl fakecloud_core::delivery::LambdaDelivery for SwitchingTriggerLambda {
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
        let event: Value = serde_json::from_str(payload).unwrap_or_else(|_| json!({}));
        let src = event["triggerSource"].as_str().unwrap_or("").to_string();
        let resp = if src.contains("VerifyAuthChallenge") {
            json!({"response": {"answerCorrect": true}})
        } else if src.contains("DefineAuthChallenge") {
            json!({"response": {"issueTokens": true, "failAuthentication": false}})
        } else if src.contains("TokenGeneration") {
            json!({"response": {
                "claimsAndScopeOverrideDetails": {
                    "idTokenGeneration": {"claimsToAddOrOverride": {"tenant": "acme"}},
                    "accessTokenGeneration": {"claimsToAddOrOverride": {"tenant": "acme"}},
                    "groupOverrideDetails": {"groupsToOverride": ["pretoken-admins"]},
                }
            }})
        } else {
            // PreAuthentication and other gate triggers: a non-None response means
            // "allow", so return an empty (echoed) response.
            json!({"response": {}})
        };
        let bytes = serde_json::to_vec(&resp).unwrap();
        Box::pin(async move {
            Ok(fakecloud_core::delivery::LambdaInvocationOutput::success(
                bytes,
            ))
        })
    }
}

/// Build a service whose delivery bus invokes [`SwitchingTriggerLambda`].
fn svc_with_pretoken_lambda() -> (CognitoService, crate::state::SharedCognitoState) {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let bus = std::sync::Arc::new(
        fakecloud_core::delivery::DeliveryBus::new()
            .with_lambda(std::sync::Arc::new(SwitchingTriggerLambda)),
    );
    let ctx = triggers::CognitoDeliveryContext::new(bus);
    let svc = CognitoService::new(state.clone()).with_delivery(ctx);
    (svc, state)
}

/// Point the pool's LambdaConfig at the (mock) trigger functions.
fn set_lambda_config(state: &crate::state::SharedCognitoState, pool_id: &str, config: Value) {
    let mut w = state.write();
    let st = w.default_mut();
    st.user_pools.get_mut(pool_id).unwrap().lambda_config = Some(config);
}

/// Decode the `.` -separated JWT's claims (second segment) into JSON.
fn decode_jwt_claims(token: &str) -> Value {
    use base64::Engine;
    let b64url = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let parts: Vec<&str> = token.split('.').collect();
    serde_json::from_slice(&b64url.decode(parts[1]).unwrap()).unwrap()
}

#[test]
fn admin_initiate_auth_applies_pretoken_overrides_to_access_token() {
    let (svc, state) = svc_with_pretoken_lambda();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "alice");
    set_user_password(&svc, &pool_id, "alice", "P@ssw0rd!");
    set_lambda_config(
        &state,
        &pool_id,
        json!({"PreTokenGeneration": "arn:aws:lambda:us-east-1:123456789012:function:pretoken"}),
    );

    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {"USERNAME": "alice", "PASSWORD": "P@ssw0rd!"},
    });
    let req = make_req("AdminInitiateAuth", &body.to_string());
    let resp = block_on(svc.admin_initiate_auth(&req)).unwrap();
    let b = resp_json(&resp);
    let access = b["AuthenticationResult"]["AccessToken"].as_str().unwrap();
    let claims = decode_jwt_claims(access);

    // These only appear if AdminInitiateAuth routed token generation through the
    // PreTokenGeneration override path — reverting to plain `generate_tokens`
    // would drop both (the user has no real group membership or `tenant` claim).
    assert_eq!(claims["cognito:groups"], json!(["pretoken-admins"]));
    assert_eq!(claims["tenant"], "acme");
}

#[test]
fn custom_challenge_completion_applies_pretoken_overrides_to_access_token() {
    let (svc, state) = svc_with_pretoken_lambda();
    let pool_id = create_pool(&svc);
    let body = json!({
        "UserPoolId": pool_id,
        "ClientName": "cc-client",
        "ExplicitAuthFlows": ["ALLOW_CUSTOM_AUTH"],
    });
    let req = make_req("CreateUserPoolClient", &body.to_string());
    let client_id = resp_json(&svc.create_user_pool_client(&req).unwrap())["UserPoolClient"]
        ["ClientId"]
        .as_str()
        .unwrap()
        .to_string();
    admin_create_user_helper(&svc, &pool_id, "bob");
    set_user_password(&svc, &pool_id, "bob", "P@ssw0rd!");
    set_lambda_config(
        &state,
        &pool_id,
        json!({
            "DefineAuthChallenge": "arn:aws:lambda:us-east-1:123456789012:function:define",
            "VerifyAuthChallengeResponse": "arn:aws:lambda:us-east-1:123456789012:function:verify",
            "PreTokenGeneration": "arn:aws:lambda:us-east-1:123456789012:function:pretoken",
        }),
    );

    // Seed a pending CUSTOM_CHALLENGE round; the mock's VerifyAuthChallenge marks
    // the answer correct and DefineAuthChallenge resolves with issueTokens:true.
    let session = "cc-session".to_string();
    {
        let mut w = state.write();
        let st = w.default_mut();
        st.sessions.insert(
            session.clone(),
            SessionData {
                user_pool_id: pool_id.clone(),
                username: "bob".to_string(),
                client_id: client_id.clone(),
                challenge_name: "CUSTOM_CHALLENGE".to_string(),
                challenge_results: vec![],
                challenge_metadata: None,
                step_up: None,
                sign_in_identifier: None,
            },
        );
    }

    let body = json!({
        "ClientId": client_id,
        "ChallengeName": "CUSTOM_CHALLENGE",
        "Session": session,
        "ChallengeResponses": {"ANSWER": "correct"},
    });
    let req = make_req("RespondToAuthChallenge", &body.to_string());
    let resp = block_on(svc.respond_to_auth_challenge(&req)).unwrap();
    let b = resp_json(&resp);
    let access = b["AuthenticationResult"]["AccessToken"].as_str().unwrap();
    let claims = decode_jwt_claims(access);

    // These only appear if the CUSTOM_CHALLENGE completion path routed token
    // generation through the PreTokenGeneration override path.
    assert_eq!(claims["cognito:groups"], json!(["pretoken-admins"]));
    assert_eq!(claims["tenant"], "acme");
}

/// Fix 1 regression guard: `custom_auth_issue_tokens` used to invoke the
/// PreTokenGeneration trigger via `block_in_place`/`Handle::block_on`, which
/// PANICS on a current-thread tokio runtime (exactly what the `block_on` test
/// harness uses). Driving a custom-auth issueTokens path (the SELECT_CHALLENGE
/// PASSWORD answer) WITH a configured PreTokenGeneration trigger must complete
/// without panicking and must apply the trigger's claim overrides.
#[test]
fn custom_auth_issue_tokens_applies_pretoken_overrides_on_current_thread_runtime() {
    let (svc, state) = svc_with_pretoken_lambda();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "cara");
    set_user_password(&svc, &pool_id, "cara", "P@ssw0rd!");
    set_lambda_config(
        &state,
        &pool_id,
        json!({"PreTokenGeneration": "arn:aws:lambda:us-east-1:123456789012:function:pretoken"}),
    );

    // Seed a SELECT_CHALLENGE session; answering with PASSWORD verifies the
    // password directly and mints tokens via `custom_auth_issue_tokens`.
    let session = "sc-session".to_string();
    {
        let mut w = state.write();
        let st = w.default_mut();
        st.sessions.insert(
            session.clone(),
            SessionData {
                user_pool_id: pool_id.clone(),
                username: "cara".to_string(),
                client_id: client_id.clone(),
                challenge_name: "SELECT_CHALLENGE".to_string(),
                challenge_results: vec![],
                challenge_metadata: None,
                step_up: None,
                sign_in_identifier: None,
            },
        );
    }

    let body = json!({
        "ClientId": client_id,
        "ChallengeName": "SELECT_CHALLENGE",
        "Session": session,
        "ChallengeResponses": {"ANSWER": "PASSWORD", "PASSWORD": "P@ssw0rd!"},
    });
    let req = make_req("RespondToAuthChallenge", &body.to_string());
    // Would PANIC before the async conversion (block_on == current-thread runtime).
    let resp = block_on(svc.respond_to_auth_challenge(&req)).unwrap();
    let b = resp_json(&resp);
    let access = b["AuthenticationResult"]["AccessToken"].as_str().unwrap();
    let claims = decode_jwt_claims(access);

    // Present only if the token-minting path routed through the PreTokenGeneration
    // override path (the user has no real group membership or `tenant` claim).
    assert_eq!(claims["cognito:groups"], json!(["pretoken-admins"]));
    assert_eq!(claims["tenant"], "acme");
}

/// Build a standalone delivery context wired to [`SwitchingTriggerLambda`] for
/// driving the free `handle_oauth2_*` handlers (the service owns its ctx
/// privately, so the hosted-UI grant tests construct their own).
fn pretoken_ctx() -> triggers::CognitoDeliveryContext {
    let bus = std::sync::Arc::new(
        fakecloud_core::delivery::DeliveryBus::new()
            .with_lambda(std::sync::Arc::new(SwitchingTriggerLambda)),
    );
    triggers::CognitoDeliveryContext::new(bus)
}

/// Hosted-UI OAuth `authorization_code` grant must route token generation
/// through the PreTokenGeneration override path. The asserted claims come ONLY
/// from the trigger — reverting `handle_authorization_code_grant` to plain
/// (no-override) issuance drops both.
#[test]
fn oauth_authorization_code_grant_applies_pretoken_overrides_to_access_token() {
    let (svc, state) = svc_with_pretoken_lambda();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "alice");
    set_user_password(&svc, &pool_id, "alice", "P@ssw0rd!");
    set_lambda_config(
        &state,
        &pool_id,
        json!({"PreTokenGeneration": "arn:aws:lambda:us-east-1:123456789012:function:pretoken"}),
    );

    // Seed the single-use authorization code the grant will consume.
    {
        let mut w = state.write();
        let acct = w.default_mut();
        acct.authorization_codes.insert(
            "code-abc".to_string(),
            AuthorizationCodeData {
                user_pool_id: pool_id.clone(),
                client_id: client_id.clone(),
                username: "alice".to_string(),
                redirect_uri: "https://app/callback".to_string(),
                scopes: vec![],
                code_challenge: None,
                code_challenge_method: None,
                nonce: None,
                issued_at: Utc::now(),
            },
        );
    }

    let ctx = pretoken_ctx();
    let mut params = std::collections::BTreeMap::new();
    params.insert("grant_type".to_string(), "authorization_code".to_string());
    params.insert("code".to_string(), "code-abc".to_string());
    params.insert(
        "redirect_uri".to_string(),
        "https://app/callback".to_string(),
    );
    params.insert("client_id".to_string(), client_id.clone());

    let resp = block_on(handle_oauth2_token(
        &state,
        &params,
        None,
        "us-east-1",
        Some(&ctx),
    ))
    .unwrap();
    let claims = decode_jwt_claims(&resp.access_token);

    assert_eq!(claims["cognito:groups"], json!(["pretoken-admins"]));
    assert_eq!(claims["tenant"], "acme");
}

/// Hosted-UI OAuth `refresh_token` grant must route token generation through the
/// PreTokenGeneration override path. Reverting `handle_refresh_token_grant` to
/// no-override issuance drops both asserted claims.
#[test]
fn oauth_refresh_token_grant_applies_pretoken_overrides_to_access_token() {
    let (svc, state) = svc_with_pretoken_lambda();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "alice");
    set_user_password(&svc, &pool_id, "alice", "P@ssw0rd!");
    set_lambda_config(
        &state,
        &pool_id,
        json!({"PreTokenGeneration": "arn:aws:lambda:us-east-1:123456789012:function:pretoken"}),
    );

    // Seed a valid refresh token bound to the user/client.
    {
        let mut w = state.write();
        let acct = w.default_mut();
        acct.refresh_tokens.insert(
            "rt-xyz".to_string(),
            crate::state::RefreshTokenData {
                user_pool_id: pool_id.clone(),
                username: "alice".to_string(),
                client_id: client_id.clone(),
                issued_at: Utc::now(),
                auth_context: None,
            },
        );
    }

    let ctx = pretoken_ctx();
    let mut params = std::collections::BTreeMap::new();
    params.insert("grant_type".to_string(), "refresh_token".to_string());
    params.insert("refresh_token".to_string(), "rt-xyz".to_string());
    params.insert("client_id".to_string(), client_id.clone());

    let resp = block_on(handle_oauth2_token(
        &state,
        &params,
        None,
        "us-east-1",
        Some(&ctx),
    ))
    .unwrap();
    let claims = decode_jwt_claims(&resp.access_token);

    assert_eq!(claims["cognito:groups"], json!(["pretoken-admins"]));
    assert_eq!(claims["tenant"], "acme");
}

/// Hosted-UI OAuth implicit grant (`response_type=token`) must route token
/// generation through the PreTokenGeneration override path. The access token is
/// returned in the redirect URL fragment; reverting the `token` branch to
/// no-override issuance drops both asserted claims.
#[test]
fn oauth_implicit_grant_applies_pretoken_overrides_to_access_token() {
    let (svc, state) = svc_with_pretoken_lambda();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "alice");
    set_user_password(&svc, &pool_id, "alice", "P@ssw0rd!");
    set_lambda_config(
        &state,
        &pool_id,
        json!({"PreTokenGeneration": "arn:aws:lambda:us-east-1:123456789012:function:pretoken"}),
    );

    let ctx = pretoken_ctx();
    let req = OAuth2AuthorizeRequest {
        response_type: "token".to_string(),
        client_id: client_id.clone(),
        redirect_uri: "https://app/callback".to_string(),
        scope: None,
        state: None,
        code_challenge: None,
        code_challenge_method: None,
        nonce: None,
        username: Some("alice".to_string()),
        password: Some("P@ssw0rd!".to_string()),
    };

    let outcome = block_on(handle_oauth2_authorize(
        &state,
        &req,
        "us-east-1",
        Some(&ctx),
    ))
    .unwrap();
    let url = match outcome {
        OAuth2AuthorizeOutcome::Redirect(u) => u,
        other => panic!("expected implicit-grant redirect, got {other:?}"),
    };
    // Implicit grant returns tokens in the URL fragment (RFC 6749 §4.2.2).
    let fragment = url
        .split_once('#')
        .expect("redirect must carry a fragment")
        .1;
    let access = fragment
        .split('&')
        .find_map(|kv| kv.strip_prefix("access_token="))
        .expect("fragment must contain access_token");
    // JWT chars are all URL-unreserved, so the token is verbatim in the fragment.
    let claims = decode_jwt_claims(access);

    assert_eq!(claims["cognito:groups"], json!(["pretoken-admins"]));
    assert_eq!(claims["tenant"], "acme");
}

/// A `UsernameAttributes=["email"]` pool stores a generated username, and its
/// users sign in to the Hosted UI with their email, as on AWS. Both grants must
/// accept the email and issue tokens for the stored username. Checking the
/// supplied identifier against the stored usernames directly answers
/// `access_denied`.
#[test]
fn oauth_authorize_signs_in_by_email_in_username_attributes_pool() {
    let (svc, state) = make_svc();
    let resp = block_on(svc.create_user_pool(&make_req(
        "CreateUserPool",
        &json!({"PoolName": "emailpool", "UsernameAttributes": ["email"]}).to_string(),
    )))
    .unwrap();
    let pool_id = resp_json(&resp)["UserPool"]["Id"]
        .as_str()
        .unwrap()
        .to_string();
    let resp = svc
        .create_user_pool_client(&make_req(
            "CreateUserPoolClient",
            &json!({
                "UserPoolId": pool_id,
                "ClientName": "hosted-ui",
                "CallbackURLs": ["https://app/callback"],
                "AllowedOAuthFlows": ["code", "implicit"],
                "AllowedOAuthScopes": ["openid", "email"],
                "AllowedOAuthFlowsUserPoolClient": true,
            })
            .to_string(),
        ))
        .unwrap();
    let client_id = resp_json(&resp)["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();
    let resp = block_on(
        svc.admin_create_user(&make_req(
            "AdminCreateUser",
            &json!({
                "UserPoolId": pool_id,
                "Username": "dana@example.com",
                "MessageAction": "SUPPRESS",
            })
            .to_string(),
        )),
    )
    .unwrap();
    let minted = resp_json(&resp)["User"]["Username"]
        .as_str()
        .unwrap()
        .to_string();
    assert_ne!(minted, "dana@example.com");
    set_user_password(&svc, &pool_id, "dana@example.com", "P@ssw0rd!");

    let authorize = |response_type: &str| {
        let req = OAuth2AuthorizeRequest {
            response_type: response_type.to_string(),
            client_id: client_id.clone(),
            redirect_uri: "https://app/callback".to_string(),
            scope: None,
            state: None,
            code_challenge: None,
            code_challenge_method: None,
            nonce: None,
            username: Some("dana@example.com".to_string()),
            password: Some("P@ssw0rd!".to_string()),
        };
        match block_on(handle_oauth2_authorize(&state, &req, "us-east-1", None)).unwrap() {
            OAuth2AuthorizeOutcome::Redirect(url) => url,
            other => panic!("expected a redirect, got {other:?}"),
        }
    };

    // Authorization code grant: the code redeems to tokens for the stored user.
    let url = authorize("code");
    let code = url
        .split_once('?')
        .and_then(|(_, query)| query.split('&').find_map(|kv| kv.strip_prefix("code=")))
        .unwrap_or_else(|| panic!("redirect must carry a code: {url}"));
    let params = BTreeMap::from([
        ("grant_type".to_string(), "authorization_code".to_string()),
        ("client_id".to_string(), client_id.clone()),
        ("code".to_string(), code.to_string()),
        (
            "redirect_uri".to_string(),
            "https://app/callback".to_string(),
        ),
    ]);
    let tokens = block_on(handle_oauth2_token(
        &state,
        &params,
        None,
        "us-east-1",
        None,
    ))
    .unwrap();
    assert_eq!(decode_jwt_claims(&tokens.access_token)["username"], minted);

    // Implicit grant: tokens in the fragment carry the stored username.
    let url = authorize("token");
    let access = url
        .split_once('#')
        .and_then(|(_, fragment)| {
            fragment
                .split('&')
                .find_map(|kv| kv.strip_prefix("access_token="))
        })
        .unwrap_or_else(|| panic!("redirect must carry an access token: {url}"));
    assert_eq!(decode_jwt_claims(access)["username"], minted);
}

/// With NO PreTokenGeneration trigger configured, the OAuth grant path must mint
/// tokens unchanged: `oauth_pre_token_overrides` returns `None` and
/// `generate_tokens_with_overrides` injects nothing. Guards that the override
/// wiring is inert when the trigger is absent (no phantom `tenant`/group claims).
#[test]
fn oauth_token_grant_without_trigger_is_unchanged() {
    let (svc, state) = svc_with_pretoken_lambda();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "alice");
    set_user_password(&svc, &pool_id, "alice", "P@ssw0rd!");
    // Deliberately skip set_lambda_config: no PreTokenGeneration trigger.

    {
        let mut w = state.write();
        let acct = w.default_mut();
        acct.authorization_codes.insert(
            "code-noop".to_string(),
            AuthorizationCodeData {
                user_pool_id: pool_id.clone(),
                client_id: client_id.clone(),
                username: "alice".to_string(),
                redirect_uri: "https://app/callback".to_string(),
                scopes: vec![],
                code_challenge: None,
                code_challenge_method: None,
                nonce: None,
                issued_at: Utc::now(),
            },
        );
    }

    let ctx = pretoken_ctx();
    let mut params = std::collections::BTreeMap::new();
    params.insert("grant_type".to_string(), "authorization_code".to_string());
    params.insert("code".to_string(), "code-noop".to_string());
    params.insert(
        "redirect_uri".to_string(),
        "https://app/callback".to_string(),
    );
    params.insert("client_id".to_string(), client_id.clone());

    let resp = block_on(handle_oauth2_token(
        &state,
        &params,
        None,
        "us-east-1",
        Some(&ctx),
    ))
    .unwrap();
    let claims = decode_jwt_claims(&resp.access_token);

    // No trigger => no injected overrides. `alice` has no group membership.
    assert!(
        claims.get("tenant").is_none(),
        "no PreTokenGeneration trigger must not inject a `tenant` claim, got {:?}",
        claims.get("tenant")
    );
    assert!(
        claims["cognito:groups"].is_null(),
        "no PreTokenGeneration trigger must not inject `cognito:groups`, got {:?}",
        claims["cognito:groups"]
    );
}

#[test]
fn get_signing_certificate_returns_real_x509_matching_pool_jwt_key() {
    use base64::Engine;
    let (svc, pool_id) = setup_svc_with_pool();

    let req = make_req(
        "GetSigningCertificate",
        &format!(r#"{{"UserPoolId":"{pool_id}"}}"#),
    );
    let resp = svc.get_signing_certificate(&req).unwrap();
    let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let cert_b64 = body["Certificate"].as_str().unwrap();
    let der = base64::engine::general_purpose::STANDARD
        .decode(cert_b64)
        .unwrap();

    assert!(!der.is_empty(), "cert DER should be non-empty");
    assert_eq!(&der[0..2], &[0x30, 0x82], "DER must start with SEQUENCE");
    assert!(
        der.windows(8).any(|w| w == b"fakeclou"),
        "subject should mention fakecloud"
    );
}

// --- user pool replicas ---

fn replica_test_service() -> (CognitoService, String) {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state);
    let pool_resp =
        block_on(svc.create_user_pool(&replica_req("CreateUserPool", json!({"PoolName":"rep"}))))
            .unwrap();
    let pool_json: Value =
        serde_json::from_str(core::str::from_utf8(pool_resp.body.expect_bytes()).unwrap()).unwrap();
    let pool_id = pool_json["UserPool"]["Id"].as_str().unwrap().to_string();
    (svc, pool_id)
}

fn replica_req(action: &str, body: Value) -> AwsRequest {
    AwsRequest {
        service: "cognito-idp".to_string(),
        action: action.to_string(),
        region: "us-east-1".to_string(),
        account_id: "123456789012".to_string(),
        request_id: "test".to_string(),
        headers: http::HeaderMap::new(),
        query_params: std::collections::HashMap::new(),
        body: bytes::Bytes::from(serde_json::to_vec(&body).unwrap()),
        body_stream: parking_lot::Mutex::new(None),
        path_segments: vec![],
        raw_path: "/".to_string(),
        raw_query: String::new(),
        method: http::Method::POST,
        is_query_protocol: false,
        access_key_id: None,
        principal: None,
    }
}

fn body_json(resp: fakecloud_core::service::AwsResponse) -> Value {
    serde_json::from_slice(resp.body.expect_bytes()).unwrap()
}

#[test]
fn user_pool_replica_lifecycle() {
    let (svc, pool_id) = replica_test_service();

    // List on a fresh pool: only the synthesized PRIMARY in the pool's region.
    let listed = body_json(
        svc.list_user_pool_replicas(&replica_req(
            "ListUserPoolReplicas",
            json!({"UserPoolId": pool_id}),
        ))
        .unwrap(),
    );
    let reps = listed["UserPoolReplicas"].as_array().unwrap();
    assert_eq!(reps.len(), 1);
    assert_eq!(reps[0]["Role"], "PRIMARY");
    assert_eq!(reps[0]["RegionName"], "us-east-1");

    // Create a secondary replica.
    let created = body_json(
        svc.create_user_pool_replica(&replica_req(
            "CreateUserPoolReplica",
            json!({"UserPoolId": pool_id, "RegionName": "us-west-2"}),
        ))
        .unwrap(),
    );
    assert_eq!(created["UserPoolReplica"]["RegionName"], "us-west-2");
    assert_eq!(created["UserPoolReplica"]["Role"], "SECONDARY");
    assert_eq!(created["UserPoolReplica"]["Status"], "ACTIVE");
    assert!(created["UserPoolReplica"]["UserPoolArn"]
        .as_str()
        .unwrap()
        .contains(":us-west-2:"));

    // Now list shows PRIMARY + the new SECONDARY.
    let listed = body_json(
        svc.list_user_pool_replicas(&replica_req(
            "ListUserPoolReplicas",
            json!({"UserPoolId": pool_id}),
        ))
        .unwrap(),
    );
    assert_eq!(listed["UserPoolReplicas"].as_array().unwrap().len(), 2);

    // Update its status to INACTIVE.
    let updated = body_json(
        svc.update_user_pool_replica(&replica_req(
            "UpdateUserPoolReplica",
            json!({"UserPoolId": pool_id, "RegionName": "us-west-2", "Status": "INACTIVE"}),
        ))
        .unwrap(),
    );
    assert_eq!(updated["UserPoolReplica"]["Status"], "INACTIVE");

    // Delete it.
    svc.delete_user_pool_replica(&replica_req(
        "DeleteUserPoolReplica",
        json!({"UserPoolId": pool_id, "RegionName": "us-west-2"}),
    ))
    .unwrap();
    let listed = body_json(
        svc.list_user_pool_replicas(&replica_req(
            "ListUserPoolReplicas",
            json!({"UserPoolId": pool_id}),
        ))
        .unwrap(),
    );
    assert_eq!(listed["UserPoolReplicas"].as_array().unwrap().len(), 1);
}

#[test]
fn user_pool_replica_error_paths() {
    let (svc, pool_id) = replica_test_service();

    // Missing pool -> ResourceNotFound.
    let err = svc
        .create_user_pool_replica(&replica_req(
            "CreateUserPoolReplica",
            json!({"UserPoolId": "us-east-1_missing", "RegionName": "us-west-2"}),
        ))
        .err()
        .unwrap();
    assert!(format!("{err:?}").contains("ResourceNotFound"));

    // Primary region as replica -> InvalidParameter.
    let err = svc
        .create_user_pool_replica(&replica_req(
            "CreateUserPoolReplica",
            json!({"UserPoolId": pool_id, "RegionName": "us-east-1"}),
        ))
        .err()
        .unwrap();
    assert!(format!("{err:?}").contains("InvalidParameter"));

    // Update a non-existent replica -> ResourceNotFound.
    let err = svc
        .update_user_pool_replica(&replica_req(
            "UpdateUserPoolReplica",
            json!({"UserPoolId": pool_id, "RegionName": "eu-west-1", "Status": "ACTIVE"}),
        ))
        .err()
        .unwrap();
    assert!(format!("{err:?}").contains("ResourceNotFound"));

    // Bad status -> InvalidParameter (after creating a replica to update).
    svc.create_user_pool_replica(&replica_req(
        "CreateUserPoolReplica",
        json!({"UserPoolId": pool_id, "RegionName": "us-west-2"}),
    ))
    .unwrap();
    let err = svc
        .update_user_pool_replica(&replica_req(
            "UpdateUserPoolReplica",
            json!({"UserPoolId": pool_id, "RegionName": "us-west-2", "Status": "BOGUS"}),
        ))
        .err()
        .unwrap();
    assert!(format!("{err:?}").contains("InvalidParameter"));

    // Delete a non-existent replica -> ResourceNotFound.
    let err = svc
        .delete_user_pool_replica(&replica_req(
            "DeleteUserPoolReplica",
            json!({"UserPoolId": pool_id, "RegionName": "ap-south-1"}),
        ))
        .err()
        .unwrap();
    assert!(format!("{err:?}").contains("ResourceNotFound"));
}

/// No snapshot store (memory mode) -> no persist hook for the CFN provisioner.
#[test]
fn snapshot_hook_is_none_without_store() {
    let (svc, _state) = make_svc();
    assert!(svc.snapshot_hook().is_none());
}

/// With a store, the hook is present and invoking it runs the whole-state
/// persist path the CloudFormation provisioner uses after mutating Cognito
/// state directly.
#[tokio::test]
async fn snapshot_hook_fires_with_store() {
    let (_svc, state) = make_svc();
    let store: std::sync::Arc<dyn fakecloud_persistence::SnapshotStore> =
        std::sync::Arc::new(fakecloud_persistence::MemorySnapshotStore::new());
    let svc = CognitoService::new(state).with_snapshot_store(store);
    let hook = svc
        .snapshot_hook()
        .expect("hook present when a store is set");
    hook().await;
}

/// A SnapshotStore that records the last bytes saved (the real
/// MemorySnapshotStore is a no-op), so a test can assert a write happened.
#[derive(Default)]
struct RecordingStore {
    bytes: std::sync::Mutex<Option<Vec<u8>>>,
}
impl fakecloud_persistence::SnapshotStore for RecordingStore {
    fn load(&self) -> std::io::Result<Option<Vec<u8>>> {
        Ok(self.bytes.lock().unwrap().clone())
    }
    fn save(&self, bytes: &[u8]) -> std::io::Result<()> {
        *self.bytes.lock().unwrap() = Some(bytes.to_vec());
        Ok(())
    }
}

#[test]
fn oauth_token_maps_survive_snapshot_roundtrip() {
    // The Hosted-UI OAuth2 routes (/oauth2/token, /authorize, /revoke, and the
    // code-mint helper) mutate these maps directly; the restart fix writes them
    // through via save_cognito_snapshot (bug-audit 2026-06-20, 0.A4). Prove the
    // maps round-trip through the snapshot so a restart restores issued
    // tokens/codes instead of invalidating them.
    let (svc, pool_id) = setup_svc_with_pool();
    {
        let mut mas = svc.state.write();
        let acct = mas.default_mut();
        acct.access_tokens.insert(
            "access-1".to_string(),
            AccessTokenData {
                user_pool_id: pool_id.clone(),
                username: "alice".to_string(),
                client_id: "client-1".to_string(),
                issued_at: Utc::now(),
                expires_at: None,
                auth_context: None,
            },
        );
        acct.authorization_codes.insert(
            "code-1".to_string(),
            AuthorizationCodeData {
                user_pool_id: pool_id.clone(),
                client_id: "client-1".to_string(),
                username: "alice".to_string(),
                redirect_uri: "https://app/callback".to_string(),
                scopes: vec!["openid".to_string()],
                code_challenge: None,
                code_challenge_method: None,
                nonce: None,
                issued_at: Utc::now(),
            },
        );
    }

    let store: std::sync::Arc<dyn fakecloud_persistence::SnapshotStore> =
        std::sync::Arc::new(RecordingStore::default());
    let lock = tokio::sync::Mutex::new(());
    block_on(save_cognito_snapshot(
        &svc.state,
        Some(store.clone()),
        &lock,
    ));

    let bytes = fakecloud_persistence::SnapshotStore::load(store.as_ref())
        .unwrap()
        .expect("oauth mutation must be written through");
    let snap: CognitoSnapshot = serde_json::from_slice(&bytes).unwrap();
    let accounts = snap.accounts.expect("multi-account snapshot");
    let acct = accounts.default_ref();
    assert!(
        acct.access_tokens.contains_key("access-1"),
        "issued access token must persist"
    );
    assert!(
        acct.authorization_codes.contains_key("code-1"),
        "issued authorization code must persist"
    );
}

#[test]
fn admin_create_user_validates_temporary_password_against_policy() {
    // A supplied TemporaryPassword must satisfy the pool's password policy,
    // exactly like SignUp/AdminSetUserPassword; the old code stored it
    // unchecked, bypassing the policy for admin-provisioned users
    // (bug-audit 2026-06-20, 1.12).
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state);
    let resp = block_on(svc.create_user_pool(&make_req(
        "CreateUserPool",
        r#"{"PoolName":"p","Policies":{"PasswordPolicy":{"MinimumLength":8,"RequireUppercase":true}}}"#,
    )))
    .unwrap();
    let pool_id = serde_json::from_slice::<Value>(resp.body.expect_bytes()).unwrap()["UserPool"]
        ["Id"]
        .as_str()
        .unwrap()
        .to_string();

    // Weak temporary password -> rejected.
    let weak = make_req(
        "AdminCreateUser",
        &format!(r#"{{"UserPoolId":"{pool_id}","Username":"u1","TemporaryPassword":"short"}}"#),
    );
    match block_on(svc.admin_create_user(&weak)) {
        Err(e) => assert_eq!(e.code(), "InvalidPasswordException"),
        Ok(_) => panic!("a weak TemporaryPassword must be rejected"),
    }

    // Policy-conforming temporary password -> accepted.
    let strong = make_req(
        "AdminCreateUser",
        &format!(r#"{{"UserPoolId":"{pool_id}","Username":"u2","TemporaryPassword":"Strong123"}}"#),
    );
    block_on(svc.admin_create_user(&strong)).unwrap();
}

// ── bug-hunt batch 4 (Cognito correctness) ──────────────────────────────

/// Decode a JWT's payload (2nd segment) into a JSON value.
fn decode_jwt_payload(token: &str) -> Value {
    use base64::Engine;
    let b64url = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let part = token.split('.').nth(1).expect("jwt has a payload segment");
    serde_json::from_slice(&b64url.decode(part).unwrap()).unwrap()
}

/// Create a pool + ADMIN_USER_PASSWORD_AUTH client + user (with the given
/// UserAttributes) and set a permanent password. Returns (svc, pool_id,
/// client_id). Extra client body fields can be supplied via `client_extra`.
fn setup_signin(user_attrs: Value, client_extra: Value) -> (CognitoService, String, String) {
    let (svc, pool_id) = setup_svc_with_pool();
    let mut client_body = json!({
        "UserPoolId": pool_id,
        "ClientName": "c",
        "ExplicitAuthFlows": ["ALLOW_ADMIN_USER_PASSWORD_AUTH"],
    });
    for (k, v) in client_extra.as_object().cloned().unwrap_or_default() {
        client_body[k] = v;
    }
    let resp = svc
        .create_user_pool_client(&make_req("CreateUserPoolClient", &client_body.to_string()))
        .unwrap();
    let cb: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let client_id = cb["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    let create = json!({
        "UserPoolId": pool_id,
        "Username": "signinuser",
        "TemporaryPassword": "TempP@ss1!",
        "UserAttributes": user_attrs,
    });
    block_on(svc.admin_create_user(&make_req("AdminCreateUser", &create.to_string()))).unwrap();
    svc.admin_set_user_password(&make_req(
        "AdminSetUserPassword",
        &json!({
            "UserPoolId": pool_id,
            "Username": "signinuser",
            "Password": "P@ssw0rd!",
            "Permanent": true,
        })
        .to_string(),
    ))
    .unwrap();
    (svc, pool_id, client_id)
}

fn admin_signin(svc: &CognitoService, pool_id: &str, client_id: &str, username: &str) -> Value {
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": username, "PASSWORD": "P@ssw0rd!"},
    });
    let resp = block_on(svc.admin_initiate_auth(&make_req("AdminInitiateAuth", &body.to_string())))
        .unwrap();
    serde_json::from_slice(resp.body.expect_bytes()).unwrap()
}

#[test]
fn id_token_carries_identity_claims_but_access_token_does_not() {
    // Finding 1: standard OIDC + custom:* claims must be injected into the id
    // token (never the access token) from the user's attributes.
    let (svc, pool_id, client_id) = setup_signin(
        json!([
            {"Name": "email", "Value": "alice@example.com"},
            {"Name": "email_verified", "Value": "true"},
            {"Name": "name", "Value": "Alice"},
            {"Name": "custom:tier", "Value": "gold"},
        ]),
        json!({}),
    );
    let result = admin_signin(&svc, &pool_id, &client_id, "signinuser");
    let id = decode_jwt_payload(result["AuthenticationResult"]["IdToken"].as_str().unwrap());
    assert_eq!(id["email"], "alice@example.com");
    assert_eq!(id["email_verified"], Value::Bool(true), "must be a bool");
    assert_eq!(id["name"], "Alice");
    assert_eq!(id["custom:tier"], "gold");
    assert_eq!(id["token_use"], "id");

    let access = decode_jwt_payload(
        result["AuthenticationResult"]["AccessToken"]
            .as_str()
            .unwrap(),
    );
    assert!(
        access.get("email").is_none(),
        "access token must not carry email"
    );
    assert!(access.get("name").is_none());
    assert_eq!(access["token_use"], "access");
}

#[test]
fn tokens_reflect_real_group_membership_ordered_by_precedence() {
    // Finding 3: cognito:groups must come from real AdminAddUserToGroup
    // membership on BOTH tokens, ordered by precedence then creation.
    let (svc, pool_id, client_id) = setup_signin(json!([]), json!({}));
    // Two groups: "low" precedence 1 (higher priority), "high" precedence 10.
    for (name, prec) in [("high", 10), ("low", 1)] {
        svc.create_group(&make_req(
            "CreateGroup",
            &json!({"UserPoolId": pool_id, "GroupName": name, "Precedence": prec}).to_string(),
        ))
        .unwrap();
        svc.admin_add_user_to_group(&make_req(
            "AdminAddUserToGroup",
            &json!({"UserPoolId": pool_id, "Username": "signinuser", "GroupName": name})
                .to_string(),
        ))
        .unwrap();
    }
    let result = admin_signin(&svc, &pool_id, &client_id, "signinuser");
    let id = decode_jwt_payload(result["AuthenticationResult"]["IdToken"].as_str().unwrap());
    assert_eq!(
        id["cognito:groups"],
        json!(["low", "high"]),
        "groups ordered by precedence asc"
    );
    let access = decode_jwt_payload(
        result["AuthenticationResult"]["AccessToken"]
            .as_str()
            .unwrap(),
    );
    assert_eq!(access["cognito:groups"], json!(["low", "high"]));
}

#[test]
fn token_validity_honored_from_client_config() {
    // Finding 7: client AccessTokenValidity + TokenValidityUnits drive exp and
    // ExpiresIn; defaults stay 3600s.
    let (svc, pool_id, client_id) = setup_signin(
        json!([]),
        json!({
            "AccessTokenValidity": 2,
            "IdTokenValidity": 30,
            "TokenValidityUnits": {"AccessToken": "hours", "IdToken": "minutes"},
        }),
    );
    let result = admin_signin(&svc, &pool_id, &client_id, "signinuser");
    assert_eq!(result["AuthenticationResult"]["ExpiresIn"], 7200);
    let access = decode_jwt_payload(
        result["AuthenticationResult"]["AccessToken"]
            .as_str()
            .unwrap(),
    );
    let ttl = access["exp"].as_i64().unwrap() - access["iat"].as_i64().unwrap();
    assert_eq!(ttl, 7200, "AccessTokenValidity=2 hours");
    let id = decode_jwt_payload(result["AuthenticationResult"]["IdToken"].as_str().unwrap());
    let id_ttl = id["exp"].as_i64().unwrap() - id["iat"].as_i64().unwrap();
    assert_eq!(id_ttl, 1800, "IdTokenValidity=30 minutes");
}

#[test]
fn token_validity_out_of_range_is_rejected() {
    let (svc, pool_id) = setup_svc_with_pool();
    let bad = [
        json!({"AccessTokenValidity": i64::MAX, "TokenValidityUnits": {"AccessToken": "days"}}),
        json!({"AccessTokenValidity": 86400}), // hours by default: far over 1 day
        json!({"IdTokenValidity": 4, "TokenValidityUnits": {"IdToken": "minutes"}}),
        json!({"RefreshTokenValidity": 3651}), // days: over 10 years
        json!({"RefreshTokenValidity": 59, "TokenValidityUnits": {"RefreshToken": "minutes"}}),
        json!({"AccessTokenValidity": -1}),
    ];
    for extra in &bad {
        let mut body = json!({"UserPoolId": pool_id, "ClientName": "c"});
        for (k, v) in extra.as_object().unwrap() {
            body[k] = v.clone();
        }
        let err = svc
            .create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
            .err()
            .unwrap_or_else(|| panic!("accepted {extra}"));
        assert_eq!(err.code(), "InvalidParameterException", "{extra}");
        assert_eq!(err.message(), "Invalid range for token validity.");
    }
    // Boundaries and the RefreshTokenValidity=0 default are accepted.
    let resp = svc
        .create_user_pool_client(&make_req(
            "CreateUserPoolClient",
            &json!({"UserPoolId": pool_id, "ClientName": "ok",
                    "AccessTokenValidity": 1, "IdTokenValidity": 5,
                    "RefreshTokenValidity": 0,
                    "TokenValidityUnits": {"AccessToken": "days", "IdToken": "minutes"}})
            .to_string(),
        ))
        .unwrap();
    let client_id = resp_json(&resp)["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();
    // UpdateUserPoolClient validates the effective values and leaves the
    // client untouched on failure.
    let err = svc
        .update_user_pool_client(&make_req(
            "UpdateUserPoolClient",
            &json!({"UserPoolId": pool_id, "ClientId": client_id, "ClientName": "renamed",
                    "AccessTokenValidity": i64::MAX})
            .to_string(),
        ))
        .err()
        .expect("huge AccessTokenValidity accepted on update");
    assert_eq!(err.code(), "InvalidParameterException");
    let accounts = svc.state.read();
    let client = &accounts.get("123456789012").unwrap().user_pool_clients[&client_id];
    assert_eq!(client.client_name, "ok");
    assert_eq!(client.access_token_validity, Some(1));
    assert_eq!(refresh_token_validity_secs(client), 30 * 86_400);
}

#[test]
fn omitted_refresh_validity_defaults_to_30_days_in_the_clients_unit() {
    let (svc, pool_id) = setup_svc_with_pool();
    let resp = svc
        .create_user_pool_client(&make_req(
            "CreateUserPoolClient",
            &json!({"UserPoolId": pool_id, "ClientName": "m",
                    "TokenValidityUnits": {"RefreshToken": "minutes"}})
            .to_string(),
        ))
        .unwrap();
    let body = resp_json(&resp);
    assert_eq!(
        body["UserPoolClient"]["RefreshTokenValidity"],
        json!(43_200)
    );
    let client_id = body["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();
    // A later update that touches nothing token-related must still pass.
    svc.update_user_pool_client(&make_req(
        "UpdateUserPoolClient",
        &json!({"UserPoolId": pool_id, "ClientId": client_id, "ClientName": "renamed"}).to_string(),
    ))
    .unwrap();
    let accounts = svc.state.read();
    let client = &accounts.get("123456789012").unwrap().user_pool_clients[&client_id];
    assert_eq!(client.client_name, "renamed");
    assert_eq!(refresh_token_validity_secs(client), 30 * 86_400);
}

#[test]
fn update_user_pool_client_resets_omitted_validity_in_the_new_units() {
    let (svc, pool_id) = setup_svc_with_pool();
    let resp = svc
        .create_user_pool_client(&make_req(
            "CreateUserPoolClient",
            &json!({"UserPoolId": pool_id, "ClientName": "m",
                    "AccessTokenValidity": 30,
                    "TokenValidityUnits": {"AccessToken": "minutes", "RefreshToken": "minutes"}})
            .to_string(),
        ))
        .unwrap();
    let client_id = resp_json(&resp)["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();
    // Units switch to days with RefreshTokenValidity omitted: the stored
    // 43200 (minutes) must not be reread as 43200 days.
    let resp = svc
        .update_user_pool_client(&make_req(
            "UpdateUserPoolClient",
            &json!({"UserPoolId": pool_id, "ClientId": client_id,
                    "TokenValidityUnits": {"RefreshToken": "days"}})
            .to_string(),
        ))
        .unwrap();
    let c = &resp_json(&resp)["UserPoolClient"];
    assert_eq!(c["RefreshTokenValidity"], json!(30));
    // Omitted AccessTokenValidity resets to the default (unset, 1 hour).
    assert!(c
        .get("AccessTokenValidity")
        .is_none_or(|v| v.is_null() || v == 0));
    let accounts = svc.state.read();
    let client = &accounts.get("123456789012").unwrap().user_pool_clients[&client_id];
    assert_eq!(client.access_token_validity, None);
    assert_eq!(refresh_token_validity_secs(client), 30 * 86_400);
}

#[test]
fn stored_huge_token_validity_is_clamped_not_a_panic() {
    let (svc, pool_id, client_id) = setup_signin(json!([]), json!({}));
    {
        let mut accounts = svc.state.write();
        let client = accounts
            .get_mut("123456789012")
            .unwrap()
            .user_pool_clients
            .get_mut(&client_id)
            .unwrap();
        client.access_token_validity = Some(i64::MAX);
        client.id_token_validity = Some(i64::MAX);
        client.refresh_token_validity = Some(i64::MAX);
    }
    let result = admin_signin(&svc, &pool_id, &client_id, "signinuser");
    assert_eq!(result["AuthenticationResult"]["ExpiresIn"], 86_400);
}

#[test]
fn token_validity_defaults_to_one_hour() {
    let (svc, pool_id, client_id) = setup_signin(json!([]), json!({}));
    let result = admin_signin(&svc, &pool_id, &client_id, "signinuser");
    assert_eq!(result["AuthenticationResult"]["ExpiresIn"], 3600);
    let access = decode_jwt_payload(
        result["AuthenticationResult"]["AccessToken"]
            .as_str()
            .unwrap(),
    );
    let ttl = access["exp"].as_i64().unwrap() - access["iat"].as_i64().unwrap();
    assert_eq!(ttl, 3600);
}

#[test]
fn get_user_response_matches_aws_shape() {
    // Finding 2: GetUser (access token) must not leak UserStatus /
    // UserCreateDate / UserLastModifiedDate, and must report MFA settings.
    let (svc, pool_id, username) = setup_svc_with_pool_and_user();
    // Give the user an MFA preference + a fresh access token.
    let token = "acc-token-getuser".to_string();
    {
        let mut mas = svc.state.write();
        let st = mas.default_mut();
        let user = st
            .users
            .get_mut(&pool_id)
            .unwrap()
            .get_mut(&username)
            .unwrap();
        user.mfa_preferences = Some(crate::state::MfaPreferences {
            sms_enabled: false,
            sms_preferred: false,
            software_token_enabled: true,
            software_token_preferred: true,
        });
        st.access_tokens.insert(
            token.clone(),
            AccessTokenData {
                user_pool_id: pool_id.clone(),
                username: username.clone(),
                client_id: "c".to_string(),
                issued_at: Utc::now(),
                expires_at: None,
                auth_context: None,
            },
        );
    }
    let resp = svc
        .get_user(&make_req(
            "GetUser",
            &json!({"AccessToken": token}).to_string(),
        ))
        .unwrap();
    let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert_eq!(body["Username"], username);
    assert!(body["UserAttributes"].is_array());
    assert!(body.get("UserStatus").is_none(), "must not leak UserStatus");
    assert!(body.get("UserCreateDate").is_none());
    assert!(body.get("UserLastModifiedDate").is_none());
    assert_eq!(body["PreferredMfaSetting"], "SOFTWARE_TOKEN_MFA");
    assert_eq!(body["UserMFASettingList"], json!(["SOFTWARE_TOKEN_MFA"]));
}

#[test]
fn list_users_malformed_filter_errors_not_whole_pool() {
    // Finding 4: a non-empty malformed filter is InvalidParameterException,
    // not a silent "return everything". An empty/absent filter returns all.
    let (svc, pool_id) = setup_svc_with_pool();
    for u in ["u1", "u2"] {
        block_on(
            svc.admin_create_user(&make_req(
                "AdminCreateUser",
                &json!({"UserPoolId": pool_id, "Username": u, "TemporaryPassword": "TempP@ss1!"})
                    .to_string(),
            )),
        )
        .unwrap();
    }
    // Malformed (no operator) -> error.
    match svc.list_users(&make_req(
        "ListUsers",
        &json!({"UserPoolId": pool_id, "Filter": "email"}).to_string(),
    )) {
        Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
        Ok(_) => panic!("malformed filter must error"),
    }
    // Empty filter -> all users.
    let resp = svc
        .list_users(&make_req(
            "ListUsers",
            &json!({"UserPoolId": pool_id, "Filter": ""}).to_string(),
        ))
        .unwrap();
    let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert_eq!(body["Users"].as_array().unwrap().len(), 2);
}

#[test]
fn list_users_status_and_user_status_are_distinct_filters() {
    // Finding 5: `status` filters Enabled/Disabled; `cognito:user_status`
    // filters the confirmation status.
    let (svc, pool_id) = setup_svc_with_pool();
    for u in ["enabled_user", "disabled_user"] {
        block_on(
            svc.admin_create_user(&make_req(
                "AdminCreateUser",
                &json!({"UserPoolId": pool_id, "Username": u, "TemporaryPassword": "TempP@ss1!"})
                    .to_string(),
            )),
        )
        .unwrap();
    }
    svc.admin_disable_user(&make_req(
        "AdminDisableUser",
        &json!({"UserPoolId": pool_id, "Username": "disabled_user"}).to_string(),
    ))
    .unwrap();

    // status = "Disabled" -> only the disabled user.
    let resp = svc
        .list_users(&make_req(
            "ListUsers",
            &json!({"UserPoolId": pool_id, "Filter": "status = \"Disabled\""}).to_string(),
        ))
        .unwrap();
    let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let users = body["Users"].as_array().unwrap();
    assert_eq!(users.len(), 1);
    assert_eq!(users[0]["Username"], "disabled_user");

    // cognito:user_status = "FORCE_CHANGE_PASSWORD" -> both (admin-created).
    let resp = svc
        .list_users(&make_req(
            "ListUsers",
            &json!({"UserPoolId": pool_id, "Filter": "cognito:user_status = \"FORCE_CHANGE_PASSWORD\""})
                .to_string(),
        ))
        .unwrap();
    let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert_eq!(body["Users"].as_array().unwrap().len(), 2);
}

#[test]
fn admin_create_user_virtualizes_username_for_username_attributes_pool() {
    // Finding 6: a UsernameAttributes=["email"] pool mints a UUID username and
    // stores the email as an alias; AdminGetUser by the email resolves.
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state);
    let resp = block_on(svc.create_user_pool(&make_req(
        "CreateUserPool",
        &json!({"PoolName": "emailpool", "UsernameAttributes": ["email"]}).to_string(),
    )))
    .unwrap();
    let pb: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let pool_id = pb["UserPool"]["Id"].as_str().unwrap().to_string();

    let resp = block_on(svc.admin_create_user(&make_req(
        "AdminCreateUser",
        &json!({"UserPoolId": pool_id, "Username": "bob@example.com"}).to_string(),
    )))
    .unwrap();
    let cb: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let minted = cb["User"]["Username"].as_str().unwrap();
    assert_ne!(minted, "bob@example.com", "Username must be a minted UUID");
    assert!(
        minted.contains('-'),
        "minted username looks like a UUID: {minted}"
    );
    let attrs = cb["User"]["Attributes"].as_array().unwrap();
    assert!(
        attrs
            .iter()
            .any(|a| a["Name"] == "email" && a["Value"] == "bob@example.com"),
        "email alias attribute stored"
    );

    // AdminGetUser by the email alias resolves to the minted user.
    let resp = svc
        .admin_get_user(&make_req(
            "AdminGetUser",
            &json!({"UserPoolId": pool_id, "Username": "bob@example.com"}).to_string(),
        ))
        .unwrap();
    let gb: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert_eq!(gb["Username"], minted);

    // A second user with the same email alias -> AliasExistsException.
    match block_on(svc.admin_create_user(&make_req(
        "AdminCreateUser",
        &json!({"UserPoolId": pool_id, "Username": "bob@example.com"}).to_string(),
    ))) {
        Err(e) => assert_eq!(e.code(), "AliasExistsException"),
        Ok(_) => panic!("duplicate alias must be AliasExists"),
    }
}

#[test]
fn admin_create_user_keeps_username_verbatim_without_username_attributes() {
    let (svc, pool_id) = setup_svc_with_pool();
    let resp = block_on(svc.admin_create_user(&make_req(
        "AdminCreateUser",
        &json!({"UserPoolId": pool_id, "Username": "plainuser"}).to_string(),
    )))
    .unwrap();
    let cb: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert_eq!(cb["User"]["Username"], "plainuser");
}

#[test]
fn sub_is_immutable_via_update_attributes() {
    // Verify: sub must not be writable via AdminUpdateUserAttributes.
    let (svc, pool_id, username) = setup_svc_with_pool_and_user();
    match svc.admin_update_user_attributes(&make_req(
        "AdminUpdateUserAttributes",
        &json!({
            "UserPoolId": pool_id,
            "Username": username,
            "UserAttributes": [{"Name": "sub", "Value": "hacked"}],
        })
        .to_string(),
    )) {
        Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
        Ok(_) => panic!("sub must be read-only"),
    }
}

// ── bug-hunt batch 4 — Cubic review follow-ups ──────────────────────────

#[test]
fn empty_group_override_clears_real_membership() {
    // Cubic 2: an explicit empty `groupsToOverride` must CLEAR cognito:groups,
    // not leave the real-membership groups in place.
    use crate::service::{generate_tokens_with_overrides, TokenClaims};
    let overrides = json!({
        "claimsAndScopeOverrideDetails": {
            "groupOverrideDetails": { "groupsToOverride": [] }
        }
    });
    let claims = TokenClaims {
        groups: vec!["admins".to_string(), "beta".to_string()],
        ..Default::default()
    };
    let tokens = generate_tokens_with_overrides(
        "us-east-1_abc",
        "client1",
        "sub-1",
        "alice",
        "us-east-1",
        None,
        None,
        None,
        Some(&overrides),
        &claims,
    );
    let id = decode_jwt_payload(&tokens.id_token);
    assert!(
        id.get("cognito:groups").is_none(),
        "empty override must clear cognito:groups: {id}"
    );
    let access = decode_jwt_payload(&tokens.access_token);
    assert!(access.get("cognito:groups").is_none());
}

#[test]
fn absent_group_override_keeps_real_membership() {
    // Complementary to the above: NO groupOverrideDetails leaves real
    // membership intact.
    use crate::service::{generate_tokens_with_overrides, TokenClaims};
    let overrides = json!({
        "claimsAndScopeOverrideDetails": {
            "idTokenGeneration": { "claimsToAddOrOverride": {"x": "y"} }
        }
    });
    let claims = TokenClaims {
        groups: vec!["admins".to_string()],
        ..Default::default()
    };
    let tokens = generate_tokens_with_overrides(
        "us-east-1_abc",
        "client1",
        "sub-1",
        "alice",
        "us-east-1",
        None,
        None,
        None,
        Some(&overrides),
        &claims,
    );
    let id = decode_jwt_payload(&tokens.id_token);
    assert_eq!(id["cognito:groups"], json!(["admins"]));
}

#[test]
fn parse_filter_rejects_malformed_with_operator() {
    // Cubic 4: filters that HAVE an operator but a bad value must be rejected.
    for bad in [
        r#"email = "#,   // empty value
        r#"email = x"#,  // unquoted value
        r#"email = """#, // empty quoted value
        r#"email = "x"#, // unterminated quote
        r#" = "x""#,     // empty attribute
        r#"email"#,      // no operator
    ] {
        assert!(
            parse_filter_expression(bad).is_none(),
            "malformed filter must not parse: {bad:?}"
        );
    }
    // Well-formed still parses.
    assert!(parse_filter_expression(r#"email = "a@b.com""#).is_some());
    assert!(parse_filter_expression(r#"email ^= "a""#).is_some());
}

#[test]
fn list_users_malformed_filter_with_operator_errors() {
    let (svc, pool_id) = setup_svc_with_pool();
    block_on(
        svc.admin_create_user(&make_req(
            "AdminCreateUser",
            &json!({"UserPoolId": pool_id, "Username": "u1", "TemporaryPassword": "TempP@ss1!"})
                .to_string(),
        )),
    )
    .unwrap();
    for bad in [r#"email = "#, r#"email = x"#] {
        match svc.list_users(&make_req(
            "ListUsers",
            &json!({"UserPoolId": pool_id, "Filter": bad}).to_string(),
        )) {
            Err(e) => assert_eq!(e.code(), "InvalidParameterException", "filter {bad:?}"),
            Ok(_) => panic!("malformed filter {bad:?} must error"),
        }
    }
}

#[test]
fn sub_cannot_be_deleted_via_attribute_delete() {
    // Cubic 5: both attribute-delete paths must reject removing `sub`.
    let (svc, pool_id, username) = setup_svc_with_pool_and_user();
    match svc.admin_delete_user_attributes(&make_req(
        "AdminDeleteUserAttributes",
        &json!({
            "UserPoolId": pool_id,
            "Username": username,
            "UserAttributeNames": ["sub"],
        })
        .to_string(),
    )) {
        Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
        Ok(_) => panic!("AdminDeleteUserAttributes must reject deleting sub"),
    }

    // Self-service path (access token).
    let token = "acc-token-delsub".to_string();
    {
        let mut mas = svc.state.write();
        let st = mas.default_mut();
        st.access_tokens.insert(
            token.clone(),
            AccessTokenData {
                user_pool_id: pool_id.clone(),
                username: username.clone(),
                client_id: "c".to_string(),
                issued_at: Utc::now(),
                expires_at: None,
                auth_context: None,
            },
        );
    }
    match svc.delete_user_attributes(&make_req(
        "DeleteUserAttributes",
        &json!({"AccessToken": token, "UserAttributeNames": ["sub"]}).to_string(),
    )) {
        Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
        Ok(_) => panic!("DeleteUserAttributes must reject deleting sub"),
    }
}

/// Create a UsernameAttributes=["email"] pool with a USER_AUTH/CUSTOM_AUTH-capable client
/// and one user created by email. Returns (svc, pool_id, client_id, minted, email).
fn setup_email_alias_pool() -> (CognitoService, String, String, String, String) {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state);
    let resp = block_on(svc.create_user_pool(&make_req(
        "CreateUserPool",
        &json!({"PoolName": "emailpool", "UsernameAttributes": ["email"]}).to_string(),
    )))
    .unwrap();
    let pb: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let pool_id = pb["UserPool"]["Id"].as_str().unwrap().to_string();

    let resp = svc
        .create_user_pool_client(&make_req(
            "CreateUserPoolClient",
            &json!({
                "UserPoolId": pool_id,
                "ClientName": "c",
                "ExplicitAuthFlows": [
                    "ALLOW_USER_AUTH",
                    "ALLOW_CUSTOM_AUTH",
                    "ALLOW_USER_PASSWORD_AUTH",
                    "ALLOW_ADMIN_USER_PASSWORD_AUTH"
                ],
            })
            .to_string(),
        ))
        .unwrap();
    let cb: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let client_id = cb["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    let email = "carol@example.com".to_string();
    let resp = block_on(svc.admin_create_user(&make_req(
        "AdminCreateUser",
        &json!({"UserPoolId": pool_id, "Username": email}).to_string(),
    )))
    .unwrap();
    let ub: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    let minted = ub["User"]["Username"].as_str().unwrap().to_string();
    (svc, pool_id, client_id, minted, email)
}

#[test]
fn custom_auth_resolves_email_alias_to_stored_username() {
    let (svc, _pool_id, client_id, minted, email) = setup_email_alias_pool();
    assert_ne!(
        minted, email,
        "email-based pools store a generated username"
    );

    for username in [&email, &minted] {
        let body = json!({
            "ClientId": client_id,
            "AuthFlow": "CUSTOM_AUTH",
            "AuthParameters": {"USERNAME": username},
        });
        let err = block_on(svc.initiate_auth(&make_req("InitiateAuth", &body.to_string())))
            .err()
            .expect("custom auth requires a DefineAuthChallenge trigger");
        assert_eq!(
            err.code(),
            "InvalidLambdaResponseException",
            "{username} must resolve the user and reach the challenge setup: {err}"
        );
    }
}

#[test]
fn custom_auth_rejects_unknown_email_alias() {
    let (svc, _pool_id, client_id, _minted, _email) = setup_email_alias_pool();
    let body = json!({
        "ClientId": client_id,
        "AuthFlow": "CUSTOM_AUTH",
        "AuthParameters": {"USERNAME": "unknown@example.com"},
    });
    let err = block_on(svc.initiate_auth(&make_req("InitiateAuth", &body.to_string())))
        .err()
        .expect("unknown users must be rejected before the challenge");
    assert_eq!(err.code(), "NotAuthorizedException");
}

#[test]
fn custom_auth_checks_secret_hash_before_resolving_email_alias() {
    let (svc, pool_id, _client_id, minted, email) = setup_email_alias_pool();
    let client = resp_json(
        &svc.create_user_pool_client(&make_req(
            "CreateUserPoolClient",
            &json!({
                "UserPoolId": pool_id,
                "ClientName": "custom-auth-secret",
                "GenerateSecret": true,
                "ExplicitAuthFlows": ["ALLOW_CUSTOM_AUTH"],
            })
            .to_string(),
        ))
        .unwrap(),
    );
    let client_id = client["UserPoolClient"]["ClientId"].as_str().unwrap();
    let client_secret = client["UserPoolClient"]["ClientSecret"].as_str().unwrap();
    let email_hash = crate::service::compute_secret_hash(&email, client_id, client_secret);
    let username_hash = crate::service::compute_secret_hash(&minted, client_id, client_secret);

    for (hash, expected_code) in [
        (None, "NotAuthorizedException"),
        (Some("incorrect"), "NotAuthorizedException"),
        (Some(username_hash.as_str()), "NotAuthorizedException"),
        (Some(email_hash.as_str()), "InvalidLambdaResponseException"),
    ] {
        let mut params = json!({"USERNAME": email});
        if let Some(hash) = hash {
            params["SECRET_HASH"] = json!(hash);
        }
        let body = json!({
            "ClientId": client_id,
            "AuthFlow": "CUSTOM_AUTH",
            "AuthParameters": params,
        });
        let err = block_on(svc.initiate_auth(&make_req("InitiateAuth", &body.to_string())))
            .err()
            .expect("authentication must validate the client secret before the challenge");
        assert_eq!(
            err.code(),
            expected_code,
            "unexpected custom-auth error: {err}"
        );
    }
}

#[test]
fn user_auth_select_challenge_session_resolves_alias() {
    // Cubic 3: USER_AUTH must resolve email/phone aliases before storing the
    // SELECT_CHALLENGE session, so subsequent challenges find the user.
    let (svc, pool_id, client_id, minted, email) = setup_email_alias_pool();
    let resp = block_on(
        svc.initiate_auth(&make_req(
            "InitiateAuth",
            &json!({
                "ClientId": client_id,
                "AuthFlow": "USER_AUTH",
                "AuthParameters": {"USERNAME": email},
            })
            .to_string(),
        )),
    )
    .unwrap();
    let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
    assert_eq!(body["ChallengeName"], "SELECT_CHALLENGE");
    let session = body["Session"].as_str().unwrap();
    // The stashed session must key the minted (UUID) username, not the email.
    let mas = svc.state.read();
    let st = mas.default_ref();
    let sd = st.sessions.get(session).expect("session stored");
    assert_eq!(sd.username, minted);
    assert_eq!(sd.user_pool_id, pool_id);
}

#[test]
fn admin_mutations_accept_email_alias() {
    // Cubic 6: follow-up admin mutations addressed by the original email must
    // resolve to the virtualized (UUID) user.
    let (svc, pool_id, _client_id, minted, email) = setup_email_alias_pool();

    // Create a group and add the user by email.
    svc.create_group(&make_req(
        "CreateGroup",
        &json!({"UserPoolId": pool_id, "GroupName": "g1"}).to_string(),
    ))
    .unwrap();
    svc.admin_add_user_to_group(&make_req(
        "AdminAddUserToGroup",
        &json!({"UserPoolId": pool_id, "Username": email, "GroupName": "g1"}).to_string(),
    ))
    .unwrap();

    // Update attributes by email.
    svc.admin_update_user_attributes(&make_req(
        "AdminUpdateUserAttributes",
        &json!({
            "UserPoolId": pool_id,
            "Username": email,
            "UserAttributes": [{"Name": "name", "Value": "Carol"}],
        })
        .to_string(),
    ))
    .unwrap();

    // Set a password by email.
    svc.admin_set_user_password(&make_req(
        "AdminSetUserPassword",
        &json!({
            "UserPoolId": pool_id,
            "Username": email,
            "Password": "P@ssw0rd!",
            "Permanent": true,
        })
        .to_string(),
    ))
    .unwrap();

    // Disable by email.
    svc.admin_disable_user(&make_req(
        "AdminDisableUser",
        &json!({"UserPoolId": pool_id, "Username": email}).to_string(),
    ))
    .unwrap();

    // Verify all mutations landed on the minted user.
    {
        let mas = svc.state.read();
        let st = mas.default_ref();
        let user = st.users.get(&pool_id).unwrap().get(&minted).unwrap();
        assert!(!user.enabled, "disable resolved via alias");
        assert!(user
            .attributes
            .iter()
            .any(|a| a.name == "name" && a.value == "Carol"));
        assert_eq!(user.password.as_deref(), Some("P@ssw0rd!"));
        let groups = st.user_groups.get(&pool_id).unwrap().get(&minted).unwrap();
        assert_eq!(
            groups,
            &vec!["g1".to_string()],
            "group add resolved via alias"
        );
    }

    // Finally delete by email.
    svc.admin_delete_user(&make_req(
        "AdminDeleteUser",
        &json!({"UserPoolId": pool_id, "Username": email}).to_string(),
    ))
    .unwrap();
    let mas = svc.state.read();
    let st = mas.default_ref();
    assert!(st.users.get(&pool_id).map(|u| u.is_empty()).unwrap_or(true));
}

// ---------------------------------------------------------------------------
// Auth hardening (cognito-hardening batch): MFA enforcement, TOTP validation,
// expired-token / refresh-token expiry, admin SECRET_HASH, existence masking.
// ---------------------------------------------------------------------------

/// Base32 test secret (RFC 6238 vector secret) used to derive real TOTP codes.
const TEST_TOTP_SECRET: &str = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ";

/// Create a client with USER_PASSWORD_AUTH + REFRESH and a confirmed user with
/// a permanent password. Returns (client_id, username).
fn setup_confirmed_user(svc: &CognitoService, pool_id: &str, username: &str) -> String {
    let body = json!({
        "UserPoolId": pool_id,
        "ClientName": "pw-client",
        "ExplicitAuthFlows": ["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
    });
    let resp = svc
        .create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
        .unwrap();
    let client_id = resp_json(&resp)["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();
    block_on(svc.sign_up(&make_req(
        "SignUp",
        &json!({"ClientId": client_id, "Username": username, "Password": "P@ssw0rd!"}).to_string(),
    )))
    .unwrap();
    svc.admin_set_user_password(&make_req(
        "AdminSetUserPassword",
        &json!({"UserPoolId": pool_id, "Username": username, "Password": "P@ssw0rd!", "Permanent": true})
            .to_string(),
    ))
    .unwrap();
    client_id
}

/// H1 + M2: an MFA-ON pool with a TOTP-enrolled user must challenge for the
/// software token before minting tokens. A wrong code is rejected; the real
/// computed TOTP passes and yields tokens.
#[test]
fn mfa_on_pool_enforces_software_token_challenge() {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let svc = CognitoService::new(state);
    let resp = block_on(svc.create_user_pool(&make_req(
        "CreateUserPool",
        &json!({"PoolName": "mfa", "MfaConfiguration": "ON"}).to_string(),
    )))
    .unwrap();
    let pool_id = resp_json(&resp)["UserPool"]["Id"]
        .as_str()
        .unwrap()
        .to_string();
    let client_id = setup_confirmed_user(&svc, &pool_id, "mfauser");

    // Enroll a verified software token for the user.
    {
        let mut accounts = svc.state.write();
        let st = accounts.get_or_create("123456789012");
        let user = st
            .users
            .get_mut(&pool_id)
            .and_then(|u| u.get_mut("mfauser"))
            .unwrap();
        user.totp_secret = Some(TEST_TOTP_SECRET.to_string());
        user.totp_verified = true;
        user.mfa_preferences = Some(crate::state::MfaPreferences {
            sms_enabled: false,
            sms_preferred: false,
            software_token_enabled: true,
            software_token_preferred: true,
        });
    }

    // InitiateAuth returns the MFA challenge, NOT tokens.
    let ia = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "mfauser", "PASSWORD": "P@ssw0rd!"},
    });
    let ch = resp_json(
        &block_on(svc.initiate_auth(&make_req("InitiateAuth", &ia.to_string()))).unwrap(),
    );
    assert_eq!(ch["ChallengeName"], "SOFTWARE_TOKEN_MFA", "got {ch}");
    assert!(
        ch.get("AuthenticationResult").is_none(),
        "tokens must NOT be minted before MFA"
    );
    let session = ch["Session"].as_str().unwrap().to_string();

    // Wrong code -> CodeMismatchException (session is not consumed).
    let bad = json!({
        "ClientId": client_id,
        "ChallengeName": "SOFTWARE_TOKEN_MFA",
        "Session": session,
        "ChallengeResponses": {"USERNAME": "mfauser", "SOFTWARE_TOKEN_MFA_CODE": "000000"},
    });
    let err = block_on(
        svc.respond_to_auth_challenge(&make_req("RespondToAuthChallenge", &bad.to_string())),
    )
    .err()
    .expect("wrong TOTP rejected");
    assert_eq!(err.code(), "CodeMismatchException");

    // Correct computed TOTP -> tokens.
    let code = crate::totp::compute_totp_now(TEST_TOTP_SECRET).unwrap();
    let good = json!({
        "ClientId": client_id,
        "ChallengeName": "SOFTWARE_TOKEN_MFA",
        "Session": session,
        "ChallengeResponses": {"USERNAME": "mfauser", "SOFTWARE_TOKEN_MFA_CODE": code},
    });
    let ok = resp_json(
        &block_on(
            svc.respond_to_auth_challenge(&make_req("RespondToAuthChallenge", &good.to_string())),
        )
        .expect("correct TOTP mints tokens"),
    );
    assert!(
        ok["AuthenticationResult"]["AccessToken"].is_string(),
        "got {ok}"
    );
}

/// Regression: a pool with MFA OFF must NOT introduce a challenge — tokens are
/// minted straight from the password factor.
#[test]
fn mfa_off_pool_still_mints_tokens_directly() {
    let (svc, pool_id) = setup_svc_with_pool();
    let client_id = setup_confirmed_user(&svc, &pool_id, "plainuser");
    let ia = json!({
        "ClientId": client_id,
        "AuthFlow": "USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "plainuser", "PASSWORD": "P@ssw0rd!"},
    });
    let out = resp_json(
        &block_on(svc.initiate_auth(&make_req("InitiateAuth", &ia.to_string()))).unwrap(),
    );
    assert!(
        out["AuthenticationResult"]["AccessToken"].is_string(),
        "got {out}"
    );
}

/// M2: VerifySoftwareToken must reject a code that isn't the real TOTP, and
/// accept the computed one.
#[test]
fn verify_software_token_validates_real_totp() {
    let (svc, pool_id) = setup_svc_with_pool();
    let _client_id = setup_confirmed_user(&svc, &pool_id, "totpuser");

    // Seed the secret + an access token for the user (as AssociateSoftwareToken
    // would leave things pre-verification).
    let access_token = "at-totp".to_string();
    {
        let mut accounts = svc.state.write();
        let st = accounts.get_or_create("123456789012");
        let user = st
            .users
            .get_mut(&pool_id)
            .and_then(|u| u.get_mut("totpuser"))
            .unwrap();
        user.totp_secret = Some(TEST_TOTP_SECRET.to_string());
        user.totp_verified = false;
        st.access_tokens.insert(
            access_token.clone(),
            AccessTokenData {
                user_pool_id: pool_id.clone(),
                username: "totpuser".to_string(),
                client_id: "c".to_string(),
                issued_at: chrono::Utc::now(),
                expires_at: Some(chrono::Utc::now() + chrono::Duration::hours(1)),
                auth_context: None,
            },
        );
    }

    let bad = json!({"AccessToken": access_token, "UserCode": "000000"});
    let err = svc
        .verify_software_token(&make_req("VerifySoftwareToken", &bad.to_string()))
        .err()
        .expect("wrong TOTP rejected");
    assert_eq!(err.code(), "EnableSoftwareTokenMFAException");

    let code = crate::totp::compute_totp_now(TEST_TOTP_SECRET).unwrap();
    let good = json!({"AccessToken": access_token, "UserCode": code});
    let ok = resp_json(
        &svc.verify_software_token(&make_req("VerifySoftwareToken", &good.to_string()))
            .expect("correct TOTP accepted"),
    );
    assert_eq!(ok["Status"], "SUCCESS");
}

/// M3: ChangePassword must reject an expired access token.
#[test]
fn change_password_rejects_expired_token() {
    let (svc, pool_id) = setup_svc_with_pool();
    let _client_id = setup_confirmed_user(&svc, &pool_id, "cpuser");

    let expired = "at-expired".to_string();
    let fresh = "at-fresh".to_string();
    {
        let mut accounts = svc.state.write();
        let st = accounts.get_or_create("123456789012");
        st.access_tokens.insert(
            expired.clone(),
            AccessTokenData {
                user_pool_id: pool_id.clone(),
                username: "cpuser".to_string(),
                client_id: "c".to_string(),
                issued_at: chrono::Utc::now() - chrono::Duration::hours(2),
                expires_at: Some(chrono::Utc::now() - chrono::Duration::hours(1)),
                auth_context: None,
            },
        );
        st.access_tokens.insert(
            fresh.clone(),
            AccessTokenData {
                user_pool_id: pool_id.clone(),
                username: "cpuser".to_string(),
                client_id: "c".to_string(),
                issued_at: chrono::Utc::now(),
                expires_at: Some(chrono::Utc::now() + chrono::Duration::hours(1)),
                auth_context: None,
            },
        );
    }

    let body = json!({
        "AccessToken": expired,
        "PreviousPassword": "P@ssw0rd!",
        "ProposedPassword": "N3wP@ssw0rd!",
    });
    let err = svc
        .change_password(&make_req("ChangePassword", &body.to_string()))
        .err()
        .expect("expired token rejected");
    assert_eq!(err.code(), "NotAuthorizedException");

    // A fresh token still works.
    let body = json!({
        "AccessToken": fresh,
        "PreviousPassword": "P@ssw0rd!",
        "ProposedPassword": "N3wP@ssw0rd!",
    });
    svc.change_password(&make_req("ChangePassword", &body.to_string()))
        .expect("fresh token accepted");
}

/// L2: an expired refresh token can no longer mint access tokens.
#[test]
fn refresh_token_expiry_enforced() {
    let (svc, pool_id) = setup_svc_with_pool();
    let body = json!({
        "UserPoolId": pool_id,
        "ClientName": "rt-client",
        "ExplicitAuthFlows": ["ALLOW_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
        "RefreshTokenValidity": 1,
        "TokenValidityUnits": {"RefreshToken": "days"}
    });
    let resp = svc
        .create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
        .unwrap();
    let client_id = resp_json(&resp)["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();
    block_on(svc.sign_up(&make_req(
        "SignUp",
        &json!({"ClientId": client_id, "Username": "rtuser", "Password": "P@ssw0rd!"}).to_string(),
    )))
    .unwrap();

    let stale = "rt-stale".to_string();
    let fresh = "rt-fresh".to_string();
    {
        let mut accounts = svc.state.write();
        let st = accounts.get_or_create("123456789012");
        st.refresh_tokens.insert(
            stale.clone(),
            crate::state::RefreshTokenData {
                user_pool_id: pool_id.clone(),
                username: "rtuser".to_string(),
                client_id: client_id.clone(),
                issued_at: chrono::Utc::now() - chrono::Duration::days(2),
                auth_context: None,
            },
        );
        st.refresh_tokens.insert(
            fresh.clone(),
            crate::state::RefreshTokenData {
                user_pool_id: pool_id.clone(),
                username: "rtuser".to_string(),
                client_id: client_id.clone(),
                issued_at: chrono::Utc::now(),
                auth_context: None,
            },
        );
    }

    let stale_body = json!({
        "ClientId": client_id,
        "AuthFlow": "REFRESH_TOKEN_AUTH",
        "AuthParameters": {"REFRESH_TOKEN": stale},
    });
    let err = block_on(svc.initiate_auth(&make_req("InitiateAuth", &stale_body.to_string())))
        .err()
        .expect("expired refresh token rejected");
    assert_eq!(err.code(), "NotAuthorizedException");

    let fresh_body = json!({
        "ClientId": client_id,
        "AuthFlow": "REFRESH_TOKEN_AUTH",
        "AuthParameters": {"REFRESH_TOKEN": fresh},
    });
    let out = resp_json(
        &block_on(svc.initiate_auth(&make_req("InitiateAuth", &fresh_body.to_string()))).unwrap(),
    );
    assert!(
        out["AuthenticationResult"]["AccessToken"].is_string(),
        "got {out}"
    );
}

/// M4: AdminInitiateAuth must enforce SECRET_HASH for confidential clients.
#[test]
fn admin_initiate_auth_enforces_secret_hash() {
    let (svc, pool_id) = setup_svc_with_pool();
    let body = json!({
        "UserPoolId": pool_id,
        "ClientName": "admin-sec",
        "GenerateSecret": true,
        "ExplicitAuthFlows": ["ALLOW_ADMIN_USER_PASSWORD_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"]
    });
    let resp = svc
        .create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
        .unwrap();
    let rb = resp_json(&resp);
    let client_id = rb["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();
    let client_secret = rb["UserPoolClient"]["ClientSecret"]
        .as_str()
        .unwrap()
        .to_string();

    block_on(svc.admin_create_user(&make_req(
        "AdminCreateUser",
        &json!({"UserPoolId": pool_id, "Username": "au"}).to_string(),
    )))
    .unwrap();
    svc.admin_set_user_password(&make_req(
        "AdminSetUserPassword",
        &json!({"UserPoolId": pool_id, "Username": "au", "Password": "P@ssw0rd!", "Permanent": true})
            .to_string(),
    ))
    .unwrap();

    // No SECRET_HASH -> rejected.
    let ia = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_USER_PASSWORD_AUTH",
        "AuthParameters": {"USERNAME": "au", "PASSWORD": "P@ssw0rd!"},
    });
    let err = block_on(svc.admin_initiate_auth(&make_req("AdminInitiateAuth", &ia.to_string())))
        .err()
        .expect("admin auth without SECRET_HASH rejected");
    assert_eq!(err.code(), "NotAuthorizedException");

    // Correct SECRET_HASH -> success.
    let ia = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_USER_PASSWORD_AUTH",
        "AuthParameters": {
            "USERNAME": "au", "PASSWORD": "P@ssw0rd!",
            "SECRET_HASH": crate::service::compute_secret_hash("au", &client_id, &client_secret),
        },
    });
    block_on(svc.admin_initiate_auth(&make_req("AdminInitiateAuth", &ia.to_string())))
        .expect("admin auth with SECRET_HASH succeeds");
}

/// L3: with PreventUserExistenceErrors=ENABLED, ForgotPassword for an unknown
/// user returns fake CodeDeliveryDetails instead of leaking UserNotFound.
#[test]
fn forgot_password_masks_unknown_user_when_prevented() {
    let (svc, pool_id) = setup_svc_with_pool();

    let masked = svc
        .create_user_pool_client(&make_req(
            "CreateUserPoolClient",
            &json!({
                "UserPoolId": pool_id,
                "ClientName": "masked",
                "PreventUserExistenceErrors": "ENABLED"
            })
            .to_string(),
        ))
        .unwrap();
    let masked_id = resp_json(&masked)["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    let leaky = svc
        .create_user_pool_client(&make_req(
            "CreateUserPoolClient",
            &json!({
                "UserPoolId": pool_id,
                "ClientName": "leaky",
                "PreventUserExistenceErrors": "LEGACY"
            })
            .to_string(),
        ))
        .unwrap();
    let leaky_id = resp_json(&leaky)["UserPoolClient"]["ClientId"]
        .as_str()
        .unwrap()
        .to_string();

    // Masking client: unknown user -> success shape with CodeDeliveryDetails.
    let out = resp_json(
        &block_on(svc.forgot_password(&make_req(
            "ForgotPassword",
            &json!({"ClientId": masked_id, "Username": "ghost"}).to_string(),
        )))
        .expect("masked ForgotPassword succeeds for unknown user"),
    );
    assert_eq!(out["CodeDeliveryDetails"]["DeliveryMedium"], "EMAIL");

    // Non-masking client: unknown user -> UserNotFoundException.
    let err = block_on(svc.forgot_password(&make_req(
        "ForgotPassword",
        &json!({"ClientId": leaky_id, "Username": "ghost"}).to_string(),
    )))
    .err()
    .expect("non-masking ForgotPassword leaks existence");
    assert_eq!(err.code(), "UserNotFoundException");
}

/// L1: /oauth2/userInfo must reject an expired access token instead of
/// returning the user's claims.
#[test]
fn oauth2_userinfo_rejects_expired_token() {
    let (svc, pool_id) = setup_svc_with_pool();
    let _client_id = setup_confirmed_user(&svc, &pool_id, "uiuser");

    let expired = "at-ui-expired".to_string();
    let fresh = "at-ui-fresh".to_string();
    {
        let mut accounts = svc.state.write();
        let st = accounts.get_or_create("123456789012");
        for (tok, exp) in [
            (&expired, chrono::Utc::now() - chrono::Duration::hours(1)),
            (&fresh, chrono::Utc::now() + chrono::Duration::hours(1)),
        ] {
            st.access_tokens.insert(
                tok.clone(),
                AccessTokenData {
                    user_pool_id: pool_id.clone(),
                    username: "uiuser".to_string(),
                    client_id: "c".to_string(),
                    issued_at: chrono::Utc::now(),
                    expires_at: Some(exp),
                    auth_context: None,
                },
            );
        }
    }

    assert!(crate::service::handle_oauth2_userinfo(&svc.state, &expired).is_err());
    let claims = crate::service::handle_oauth2_userinfo(&svc.state, &fresh)
        .expect("fresh token returns claims");
    assert_eq!(claims["username"], "uiuser");
}

// ---------------------------------------------------------------------
// New operations from the 2026-08-31 model refresh
// ---------------------------------------------------------------------

/// Create an M2M app client with a secret and the client_credentials flow.
fn create_m2m_client(svc: &CognitoService, pool_id: &str, scopes: &[&str]) -> (String, String) {
    let body = json!({
        "UserPoolId": pool_id,
        "ClientName": "m2m-client",
        "GenerateSecret": true,
        "AllowedOAuthFlows": ["client_credentials"],
        "AllowedOAuthScopes": scopes,
        "AllowedOAuthFlowsUserPoolClient": true,
    });
    let req = make_req("CreateUserPoolClient", &body.to_string());
    let b = resp_json(&svc.create_user_pool_client(&req).unwrap());
    (
        b["UserPoolClient"]["ClientId"]
            .as_str()
            .unwrap()
            .to_string(),
        b["UserPoolClient"]["ClientSecret"]
            .as_str()
            .unwrap()
            .to_string(),
    )
}

#[test]
fn get_client_token_issues_an_m2m_access_token() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, secret) = create_m2m_client(&svc, &pool_id, &["api/read", "api/write"]);

    let body = json!({ "ClientId": client_id, "Secret": secret, "Scopes": ["api/read"] });
    let resp =
        block_on(svc.get_client_token(&make_req("GetClientToken", &body.to_string()))).unwrap();
    let b = resp_json(&resp);
    let result = &b["ClientAuthenticationResult"];
    assert_eq!(result["TokenType"], "Bearer");
    assert!(result["ExpiresIn"].as_i64().unwrap() > 0);
    let token = result["AccessToken"].as_str().unwrap();
    // A real JWT: three dot-separated segments.
    assert_eq!(token.split('.').count(), 3, "{token}");

    // The token is registered, so the pool can resolve its owner later.
    {
        let state = _state_of(&svc);
        let accounts = state.read();
        let acct = accounts.get("123456789012").unwrap();
        let data = acct.access_tokens.get(token).expect("token registered");
        assert_eq!(data.client_id, client_id);
        assert_eq!(data.user_pool_id, pool_id);
    }
}

fn _state_of(svc: &CognitoService) -> crate::state::SharedCognitoState {
    svc.state.clone()
}

#[test]
fn get_client_token_enforces_secret_flow_and_scopes() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let (client_id, secret) = create_m2m_client(&svc, &pool_id, &["api/read"]);

    // A wrong secret is not authorized.
    let body = json!({ "ClientId": client_id, "Secret": "wrong" });
    let err = expect_err(block_on(
        svc.get_client_token(&make_req("GetClientToken", &body.to_string())),
    ));
    assert_eq!(err.code(), "NotAuthorizedException");

    // A scope the client is not registered for is rejected rather than
    // silently narrowed.
    let body = json!({ "ClientId": client_id, "Secret": secret, "Scopes": ["api/admin"] });
    let err = expect_err(block_on(
        svc.get_client_token(&make_req("GetClientToken", &body.to_string())),
    ));
    assert_eq!(err.code(), "InvalidParameterException");

    // An unknown client does not exist.
    let body = json!({ "ClientId": "no-such-client", "Secret": "x" });
    let err = expect_err(block_on(
        svc.get_client_token(&make_req("GetClientToken", &body.to_string())),
    ));
    assert_eq!(err.code(), "ResourceNotFoundException");

    // A public client (no secret, no client_credentials flow) cannot use it.
    let plain_client = create_client(&svc, &pool_id);
    let body = json!({ "ClientId": plain_client, "Secret": "anything" });
    let err = expect_err(block_on(
        svc.get_client_token(&make_req("GetClientToken", &body.to_string())),
    ));
    assert_eq!(err.code(), "NotAuthorizedException");
}

#[test]
fn admin_delete_software_token_clears_secret_and_preference() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "totp-user");

    // Register a TOTP factor and prefer it.
    {
        let state = _state_of(&svc);
        let mut accounts = state.write();
        let acct = accounts.get_or_create("123456789012");
        let user = acct
            .users
            .get_mut(&pool_id)
            .unwrap()
            .get_mut("totp-user")
            .unwrap();
        user.totp_secret = Some("JBSWY3DPEHPK3PXP".to_string());
        user.mfa_preferences = Some(crate::state::MfaPreferences {
            sms_enabled: false,
            sms_preferred: false,
            software_token_enabled: true,
            software_token_preferred: true,
        });
    }

    let body = json!({ "UserPoolId": pool_id, "Username": "totp-user" });
    svc.admin_delete_software_token(&make_req("AdminDeleteSoftwareToken", &body.to_string()))
        .unwrap();

    let state = _state_of(&svc);
    let accounts = state.read();
    let user = accounts
        .get("123456789012")
        .unwrap()
        .users
        .get(&pool_id)
        .unwrap()
        .get("totp-user")
        .unwrap();
    assert!(user.totp_secret.is_none(), "secret cleared");
    let prefs = user.mfa_preferences.as_ref().unwrap();
    // A factor that no longer exists must not still be advertised.
    assert!(!prefs.software_token_enabled);
    assert!(!prefs.software_token_preferred);
}

#[test]
fn admin_delete_software_token_reports_missing_pool_and_user() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);

    let body = json!({ "UserPoolId": pool_id, "Username": "ghost" });
    let err = expect_err(
        svc.admin_delete_software_token(&make_req("AdminDeleteSoftwareToken", &body.to_string())),
    );
    assert_eq!(err.code(), "UserNotFoundException");

    let body = json!({ "UserPoolId": "us-east-1_missing", "Username": "x" });
    let err = expect_err(
        svc.admin_delete_software_token(&make_req("AdminDeleteSoftwareToken", &body.to_string())),
    );
    assert_eq!(err.code(), "ResourceNotFoundException");
}

#[test]
fn describe_terms_by_client_resolves_by_client_and_name() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);

    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "TermsName": "tos",
        "TermsSource": "LINK",
        "Enforcement": "NONE",
    });
    svc.create_terms(&make_req("CreateTerms", &body.to_string()))
        .unwrap();

    let body = json!({ "UserPoolId": pool_id, "ClientId": client_id, "TermsName": "tos" });
    let b = resp_json(
        &svc.describe_terms_by_client(&make_req("DescribeTermsByClient", &body.to_string()))
            .unwrap(),
    );
    assert_eq!(b["Terms"]["TermsName"], "tos");
    assert_eq!(b["Terms"]["ClientId"], client_id.as_str());

    // A different name, or a different client, does not match.
    for body in [
        json!({ "UserPoolId": pool_id, "ClientId": client_id, "TermsName": "other" }),
        json!({ "UserPoolId": pool_id, "ClientId": "other-client", "TermsName": "tos" }),
    ] {
        let err = expect_err(
            svc.describe_terms_by_client(&make_req("DescribeTermsByClient", &body.to_string())),
        );
        assert_eq!(err.code(), "ResourceNotFoundException");
    }
}

// ── Custom ids and seeded software tokens ──

#[test]
fn create_user_pool_takes_id_from_custom_id_tag() {
    let (svc, _) = make_svc();
    let body = json!({"PoolName": "local", "UserPoolTags": {"_custom_id_": "us-east-1_Local"}});
    let req = make_req("CreateUserPool", &body.to_string());
    let resp = block_on(svc.create_user_pool(&req)).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UserPool"]["Id"], "us-east-1_Local");
    assert!(b["UserPool"]["Arn"]
        .as_str()
        .unwrap()
        .ends_with(":userpool/us-east-1_Local"));

    let err = expect_err(block_on(svc.create_user_pool(&req)));
    assert_eq!(err.code(), "InvalidParameterException");

    for bad in ["eu-west-1_Local", "us-east-1_", "us-east-1_lo-cal", "Local"] {
        let body = json!({"PoolName": "bad", "UserPoolTags": {"_custom_id_": bad}});
        let req = make_req("CreateUserPool", &body.to_string());
        let err = expect_err(block_on(svc.create_user_pool(&req)));
        assert_eq!(err.code(), "InvalidParameterException", "{bad}");
    }
}

#[test]
fn create_user_pool_client_takes_id_from_custom_id_name() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "ClientName": "_custom_id_:localclient"});
    let req = make_req("CreateUserPoolClient", &body.to_string());
    let resp = svc.create_user_pool_client(&req).unwrap();
    let b = resp_json(&resp);
    assert_eq!(b["UserPoolClient"]["ClientId"], "localclient");

    let err = expect_err(svc.create_user_pool_client(&req));
    assert_eq!(err.code(), "InvalidParameterException");

    for bad in [
        "_custom_id_:",
        "_custom_id_:local client",
        "_custom_id_:local-client",
    ] {
        let body = json!({"UserPoolId": pool_id, "ClientName": bad});
        let req = make_req("CreateUserPoolClient", &body.to_string());
        let err = expect_err(svc.create_user_pool_client(&req));
        assert_eq!(err.code(), "InvalidParameterException", "{bad}");
    }
}

#[test]
fn set_software_token_enrolls_a_verified_secret() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    admin_create_user_helper(&svc, &pool_id, "alice");

    set_software_token(&state, &pool_id, "alice", "JBSWY3DPEHPK3PXP").unwrap();
    {
        let mas = state.read();
        let user = &mas.default_ref().users[&pool_id]["alice"];
        assert_eq!(user.totp_secret.as_deref(), Some("JBSWY3DPEHPK3PXP"));
        assert!(user.totp_verified);
    }

    assert_eq!(
        set_software_token(&state, &pool_id, "alice", "not base32!"),
        Err(SetSoftwareTokenError::InvalidSecret)
    );
    assert_eq!(
        set_software_token(&state, &pool_id, "alice", ""),
        Err(SetSoftwareTokenError::InvalidSecret)
    );
    assert_eq!(
        set_software_token(&state, &pool_id, "alice", "ŁŁŁŁŁŁŁŁ"),
        Err(SetSoftwareTokenError::InvalidSecret)
    );
    assert_eq!(
        set_software_token(&state, &pool_id, "bob", "JBSWY3DPEHPK3PXP"),
        Err(SetSoftwareTokenError::UserNotFound)
    );
    assert_eq!(
        set_software_token(&state, "us-east-1_missing", "alice", "JBSWY3DPEHPK3PXP"),
        Err(SetSoftwareTokenError::UserNotFound)
    );
}

#[test]
fn set_software_token_resolves_an_email_alias() {
    let (svc, state) = make_svc();
    let resp = block_on(svc.create_user_pool(&make_req(
        "CreateUserPool",
        &json!({"PoolName": "emailpool", "UsernameAttributes": ["email"]}).to_string(),
    )))
    .unwrap();
    let pool_id = resp_json(&resp)["UserPool"]["Id"]
        .as_str()
        .unwrap()
        .to_string();
    let resp = block_on(svc.admin_create_user(&make_req(
        "AdminCreateUser",
        &json!({"UserPoolId": pool_id, "Username": "carol@example.com"}).to_string(),
    )))
    .unwrap();
    let minted = resp_json(&resp)["User"]["Username"]
        .as_str()
        .unwrap()
        .to_string();
    assert_ne!(minted, "carol@example.com");

    set_software_token(&state, &pool_id, "carol@example.com", "JBSWY3DPEHPK3PXP").unwrap();
    let mas = state.read();
    let user = &mas.default_ref().users[&pool_id][&minted];
    assert_eq!(user.totp_secret.as_deref(), Some("JBSWY3DPEHPK3PXP"));
    assert!(user.totp_verified);
    assert!(!mas.default_ref().users[&pool_id].contains_key("carol@example.com"));
}

/// Create the `us-east-1_Local` pool with the `localclient` app client and an
/// `ivan` user, returning the pool ARN and a refresh token issued to ivan.
fn custom_id_pool_with_refresh_token(svc: &CognitoService) -> (String, String) {
    let body = json!({"PoolName": "local", "UserPoolTags": {"_custom_id_": "us-east-1_Local"}});
    let resp =
        block_on(svc.create_user_pool(&make_req("CreateUserPool", &body.to_string()))).unwrap();
    let arn = resp_json(&resp)["UserPool"]["Arn"]
        .as_str()
        .unwrap()
        .to_string();
    let body = json!({
        "UserPoolId": "us-east-1_Local",
        "ClientName": "_custom_id_:localclient",
        "ExplicitAuthFlows": ["ADMIN_NO_SRP_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    });
    svc.create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
        .unwrap();
    admin_create_user_helper(svc, "us-east-1_Local", "ivan");
    set_user_password(svc, "us-east-1_Local", "ivan", "SecurePass1!");
    let body = json!({
        "UserPoolId": "us-east-1_Local",
        "ClientId": "localclient",
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {"USERNAME": "ivan", "PASSWORD": "SecurePass1!"},
    });
    let resp = block_on(svc.admin_initiate_auth(&make_req("AdminInitiateAuth", &body.to_string())))
        .unwrap();
    let rt = resp_json(&resp)["AuthenticationResult"]["RefreshToken"]
        .as_str()
        .unwrap()
        .to_string();
    (arn, rt)
}

fn refresh_with(svc: &CognitoService, rt: &str) -> Result<AwsResponse, AwsServiceError> {
    let body = json!({"RefreshToken": rt, "ClientId": "localclient"});
    block_on(
        svc.get_tokens_from_refresh_token(&make_req(
            "GetTokensFromRefreshToken",
            &body.to_string(),
        )),
    )
}

#[test]
fn deleted_custom_id_pool_leaves_nothing_for_its_successor() {
    let (svc, state) = make_svc();
    let (arn, old_rt) = custom_id_pool_with_refresh_token(&svc);
    refresh_with(&svc, &old_rt).unwrap();

    let body = json!({"ResourceArn": arn, "Tags": {"env": "old"}});
    svc.tag_resource(&make_req("TagResource", &body.to_string()))
        .unwrap();
    let body = json!({"UserPoolId": "us-east-1_Local", "CSS": ".banner { background: red; }"});
    svc.set_ui_customization(&make_req("SetUICustomization", &body.to_string()))
        .unwrap();
    let body = json!({
        "UserPoolId": "us-east-1_Local",
        "ClientId": "localclient",
        "CompromisedCredentialsRiskConfiguration": {"Actions": {"EventAction": "BLOCK"}},
    });
    svc.set_risk_configuration(&make_req("SetRiskConfiguration", &body.to_string()))
        .unwrap();

    let body = json!({"UserPoolId": "us-east-1_Local"});
    svc.delete_user_pool(&make_req("DeleteUserPool", &body.to_string()))
        .unwrap();
    let (_, new_rt) = custom_id_pool_with_refresh_token(&svc);

    let err = expect_err(refresh_with(&svc, &old_rt));
    assert_eq!(err.code(), "NotAuthorizedException");
    refresh_with(&svc, &new_rt).unwrap();

    let body = json!({"ResourceArn": arn});
    let resp = svc
        .list_tags_for_resource(&make_req("ListTagsForResource", &body.to_string()))
        .unwrap();
    assert_eq!(resp_json(&resp)["Tags"], json!({}));
    let mas = state.read();
    let st = mas.default_ref();
    assert!(st.ui_customizations.is_empty());
    assert!(st.risk_configurations.is_empty());
    assert_eq!(st.refresh_tokens.len(), 1);
}

#[test]
fn deleted_custom_id_client_leaves_nothing_for_its_successor() {
    let (svc, state) = make_svc();
    let (_, old_rt) = custom_id_pool_with_refresh_token(&svc);
    let body = json!({
        "UserPoolId": "us-east-1_Local",
        "ClientId": "localclient",
        "CompromisedCredentialsRiskConfiguration": {"Actions": {"EventAction": "BLOCK"}},
    });
    svc.set_risk_configuration(&make_req("SetRiskConfiguration", &body.to_string()))
        .unwrap();

    let body = json!({"UserPoolId": "us-east-1_Local", "ClientId": "localclient"});
    svc.delete_user_pool_client(&make_req("DeleteUserPoolClient", &body.to_string()))
        .unwrap();
    {
        let mas = state.read();
        let st = mas.default_ref();
        assert!(st.refresh_tokens.is_empty());
        assert!(st.access_tokens.is_empty());
        assert!(st.risk_configurations.is_empty());
    }
    let body = json!({
        "UserPoolId": "us-east-1_Local",
        "ClientName": "_custom_id_:localclient",
        "ExplicitAuthFlows": ["ADMIN_NO_SRP_AUTH", "ALLOW_REFRESH_TOKEN_AUTH"],
    });
    svc.create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
        .unwrap();
    expect_err(refresh_with(&svc, &old_rt));
}

#[test]
fn custom_client_id_on_missing_pool_is_resource_not_found() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    let body = json!({"UserPoolId": pool_id, "ClientName": "_custom_id_:taken"});
    svc.create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
        .unwrap();
    // The id is taken, but the missing pool is reported first.
    let body = json!({"UserPoolId": "us-east-1_missing", "ClientName": "_custom_id_:taken"});
    let err = expect_err(
        svc.create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string())),
    );
    assert_eq!(err.code(), "ResourceNotFoundException");
}

#[test]
fn custom_client_secret_is_the_clients_secret() {
    let (svc, state) = make_svc();
    let pool_id = create_pool(&svc);
    let secret = "local_dev_client_secret+0123456789";
    let body = json!({"UserPoolId": pool_id, "ClientName": "app", "ClientSecret": secret});
    let resp = svc
        .create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
        .unwrap();
    let created = resp_json(&resp);
    assert_eq!(created["UserPoolClient"]["ClientSecret"], secret);
    let client_id = created["UserPoolClient"]["ClientId"].as_str().unwrap();
    assert_eq!(
        state.read().default_ref().user_pool_clients[client_id]
            .client_secret
            .as_deref(),
        Some(secret)
    );
}

#[test]
fn custom_client_secret_is_validated() {
    let (svc, _) = make_svc();
    let pool_id = create_pool(&svc);
    for (secret, generate, constraint) in [
        ("a".repeat(23), false, "length greater than or equal to 24"),
        ("a".repeat(65), false, "length less than or equal to 64"),
        (
            "has-a-dash-0123456789abcdef".to_string(),
            false,
            "regular expression pattern",
        ),
        ("a".repeat(24), true, "GenerateSecret"),
    ] {
        let body = json!({
            "UserPoolId": pool_id,
            "ClientName": "app",
            "ClientSecret": secret,
            "GenerateSecret": generate,
        });
        let err = expect_err(
            svc.create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string())),
        );
        assert_eq!(err.code(), "InvalidParameterException");
        assert!(err.message().contains(constraint), "{}", err.message());
        assert!(!err.message().contains(&secret), "{}", err.message());
    }
    for secret in ["a".repeat(24), "a".repeat(64)] {
        let body = json!({"UserPoolId": pool_id, "ClientName": "app", "ClientSecret": secret});
        svc.create_user_pool_client(&make_req("CreateUserPoolClient", &body.to_string()))
            .unwrap();
    }
}

#[test]
fn delete_user_pool_refuses_while_deletion_protection_is_active() {
    let (svc, state) = make_svc();
    let body = json!({"PoolName": "guarded", "DeletionProtection": "ACTIVE"});
    let resp =
        block_on(svc.create_user_pool(&make_req("CreateUserPool", &body.to_string()))).unwrap();
    let pool_id = resp_json(&resp)["UserPool"]["Id"]
        .as_str()
        .unwrap()
        .to_string();

    let delete = json!({"UserPoolId": pool_id}).to_string();
    let err = expect_err(svc.delete_user_pool(&make_req("DeleteUserPool", &delete)));
    assert_eq!(err.code(), "InvalidParameterException");
    assert!(state.read().default_ref().user_pools.contains_key(&pool_id));

    let body = json!({"UserPoolId": pool_id, "DeletionProtection": "INACTIVE"});
    svc.update_user_pool(&make_req("UpdateUserPool", &body.to_string()))
        .unwrap();
    svc.delete_user_pool(&make_req("DeleteUserPool", &delete))
        .unwrap();
    assert!(!state.read().default_ref().user_pools.contains_key(&pool_id));
}

// ---------------------------------------------------------------------
// SECRET_HASH on (Admin)RespondToAuthChallenge
// ---------------------------------------------------------------------

/// Which challenge-response operation a test drives.
#[derive(Clone, Copy, Debug)]
enum ChallengeOp {
    Public,
    Admin,
}

const CHALLENGE_OPS: [ChallengeOp; 2] = [ChallengeOp::Public, ChallengeOp::Admin];

struct SecretClientFixture {
    svc: CognitoService,
    pool_id: String,
    client_id: String,
    secret: String,
}

impl SecretClientFixture {
    /// A pool (optionally signing in by email) with an app client that has a
    /// secret when `confidential`.
    fn new(pool: Value, confidential: bool) -> Self {
        let (svc, _) = make_svc();
        let pool_id = resp_json(
            &block_on(svc.create_user_pool(&make_req("CreateUserPool", &pool.to_string())))
                .unwrap(),
        )["UserPool"]["Id"]
            .as_str()
            .unwrap()
            .to_string();
        let client = resp_json(
            &svc.create_user_pool_client(&make_req(
                "CreateUserPoolClient",
                &json!({
                    "UserPoolId": pool_id,
                    "ClientName": "challenge-secret",
                    "GenerateSecret": confidential,
                    "ExplicitAuthFlows": [
                        "ALLOW_USER_PASSWORD_AUTH",
                        "ALLOW_ADMIN_USER_PASSWORD_AUTH",
                    ],
                })
                .to_string(),
            ))
            .unwrap(),
        );
        let client_id = client["UserPoolClient"]["ClientId"]
            .as_str()
            .unwrap()
            .to_string();
        let secret = client["UserPoolClient"]["ClientSecret"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        Self {
            svc,
            pool_id,
            client_id,
            secret,
        }
    }

    /// Create a user still owing a password reset; returns its stored
    /// username (a UUID in an email pool).
    fn create_user(&self, username: &str) -> String {
        let resp = block_on(
            self.svc.admin_create_user(&make_req(
                "AdminCreateUser",
                &json!({
                    "UserPoolId": self.pool_id,
                    "Username": username,
                    "TemporaryPassword": "TempPass1!",
                })
                .to_string(),
            )),
        )
        .unwrap();
        resp_json(&resp)["User"]["Username"]
            .as_str()
            .unwrap()
            .to_string()
    }

    fn hash(&self, username: &str) -> String {
        crate::service::compute_secret_hash(username, &self.client_id, &self.secret)
    }

    /// Sign in through the op's InitiateAuth flavour and return the
    /// challenge response body.
    fn initiate(&self, op: ChallengeOp, username: &str, password: &str) -> Value {
        let mut params = json!({"USERNAME": username, "PASSWORD": password});
        if !self.secret.is_empty() {
            params["SECRET_HASH"] = json!(self.hash(username));
        }
        let resp = match op {
            ChallengeOp::Public => block_on(
                self.svc.initiate_auth(&make_req(
                    "InitiateAuth",
                    &json!({
                        "ClientId": self.client_id,
                        "AuthFlow": "USER_PASSWORD_AUTH",
                        "AuthParameters": params,
                    })
                    .to_string(),
                )),
            ),
            ChallengeOp::Admin => block_on(
                self.svc.admin_initiate_auth(&make_req(
                    "AdminInitiateAuth",
                    &json!({
                        "UserPoolId": self.pool_id,
                        "ClientId": self.client_id,
                        "AuthFlow": "ADMIN_USER_PASSWORD_AUTH",
                        "AuthParameters": params,
                    })
                    .to_string(),
                )),
            ),
        };
        resp_json(&resp.unwrap())
    }

    fn respond(
        &self,
        op: ChallengeOp,
        challenge: &str,
        session: &str,
        responses: Value,
    ) -> Result<AwsResponse, AwsServiceError> {
        self.respond_as(op, &self.pool_id, challenge, session, responses)
    }

    fn respond_as(
        &self,
        op: ChallengeOp,
        pool_id: &str,
        challenge: &str,
        session: &str,
        responses: Value,
    ) -> Result<AwsResponse, AwsServiceError> {
        let mut body = json!({
            "ClientId": self.client_id,
            "ChallengeName": challenge,
            "Session": session,
            "ChallengeResponses": responses,
        });
        match op {
            ChallengeOp::Public => {
                block_on(self.svc.respond_to_auth_challenge(&make_req(
                    "RespondToAuthChallenge",
                    &body.to_string(),
                )))
            }
            ChallengeOp::Admin => {
                body["UserPoolId"] = json!(pool_id);
                block_on(self.svc.admin_respond_to_auth_challenge(&make_req(
                    "AdminRespondToAuthChallenge",
                    &body.to_string(),
                )))
            }
        }
    }

    fn missing_message(&self) -> String {
        format!(
            "Client {} is configured for secret but secret was not received",
            self.client_id
        )
    }

    fn wrong_message(&self) -> String {
        format!("Unable to verify secret hash for client {}", self.client_id)
    }
}

fn assert_challenge_err(
    result: Result<AwsResponse, AwsServiceError>,
    code: &str,
    message: &str,
    context: &str,
) {
    let err = expect_err(result);
    assert_eq!(err.code(), code, "{context}: {err}");
    assert_eq!(err.message(), message, "{context}");
}

fn assert_tokens(result: Result<AwsResponse, AwsServiceError>, context: &str) {
    let out = resp_json(&result.unwrap_or_else(|e| panic!("{context}: {e}")));
    assert!(
        out["AuthenticationResult"]["AccessToken"].is_string(),
        "{context}: {out}"
    );
}

#[test]
fn new_password_challenge_requires_secret_hash_for_confidential_client() {
    for op in CHALLENGE_OPS {
        let fx = SecretClientFixture::new(json!({"PoolName": "p"}), true);
        fx.create_user("alice");
        fx.create_user("bob");
        let ch = fx.initiate(op, "alice", "TempPass1!");
        assert_eq!(ch["ChallengeName"], "NEW_PASSWORD_REQUIRED", "{op:?}: {ch}");
        let session = ch["Session"].as_str().unwrap();
        let respond =
            |responses: Value| fx.respond(op, "NEW_PASSWORD_REQUIRED", session, responses);

        assert_challenge_err(
            respond(json!({"USERNAME": "alice", "NEW_PASSWORD": "NewPass1!"})),
            "NotAuthorizedException",
            &fx.missing_message(),
            &format!("{op:?} missing hash"),
        );
        assert_challenge_err(
            respond(
                json!({"USERNAME": "alice", "NEW_PASSWORD": "NewPass1!", "SECRET_HASH": "bad"}),
            ),
            "NotAuthorizedException",
            &fx.wrong_message(),
            &format!("{op:?} wrong hash"),
        );
        assert_challenge_err(
            respond(json!({"NEW_PASSWORD": "NewPass1!"})),
            "NotAuthorizedException",
            &fx.missing_message(),
            &format!("{op:?} USERNAME omitted"),
        );
        // Another user's name, even with a hash valid for that name, does not
        // answer alice's session.
        assert_challenge_err(
            respond(json!({
                "USERNAME": "bob",
                "NEW_PASSWORD": "NewPass1!",
                "SECRET_HASH": fx.hash("bob"),
            })),
            "NotAuthorizedException",
            "Invalid session for the user.",
            &format!("{op:?} other user"),
        );
        // Client authentication is checked before the user, as on
        // InitiateAuth: a bad hash with another user's name is a hash error.
        assert_challenge_err(
            respond(json!({
                "USERNAME": "bob",
                "NEW_PASSWORD": "NewPass1!",
                "SECRET_HASH": "bad",
            })),
            "NotAuthorizedException",
            &fx.wrong_message(),
            &format!("{op:?} other user, wrong hash"),
        );

        // A secret added for rotation authenticates the response too, and the
        // rejections above left the session usable.
        let added = resp_json(
            &fx.svc
                .add_user_pool_client_secret(&make_req(
                    "AddUserPoolClientSecret",
                    &json!({"UserPoolId": fx.pool_id, "ClientId": fx.client_id}).to_string(),
                ))
                .unwrap(),
        )["ClientSecretDescriptor"]["ClientSecretValue"]
            .as_str()
            .unwrap()
            .to_string();
        let hash = crate::service::compute_secret_hash("alice", &fx.client_id, &added);
        assert_tokens(
            respond(json!({"NEW_PASSWORD": "NewPass1!", "SECRET_HASH": hash})),
            &format!("{op:?} added secret"),
        );
    }
}

#[test]
fn new_password_challenge_secret_hash_over_email_alias() {
    for op in CHALLENGE_OPS {
        let fx = SecretClientFixture::new(
            json!({"PoolName": "p", "UsernameAttributes": ["email"]}),
            true,
        );
        let email = "dana@example.com";
        let stored = fx.create_user(email);
        assert_ne!(stored, email, "email pools store a generated username");

        // USERNAME omitted: the hash is over the email the sign-in used.
        let ch = fx.initiate(op, email, "TempPass1!");
        let session = ch["Session"].as_str().unwrap();
        assert_challenge_err(
            fx.respond(
                op,
                "NEW_PASSWORD_REQUIRED",
                session,
                json!({"NEW_PASSWORD": "NewPass1!", "SECRET_HASH": "bad"}),
            ),
            "NotAuthorizedException",
            &fx.wrong_message(),
            &format!("{op:?} wrong hash"),
        );
        assert_tokens(
            fx.respond(
                op,
                "NEW_PASSWORD_REQUIRED",
                session,
                json!({"NEW_PASSWORD": "NewPass1!", "SECRET_HASH": fx.hash(email)}),
            ),
            &format!("{op:?} hash over email"),
        );

        // A hash over the stored username (USER_ID_FOR_SRP) is accepted too.
        let email = "dora@example.com";
        let stored = fx.create_user(email);
        let ch = fx.initiate(op, email, "TempPass1!");
        let session = ch["Session"].as_str().unwrap();
        assert_tokens(
            fx.respond(
                op,
                "NEW_PASSWORD_REQUIRED",
                session,
                json!({"NEW_PASSWORD": "NewPass1!", "SECRET_HASH": fx.hash(&stored)}),
            ),
            &format!("{op:?} hash over stored username"),
        );

        // USERNAME may name the user by the email alias, with the hash over it;
        // an alias of nobody does not answer the session.
        let email = "eve@example.com";
        fx.create_user(email);
        let ch = fx.initiate(op, email, "TempPass1!");
        let session = ch["Session"].as_str().unwrap();
        assert_challenge_err(
            fx.respond(
                op,
                "NEW_PASSWORD_REQUIRED",
                session,
                json!({
                    "USERNAME": "nobody@example.com",
                    "NEW_PASSWORD": "NewPass1!",
                    "SECRET_HASH": fx.hash("nobody@example.com"),
                }),
            ),
            "NotAuthorizedException",
            "Invalid session for the user.",
            &format!("{op:?} unknown alias"),
        );
        assert_tokens(
            fx.respond(
                op,
                "NEW_PASSWORD_REQUIRED",
                session,
                json!({
                    "USERNAME": email,
                    "NEW_PASSWORD": "NewPass1!",
                    "SECRET_HASH": fx.hash(email),
                }),
            ),
            &format!("{op:?} USERNAME alias"),
        );
    }
}

#[test]
fn missing_secret_hash_wins_over_challenge_session_errors() {
    for op in CHALLENGE_OPS {
        let fx = SecretClientFixture::new(json!({"PoolName": "p"}), true);
        fx.create_user("alice");
        let no_hash = json!({"USERNAME": "alice", "NEW_PASSWORD": "NewPass1!"});
        let with_hash = json!({
            "USERNAME": "alice",
            "NEW_PASSWORD": "NewPass1!",
            "SECRET_HASH": fx.hash("alice"),
        });

        // A missing SECRET_HASH needs only the client, so it is refused
        // before the session is looked at, as on InitiateAuth.
        assert_challenge_err(
            fx.respond(
                op,
                "NEW_PASSWORD_REQUIRED",
                "no-such-session",
                no_hash.clone(),
            ),
            "NotAuthorizedException",
            &fx.missing_message(),
            &format!("{op:?} unknown session, no hash"),
        );
        assert_challenge_err(
            fx.respond(
                op,
                "SOFTWARE_TOKEN_MFA",
                "no-such-session",
                json!({"SOFTWARE_TOKEN_MFA_CODE": "123456"}),
            ),
            "NotAuthorizedException",
            &fx.missing_message(),
            &format!("{op:?} unknown MFA session, no hash"),
        );

        // With a hash sent, the session errors come through unchanged.
        assert_challenge_err(
            fx.respond(
                op,
                "NEW_PASSWORD_REQUIRED",
                "no-such-session",
                with_hash.clone(),
            ),
            "NotAuthorizedException",
            "Invalid session.",
            &format!("{op:?} unknown session"),
        );
        assert_challenge_err(
            fx.respond(
                op,
                "SOFTWARE_TOKEN_MFA",
                "no-such-session",
                json!({"SOFTWARE_TOKEN_MFA_CODE": "123456", "SECRET_HASH": fx.hash("alice")}),
            ),
            "NotAuthorizedException",
            "Invalid session for the user, session is expired.",
            &format!("{op:?} unknown MFA session"),
        );

        let ch = fx.initiate(op, "alice", "TempPass1!");
        let session = ch["Session"].as_str().unwrap();
        // A session answered as the wrong challenge is reported as such.
        assert_challenge_err(
            fx.respond(
                op,
                "SOFTWARE_TOKEN_MFA",
                session,
                json!({"SOFTWARE_TOKEN_MFA_CODE": "123456", "SECRET_HASH": fx.hash("alice")}),
            ),
            "NotAuthorizedException",
            "Invalid session.",
            &format!("{op:?} challenge mismatch"),
        );
        if let ChallengeOp::Admin = op {
            // A session from another pool is refused before the client is
            // looked at, so a mismatched pool reveals nothing about it.
            for responses in [&no_hash, &with_hash] {
                assert_challenge_err(
                    fx.respond_as(
                        op,
                        "us-east-1_other",
                        "NEW_PASSWORD_REQUIRED",
                        session,
                        responses.clone(),
                    ),
                    "NotAuthorizedException",
                    "Invalid session.",
                    "admin pool mismatch",
                );
            }
        }
        // The session is still good after the rejections above.
        assert_tokens(
            fx.respond(op, "NEW_PASSWORD_REQUIRED", session, with_hash),
            &format!("{op:?} valid session"),
        );
    }
}

#[test]
fn public_client_challenge_needs_no_secret_hash() {
    for op in CHALLENGE_OPS {
        let fx = SecretClientFixture::new(json!({"PoolName": "p"}), false);
        fx.create_user("alice");
        fx.create_user("bob");
        let ch = fx.initiate(op, "alice", "TempPass1!");
        let session = ch["Session"].as_str().unwrap();
        // USERNAME must still name the session's user.
        assert_challenge_err(
            fx.respond(
                op,
                "NEW_PASSWORD_REQUIRED",
                session,
                json!({"USERNAME": "bob", "NEW_PASSWORD": "NewPass1!"}),
            ),
            "NotAuthorizedException",
            "Invalid session for the user.",
            &format!("{op:?} public client, other user"),
        );
        assert_tokens(
            fx.respond(
                op,
                "NEW_PASSWORD_REQUIRED",
                session,
                json!({"USERNAME": "alice", "NEW_PASSWORD": "NewPass1!"}),
            ),
            &format!("{op:?} public client"),
        );
    }
}

#[test]
fn new_password_policy_failure_still_consumes_the_session() {
    for op in CHALLENGE_OPS {
        let fx = SecretClientFixture::new(json!({"PoolName": "p"}), true);
        fx.create_user("alice");
        let ch = fx.initiate(op, "alice", "TempPass1!");
        let session = ch["Session"].as_str().unwrap();
        let err = expect_err(fx.respond(
            op,
            "NEW_PASSWORD_REQUIRED",
            session,
            json!({"NEW_PASSWORD": "weak", "SECRET_HASH": fx.hash("alice")}),
        ));
        assert_eq!(err.code(), "InvalidPasswordException", "{op:?}: {err}");
        assert_challenge_err(
            fx.respond(
                op,
                "NEW_PASSWORD_REQUIRED",
                session,
                json!({"NEW_PASSWORD": "NewPass1!", "SECRET_HASH": fx.hash("alice")}),
            ),
            "NotAuthorizedException",
            "Invalid session.",
            &format!("{op:?} consumed session"),
        );
    }
}

#[test]
fn mfa_challenge_requires_secret_hash_for_confidential_client() {
    for op in CHALLENGE_OPS {
        let fx = SecretClientFixture::new(json!({"PoolName": "p", "MfaConfiguration": "ON"}), true);
        enroll_totp_user(&fx, "erin");
        let ch = fx.initiate(op, "erin", "P@ssw0rd!");
        assert_eq!(ch["ChallengeName"], "SOFTWARE_TOKEN_MFA", "{op:?}: {ch}");
        let session = ch["Session"].as_str().unwrap();
        let code = crate::totp::compute_totp_now(TEST_TOTP_SECRET).unwrap();

        assert_challenge_err(
            fx.respond(
                op,
                "SOFTWARE_TOKEN_MFA",
                session,
                json!({"SOFTWARE_TOKEN_MFA_CODE": code}),
            ),
            "NotAuthorizedException",
            &fx.missing_message(),
            &format!("{op:?} missing hash"),
        );
        assert_challenge_err(
            fx.respond(
                op,
                "SOFTWARE_TOKEN_MFA",
                session,
                json!({"USERNAME": "erin", "SOFTWARE_TOKEN_MFA_CODE": code, "SECRET_HASH": "bad"}),
            ),
            "NotAuthorizedException",
            &fx.wrong_message(),
            &format!("{op:?} wrong hash"),
        );
        assert_tokens(
            fx.respond(
                op,
                "SOFTWARE_TOKEN_MFA",
                session,
                json!({
                    "USERNAME": "erin",
                    "SOFTWARE_TOKEN_MFA_CODE": code,
                    "SECRET_HASH": fx.hash("erin"),
                }),
            ),
            &format!("{op:?} valid hash"),
        );
    }
}

/// Give `username` a permanent password and a verified software token.
fn enroll_totp_user(fx: &SecretClientFixture, username: &str) -> String {
    let stored = fx.create_user(username);
    fx.svc
        .admin_set_user_password(&make_req(
            "AdminSetUserPassword",
            &json!({
                "UserPoolId": fx.pool_id,
                "Username": stored,
                "Password": "P@ssw0rd!",
                "Permanent": true,
            })
            .to_string(),
        ))
        .unwrap();
    let mut accounts = fx.svc.state.write();
    let user = accounts
        .get_or_create("123456789012")
        .users
        .get_mut(&fx.pool_id)
        .and_then(|u| u.get_mut(&stored))
        .unwrap();
    user.totp_secret = Some(TEST_TOTP_SECRET.to_string());
    user.totp_verified = true;
    stored
}

#[test]
fn mfa_challenge_secret_hash_over_email_alias() {
    for op in CHALLENGE_OPS {
        let fx = SecretClientFixture::new(
            json!({"PoolName": "p", "UsernameAttributes": ["email"], "MfaConfiguration": "ON"}),
            true,
        );
        let email = "fay@example.com";
        let stored = enroll_totp_user(&fx, email);
        let ch = fx.initiate(op, email, "P@ssw0rd!");
        assert_eq!(ch["ChallengeName"], "SOFTWARE_TOKEN_MFA", "{op:?}: {ch}");
        let session = ch["Session"].as_str().unwrap();
        let code = crate::totp::compute_totp_now(TEST_TOTP_SECRET).unwrap();
        assert_ne!(stored, email, "email pools store a generated username");
        // The MFA session carries the email the sign-in used, so a hash over
        // it verifies with no USERNAME.
        assert_tokens(
            fx.respond(
                op,
                "SOFTWARE_TOKEN_MFA",
                session,
                json!({"SOFTWARE_TOKEN_MFA_CODE": code, "SECRET_HASH": fx.hash(email)}),
            ),
            &format!("{op:?} hash over email"),
        );
    }
}

#[test]
fn challenge_username_may_repeat_a_shared_unverified_alias() {
    for op in CHALLENGE_OPS {
        let fx =
            SecretClientFixture::new(json!({"PoolName": "p", "AliasAttributes": ["email"]}), true);
        let shared = "shared@example.com";
        for username in ["ann", "amy"] {
            block_on(
                fx.svc.admin_create_user(&make_req(
                    "AdminCreateUser",
                    &json!({
                        "UserPoolId": fx.pool_id,
                        "Username": username,
                        "TemporaryPassword": "TempPass1!",
                        "UserAttributes": [{"Name": "email", "Value": shared}],
                    })
                    .to_string(),
                )),
            )
            .unwrap();
        }
        // The alias may resolve to either user; answering with the email the
        // sign-in used names the session's user whichever it picked.
        let ch = fx.initiate(op, shared, "TempPass1!");
        assert_eq!(ch["ChallengeName"], "NEW_PASSWORD_REQUIRED", "{op:?}: {ch}");
        let session = ch["Session"].as_str().unwrap();
        assert_tokens(
            fx.respond(
                op,
                "NEW_PASSWORD_REQUIRED",
                session,
                json!({
                    "USERNAME": shared,
                    "NEW_PASSWORD": "NewPass1!",
                    "SECRET_HASH": fx.hash(shared),
                }),
            ),
            &format!("{op:?} shared alias"),
        );
    }
}

#[test]
fn confidential_client_challenge_without_responses_fails_closed() {
    for op in CHALLENGE_OPS {
        let fx = SecretClientFixture::new(json!({"PoolName": "p"}), true);
        fx.create_user("alice");
        let ch = fx.initiate(op, "alice", "TempPass1!");
        let session = ch["Session"].as_str().unwrap();
        for responses in [Value::Null, json!("not-an-object")] {
            assert_challenge_err(
                fx.respond(op, "NEW_PASSWORD_REQUIRED", session, responses.clone()),
                "NotAuthorizedException",
                &fx.missing_message(),
                &format!("{op:?} responses {responses}"),
            );
        }
    }
}

/// A trigger Lambda that answers every invocation with `output`.
struct FixedTriggerLambda(fakecloud_core::delivery::LambdaInvocationOutput);

impl fakecloud_core::delivery::LambdaDelivery for FixedTriggerLambda {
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
        let output = self.0.clone();
        Box::pin(async move { Ok(output) })
    }
}

fn svc_with_trigger_output(
    output: fakecloud_core::delivery::LambdaInvocationOutput,
) -> (CognitoService, crate::state::SharedCognitoState) {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let bus = std::sync::Arc::new(
        fakecloud_core::delivery::DeliveryBus::new()
            .with_lambda(std::sync::Arc::new(FixedTriggerLambda(output))),
    );
    let ctx = triggers::CognitoDeliveryContext::new(bus);
    let svc = CognitoService::new(state.clone()).with_delivery(ctx);
    (svc, state)
}

fn sign_up_with_pre_sign_up(
    output: fakecloud_core::delivery::LambdaInvocationOutput,
) -> Result<AwsResponse, AwsServiceError> {
    sign_up_with_pre_sign_up_state(output).0
}

/// Sign up `carol` behind a PreSignUp trigger answering `output`; also
/// report whether `carol` exists afterwards and how many SIGN_UP events
/// were recorded.
fn sign_up_with_pre_sign_up_state(
    output: fakecloud_core::delivery::LambdaInvocationOutput,
) -> (Result<AwsResponse, AwsServiceError>, bool, usize) {
    let (svc, state) = svc_with_trigger_output(output);
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    set_lambda_config(
        &state,
        &pool_id,
        json!({"PreSignUp": "arn:aws:lambda:us-east-1:123456789012:function:presignup"}),
    );
    let body = json!({
        "ClientId": client_id,
        "Username": "carol",
        "Password": "P@ssw0rd!",
    });
    let result = block_on(svc.sign_up(&make_req("SignUp", &body.to_string())));
    let r = state.read();
    let st = r.default_ref();
    let exists = st
        .users
        .get(&pool_id)
        .is_some_and(|users| users.contains_key("carol"));
    let sign_ups = st
        .auth_events
        .iter()
        .filter(|e| e.event_type == "SIGN_UP")
        .count();
    (result, exists, sign_ups)
}

#[test]
fn pre_sign_up_function_error_fails_sign_up_with_user_lambda_validation() {
    let (result, exists, sign_ups) = sign_up_with_pre_sign_up_state(
        fakecloud_core::delivery::LambdaInvocationOutput::unhandled(
            br#"{"errorType":"Error","errorMessage":"Email domain not allowed"}"#.to_vec(),
        ),
    );
    assert!(!exists, "a failed PreSignUp creates no user");
    assert_eq!(sign_ups, 0, "and records no successful sign-up");
    let err = match result {
        Ok(_) => panic!("a failing PreSignUp trigger must fail SignUp"),
        Err(e) => e,
    };
    assert_eq!(err.status(), StatusCode::BAD_REQUEST);
    assert_eq!(err.code(), "UserLambdaValidationException");
    assert_eq!(
        err.message(),
        "PreSignUp failed with error Email domain not allowed."
    );
}

#[test]
fn pre_sign_up_error_shaped_response_is_a_normal_response() {
    // Only the function-error flag fails the trigger.
    let resp = sign_up_with_pre_sign_up(fakecloud_core::delivery::LambdaInvocationOutput::success(
        br#"{"errorType":"X","errorMessage":"y","response":{}}"#.to_vec(),
    ));
    assert!(resp.is_ok(), "{:?}", resp.err());
}

#[test]
fn pre_authentication_function_error_fails_auth() {
    let (svc, state) =
        svc_with_trigger_output(fakecloud_core::delivery::LambdaInvocationOutput::unhandled(
            br#"{"errorType":"Error","errorMessage":"Account locked"}"#.to_vec(),
        ));
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "dave");
    set_user_password(&svc, &pool_id, "dave", "P@ssw0rd!");
    set_lambda_config(
        &state,
        &pool_id,
        json!({"PreAuthentication": "arn:aws:lambda:us-east-1:123456789012:function:preauth"}),
    );
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {"USERNAME": "dave", "PASSWORD": "P@ssw0rd!"},
    });
    let err = match block_on(
        svc.admin_initiate_auth(&make_req("AdminInitiateAuth", &body.to_string())),
    ) {
        Ok(_) => panic!("a failing PreAuthentication trigger must fail auth"),
        Err(e) => e,
    };
    assert_eq!(err.code(), "UserLambdaValidationException");
    assert_eq!(
        err.message(),
        "PreAuthentication failed with error Account locked."
    );
}

/// A failing PreTokenGeneration trigger fails GetTokensFromRefreshToken, and
/// with rotation enabled the caller keeps its refresh token: the swap does
/// not take effect for a call that returned no tokens.
#[test]
fn failed_pre_token_generation_keeps_the_rotated_refresh_token() {
    let (svc, state) =
        svc_with_trigger_output(fakecloud_core::delivery::LambdaInvocationOutput::unhandled(
            br#"{"errorType":"Error","errorMessage":"no tokens today"}"#.to_vec(),
        ));
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "rita");
    set_lambda_config(
        &state,
        &pool_id,
        json!({"PreTokenGeneration": "arn:aws:lambda:us-east-1:123456789012:function:pretoken"}),
    );
    {
        let mut st = state.write();
        let acct = st.get_or_create("123456789012");
        acct.user_pool_clients
            .get_mut(&client_id)
            .unwrap()
            .refresh_token_rotation = Some(crate::state::RefreshTokenRotationConfig {
            feature: "ENABLED".to_string(),
            retry_grace_period_seconds: None,
        });
        acct.refresh_tokens.insert(
            "rt-keep".to_string(),
            crate::state::RefreshTokenData {
                user_pool_id: pool_id.clone(),
                username: "rita".to_string(),
                client_id: client_id.clone(),
                issued_at: chrono::Utc::now(),
                auth_context: None,
            },
        );
    }
    let body = json!({"RefreshToken": "rt-keep", "ClientId": client_id});
    let req = make_req("GetTokensFromRefreshToken", &body.to_string());
    let err = match block_on(svc.get_tokens_from_refresh_token(&req)) {
        Ok(_) => panic!("a failing PreTokenGeneration trigger must fail the call"),
        Err(e) => e,
    };
    assert_eq!(err.code(), "UserLambdaValidationException");
    assert_eq!(
        err.message(),
        "PreTokenGeneration failed with error no tokens today."
    );
    let st = state.read();
    let tokens = &st.default_ref().refresh_tokens;
    assert!(tokens.contains_key("rt-keep"), "the old token still works");
    assert_eq!(tokens.len(), 1, "no orphaned replacement token");
}

fn trigger_said_no() -> fakecloud_core::delivery::LambdaInvocationOutput {
    fakecloud_core::delivery::LambdaInvocationOutput::unhandled(
        br#"{"errorType":"Error","errorMessage":"trigger said no"}"#.to_vec(),
    )
}

fn user_status_of(
    state: &crate::state::SharedCognitoState,
    pool_id: &str,
    username: &str,
) -> Option<String> {
    let r = state.read();
    r.default_ref()
        .users
        .get(pool_id)
        .and_then(|users| users.get(username))
        .map(|u| u.user_status.clone())
}

/// Recorded: `cognito."PostConfirmation/AdminConfirmSignUp"` in
/// fakecloud-lambda/tests/fixtures/function-errors/aws-recordings.json. The
/// call fails, yet the user is confirmed.
#[test]
fn post_confirmation_failure_fails_the_call_but_confirms() {
    let (svc, state) = svc_with_trigger_output(trigger_said_no());
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let body = json!({"ClientId": client_id, "Username": "u1", "Password": "P@ssw0rd!"});
    block_on(svc.sign_up(&make_req("SignUp", &body.to_string()))).unwrap();
    set_lambda_config(
        &state,
        &pool_id,
        json!({"PostConfirmation": "arn:aws:lambda:us-east-1:123456789012:function:post"}),
    );
    let body = json!({"UserPoolId": pool_id, "Username": "u1"});
    let err = match block_on(
        svc.admin_confirm_sign_up(&make_req("AdminConfirmSignUp", &body.to_string())),
    ) {
        Ok(_) => panic!("a failing PostConfirmation trigger must fail the call"),
        Err(e) => e,
    };
    assert_eq!(err.code(), "UserLambdaValidationException");
    assert_eq!(
        err.message(),
        "PostConfirmation failed with error trigger said no."
    );
    assert_eq!(
        user_status_of(&state, &pool_id, "u1").as_deref(),
        Some("CONFIRMED")
    );
}

/// Recorded: `cognito."PostAuthentication/InitiateAuth"`. No tokens come back.
#[test]
fn post_authentication_failure_fails_sign_in() {
    let (svc, state) = svc_with_trigger_output(trigger_said_no());
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "u1");
    set_user_password(&svc, &pool_id, "u1", "P@ssw0rd!");
    set_lambda_config(
        &state,
        &pool_id,
        json!({"PostAuthentication": "arn:aws:lambda:us-east-1:123456789012:function:post"}),
    );
    let body = json!({
        "UserPoolId": pool_id,
        "ClientId": client_id,
        "AuthFlow": "ADMIN_NO_SRP_AUTH",
        "AuthParameters": {"USERNAME": "u1", "PASSWORD": "P@ssw0rd!"},
    });
    let err = match block_on(
        svc.admin_initiate_auth(&make_req("AdminInitiateAuth", &body.to_string())),
    ) {
        Ok(_) => panic!("a failing PostAuthentication trigger must fail sign-in"),
        Err(e) => e,
    };
    assert_eq!(err.code(), "UserLambdaValidationException");
    assert_eq!(
        err.message(),
        "PostAuthentication failed with error trigger said no."
    );
}

/// Recorded: `cognito."CustomMessage/SignUp"`. SignUp fails and the user
/// exists, UNCONFIRMED.
#[test]
fn custom_message_failure_fails_sign_up_but_keeps_the_user() {
    let (svc, state) = svc_with_trigger_output(trigger_said_no());
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    set_lambda_config(
        &state,
        &pool_id,
        json!({"CustomMessage": "arn:aws:lambda:us-east-1:123456789012:function:msg"}),
    );
    let body = json!({
        "ClientId": client_id,
        "Username": "u2",
        "Password": "P@ssw0rd!",
        "UserAttributes": [{"Name": "email", "Value": "u2@example.com"}],
    });
    let err = match block_on(svc.sign_up(&make_req("SignUp", &body.to_string()))) {
        Ok(_) => panic!("a failing CustomMessage trigger must fail SignUp"),
        Err(e) => e,
    };
    assert_eq!(err.code(), "UserLambdaValidationException");
    assert_eq!(
        err.message(),
        "CustomMessage failed with error trigger said no."
    );
    assert_eq!(
        user_status_of(&state, &pool_id, "u2").as_deref(),
        Some("UNCONFIRMED")
    );
}

/// Custom sender triggers are invoked asynchronously: their failure never
/// fails the call (Cognito developer guide, "Things to know about Lambda
/// triggers").
#[test]
fn custom_email_sender_failure_does_not_fail_sign_up() {
    let (svc, state) = svc_with_trigger_output(trigger_said_no());
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    set_lambda_config(
        &state,
        &pool_id,
        json!({"CustomEmailSender": {"LambdaArn": "arn:aws:lambda:us-east-1:123456789012:function:sender", "LambdaVersion": "V1_0"}}),
    );
    let body = json!({
        "ClientId": client_id,
        "Username": "u3",
        "Password": "P@ssw0rd!",
        "UserAttributes": [{"Name": "email", "Value": "u3@example.com"}],
    });
    block_on(svc.sign_up(&make_req("SignUp", &body.to_string()))).expect("sign-up succeeds");
}

/// Recorded: `cognito."PreTokenGeneration/oauth2-token refresh_token grant"`.
/// The hosted-UI token endpoint answers a failing trigger with 400 and the
/// trigger message in `error`.
#[test]
fn oauth_refresh_grant_fails_on_pre_token_generation_error() {
    let (svc, state) = svc_with_trigger_output(trigger_said_no());
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    admin_create_user_helper(&svc, &pool_id, "u1");
    set_lambda_config(
        &state,
        &pool_id,
        json!({"PreTokenGeneration": "arn:aws:lambda:us-east-1:123456789012:function:pretoken"}),
    );
    {
        let mut w = state.write();
        w.default_mut().refresh_tokens.insert(
            "rt-fail".to_string(),
            crate::state::RefreshTokenData {
                user_pool_id: pool_id.clone(),
                username: "u1".to_string(),
                client_id: client_id.clone(),
                issued_at: Utc::now(),
                auth_context: None,
            },
        );
    }
    let ctx = svc.delivery_ctx.clone().unwrap();
    let mut params = std::collections::BTreeMap::new();
    params.insert("grant_type".to_string(), "refresh_token".to_string());
    params.insert("refresh_token".to_string(), "rt-fail".to_string());
    params.insert("client_id".to_string(), client_id.clone());
    let err = match block_on(handle_oauth2_token(
        &state,
        &params,
        None,
        "us-east-1",
        Some(&ctx),
    )) {
        Ok(_) => panic!("a failing PreTokenGeneration trigger must fail the grant"),
        Err(e) => e,
    };
    assert_eq!(err.status_code(), 400);
    let error = err.as_oauth_code();
    assert!(
        error.starts_with("PreTokenGeneration failed with error trigger said no. (Service: AWSCognitoIdentityProviderInternalService; Status Code: 400; Error Code: UserLambdaValidationException; Request ID: "),
        "{error}"
    );
    assert!(error.ends_with("; Proxy: null)"), "{error}");
    assert!(err.description().is_none());
}

/// InitiateAuth REFRESH_TOKEN_AUTH reports `TokenGeneration_RefreshTokens`
/// (recorded: `cognito."PreTokenGeneration/InitiateAuth REFRESH_TOKEN_AUTH"`).
#[test]
fn refresh_token_auth_trigger_source_is_refresh_tokens() {
    assert_eq!(
        crate::triggers::TriggerSource::TokenGenerationRefreshTokens.as_str(),
        "TokenGeneration_RefreshTokens"
    );
}

/// Records every trigger event and answers each with `output`.
struct RecordingTriggerLambda {
    output: fakecloud_core::delivery::LambdaInvocationOutput,
    events: std::sync::Arc<parking_lot::Mutex<Vec<serde_json::Value>>>,
}

impl fakecloud_core::delivery::LambdaDelivery for RecordingTriggerLambda {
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
        self.events
            .lock()
            .push(serde_json::from_str(payload).unwrap());
        let output = self.output.clone();
        Box::pin(async move { Ok(output) })
    }
}

#[derive(Default)]
struct RecordingEmail(parking_lot::Mutex<Vec<(String, String, String)>>);

impl fakecloud_core::delivery::EmailDispatcher for RecordingEmail {
    fn send_email(
        &self,
        _account_id: &str,
        _from: &str,
        to: &str,
        subject: &str,
        body_text: &str,
        _body_html: Option<&str>,
    ) {
        self.0
            .lock()
            .push((to.to_string(), subject.to_string(), body_text.to_string()));
    }
}

type TriggerEvents = std::sync::Arc<parking_lot::Mutex<Vec<serde_json::Value>>>;

fn svc_recording_triggers(
    output: fakecloud_core::delivery::LambdaInvocationOutput,
) -> (
    CognitoService,
    crate::state::SharedCognitoState,
    TriggerEvents,
    std::sync::Arc<RecordingEmail>,
) {
    let state = std::sync::Arc::new(parking_lot::RwLock::new(
        fakecloud_core::multi_account::MultiAccountState::new(
            "123456789012",
            "us-east-1",
            "http://localhost:4569",
        ),
    ));
    let events = TriggerEvents::default();
    let bus = std::sync::Arc::new(fakecloud_core::delivery::DeliveryBus::new().with_lambda(
        std::sync::Arc::new(RecordingTriggerLambda {
            output,
            events: events.clone(),
        }),
    ));
    let email = std::sync::Arc::new(RecordingEmail::default());
    let ctx = triggers::CognitoDeliveryContext::new(bus).with_email(email.clone());
    let svc = CognitoService::new(state.clone()).with_delivery(ctx);
    (svc, state, events, email)
}

fn custom_message_answer(
    subject: &str,
    message: &str,
) -> fakecloud_core::delivery::LambdaInvocationOutput {
    fakecloud_core::delivery::LambdaInvocationOutput::success(
        json!({"response": {"emailSubject": subject, "emailMessage": message}})
            .to_string()
            .into_bytes(),
    )
}

/// Recorded: `cognito."CustomMessage/AdminCreateUser"`. AdminCreateUser fails
/// and the user exists, FORCE_CHANGE_PASSWORD.
#[test]
fn custom_message_failure_fails_admin_create_user_but_keeps_the_user() {
    let (svc, state, events, email) = svc_recording_triggers(trigger_said_no());
    let pool_id = create_pool(&svc);
    set_lambda_config(
        &state,
        &pool_id,
        json!({"CustomMessage": "arn:aws:lambda:us-east-1:123456789012:function:msg"}),
    );
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "invitee",
        "DesiredDeliveryMediums": ["EMAIL"],
        "UserAttributes": [{"Name": "email", "Value": "invitee@example.com"}],
    });
    let err = match block_on(svc.admin_create_user(&make_req("AdminCreateUser", &body.to_string())))
    {
        Ok(_) => panic!("a failing CustomMessage trigger must fail AdminCreateUser"),
        Err(e) => e,
    };
    assert_eq!(err.code(), "UserLambdaValidationException");
    assert_eq!(
        err.message(),
        "CustomMessage failed with error trigger said no."
    );
    assert_eq!(
        user_status_of(&state, &pool_id, "invitee").as_deref(),
        Some("FORCE_CHANGE_PASSWORD")
    );
    let events = events.lock();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["triggerSource"], "CustomMessage_AdminCreateUser");
    assert_eq!(events[0]["request"]["codeParameter"], "{####}");
    assert_eq!(events[0]["request"]["usernameParameter"], "{username}");
    assert!(email.0.lock().is_empty(), "no invitation is sent");
}

/// The invitation carries the generated temporary password, rendered into
/// the trigger's message, and that password signs the user in.
#[test]
fn admin_create_user_sends_the_invitation_through_custom_message() {
    let (svc, state, events, email) = svc_recording_triggers(custom_message_answer(
        "Welcome {username}",
        "Use {####} to sign in",
    ));
    let pool_id = create_pool(&svc);
    set_lambda_config(
        &state,
        &pool_id,
        json!({"CustomMessage": "arn:aws:lambda:us-east-1:123456789012:function:msg"}),
    );
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "invitee",
        "DesiredDeliveryMediums": ["EMAIL"],
        "UserAttributes": [{"Name": "email", "Value": "invitee@example.com"}],
    });
    block_on(svc.admin_create_user(&make_req("AdminCreateUser", &body.to_string()))).unwrap();
    assert_eq!(
        events.lock()[0]["triggerSource"],
        "CustomMessage_AdminCreateUser"
    );
    let sent = email.0.lock().clone();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, "invitee@example.com");
    assert_eq!(sent[0].1, "Welcome invitee");
    let password = sent[0]
        .2
        .strip_prefix("Use ")
        .unwrap()
        .strip_suffix(" to sign in")
        .unwrap();
    let stored = state.read().default_ref().users[&pool_id]["invitee"]
        .temporary_password
        .clone();
    assert_eq!(stored.as_deref(), Some(password));
    let policy = crate::state::PasswordPolicy::default();
    validate_password(password, &policy).expect("the generated password meets the policy");
}

/// SUPPRESS sends nothing and runs no CustomMessage trigger.
#[test]
fn admin_create_user_suppress_sends_no_invitation() {
    let (svc, state, events, email) = svc_recording_triggers(trigger_said_no());
    let pool_id = create_pool(&svc);
    set_lambda_config(
        &state,
        &pool_id,
        json!({"CustomMessage": "arn:aws:lambda:us-east-1:123456789012:function:msg"}),
    );
    let body = json!({
        "UserPoolId": pool_id,
        "Username": "quiet",
        "MessageAction": "SUPPRESS",
        "DesiredDeliveryMediums": ["EMAIL"],
        "UserAttributes": [{"Name": "email", "Value": "quiet@example.com"}],
    });
    block_on(svc.admin_create_user(&make_req("AdminCreateUser", &body.to_string()))).unwrap();
    assert!(events.lock().is_empty());
    assert!(email.0.lock().is_empty());
}

/// ResendConfirmationCode and GetUserAttributeVerificationCode name their own
/// CustomMessage trigger sources.
#[test]
fn resend_and_attribute_verification_name_their_custom_message_sources() {
    let (svc, state, events, _email) =
        svc_recording_triggers(custom_message_answer("s", "code {####}"));
    let pool_id = create_pool(&svc);
    let client_id = create_client(&svc, &pool_id);
    let body = json!({
        "ClientId": client_id,
        "Username": "u4",
        "Password": "P@ssw0rd!",
        "UserAttributes": [{"Name": "email", "Value": "u4@example.com"}],
    });
    block_on(svc.sign_up(&make_req("SignUp", &body.to_string()))).unwrap();
    set_lambda_config(
        &state,
        &pool_id,
        json!({"CustomMessage": "arn:aws:lambda:us-east-1:123456789012:function:msg"}),
    );
    let body = json!({"ClientId": client_id, "Username": "u4"});
    block_on(svc.resend_confirmation_code(&make_req("ResendConfirmationCode", &body.to_string())))
        .unwrap();
    assert_eq!(
        events.lock().last().unwrap()["triggerSource"],
        "CustomMessage_ResendCode"
    );

    admin_create_user_helper(&svc, &pool_id, "u5");
    let token = issue_at_for_users(&state, &pool_id, "u5", "c");
    let body = json!({"AccessToken": token, "AttributeName": "email"});
    block_on(svc.get_user_attribute_verification_code(&make_req(
        "GetUserAttributeVerificationCode",
        &body.to_string(),
    )))
    .unwrap();
    assert_eq!(
        events.lock().last().unwrap()["triggerSource"],
        "CustomMessage_VerifyUserAttribute"
    );
}

fn admin_create(
    svc: &CognitoService,
    body: serde_json::Value,
) -> Result<AwsResponse, AwsServiceError> {
    block_on(svc.admin_create_user(&make_req("AdminCreateUser", &body.to_string())))
}

fn expect_error(result: Result<AwsResponse, AwsServiceError>, code: &str, message: &str) {
    match result {
        Ok(_) => panic!("expected {code}"),
        Err(e) => {
            assert_eq!(e.code(), code);
            assert_eq!(e.message(), message);
        }
    }
}

/// Recorded on AWS (pool without SmsConfiguration): a user with a phone
/// number invited by SMS fails the call but is created.
#[test]
fn sms_invitation_without_sms_configuration_fails_but_creates_the_user() {
    let (svc, state, _events, _email) = svc_recording_triggers(trigger_said_no());
    let pool_id = create_pool(&svc);
    expect_error(
        admin_create(
            &svc,
            json!({
                "UserPoolId": pool_id,
                "Username": "p1",
                "UserAttributes": [{"Name": "phone_number", "Value": "+15555550100"}],
            }),
        ),
        "InvalidParameterException",
        "User pool does not have SMS configuration to send messages.",
    );
    assert_eq!(
        user_status_of(&state, &pool_id, "p1").as_deref(),
        Some("FORCE_CHANGE_PASSWORD")
    );
    // A user with no phone number is just not sent an SMS.
    admin_create(
        &svc,
        json!({
            "UserPoolId": pool_id,
            "Username": "e1",
            "UserAttributes": [{"Name": "email", "Value": "e1@example.com"}],
        }),
    )
    .unwrap();
}

/// Recorded on AWS: an EMAIL invitation for a user without an email fails
/// the call but creates the user.
#[test]
fn email_invitation_without_an_email_fails_but_creates_the_user() {
    let (svc, state, _events, _email) = svc_recording_triggers(trigger_said_no());
    let pool_id = create_pool(&svc);
    expect_error(
        admin_create(
            &svc,
            json!({
                "UserPoolId": pool_id,
                "Username": "p2",
                "DesiredDeliveryMediums": ["EMAIL"],
                "UserAttributes": [{"Name": "phone_number", "Value": "+15555550102"}],
            }),
        ),
        "InvalidParameterException",
        "No email provided but desired delivery medium was Email",
    );
    assert_eq!(
        user_status_of(&state, &pool_id, "p2").as_deref(),
        Some("FORCE_CHANGE_PASSWORD")
    );
}

/// Recorded on AWS: RESEND needs an existing FORCE_CHANGE_PASSWORD user,
/// sends a new temporary password and applies the attributes given.
#[test]
fn resend_invitation() {
    let (svc, state, _events, email) =
        svc_recording_triggers(custom_message_answer("unused", "unused"));
    let pool_id = create_pool(&svc);
    expect_error(
        admin_create(
            &svc,
            json!({"UserPoolId": pool_id, "Username": "ghost", "MessageAction": "RESEND"}),
        ),
        "UserNotFoundException",
        "User does not exist.",
    );

    admin_create(
        &svc,
        json!({
            "UserPoolId": pool_id,
            "Username": "inv",
            "MessageAction": "SUPPRESS",
            "TemporaryPassword": "First-Passw0rd!",
            "UserAttributes": [{"Name": "email", "Value": "inv@example.com"}],
        }),
    )
    .unwrap();
    let resp = admin_create(
        &svc,
        json!({
            "UserPoolId": pool_id,
            "Username": "inv",
            "MessageAction": "RESEND",
            "DesiredDeliveryMediums": ["EMAIL"],
            "UserAttributes": [{"Name": "given_name", "Value": "Ann"}],
        }),
    )
    .unwrap();
    let user = &resp_json(&resp)["User"];
    assert_eq!(user["UserStatus"], "FORCE_CHANGE_PASSWORD");
    assert!(user["Attributes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|a| a["Name"] == "given_name" && a["Value"] == "Ann"));
    let sent = email.0.lock().clone();
    assert_eq!(sent.len(), 1);
    // The pool's default invitation.
    assert_eq!(sent[0].1, "Your temporary password");
    let password = sent[0]
        .2
        .strip_prefix("Your username is inv and temporary password is ")
        .and_then(|rest| rest.strip_suffix('.'))
        .unwrap()
        .to_string();
    assert_ne!(password, "First-Passw0rd!", "a new temporary password");
    let stored = state.read().default_ref().users[&pool_id]["inv"]
        .temporary_password
        .clone();
    assert_eq!(stored.as_deref(), Some(password.as_str()));

    set_user_password(&svc, &pool_id, "inv", "P@ssw0rd!");
    expect_error(
        admin_create(
            &svc,
            json!({"UserPoolId": pool_id, "Username": "inv", "MessageAction": "RESEND"}),
        ),
        "UnsupportedUserStateException",
        "Resend not possible. inv status is not FORCE_CHANGE_PASSWORD",
    );
}

/// A pool in another account runs its triggers and sends its invitation
/// with its own settings.
#[test]
fn invitation_uses_the_pools_own_account() {
    let (svc, state, events, email) =
        svc_recording_triggers(custom_message_answer("hi {username}", "pw {####}"));
    let mut req = make_req("CreateUserPool", r#"{"PoolName":"other"}"#);
    req.account_id = "222222222222".to_string();
    let pool_id = resp_json(&block_on(svc.create_user_pool(&req)).unwrap())["UserPool"]["Id"]
        .as_str()
        .unwrap()
        .to_string();
    {
        let mut accounts = state.write();
        let pool = accounts
            .get_or_create("222222222222")
            .user_pools
            .get_mut(&pool_id)
            .unwrap();
        pool.lambda_config =
            Some(json!({"CustomMessage": "arn:aws:lambda:us-east-1:222222222222:function:msg"}));
    }
    let mut req = make_req(
        "AdminCreateUser",
        &json!({
            "UserPoolId": pool_id,
            "Username": "x",
            "DesiredDeliveryMediums": ["EMAIL"],
            "UserAttributes": [{"Name": "email", "Value": "x@example.com"}],
        })
        .to_string(),
    );
    req.account_id = "222222222222".to_string();
    block_on(svc.admin_create_user(&req)).unwrap();
    assert_eq!(
        events.lock()[0]["triggerSource"],
        "CustomMessage_AdminCreateUser"
    );
    assert_eq!(email.0.lock()[0].1, "hi x");
}
