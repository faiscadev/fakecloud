use std::collections::BTreeMap;

use chrono::Utc;
use http::StatusCode;
use serde_json::{json, Value};
use uuid::Uuid;

use fakecloud_core::service::{AwsRequest, AwsResponse, AwsServiceError};

use crate::state::UserAttribute;
use crate::triggers::{self, TriggerSource};
use crate::user_status;

use crate::state::CognitoState;

use super::{
    ensure_user_pool_exists, generate_confirmation_code, matches_filter, parse_filter_expression,
    parse_string_array, parse_user_attributes, require_str, user_to_json, validate_password,
    CognitoService,
};

impl CognitoService {
    pub(super) async fn admin_create_user(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();

        let pool_id = body["UserPoolId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "UserPoolId is required",
                )
            })?;

        let username = body["Username"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "Username is required",
                )
            })?;

        if body["MessageAction"].as_str() == Some("RESEND") {
            return self.resend_invitation(req, &body, pool_id, username).await;
        }

        let (response, user_clone, region, account_id, pool_id_owned, username_owned) = {
            let mut accounts = self.state.write();
            let state = accounts.get_or_create(&req.account_id);

            // Validate pool exists
            ensure_user_pool_exists(state, pool_id)?;

            // A supplied TemporaryPassword must satisfy the pool's password
            // policy, like SignUp and AdminSetUserPassword do. The old code
            // stored it unchecked, bypassing the policy for admin-provisioned
            // users (bug-audit 2026-06-20, 1.12).
            if let Some(temp_pw) = body["TemporaryPassword"].as_str() {
                let policy = state
                    .user_pools
                    .get(pool_id)
                    .map(|p| p.policies.password_policy.clone());
                if let Some(policy) = policy {
                    validate_password(temp_pw, &policy)?;
                }
            }

            // Pools configured with UsernameAttributes (email / phone_number)
            // mint a UUID as the real Username and store the supplied value as
            // an alias attribute; sign-in / AdminGetUser then resolve the alias
            // back to the UUID. Without UsernameAttributes the Username is used
            // verbatim.
            let username_attributes: Vec<String> = state
                .user_pools
                .get(pool_id)
                .and_then(|p| p.username_attributes.clone())
                .unwrap_or_default();
            let virtualize = !username_attributes.is_empty();
            let alias_attr = if virtualize {
                Some(pick_alias_attribute(&username_attributes, username))
            } else {
                None
            };
            let stored_username = if virtualize {
                Uuid::new_v4().to_string()
            } else {
                username.to_string()
            };

            let pool_users = state.users.entry(pool_id.to_string()).or_default();

            // A literal-username collision is UsernameExists; an alias-value
            // collision (another user already owns this email/phone) is
            // AliasExists.
            if !virtualize && pool_users.contains_key(username) {
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "UsernameExistsException",
                    "User account already exists.",
                ));
            }
            if let Some(ref attr) = alias_attr {
                let taken = pool_users.values().any(|u| {
                    u.attributes
                        .iter()
                        .any(|a| &a.name == attr && a.value == username)
                });
                if taken {
                    return Err(AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "AliasExistsException",
                        "An account with the given email already exists.",
                    ));
                }
            }

            let now = Utc::now();
            let sub_val = Uuid::new_v4().to_string();

            // Parse user attributes
            let mut attributes = parse_user_attributes(&body["UserAttributes"]);

            // Store the supplied identifier as its alias attribute so sign-in
            // by email/phone resolves.
            if let Some(ref attr) = alias_attr {
                if let Some(existing) = attributes.iter_mut().find(|a| &a.name == attr) {
                    existing.value = username.to_string();
                } else {
                    attributes.push(UserAttribute {
                        name: attr.clone(),
                        value: username.to_string(),
                    });
                }
            }

            // Ensure sub attribute is present
            if !attributes.iter().any(|a| a.name == "sub") {
                attributes.push(UserAttribute {
                    name: "sub".to_string(),
                    value: sub_val.clone(),
                });
            }

            // Without a TemporaryPassword, Cognito generates one (it is what
            // the invitation carries).
            let temporary_password = Some(
                body["TemporaryPassword"]
                    .as_str()
                    .filter(|p| !p.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| {
                        let policy = state
                            .user_pools
                            .get(pool_id)
                            .map(|p| p.policies.password_policy.clone())
                            .unwrap_or_default();
                        super::generate_temporary_password(&policy)
                    }),
            );

            let user = crate::state::User {
                username: stored_username.clone(),
                sub: sub_val,
                attributes,
                enabled: true,
                user_status: user_status::FORCE_CHANGE_PASSWORD.to_string(),
                user_create_date: now,
                user_last_modified_date: now,
                password: None,
                temporary_password,
                confirmation_code: None,
                attribute_verification_codes: BTreeMap::new(),
                mfa_preferences: None,
                totp_secret: None,
                totp_verified: false,
                devices: BTreeMap::new(),
                linked_providers: Vec::new(),
                mfa_options: Vec::new(),
            };

            let resp = user_to_json(&user);
            let uc = user.clone();
            pool_users.insert(stored_username.clone(), user);

            let region = state.region.clone();
            let account_id = state.account_id.clone();

            (
                resp,
                uc,
                region,
                account_id,
                pool_id.to_string(),
                stored_username,
            )
        };

        // PreSignUp_AdminCreateUser trigger (synchronous)
        if let Some(ref ctx) = self.delivery_ctx {
            if let Some(function_arn) = triggers::get_trigger_arn(
                &self.state,
                &pool_id_owned,
                TriggerSource::PreSignUpAdminCreateUser,
            ) {
                let event = triggers::build_trigger_event(
                    TriggerSource::PreSignUpAdminCreateUser,
                    &pool_id_owned,
                    None,
                    &username_owned,
                    &triggers::collect_user_attributes(&user_clone),
                    &region,
                    &account_id,
                );
                let outcome = triggers::invoke_trigger(ctx, &function_arn, &event).await;
                if outcome.is_err() {
                    // A failing PreSignUp trigger means no user is created.
                    let mut accounts = self.state.write();
                    let state = accounts.get_or_create(&req.account_id);
                    if let Some(users) = state.users.get_mut(&pool_id_owned) {
                        users.remove(&username_owned);
                    }
                }
                if let Some(response) = outcome? {
                    if response["response"]["autoConfirmUser"].as_bool() == Some(true) {
                        let mut accounts = self.state.write();
                        let state = accounts.get_or_create(&req.account_id);
                        if let Some(u) = state
                            .users
                            .get_mut(&pool_id_owned)
                            .and_then(|users| users.get_mut(&username_owned))
                        {
                            u.user_status = user_status::CONFIRMED.to_string();
                            u.user_last_modified_date = Utc::now();
                        }
                    }
                }
            }
        }

        // The invitation, unless suppressed.
        if body["MessageAction"].as_str() != Some("SUPPRESS") {
            let mediums = desired_delivery_mediums(&body);
            self.dispatch_invitation(
                &pool_id_owned,
                &username_owned,
                &user_clone.attributes,
                user_clone.temporary_password.as_deref().unwrap_or_default(),
                &mediums,
                &region,
                &account_id,
            )
            .await?;
        }

        Ok(AwsResponse::ok_json(json!({ "User": response })))
    }

    /// AdminCreateUser with `MessageAction: RESEND`: send an existing
    /// FORCE_CHANGE_PASSWORD user's invitation again, with a new temporary
    /// password (the one given, else a generated one) and any attributes
    /// supplied applied, as recorded on AWS.
    async fn resend_invitation(
        &self,
        req: &AwsRequest,
        body: &serde_json::Value,
        pool_id: &str,
        username: &str,
    ) -> Result<AwsResponse, AwsServiceError> {
        let new_attrs = parse_user_attributes(&body["UserAttributes"]);
        let (response, user, region, account_id) = {
            let mut accounts = self.state.write();
            let state = accounts.get_or_create(&req.account_id);
            ensure_user_pool_exists(state, pool_id)?;
            let policy = state
                .user_pools
                .get(pool_id)
                .map(|p| p.policies.password_policy.clone())
                .unwrap_or_default();
            if let Some(temp_pw) = body["TemporaryPassword"].as_str() {
                validate_password(temp_pw, &policy)?;
            }
            let stored = super::resolve_alias_username(state, pool_id, username);
            let region = state.region.clone();
            let account_id = state.account_id.clone();
            let user = state
                .users
                .get_mut(pool_id)
                .and_then(|users| users.get_mut(&stored))
                .ok_or_else(|| {
                    AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "UserNotFoundException",
                        "User does not exist.",
                    )
                })?;
            if user.user_status != user_status::FORCE_CHANGE_PASSWORD {
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "UnsupportedUserStateException",
                    format!(
                        "Resend not possible. {} status is not FORCE_CHANGE_PASSWORD",
                        user.username
                    ),
                ));
            }
            for attr in new_attrs.into_iter().filter(|a| a.name != "sub") {
                match user.attributes.iter_mut().find(|a| a.name == attr.name) {
                    Some(existing) => existing.value = attr.value,
                    None => user.attributes.push(attr),
                }
            }
            user.temporary_password = Some(
                body["TemporaryPassword"]
                    .as_str()
                    .filter(|p| !p.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| super::generate_temporary_password(&policy)),
            );
            user.user_last_modified_date = Utc::now();
            (user_to_json(user), user.clone(), region, account_id)
        };
        self.dispatch_invitation(
            pool_id,
            &user.username,
            &user.attributes,
            user.temporary_password.as_deref().unwrap_or_default(),
            &desired_delivery_mediums(body),
            &region,
            &account_id,
        )
        .await?;
        Ok(AwsResponse::ok_json(json!({ "User": response })))
    }

    pub(super) fn admin_get_user(&self, req: &AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();

        let pool_id = body["UserPoolId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "UserPoolId is required",
                )
            })?;

        let username = body["Username"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "Username is required",
                )
            })?;

        let accounts = self.state.read();
        let empty = CognitoState::new(&req.account_id, &req.region);
        let state = accounts.get(&req.account_id).unwrap_or(&empty);

        // Validate pool exists
        ensure_user_pool_exists(state, pool_id)?;

        // Allow AdminGetUser by an email/phone alias for UsernameAttributes
        // pools (the stored username may be a UUID).
        let resolved = crate::service::resolve_alias_username(state, pool_id, username);

        let user = state
            .users
            .get(pool_id)
            .and_then(|users| users.get(&resolved))
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "UserNotFoundException",
                    "User does not exist.",
                )
            })?;

        // AdminGetUser returns a flat response (not wrapped in User)
        let mut response = json!({
            "Username": user.username,
            "UserAttributes": user.attributes.iter().map(|a| {
                json!({ "Name": a.name, "Value": a.value })
            }).collect::<Vec<Value>>(),
            "UserCreateDate": user.user_create_date.timestamp() as f64,
            "UserLastModifiedDate": user.user_last_modified_date.timestamp() as f64,
            "UserStatus": user.user_status,
            "Enabled": user.enabled,
        });

        // Real AdminGetUser also reports the user's MFA configuration:
        // MFAOptions (deprecated), UserMFASettingList and PreferredMfaSetting.
        // These were previously dropped, so AdminSetUserMFAPreference had no
        // observable read-back through AdminGetUser (bug-hunt 2026-07-16, 1.23).
        response["MFAOptions"] = json!(user
            .mfa_options
            .iter()
            .map(|o| json!({
                "DeliveryMedium": o.delivery_medium,
                "AttributeName": o.attribute_name,
            }))
            .collect::<Vec<Value>>());
        let (mfa_settings, preferred) = user_mfa_settings(user);
        if !mfa_settings.is_empty() {
            response["UserMFASettingList"] = json!(mfa_settings);
        }
        if let Some(pref) = preferred {
            response["PreferredMfaSetting"] = json!(pref);
        }

        Ok(AwsResponse::ok_json(response))
    }

    pub(super) fn admin_delete_user(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();

        let pool_id = body["UserPoolId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "UserPoolId is required",
                )
            })?;

        let username = body["Username"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "Username is required",
                )
            })?;

        let mut accounts = self.state.write();
        let state = accounts.get_or_create(&req.account_id);

        // Validate pool exists
        ensure_user_pool_exists(state, pool_id)?;

        // Resolve an email/phone alias -> stored username for
        // UsernameAttributes pools.
        let resolved = crate::service::resolve_alias_username(state, pool_id, username);
        let username = resolved.as_str();

        let pool_users = state.users.get_mut(pool_id).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "UserNotFoundException",
                "User does not exist.",
            )
        })?;

        if pool_users.remove(username).is_none() {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "UserNotFoundException",
                "User does not exist.",
            ));
        }

        // Clean up group memberships for the deleted user
        if let Some(pool_groups) = state.user_groups.get_mut(pool_id) {
            pool_groups.remove(username);
        }

        Ok(AwsResponse::ok_json(json!({})))
    }

    pub(super) fn admin_disable_user(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();

        let pool_id = body["UserPoolId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "UserPoolId is required",
                )
            })?;

        let username = body["Username"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "Username is required",
                )
            })?;

        let mut accounts = self.state.write();
        let state = accounts.get_or_create(&req.account_id);

        // Resolve an email/phone alias -> stored username for
        // UsernameAttributes pools.
        let resolved = crate::service::resolve_alias_username(state, pool_id, username);
        let username = resolved.as_str();

        let user = state
            .users
            .get_mut(pool_id)
            .and_then(|users| users.get_mut(username))
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "UserNotFoundException",
                    "User does not exist.",
                )
            })?;

        user.enabled = false;
        user.user_last_modified_date = Utc::now();

        Ok(AwsResponse::ok_json(json!({})))
    }

    pub(super) fn admin_enable_user(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();

        let pool_id = body["UserPoolId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "UserPoolId is required",
                )
            })?;

        let username = body["Username"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "Username is required",
                )
            })?;

        let mut accounts = self.state.write();
        let state = accounts.get_or_create(&req.account_id);

        // Resolve an email/phone alias -> stored username for
        // UsernameAttributes pools.
        let resolved = crate::service::resolve_alias_username(state, pool_id, username);
        let username = resolved.as_str();

        let user = state
            .users
            .get_mut(pool_id)
            .and_then(|users| users.get_mut(username))
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "UserNotFoundException",
                    "User does not exist.",
                )
            })?;

        user.enabled = true;
        user.user_last_modified_date = Utc::now();

        Ok(AwsResponse::ok_json(json!({})))
    }

    pub(super) fn admin_update_user_attributes(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();

        let pool_id = body["UserPoolId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "UserPoolId is required",
                )
            })?;

        let username = body["Username"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "Username is required",
                )
            })?;

        let new_attrs = parse_user_attributes(&body["UserAttributes"]);

        // `sub` is a Cognito-reserved read-only attribute; it must not be
        // mutable via AdminUpdateUserAttributes.
        if new_attrs.iter().any(|a| a.name == "sub") {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "Cannot modify the value of a read-only attribute: sub",
            ));
        }

        let mut accounts = self.state.write();
        let state = accounts.get_or_create(&req.account_id);

        // Resolve an email/phone alias -> stored username for
        // UsernameAttributes pools.
        let resolved = crate::service::resolve_alias_username(state, pool_id, username);
        let username = resolved.as_str();

        let user = state
            .users
            .get_mut(pool_id)
            .and_then(|users| users.get_mut(username))
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "UserNotFoundException",
                    "User does not exist.",
                )
            })?;

        // Update or add attributes
        for new_attr in new_attrs {
            if let Some(existing) = user.attributes.iter_mut().find(|a| a.name == new_attr.name) {
                existing.value = new_attr.value;
            } else {
                user.attributes.push(new_attr);
            }
        }

        user.user_last_modified_date = Utc::now();

        Ok(AwsResponse::ok_json(json!({})))
    }

    pub(super) fn admin_delete_user_attributes(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();

        let pool_id = body["UserPoolId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "UserPoolId is required",
                )
            })?;

        let username = body["Username"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "Username is required",
                )
            })?;

        let attr_names = parse_string_array(&body["UserAttributeNames"]);

        // `sub` is a Cognito-reserved read-only attribute; it cannot be
        // deleted any more than it can be modified.
        if attr_names.iter().any(|n| n == "sub") {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "Cannot modify the value of a read-only attribute: sub",
            ));
        }

        let mut accounts = self.state.write();
        let state = accounts.get_or_create(&req.account_id);

        // Resolve email/phone alias -> stored username for UsernameAttributes
        // pools.
        let resolved = crate::service::resolve_alias_username(state, pool_id, username);

        let user = state
            .users
            .get_mut(pool_id)
            .and_then(|users| users.get_mut(&resolved))
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "UserNotFoundException",
                    "User does not exist.",
                )
            })?;

        user.attributes.retain(|a| !attr_names.contains(&a.name));
        user.user_last_modified_date = Utc::now();

        Ok(AwsResponse::ok_json(json!({})))
    }

    pub(super) fn list_users(&self, req: &AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();

        let pool_id = require_str(&body, "UserPoolId")?;
        if pool_id.len() > 55 {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "UserPoolId must be 55 characters or fewer",
            ));
        }

        let limit = match body.get("Limit") {
            Some(Value::Number(n)) => {
                let limit = n.as_i64().ok_or_else(|| {
                    AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "InvalidParameterException",
                        "Limit must be between 1 and 60",
                    )
                })?;
                if !(1..=60).contains(&limit) {
                    return Err(AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "InvalidParameterException",
                        "Limit must be between 1 and 60",
                    ));
                }
                limit as usize
            }
            Some(_) => {
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "Limit must be between 1 and 60",
                ));
            }
            None => 60,
        };
        let pagination_token = body["PaginationToken"].as_str();
        let filter_str = body["Filter"].as_str();

        if let Some(filter) = filter_str {
            if filter.len() > 256 {
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "Filter must be 256 characters or fewer",
                ));
            }
        }

        if let Some(token) = pagination_token {
            if token.is_empty() {
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "PaginationToken must not be empty",
                ));
            }
        }

        let accounts = self.state.read();
        let empty = CognitoState::new(&req.account_id, &req.region);
        let state = accounts.get(&req.account_id).unwrap_or(&empty);

        // Validate pool exists
        ensure_user_pool_exists(state, pool_id)?;

        let empty = std::collections::BTreeMap::new();
        let pool_users = state.users.get(pool_id).unwrap_or(&empty);

        // Sort users by creation date for consistent pagination
        let mut users: Vec<&crate::state::User> = pool_users.values().collect();
        users.sort_by_key(|u| u.user_create_date);

        // Apply filter if present. An empty/whitespace Filter means "no
        // filter" (return all); a non-empty but malformed filter (e.g.
        // `email` with no operator) is an InvalidParameterException in real
        // Cognito, NOT a silent "return the whole pool".
        if let Some(filter) = filter_str {
            if !filter.trim().is_empty() {
                let parsed = parse_filter_expression(filter).ok_or_else(|| {
                    AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "InvalidParameterException",
                        "Invalid filter expression",
                    )
                })?;
                users.retain(|u| matches_filter(u, &parsed));
            }
        }

        // Find start index from PaginationToken
        let start_idx = if let Some(token) = pagination_token {
            users
                .iter()
                .position(|u| u.username == token)
                .unwrap_or(users.len())
        } else {
            0
        };

        // Optional AttributesToGet projection: restrict each user's
        // Attributes array to the requested names (AWS returns only those).
        let attributes_to_get: Option<Vec<String>> =
            body["AttributesToGet"].as_array().map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect()
            });

        let page: Vec<Value> = users
            .iter()
            .skip(start_idx)
            .take(limit)
            .map(|u| {
                let mut json = user_to_json(u);
                if let Some(ref wanted) = attributes_to_get {
                    if let Some(attrs) = json["Attributes"].as_array() {
                        let filtered: Vec<Value> = attrs
                            .iter()
                            .filter(|a| {
                                a["Name"]
                                    .as_str()
                                    .is_some_and(|n| wanted.iter().any(|w| w == n))
                            })
                            .cloned()
                            .collect();
                        json["Attributes"] = json!(filtered);
                    }
                }
                json
            })
            .collect();

        let has_more = start_idx + limit < users.len();
        let mut response = json!({ "Users": page });
        if has_more {
            if let Some(last_user) = users.get(start_idx + limit) {
                response["PaginationToken"] = json!(last_user.username);
            }
        }

        Ok(AwsResponse::ok_json(response))
    }

    pub(super) fn admin_set_user_password(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();

        let pool_id = require_str(&body, "UserPoolId")?;
        let username = require_str(&body, "Username")?;
        let password = body["Password"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "Password is required",
                )
            })?;
        let permanent = body["Permanent"].as_bool().unwrap_or(false);

        let mut accounts = self.state.write();
        let state = accounts.get_or_create(&req.account_id);

        let pool = state.user_pools.get(pool_id).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                format!("User pool {pool_id} does not exist."),
            )
        })?;

        validate_password(password, &pool.policies.password_policy)?;

        // Resolve an email/phone alias -> stored username for
        // UsernameAttributes pools.
        let resolved = crate::service::resolve_alias_username(state, pool_id, username);
        let username = resolved.as_str();

        let user = state
            .users
            .get_mut(pool_id)
            .and_then(|users| users.get_mut(username))
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "UserNotFoundException",
                    "User does not exist.",
                )
            })?;

        if permanent {
            user.password = Some(password.to_string());
            user.temporary_password = None;
            user.user_status = user_status::CONFIRMED.to_string();
        } else {
            user.temporary_password = Some(password.to_string());
        }
        user.user_last_modified_date = Utc::now();

        Ok(AwsResponse::ok_json(json!({})))
    }

    // ── Self-service user operations ───────────────────────────────────

    pub(super) fn get_user(&self, req: &AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();
        let access_token = require_str(&body, "AccessToken")?;

        let accounts = self.state.read();
        let empty = CognitoState::new(&req.account_id, &req.region);
        let state = accounts.get(&req.account_id).unwrap_or(&empty);

        let token_data = state.valid_access_token(access_token).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "NotAuthorizedException",
                "Invalid access token.",
            )
        })?;
        let pool_id = &token_data.user_pool_id;
        let username = &token_data.username;

        let user = state
            .users
            .get(pool_id)
            .and_then(|users| users.get(username.as_str()))
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "NotAuthorizedException",
                    "Invalid access token.",
                )
            })?;

        // Real GetUser (access-token, self-service) returns ONLY Username,
        // UserAttributes, MFAOptions (deprecated), PreferredMfaSetting and
        // UserMFASettingList. It does NOT leak UserStatus / UserCreateDate /
        // UserLastModifiedDate — those belong to AdminGetUser.
        let mut response = json!({
            "Username": user.username,
            "UserAttributes": user.attributes.iter().map(|a| {
                json!({ "Name": a.name, "Value": a.value })
            }).collect::<Vec<Value>>(),
            "MFAOptions": user.mfa_options.iter().map(|o| json!({
                "DeliveryMedium": o.delivery_medium,
                "AttributeName": o.attribute_name,
            })).collect::<Vec<Value>>(),
        });
        let (mfa_settings, preferred) = user_mfa_settings(user);
        if !mfa_settings.is_empty() {
            response["UserMFASettingList"] = json!(mfa_settings);
        }
        if let Some(pref) = preferred {
            response["PreferredMfaSetting"] = json!(pref);
        }

        Ok(AwsResponse::ok_json(response))
    }

    pub(super) fn delete_user(&self, req: &AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();
        let access_token = require_str(&body, "AccessToken")?;

        let mut accounts = self.state.write();
        let state = accounts.get_or_create(&req.account_id);

        let token_data = state.valid_access_token(access_token).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "NotAuthorizedException",
                "Invalid access token.",
            )
        })?;
        let pool_id = token_data.user_pool_id.clone();
        let username = token_data.username.clone();

        // Delete the user
        let pool_users = state.users.get_mut(&pool_id).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "NotAuthorizedException",
                "Invalid access token.",
            )
        })?;

        if pool_users.remove(&username).is_none() {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "NotAuthorizedException",
                "Invalid access token.",
            ));
        }

        // Clean up access tokens for this user
        state
            .access_tokens
            .retain(|_, v| !(v.user_pool_id == pool_id && v.username == username));

        // Clean up refresh tokens for this user
        state
            .refresh_tokens
            .retain(|_, v| !(v.user_pool_id == pool_id && v.username == username));

        // Clean up sessions for this user
        state
            .sessions
            .retain(|_, v| !(v.user_pool_id == pool_id && v.username == username));

        // Clean up group memberships for the deleted user
        if let Some(pool_groups) = state.user_groups.get_mut(&pool_id) {
            pool_groups.remove(&username);
        }

        Ok(AwsResponse::ok_json(json!({})))
    }

    pub(super) fn update_user_attributes(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();
        let access_token = require_str(&body, "AccessToken")?;
        let new_attrs = parse_user_attributes(&body["UserAttributes"]);

        // `sub` is a Cognito-reserved read-only attribute and cannot be
        // changed by the user either.
        if new_attrs.iter().any(|a| a.name == "sub") {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "Cannot modify the value of a read-only attribute: sub",
            ));
        }

        let mut accounts = self.state.write();
        let state = accounts.get_or_create(&req.account_id);

        let token_data = state.valid_access_token(access_token).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "NotAuthorizedException",
                "Invalid access token.",
            )
        })?;
        let pool_id = token_data.user_pool_id.clone();
        let username = token_data.username.clone();

        let user = state
            .users
            .get_mut(&pool_id)
            .and_then(|users| users.get_mut(&username))
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "NotAuthorizedException",
                    "Invalid access token.",
                )
            })?;

        for new_attr in new_attrs {
            if let Some(existing) = user.attributes.iter_mut().find(|a| a.name == new_attr.name) {
                existing.value = new_attr.value;
            } else {
                user.attributes.push(new_attr);
            }
        }

        user.user_last_modified_date = Utc::now();

        Ok(AwsResponse::ok_json(json!({})))
    }

    pub(super) fn delete_user_attributes(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();
        let access_token = require_str(&body, "AccessToken")?;
        let attr_names = parse_string_array(&body["UserAttributeNames"]);

        // `sub` is a Cognito-reserved read-only attribute; it cannot be deleted.
        if attr_names.iter().any(|n| n == "sub") {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "Cannot modify the value of a read-only attribute: sub",
            ));
        }

        let mut accounts = self.state.write();
        let state = accounts.get_or_create(&req.account_id);

        let token_data = state.valid_access_token(access_token).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "NotAuthorizedException",
                "Invalid access token.",
            )
        })?;
        let pool_id = token_data.user_pool_id.clone();
        let username = token_data.username.clone();

        let user = state
            .users
            .get_mut(&pool_id)
            .and_then(|users| users.get_mut(&username))
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "NotAuthorizedException",
                    "Invalid access token.",
                )
            })?;

        user.attributes.retain(|a| !attr_names.contains(&a.name));
        user.user_last_modified_date = Utc::now();

        Ok(AwsResponse::ok_json(json!({})))
    }

    pub(super) async fn get_user_attribute_verification_code(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();
        let access_token = require_str(&body, "AccessToken")?;
        let attribute_name = require_str(&body, "AttributeName")?;

        let (
            pool_id,
            username,
            code,
            user_attrs,
            user_phone,
            user_email,
            region,
            account_id,
            delivery_medium,
            destination,
        ) = {
            let mut accounts = self.state.write();
            let state = accounts.get_or_create(&req.account_id);

            let token_data = state.valid_access_token(access_token).ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "NotAuthorizedException",
                    "Invalid access token.",
                )
            })?;
            let pool_id = token_data.user_pool_id.clone();
            let username = token_data.username.clone();

            let user = state
                .users
                .get_mut(&pool_id)
                .and_then(|users| users.get_mut(&username))
                .ok_or_else(|| {
                    AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "NotAuthorizedException",
                        "Invalid access token.",
                    )
                })?;

            let code = generate_confirmation_code();
            user.attribute_verification_codes
                .insert(attribute_name.to_string(), code.clone());
            let user_attrs = user.attributes.clone();
            let user_phone = user
                .attributes
                .iter()
                .find(|a| a.name == "phone_number")
                .map(|a| a.value.clone());
            let user_email = user
                .attributes
                .iter()
                .find(|a| a.name == "email")
                .map(|a| a.value.clone());
            let region = state.region.clone();
            let account_id = state.account_id.clone();

            // Determine delivery details based on attribute
            let (delivery_medium, destination) = if attribute_name == "phone_number" {
                let phone = user
                    .attributes
                    .iter()
                    .find(|a| a.name == "phone_number")
                    .map(|a| {
                        // Mask phone: show last 4 digits
                        let len = a.value.len();
                        if len > 4 {
                            let first: String = a.value.chars().take(1).collect();
                            let last4: String =
                                a.value.chars().skip(len.saturating_sub(4)).collect();
                            format!("{first}***{last4}")
                        } else {
                            "***".to_string()
                        }
                    })
                    .unwrap_or_else(|| "***".to_string());
                ("SMS", phone)
            } else {
                let email = user
                    .attributes
                    .iter()
                    .find(|a| a.name == "email")
                    .map(|a| {
                        if let Some(at_pos) = a.value.find('@') {
                            let first = a.value.chars().next().unwrap_or('*');
                            let domain = &a.value[at_pos..];
                            format!("{first}***{domain}")
                        } else {
                            "***".to_string()
                        }
                    })
                    .unwrap_or_else(|| "***".to_string());
                ("EMAIL", email)
            };
            (
                pool_id,
                username,
                code,
                user_attrs,
                user_phone,
                user_email,
                region,
                account_id,
                delivery_medium,
                destination,
            )
        };

        if attribute_name == "phone_number" {
            if let Some(phone) = user_phone {
                self.dispatch_verification_sms(
                    &pool_id,
                    None,
                    &username,
                    &user_attrs,
                    &phone,
                    &code,
                    crate::triggers::TriggerSource::CustomSmsSenderVerifyUserAttribute,
                    &region,
                    &account_id,
                );
            }
        } else if attribute_name == "email" {
            if let Some(addr) = user_email {
                self.dispatch_verification_email(
                    &pool_id,
                    None,
                    &username,
                    &user_attrs,
                    &addr,
                    &code,
                    crate::triggers::TriggerSource::CustomMessageVerifyUserAttribute,
                    crate::triggers::TriggerSource::CustomEmailSenderVerifyUserAttribute,
                    &region,
                    &account_id,
                )
                .await?;
            }
        }

        Ok(AwsResponse::ok_json(json!({
            "CodeDeliveryDetails": {
                "Destination": destination,
                "DeliveryMedium": delivery_medium,
                "AttributeName": attribute_name
            }
        })))
    }

    pub(super) fn verify_user_attribute(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();
        let access_token = require_str(&body, "AccessToken")?;
        let attribute_name = require_str(&body, "AttributeName")?;
        let code = require_str(&body, "Code")?;

        let mut accounts = self.state.write();
        let state = accounts.get_or_create(&req.account_id);

        let token_data = state.valid_access_token(access_token).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "NotAuthorizedException",
                "Invalid access token.",
            )
        })?;
        let pool_id = token_data.user_pool_id.clone();
        let username = token_data.username.clone();

        let user = state
            .users
            .get_mut(&pool_id)
            .and_then(|users| users.get_mut(&username))
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "NotAuthorizedException",
                    "Invalid access token.",
                )
            })?;

        // Validate the code
        let stored_code = user
            .attribute_verification_codes
            .get(attribute_name)
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "CodeMismatchException",
                    "Invalid verification code provided, please try again.",
                )
            })?;

        if stored_code != code {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "CodeMismatchException",
                "Invalid verification code provided, please try again.",
            ));
        }

        // Remove the used code
        user.attribute_verification_codes.remove(attribute_name);

        // Set the corresponding verified attribute to true
        let verified_attr_name = format!("{attribute_name}_verified");
        if let Some(existing) = user
            .attributes
            .iter_mut()
            .find(|a| a.name == verified_attr_name)
        {
            existing.value = "true".to_string();
        } else {
            user.attributes.push(UserAttribute {
                name: verified_attr_name,
                value: "true".to_string(),
            });
        }

        user.user_last_modified_date = Utc::now();

        Ok(AwsResponse::ok_json(json!({})))
    }

    pub(super) async fn resend_confirmation_code(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();
        let client_id = require_str(&body, "ClientId")?;
        let username = require_str(&body, "Username")?;

        let (pool_id, code, email, user_attrs, region, account_id, destination) = {
            let mut accounts = self.state.write();
            let state = accounts.get_or_create(&req.account_id);

            // Find pool from client
            let client = state.user_pool_clients.get(client_id).ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "ResourceNotFoundException",
                    format!("User pool client {client_id} does not exist."),
                )
            })?;
            // When the app client has a secret, ResendConfirmationCode must present a valid
            // SECRET_HASH (matches the SignUp + InitiateAuth checks).
            crate::service::validate_secret_hash(client, body["SecretHash"].as_str(), username)?;
            let pool_id = client.user_pool_id.clone();
            let username = crate::service::resolve_alias_username(state, &pool_id, username);

            let user = state
                .users
                .get_mut(&pool_id)
                .and_then(|users| users.get_mut(&username))
                .ok_or_else(|| {
                    AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "UserNotFoundException",
                        "User does not exist.",
                    )
                })?;

            let code = generate_confirmation_code();
            user.confirmation_code = Some(code.clone());

            // Find email from user attributes for CodeDeliveryDetails
            let email = user
                .attributes
                .iter()
                .find(|a| a.name == "email")
                .map(|a| a.value.clone());
            let user_attrs = user.attributes.clone();
            let region = state.region.clone();
            let account_id = state.account_id.clone();

            let destination = email
                .clone()
                .map(|e| {
                    if let Some(at_pos) = e.find('@') {
                        let first = e.chars().next().unwrap_or('*');
                        let domain = &e[at_pos..];
                        format!("{first}***{domain}")
                    } else {
                        "***".to_string()
                    }
                })
                .unwrap_or_else(|| "***".to_string());
            (
                pool_id,
                code,
                email,
                user_attrs,
                region,
                account_id,
                destination,
            )
        };

        if let Some(addr) = email {
            self.dispatch_verification_email(
                &pool_id,
                Some(client_id),
                username,
                &user_attrs,
                &addr,
                &code,
                crate::triggers::TriggerSource::CustomMessageResendCode,
                crate::triggers::TriggerSource::CustomEmailSenderResendCode,
                &region,
                &account_id,
            )
            .await?;
        }

        Ok(AwsResponse::ok_json(json!({
            "CodeDeliveryDetails": {
                "Destination": destination,
                "DeliveryMedium": "EMAIL",
                "AttributeName": "email"
            }
        })))
    }
}

/// AdminCreateUser's `DesiredDeliveryMediums`, SMS when not given.
fn desired_delivery_mediums(body: &serde_json::Value) -> Vec<String> {
    body["DesiredDeliveryMediums"]
        .as_array()
        .map(|m| {
            m.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_else(|| vec!["SMS".to_string()])
}

/// Choose which alias attribute a supplied `UsernameAttributes` value maps
/// to. Emails (containing `@`) map to `email`, `+`-prefixed values to
/// `phone_number`, when those are configured; otherwise the first configured
/// attribute wins.
pub(super) fn pick_alias_attribute(username_attributes: &[String], value: &str) -> String {
    let has = |name: &str| username_attributes.iter().any(|a| a == name);
    if value.contains('@') && has("email") {
        "email".to_string()
    } else if value.starts_with('+') && has("phone_number") {
        "phone_number".to_string()
    } else {
        username_attributes
            .first()
            .cloned()
            .unwrap_or_else(|| "email".to_string())
    }
}

/// Derive a user's `(UserMFASettingList, PreferredMfaSetting)` from stored
/// MFA preferences. Shared by GetUser / AdminGetUser so both report MFA the
/// same way real Cognito does.
fn user_mfa_settings(user: &crate::state::User) -> (Vec<&'static str>, Option<&'static str>) {
    let mut settings = Vec::new();
    let mut preferred = None;
    if let Some(prefs) = &user.mfa_preferences {
        if prefs.sms_enabled {
            settings.push("SMS_MFA");
            if prefs.sms_preferred {
                preferred = Some("SMS_MFA");
            }
        }
        if prefs.software_token_enabled {
            settings.push("SOFTWARE_TOKEN_MFA");
            if prefs.software_token_preferred {
                preferred = Some("SOFTWARE_TOKEN_MFA");
            }
        }
    }
    (settings, preferred)
}
