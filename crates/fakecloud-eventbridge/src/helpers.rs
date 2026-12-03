use super::*;

/// Validate a single `PutEvents` entry's required fields (`Source`,
/// `DetailType`, `Detail`) and that `Detail` is a well-formed JSON
/// object. Returns the JSON error body AWS surfaces in the matching
/// `Entries[]` slot on failure.
pub(crate) fn validate_put_events_entry(
    source: &str,
    detail_type: &str,
    detail: &str,
) -> Result<(), Value> {
    if source.is_empty() {
        return Err(json!({
            "ErrorCode": "InvalidArgument",
            "ErrorMessage": "Parameter Source is not valid. Reason: Source is a required argument.",
        }));
    }
    if detail_type.is_empty() {
        return Err(json!({
            "ErrorCode": "InvalidArgument",
            "ErrorMessage": "Parameter DetailType is not valid. Reason: DetailType is a required argument.",
        }));
    }
    if detail.is_empty() {
        return Err(json!({
            "ErrorCode": "InvalidArgument",
            "ErrorMessage": "Parameter Detail is not valid. Reason: Detail is a required argument.",
        }));
    }
    // AWS requires Detail to be a well-formed JSON *object* (`{...}`).
    // A syntactically valid but non-object payload (e.g. `"a string"`,
    // `123`, or `[...]`) is rejected with MalformedDetail, matching the
    // real service; previously any valid JSON was accepted.
    match serde_json::from_str::<Value>(detail) {
        Ok(v) if v.is_object() => {}
        _ => {
            return Err(json!({
                "ErrorCode": "MalformedDetail",
                "ErrorMessage": "Detail is malformed.",
            }));
        }
    }
    Ok(())
}

/// Parse an entry's `Time` field, tolerating the three formats AWS
/// accepts (RFC 3339 string, fractional seconds as a float, integer
/// seconds). Falls back to "now" if the field is absent or
/// unparseable, which matches the real service.
pub(crate) use crate::state::{arn_with_request_region, bus_arn, rule_arn};

pub(crate) fn parse_put_events_time(raw: &Value) -> DateTime<Utc> {
    if let Some(s) = raw.as_str() {
        return DateTime::parse_from_rfc3339(s)
            .map(|dt| dt.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now());
    }
    if let Some(ts) = raw.as_f64() {
        return DateTime::from_timestamp(ts as i64, ((ts.fract()) * 1_000_000_000.0) as u32)
            .unwrap_or_else(Utc::now);
    }
    if let Some(ts) = raw.as_i64() {
        return DateTime::from_timestamp(ts, 0).unwrap_or_else(Utc::now);
    }
    Utc::now()
}

/// Actions that mutate EventBridge state.
pub(crate) fn is_mutating_action(action: &str) -> bool {
    matches!(
        action,
        "CreateEventBus"
            | "DeleteEventBus"
            | "UpdateEventBus"
            | "PutRule"
            | "DeleteRule"
            | "EnableRule"
            | "DisableRule"
            | "PutTargets"
            | "RemoveTargets"
            | "PutEvents"
            | "PutPermission"
            | "RemovePermission"
            | "TagResource"
            | "UntagResource"
            | "CreateArchive"
            | "UpdateArchive"
            | "DeleteArchive"
            | "CreateConnection"
            | "UpdateConnection"
            | "DeleteConnection"
            | "DeauthorizeConnection"
            | "CreateApiDestination"
            | "UpdateApiDestination"
            | "DeleteApiDestination"
            | "StartReplay"
            | "CancelReplay"
            | "CreatePartnerEventSource"
            | "DeletePartnerEventSource"
            | "ActivateEventSource"
            | "DeactivateEventSource"
            | "PutPartnerEvents"
            | "CreateEndpoint"
            | "DeleteEndpoint"
            | "UpdateEndpoint"
    )
}

pub(crate) fn parse_tags(body: &Value) -> BTreeMap<String, String> {
    let mut tags = BTreeMap::new();
    if let Some(arr) = body["Tags"].as_array() {
        for tag in arr {
            if let (Some(key), Some(val)) = (tag["Key"].as_str(), tag["Value"].as_str()) {
                tags.insert(key.to_string(), val.to_string());
            }
        }
    }
    tags
}

pub fn parse_target(target: &Value) -> EventTarget {
    EventTarget {
        id: target["Id"].as_str().unwrap_or("").to_string(),
        arn: target["Arn"].as_str().unwrap_or("").to_string(),
        input: target["Input"].as_str().map(|s| s.to_string()),
        input_path: target["InputPath"].as_str().map(|s| s.to_string()),
        input_transformer: target.get("InputTransformer").cloned(),
        sqs_parameters: target.get("SqsParameters").cloned(),
        role_arn: target["RoleArn"].as_str().map(|s| s.to_string()),
        dead_letter_config: target.get("DeadLetterConfig").cloned(),
        retry_policy: target.get("RetryPolicy").cloned(),
        ecs_parameters: target.get("EcsParameters").cloned(),
        batch_parameters: target.get("BatchParameters").cloned(),
        kinesis_parameters: target.get("KinesisParameters").cloned(),
        redshift_data_parameters: target.get("RedshiftDataParameters").cloned(),
        http_parameters: target.get("HttpParameters").cloned(),
        sage_maker_pipeline_parameters: target.get("SageMakerPipelineParameters").cloned(),
        app_sync_parameters: target.get("AppSyncParameters").cloned(),
        run_command_parameters: target.get("RunCommandParameters").cloned(),
    }
}

pub(crate) fn target_to_json(t: &EventTarget) -> Value {
    let mut obj = json!({ "Id": t.id, "Arn": t.arn });
    if let Some(ref input) = t.input {
        obj["Input"] = json!(input);
    }
    if let Some(ref input_path) = t.input_path {
        obj["InputPath"] = json!(input_path);
    }
    if let Some(ref it) = t.input_transformer {
        obj["InputTransformer"] = it.clone();
    }
    if let Some(ref sp) = t.sqs_parameters {
        obj["SqsParameters"] = sp.clone();
    }
    if let Some(ref ra) = t.role_arn {
        obj["RoleArn"] = json!(ra);
    }
    if let Some(ref dlc) = t.dead_letter_config {
        obj["DeadLetterConfig"] = dlc.clone();
    }
    if let Some(ref rp) = t.retry_policy {
        obj["RetryPolicy"] = rp.clone();
    }
    if let Some(ref p) = t.ecs_parameters {
        obj["EcsParameters"] = p.clone();
    }
    if let Some(ref p) = t.batch_parameters {
        obj["BatchParameters"] = p.clone();
    }
    if let Some(ref p) = t.kinesis_parameters {
        obj["KinesisParameters"] = p.clone();
    }
    if let Some(ref p) = t.redshift_data_parameters {
        obj["RedshiftDataParameters"] = p.clone();
    }
    if let Some(ref p) = t.http_parameters {
        obj["HttpParameters"] = p.clone();
    }
    if let Some(ref p) = t.sage_maker_pipeline_parameters {
        obj["SageMakerPipelineParameters"] = p.clone();
    }
    if let Some(ref p) = t.app_sync_parameters {
        obj["AppSyncParameters"] = p.clone();
    }
    if let Some(ref p) = t.run_command_parameters {
        obj["RunCommandParameters"] = p.clone();
    }
    obj
}

pub(crate) fn find_tags_mut<'a>(
    state: &'a mut crate::state::EventBridgeState,
    arn: &str,
) -> Result<&'a mut BTreeMap<String, String>, AwsServiceError> {
    // Check buses
    for bus in state.buses.values_mut() {
        if bus.answers_to(arn) {
            return Ok(&mut bus.tags);
        }
    }
    // Check rules
    for rule in state.rules.values_mut() {
        if rule.arn == arn {
            return Ok(&mut rule.tags);
        }
    }

    // Parse ARN to give better error messages
    let error_msg = if arn.contains(":rule/") {
        // Extract rule name and bus from ARN
        let parts: Vec<&str> = arn.rsplitn(2, ":rule/").collect();
        if let Some(rule_path) = parts.first() {
            if let Some((bus, rule_name)) = rule_path.rsplit_once('/') {
                format!("Rule {rule_name} does not exist on EventBus {bus}.")
            } else {
                format!("Rule {} does not exist on EventBus default.", rule_path)
            }
        } else {
            format!("Resource {arn} not found.")
        }
    } else {
        format!("Resource {arn} not found.")
    };

    Err(AwsServiceError::aws_error(
        StatusCode::BAD_REQUEST,
        "ResourceNotFoundException",
        error_msg,
    ))
}

pub(crate) fn find_tags<'a>(
    state: &'a crate::state::EventBridgeState,
    arn: &str,
) -> Result<&'a BTreeMap<String, String>, AwsServiceError> {
    for bus in state.buses.values() {
        if bus.answers_to(arn) {
            return Ok(&bus.tags);
        }
    }
    for rule in state.rules.values() {
        if rule.arn == arn {
            return Ok(&rule.tags);
        }
    }

    let error_msg = if arn.contains(":rule/") {
        let parts: Vec<&str> = arn.rsplitn(2, ":rule/").collect();
        if let Some(rule_path) = parts.first() {
            if let Some((bus, rule_name)) = rule_path.rsplit_once('/') {
                format!("Rule {rule_name} does not exist on EventBus {bus}.")
            } else {
                format!("Rule {} does not exist on EventBus default.", rule_path)
            }
        } else {
            format!("Resource {arn} not found.")
        }
    } else {
        format!("Resource {arn} not found.")
    };

    Err(AwsServiceError::aws_error(
        StatusCode::BAD_REQUEST,
        "ResourceNotFoundException",
        error_msg,
    ))
}

pub(crate) fn validate_event_pattern(pattern: &str) -> Result<(), AwsServiceError> {
    let parsed: Value = serde_json::from_str(pattern).map_err(|_| {
        AwsServiceError::aws_error(
            StatusCode::BAD_REQUEST,
            "InvalidEventPatternException",
            "Event pattern is not valid. Reason: Invalid JSON",
        )
    })?;

    validate_pattern_values(&parsed, "")?;
    Ok(())
}

pub(crate) fn validate_pattern_values(value: &Value, path: &str) -> Result<(), AwsServiceError> {
    match value {
        Value::Object(obj) => {
            for (key, val) in obj {
                let new_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                match val {
                    Value::Object(_) => validate_pattern_values(val, &new_path)?,
                    Value::Array(items) => {
                        // Validate matcher objects that appear in a leaf list
                        // (e.g. `{"numeric": [...]}`), rejecting malformed
                        // ones at PutRule/TestEventPattern time.
                        for item in items {
                            if let Value::Object(m) = item {
                                if let Some(num) = m.get("numeric") {
                                    validate_numeric_matcher(num, &new_path)?;
                                }
                            }
                        }
                    }
                    _ => {
                        return Err(AwsServiceError::aws_error(
                            StatusCode::BAD_REQUEST,
                            "InvalidEventPatternException",
                            format!(
                                "Event pattern is not valid. Reason: '{}' must be an object or an array",
                                key
                            ),
                        ));
                    }
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn build_auth_params_response(auth_type: &str, params: &Value) -> Value {
    let mut resp = match auth_type {
        "API_KEY" => {
            let mut resp = json!({});
            if let Some(api_key) = params.get("ApiKeyAuthParameters") {
                resp["ApiKeyAuthParameters"] = json!({
                    "ApiKeyName": api_key["ApiKeyName"],
                });
            }
            resp
        }
        "BASIC" => {
            let mut resp = json!({});
            if let Some(basic) = params.get("BasicAuthParameters") {
                resp["BasicAuthParameters"] = json!({
                    "Username": basic["Username"],
                });
            }
            resp
        }
        "OAUTH_CLIENT_CREDENTIALS" => {
            let mut resp = json!({});
            if let Some(oauth) = params.get("OAuthParameters") {
                resp["OAuthParameters"] = json!({
                    "AuthorizationEndpoint": oauth["AuthorizationEndpoint"],
                    "HttpMethod": oauth["HttpMethod"],
                    "ClientParameters": {
                        "ClientID": oauth.get("ClientParameters").and_then(|c| c.get("ClientID")),
                    },
                });
            }
            resp
        }
        _ => return params.clone(),
    };

    // Echo the connection-level InvocationHttpParameters (additional custom
    // headers / query-string / body parameters merged into every invocation).
    // Previously dropped, which made DescribeConnection lose everything the
    // caller configured beyond the auth block. Secret values are hidden on
    // describe (matching AWS), but keys + IsValueSecret flags round-trip.
    if let Some(inv) = params.get("InvocationHttpParameters") {
        resp["InvocationHttpParameters"] = sanitize_invocation_http_params(inv);
    }
    resp
}

/// Redact secret values from a connection's `InvocationHttpParameters` for
/// read responses. Each parameter keeps its `Key` and `IsValueSecret` flag;
/// the `Value` is only echoed when the parameter is explicitly non-secret.
fn sanitize_invocation_http_params(inv: &Value) -> Value {
    let mut out = json!({});
    for field in [
        "HeaderParameters",
        "QueryStringParameters",
        "BodyParameters",
    ] {
        if let Some(arr) = inv.get(field).and_then(|v| v.as_array()) {
            let sanitized: Vec<Value> = arr
                .iter()
                .map(|p| {
                    let is_secret = p
                        .get("IsValueSecret")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(true);
                    let mut entry = json!({
                        "Key": p.get("Key").cloned().unwrap_or(Value::Null),
                        "IsValueSecret": is_secret,
                    });
                    if !is_secret {
                        if let Some(val) = p.get("Value") {
                            entry["Value"] = val.clone();
                        }
                    }
                    entry
                })
                .collect();
            out[field] = json!(sanitized);
        }
    }
    out
}

/// Match an event against an EventBridge event pattern.
///
/// `id` and `time` are the event's generated envelope fields; they are
/// woven into the synthetic match event (alongside the constant
/// `version` of `"0"`) so patterns targeting `id`/`time`/`version` are
/// matchable, which they previously were not.
#[allow(clippy::too_many_arguments)]
pub(crate) fn matches_pattern(
    pattern_json: Option<&str>,
    source: &str,
    detail_type: &str,
    detail: &str,
    account: &str,
    region: &str,
    resources: &[String],
    id: &str,
    time: &str,
) -> bool {
    let pattern_json = match pattern_json {
        Some(p) => p,
        None => return true,
    };

    let pattern: Value = match serde_json::from_str(pattern_json) {
        Ok(v) => v,
        Err(_) => return false,
    };

    if !pattern.is_object() {
        return false;
    }

    let detail_value: Value = serde_json::from_str(detail).unwrap_or(json!({}));
    let event = json!({
        "version": "0",
        "id": id,
        "source": source,
        "detail-type": detail_type,
        "detail": detail_value,
        "account": account,
        "region": region,
        "resources": resources,
        "time": time,
    });

    matches_value(&pattern, &event)
}

/// Match an event value against an event pattern using AWS event-ruler
/// semantics (see [`fakecloud_aws::event_pattern`]).
pub(crate) fn matches_value(pattern: &Value, event_value: &Value) -> bool {
    fakecloud_aws::event_pattern::matches(pattern, event_value)
}

/// For each archive on `event_bus_name` whose event pattern matches the
/// event, append a clone of it to the archive's stored events and bump
/// the archive's counters.
#[allow(clippy::too_many_arguments)]
pub(crate) fn archive_matching_event(
    state: &mut crate::state::EventBridgeState,
    event: &PutEvent,
    event_bus_name: &str,
    source: &str,
    detail_type: &str,
    detail: &str,
    account_id: &str,
    region: &str,
    resources: &[String],
) {
    let archive_keys: Vec<String> = state.archives.keys().cloned().collect();
    for akey in archive_keys {
        let (archive_bus, archive_pattern, archive_enabled) = {
            let a = &state.archives[&akey];
            (
                state.resolve_bus_name(&a.event_source_arn),
                a.event_pattern.clone(),
                a.state == "ENABLED",
            )
        };
        if archive_bus != event_bus_name || !archive_enabled {
            continue;
        }
        let pattern_matches = matches_pattern(
            archive_pattern.as_deref(),
            source,
            detail_type,
            detail,
            account_id,
            region,
            resources,
            &event.event_id,
            &event.time.to_rfc3339(),
        );
        if !pattern_matches {
            continue;
        }
        if let Some(archive) = state.archives.get_mut(&akey) {
            archive.event_count += 1;
            archive.size_bytes += detail.len() as i64;
            archive.events.push(event.clone());
        }
    }
}

/// Walk the named archive, filter events into the replay window, then
/// fan out each event against rules on `bus_name` to collect its
/// matching targets. With `filter_arns` (the replay destination's
/// `FilterArns`), only those rules receive the replay. Returns only events
/// that matched at least one target.
#[allow(clippy::too_many_arguments)]
pub(crate) fn collect_replay_events_with_targets(
    state: &crate::state::EventBridgeState,
    archive_name: &str,
    bus_name: &str,
    event_start_time: DateTime<Utc>,
    event_end_time: DateTime<Utc>,
    filter_arns: Option<&[String]>,
    account_id: &str,
    region: &str,
) -> Vec<(PutEvent, Vec<(String, EventTarget)>)> {
    let Some(archive) = state.archives.get(archive_name) else {
        return Vec::new();
    };

    let replay_events: Vec<PutEvent> = archive
        .events
        .iter()
        .filter(|e| e.time >= event_start_time && e.time < event_end_time)
        .cloned()
        .collect();

    let mut events_to_deliver: Vec<(PutEvent, Vec<(String, EventTarget)>)> = Vec::new();
    for event in replay_events {
        // Each target with the rule that matched it: a replayed event is
        // delivered through that rule, as the original was.
        let matching_targets: Vec<(String, EventTarget)> = state
            .rules
            .values()
            .filter(|r| {
                r.event_bus_name == bus_name
                    && r.state == "ENABLED"
                    && filter_arns.is_none_or(|arns| arns.contains(&r.arn))
                    && matches_pattern(
                        r.event_pattern.as_deref(),
                        &event.source,
                        &event.detail_type,
                        &event.detail,
                        account_id,
                        region,
                        &event.resources,
                        &event.event_id,
                        &event.time.to_rfc3339(),
                    )
            })
            .flat_map(|r| r.targets.iter().map(|t| (r.arn.clone(), t.clone())))
            .collect();

        if !matching_targets.is_empty() {
            events_to_deliver.push((event, matching_targets));
        }
    }
    events_to_deliver
}

#[cfg(test)]
pub(crate) fn matches_numeric(numeric_arr: &Value, event_value: &Value) -> bool {
    fakecloud_aws::event_pattern::numeric_matches(numeric_arr, event_value)
}

/// Validate the shape of a `{"numeric": [...]}` matcher at pattern-validation
/// time so malformed matchers surface as `InvalidEventPatternException`
/// rather than silently never (or always) matching.
fn validate_numeric_matcher(numeric: &Value, path: &str) -> Result<(), AwsServiceError> {
    let invalid = |reason: &str| {
        AwsServiceError::aws_error(
            StatusCode::BAD_REQUEST,
            "InvalidEventPatternException",
            format!("Event pattern is not valid. Reason: {reason} at '{path}'"),
        )
    };
    let arr = numeric
        .as_array()
        .ok_or_else(|| invalid("\"numeric\" must be an array"))?;
    if arr.is_empty() || arr.len() % 2 != 0 {
        return Err(invalid("\"numeric\" must be operator/value pairs"));
    }
    let mut i = 0;
    while i < arr.len() {
        let op = arr[i]
            .as_str()
            .ok_or_else(|| invalid("\"numeric\" operator must be a string"))?;
        if !matches!(op, ">" | ">=" | "<" | "<=" | "=") {
            return Err(invalid("unsupported \"numeric\" operator"));
        }
        if arr[i + 1].as_f64().is_none() {
            return Err(invalid("\"numeric\" value must be a number"));
        }
        i += 2;
    }
    Ok(())
}

/// Resolve a simple JSON path like `$.detail.name` or `$.resources[0]`
/// against an event JSON value.
pub(crate) fn resolve_json_path(event: &Value, path: &str) -> Option<Value> {
    let path = path.strip_prefix('$').unwrap_or(path);
    let mut current = event;
    for segment in path.split('.') {
        if segment.is_empty() {
            continue;
        }
        let (name, mut indexes) = segment.split_at(segment.find('[').unwrap_or(segment.len()));
        if !name.is_empty() {
            current = current.get(name)?;
        }
        while let Some(rest) = indexes.strip_prefix('[') {
            let end = rest.find(']')?;
            current = current.get(rest[..end].parse::<usize>().ok()?)?;
            indexes = &rest[end + 1..];
        }
        if !indexes.is_empty() {
            return None;
        }
    }
    Some(current.clone())
}

/// Replace `<var>` placeholders. In a JSON template, a string value whose
/// placeholder is not already inside quotes is written as a JSON string, as
/// EventBridge does, so the output stays valid JSON.
fn substitute_placeholders(template: &str, resolved: &HashMap<String, Value>) -> String {
    let trimmed = template.trim_start();
    let json_template = trimmed.starts_with('{') || trimmed.starts_with('[');
    let mut out = String::with_capacity(template.len());
    let mut in_string = false;
    let mut escaped = false;
    let mut rest = template;
    while let Some(c) = rest.chars().next() {
        if c == '<' {
            if let Some((var_name, val)) = rest[1..]
                .find('>')
                .and_then(|end| resolved.get_key_value(&rest[1..=end]))
            {
                match val {
                    Value::String(s) if json_template && !in_string => {
                        out.push_str(&Value::String(s.clone()).to_string())
                    }
                    Value::String(s) => out.push_str(s),
                    other => out.push_str(&other.to_string()),
                }
                rest = &rest[var_name.len() + 2..];
                continue;
            }
        }
        if escaped {
            escaped = false;
        } else if c == '\\' && in_string {
            escaped = true;
        } else if c == '"' {
            in_string = !in_string;
        }
        out.push(c);
        rest = &rest[c.len_utf8()..];
    }
    out
}

/// Apply an EventBridge InputTransformer to an event.
///
/// Besides user-defined `InputPathsMap` variables, EventBridge exposes a set
/// of predefined reserved variables that are resolved here:
///   * `<aws.events.event.json>` — the whole matched event as JSON.
///   * `<aws.events.event.ingestion-time>` — the event's `time` field.
///   * `<aws.events.rule-arn>` — the ARN of the matching rule (when known).
pub(crate) fn apply_input_transformer(
    transformer: &Value,
    event: &Value,
    rule_arn: Option<&str>,
) -> String {
    let input_paths_map = transformer
        .get("InputPathsMap")
        .and_then(|v| v.as_object())
        .cloned()
        .unwrap_or_default();
    let template = transformer
        .get("InputTemplate")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    // Resolve all input paths
    let mut resolved: HashMap<String, Value> = HashMap::new();
    for (var_name, path_val) in &input_paths_map {
        if let Some(path_str) = path_val.as_str() {
            if let Some(val) = resolve_json_path(event, path_str) {
                resolved.insert(var_name.clone(), val);
            }
        }
    }

    let mut result = substitute_placeholders(&template, &resolved);

    // Resolve EventBridge's predefined reserved variables.
    if result.contains("<aws.events.event.json>") {
        result = result.replace("<aws.events.event.json>", &event.to_string());
    }
    if result.contains("<aws.events.event.ingestion-time>") {
        let ingestion_time = event
            .get("time")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| Utc::now().to_rfc3339());
        result = result.replace("<aws.events.event.ingestion-time>", &ingestion_time);
    }
    if let Some(arn) = rule_arn {
        result = result.replace("<aws.events.rule-arn>", arn);
    }

    result
}

pub(crate) fn missing(name: &str) -> AwsServiceError {
    AwsServiceError::aws_error(
        StatusCode::BAD_REQUEST,
        "ValidationException",
        format!("The request must contain the parameter {name}"),
    )
}

/// Extract a Lambda function name from its ARN.
///
/// Handles both unqualified (`arn:aws:lambda:region:account:function:NAME`)
/// and qualified (`arn:aws:lambda:region:account:function:NAME:alias`) ARNs.
#[cfg(test)]
pub(crate) fn function_name_from_arn(arn: &str) -> &str {
    let parts: Vec<&str> = arn.split(':').collect();
    if parts.len() >= 7 && parts[5] == "function" {
        parts[6]
    } else {
        arn
    }
}

/// The account ID a Lambda function ARN names, or `None` for a bare name.
pub(crate) fn lambda_arn_account(arn: &str) -> Option<&str> {
    // arn:PARTITION:lambda:REGION:ACCOUNT:function:NAME[:QUALIFIER]
    let mut parts = arn.split(':');
    let mut next = || parts.next().unwrap_or_default();
    let (prefix, partition, service, region, account, resource, name) =
        (next(), next(), next(), next(), next(), next(), next());
    if prefix != "arn"
        || partition.is_empty()
        || service != "lambda"
        || region.is_empty()
        || account.is_empty()
        || resource != "function"
        || name.is_empty()
    {
        return None;
    }
    Some(account)
}

/// Record an EventBridge-driven invocation in Lambda's invocation log (what
/// `/_fakecloud/lambda/invocations` serves). It lands in the account the
/// function ARN names when fakecloud knows that account, else in the bus's
/// account -- never creating a Lambda account just to hold the record -- and
/// in the region the function ARN names (the bus's region for a bare name).
pub(crate) fn record_lambda_invocation(
    lambda_state: &SharedLambdaState,
    function_arn: &str,
    bus_account: &str,
    bus_region: &str,
    payload: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
) {
    let mut accounts = lambda_state.write();
    let account = lambda_arn_account(function_arn)
        .filter(|a| accounts.get(a).is_some())
        .unwrap_or(bus_account)
        .to_string();
    let region = fakecloud_lambda::function_location(function_arn, bus_account, bus_region)
        .1
        .to_string();
    accounts
        .regional_mut(&account, &region)
        .invocations
        .push(fakecloud_lambda::LambdaInvocation {
            function_arn: function_arn.to_string(),
            payload: payload.to_string(),
            timestamp,
            source: "aws:events".to_string(),
        });
}

/// Queue an asynchronous Lambda invocation for a rule target.
pub(crate) fn invoke_lambda_async(
    delivery: &fakecloud_core::delivery::DeliveryBus,
    container_runtime: &Option<Arc<ContainerRuntime>>,
    lambda_state: &Option<SharedLambdaState>,
    function_arn: &str,
    payload: &str,
) {
    // A durable function runs as a durable execution, started without
    // waiting, as an `Event` invoke of it does.
    if let Some(started) = delivery.start_durable_lambda_async(function_arn, payload) {
        if let Err(e) = started {
            tracing::warn!(
                function_arn = %function_arn,
                error = %e,
                "EventBridge Lambda target could not be invoked"
            );
        }
        return;
    }
    let lambda_state = match lambda_state {
        Some(ls) => ls.clone(),
        None => {
            tracing::warn!(
                function_arn = %function_arn,
                "EventBridge Lambda target skipped: Lambda state is not wired into this \
                 EventBridge delivery path, so the function cannot be resolved or invoked"
            );
            return;
        }
    };
    let runtime = match container_runtime {
        Some(rt) => rt.clone(),
        None => {
            tracing::warn!(
                function_arn = %function_arn,
                "EventBridge Lambda target recorded but not executed: no container runtime \
                 is available (Docker/Podman/Kubernetes backend)"
            );
            return;
        }
    };
    // EventBridge invokes the function asynchronously: Lambda queues the
    // event and applies its own async error handling (retries, event age,
    // destinations, dead-letter queue) to a function error. Resolved in the
    // account and region the ARN names (an event from another account's bus
    // targets that account's function).
    if let Err(e) = fakecloud_lambda::queue_async_invocation(
        &lambda_state,
        runtime,
        function_arn,
        payload.as_bytes(),
    ) {
        tracing::warn!(
            function_arn = %function_arn,
            error = %e,
            "EventBridge Lambda target could not be invoked"
        );
    }
}

/// Deliver an EventBridge event to CloudWatch Logs by writing a log event
/// to the appropriate log group and stream.
pub(crate) fn deliver_to_logs(
    logs_state: &SharedLogsState,
    log_group_arn: &str,
    payload: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
) {
    // Extract log group name from ARN: arn:aws:logs:region:account:log-group:NAME
    // or just the name if it's not an ARN
    let group_name = if log_group_arn.contains(":log-group:") {
        log_group_arn
            .split(":log-group:")
            .nth(1)
            .unwrap_or(log_group_arn)
            .trim_end_matches(":*")
    } else {
        log_group_arn
    };

    // Deliver into the account and region the target log-group ARN names, not
    // the default account/frozen region — otherwise a cross-account/region
    // target silently lands in the default account with a wrong-region ARN.
    // ARN shape: arn:aws:logs:REGION:ACCOUNT:log-group:NAME[:*].
    let arn_parts: Vec<&str> = log_group_arn.split(':').collect();
    let target_region = arn_parts.get(3).filter(|s| !s.is_empty()).copied();
    let target_account = arn_parts.get(4).filter(|s| !s.is_empty()).copied();

    let stream_name = "events".to_string();
    let ts_millis = timestamp.timestamp_millis();

    let mut accounts = logs_state.write();
    let account_id = target_account
        .map(str::to_string)
        .unwrap_or_else(|| accounts.default_account_id().to_string());
    let region = target_region
        .map(str::to_string)
        .unwrap_or_else(|| accounts.region().to_string());
    let state = accounts.regional_mut(&account_id, &region);

    // Auto-create log group and stream if they don't exist
    let group = state
        .log_groups
        .entry(group_name.to_string())
        .or_insert_with(|| fakecloud_logs::LogGroup {
            name: group_name.to_string(),
            arn: fakecloud_logs::log_group_stored_arn(&region, &account_id, group_name),
            creation_time: ts_millis,
            retention_in_days: None,
            kms_key_id: None,
            tags: std::collections::BTreeMap::new(),
            log_streams: std::collections::BTreeMap::new(),
            stored_bytes: 0,
            subscription_filters: Vec::new(),
            data_protection_policy: None,
            index_policies: Vec::new(),
            transformer: None,
            deletion_protection: false,
            log_group_class: Some("STANDARD".to_string()),
            data_protection_deleted: false,
        });

    // CloudWatch Logs rejects events older than the group's effective
    // retention (an account-level retention policy overrides the group's own).
    let retention = fakecloud_logs::retention::effective_retention(&state.account_policies, group);
    if retention.is_some_and(|days| {
        ts_millis < chrono::Utc::now().timestamp_millis() - i64::from(days) * 86_400_000
    }) {
        return;
    }

    let stream_arn = group.stream_arn("events");
    let stream = group
        .log_streams
        .entry(stream_name.clone())
        .or_insert_with(|| fakecloud_logs::LogStream {
            persistence_id: uuid::Uuid::new_v4().to_string(),
            last_sequence: 0,
            name: stream_name,
            arn: stream_arn,
            creation_time: ts_millis,
            first_event_timestamp: None,
            last_event_timestamp: None,
            last_ingestion_time: None,
            upload_sequence_token: "1".to_string(),
            events: Vec::new(),
        });

    let next_seq = stream
        .events
        .iter()
        .map(|e| e.seq)
        .max()
        .unwrap_or(0)
        .max(stream.last_sequence)
        + 1;
    stream.events.push(fakecloud_logs::LogEvent {
        timestamp: ts_millis,
        message: payload.to_string(),
        ingestion_time: ts_millis,
        seq: next_seq,
    });
    stream.last_event_timestamp = Some(ts_millis);
    stream.last_ingestion_time = Some(ts_millis);
    if stream.first_event_timestamp.is_none() {
        stream.first_event_timestamp = Some(ts_millis);
    }
    // Same per-event accounting PutLogEvents uses for `storedBytes`.
    group.stored_bytes += payload.len() as i64 + 26;
}

/// Deliver an EventBridge event to CloudWatch Logs and persist the mutated
/// Logs state through its snapshot hook, so an event delivered to a Logs
/// target survives a restart. Every other target type routes through
/// `DeliveryBus`, which persists the target service; the Logs path is a
/// direct `logs_state.write()`, so without firing `logs_persist` here the
/// delivered `LogEvent` would be lost on the next restart.
///
/// The write is synchronous (under the Logs state lock); the persist is
/// offloaded to a detached task because the dispatch path is synchronous
/// (the `EventBridgeDelivery` trait and the scheduler tick are not async at
/// this layer). This fire-and-forget shape matches the other target types.
/// When invoked outside a tokio runtime (e.g. a direct unit test), the
/// persist is skipped rather than panicking.
pub(crate) fn deliver_to_logs_and_persist(
    logs_state: &SharedLogsState,
    logs_persist: Option<&fakecloud_persistence::SnapshotHook>,
    log_group_arn: &str,
    payload: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
) {
    deliver_to_logs(logs_state, log_group_arn, payload, timestamp);
    if let Some(hook) = logs_persist {
        if tokio::runtime::Handle::try_current().is_ok() {
            let hook = hook.clone();
            tokio::spawn(async move {
                hook().await;
            });
        }
    }
}

/// Apply connection auth parameters to an outgoing HTTP request.
pub(crate) fn apply_connection_auth(
    mut builder: reqwest::RequestBuilder,
    conn: &Connection,
) -> reqwest::RequestBuilder {
    match conn.authorization_type.as_str() {
        "API_KEY" => {
            if let Some(params) = conn.auth_parameters.get("ApiKeyAuthParameters") {
                if let (Some(name), Some(value)) = (
                    params["ApiKeyName"].as_str(),
                    params["ApiKeyValue"].as_str(),
                ) {
                    builder = builder.header(name, value);
                }
            }
        }
        "BASIC" => {
            if let Some(params) = conn.auth_parameters.get("BasicAuthParameters") {
                if let (Some(user), Some(pass)) =
                    (params["Username"].as_str(), params["Password"].as_str())
                {
                    builder = builder.basic_auth(user, Some(pass));
                }
            }
        }
        "OAUTH_CLIENT_CREDENTIALS" => {
            // For OAuth, in a real implementation we'd exchange credentials for a token.
            // Here we pass client credentials as basic auth as a reasonable approximation.
            if let Some(params) = conn.auth_parameters.get("OAuthParameters") {
                if let (Some(client_id), Some(client_secret)) = (
                    params["ClientParameters"]["ClientID"].as_str(),
                    params["ClientParameters"]["ClientSecret"].as_str(),
                ) {
                    builder = builder.basic_auth(client_id, Some(client_secret));
                }
            }
        }
        _ => {}
    }
    builder
}

/// Context shared by both put_events (direct) and put_event_in_account
/// (cross-service) when dispatching matched targets. Optional state
/// handles let cross-service callers (which may not be wired with full
/// service plumbing) gracefully degrade — e.g. Lambda dispatch becomes
/// a fire-and-forget log unless `lambda_state` is wired.
pub(crate) struct EventDispatchContext<'a> {
    pub(crate) state: &'a crate::state::SharedEventBridgeState,
    pub(crate) delivery: &'a std::sync::Arc<fakecloud_core::delivery::DeliveryBus>,
    pub(crate) lambda_state: Option<&'a fakecloud_lambda::SharedLambdaState>,
    pub(crate) logs_state: Option<&'a fakecloud_logs::SharedLogsState>,
    /// Persist hook for the CloudWatch Logs state, fired after a delivery to a
    /// Logs target so the written `LogEvent` survives a restart. `None` when no
    /// Logs snapshot store is wired (memory mode) or the caller doesn't route
    /// to Logs.
    pub(crate) logs_persist: Option<&'a fakecloud_persistence::SnapshotHook>,
    pub(crate) container_runtime:
        &'a Option<std::sync::Arc<fakecloud_lambda::runtime::ContainerRuntime>>,
    pub(crate) account_id: &'a str,
    pub(crate) region: &'a str,
}

/// Deliver an event to an SQS target. EventBridge sends as its service
/// principal for the rule (`source_arn`, the rule's ARN), so a queue whose
/// key policy does not name `events.amazonaws.com` (one under the
/// AWS-managed `aws/sqs` key) refuses the message; the failure is counted in
/// the rule's `AWS/Events` `FailedInvocations` metric (recorded: nothing
/// arrives, `Invocations` and `FailedInvocations` both count it), and
/// `event` goes to the target's dead-letter queue (see
/// [`send_to_target_dlq`]).
#[allow(clippy::too_many_arguments)]
pub(crate) fn deliver_to_sqs_target(
    delivery: &fakecloud_core::delivery::DeliveryBus,
    target: &crate::state::EventTarget,
    body: &str,
    event: &str,
    source_arn: &str,
    rule_arn: Option<&str>,
    account_id: &str,
    region: &str,
) {
    let group_id = target
        .sqs_parameters
        .as_ref()
        .and_then(|p| p["MessageGroupId"].as_str())
        .map(|s| s.to_string());
    let sender = fakecloud_core::delivery::DeliverySender::Service {
        principal: "events.amazonaws.com",
        source_arn,
        source_account: account_id,
    };
    let result = delivery.try_send_to_sqs_with_attrs(
        sender,
        &target.arn,
        body,
        &HashMap::new(),
        group_id.as_deref(),
        None,
    );
    let dimensions = rule_arn.map(rule_metric_dimensions);
    if let Err(err) = result {
        tracing::warn!(target = %target.arn, %err, "EventBridge SQS target invocation failed");
        if let Some(dimensions) = dimensions.clone() {
            delivery.put_cloudwatch_metric(
                account_id,
                region,
                "AWS/Events",
                "FailedInvocations",
                1.0,
                Some("Count"),
                dimensions,
                chrono::Utc::now().timestamp_millis(),
            );
        }
        let sent = send_to_target_dlq(
            delivery,
            target,
            event,
            source_arn,
            rule_arn,
            account_id,
            sqs_failure_code(&err),
            &err.relayed_message(),
        );
        if let (Some(sent), Some(dimensions)) = (sent, dimensions) {
            delivery.put_cloudwatch_metric(
                account_id,
                region,
                "AWS/Events",
                if sent {
                    "InvocationsSentToDlq"
                } else {
                    "InvocationsFailedToBeSentToDlq"
                },
                1.0,
                Some("Count"),
                dimensions,
                chrono::Utc::now().timestamp_millis(),
            );
        }
    }
}

/// Count one invocation of a rule's target in the rule's `AWS/Events`
/// `Invocations` metric. AWS counts every time a rule invokes a target in
/// response to an event, successful and failed invocations alike (CloudWatch
/// metrics for EventBridge; recorded for SQS targets in
/// `eventbridge-sqs-target-failures.json`), whatever the target type. Called
/// once per target dispatch, with no EventBridge state lock held. Nothing is
/// counted for an event no rule delivered (`rule_arn` `None`).
pub(crate) fn count_target_invocation(
    delivery: &fakecloud_core::delivery::DeliveryBus,
    rule_arn: Option<&str>,
    account_id: &str,
    region: &str,
) {
    let Some(rule_arn) = rule_arn else {
        return;
    };
    delivery.put_cloudwatch_metric(
        account_id,
        region,
        "AWS/Events",
        "Invocations",
        1.0,
        Some("Count"),
        rule_metric_dimensions(rule_arn),
        chrono::Utc::now().timestamp_millis(),
    );
}

/// Whether `arn` names a target type [`dispatch_event_target`] invokes.
pub(crate) fn is_dispatched_target(arn: &str) -> bool {
    [
        ":sqs:",
        ":sns:",
        ":lambda:",
        ":logs:",
        ":kinesis:",
        ":states:",
        ":api-destination/",
    ]
    .iter()
    .any(|kind| arn.contains(kind))
        || arn.starts_with("https://")
        || arn.starts_with("http://")
}

/// The dimensions of a rule's `AWS/Events` metrics: `rule/<name>` on the
/// default bus, `rule/<bus>/<name>` on another, which AWS dimensions by both.
fn rule_metric_dimensions(rule_arn: &str) -> std::collections::BTreeMap<String, String> {
    let resource = rule_arn.split_once(":rule/").map_or("", |(_, r)| r);
    let mut dimensions = std::collections::BTreeMap::new();
    match resource.split_once('/') {
        Some((bus, name)) => {
            dimensions.insert("EventBusName".to_string(), bus.to_string());
            dimensions.insert("RuleName".to_string(), name.to_string());
        }
        None => {
            dimensions.insert("RuleName".to_string(), resource.to_string());
        }
    }
    dimensions
}

/// The dead-letter `ERROR_CODE` for an SQS target EventBridge could not
/// deliver to. Recorded (`eventbridge-sqs-target-failures.json`): KMS
/// refusing `events.amazonaws.com` is `NO_PERMISSIONS`, whether the key
/// policy does not name it, the key is pending deletion or the key is
/// missing (KMS answers all three AccessDenied to a service principal), and
/// a missing queue is `NO_RESOURCE`. Not recorded (no failure of these kinds
/// could be provoked without a key whose policy names
/// `events.amazonaws.com`): a refused message `INVALID_PARAMETER`, and any
/// other KMS failure (a disabled key the policy admits) or client-side
/// failure `SDK_CLIENT_ERROR`, EventBridge's documented codes.
fn sqs_failure_code(err: &fakecloud_core::delivery::SqsDeliveryError) -> &'static str {
    use fakecloud_core::delivery::{KmsErrorKind, SqsDeliveryError};
    match err {
        SqsDeliveryError::AccessDenied(_) => "NO_PERMISSIONS",
        SqsDeliveryError::Kms(kms) if kms.kind == KmsErrorKind::AccessDenied => "NO_PERMISSIONS",
        SqsDeliveryError::QueueNotFound(_) | SqsDeliveryError::InvalidArn(_) => "NO_RESOURCE",
        SqsDeliveryError::InvalidParameter(_) => "INVALID_PARAMETER",
        SqsDeliveryError::Kms(_) | SqsDeliveryError::TargetUnavailable(_) => "SDK_CLIENT_ERROR",
    }
}

/// Send an event a target could not take to the target's dead-letter queue
/// (`DeadLetterConfig.Arn`), as EventBridge does once a delivery fails for
/// good. Recorded: the body is the event, with String message attributes
/// `ERROR_CODE`, `ERROR_MESSAGE`, `RULE_ARN` and `TARGET_ARN`, sent as
/// `events.amazonaws.com` for the rule (the queue policy must admit it).
/// `None` when the target has no dead-letter queue, else whether the
/// dead-letter queue took it.
#[allow(clippy::too_many_arguments)]
pub(crate) fn send_to_target_dlq(
    delivery: &fakecloud_core::delivery::DeliveryBus,
    target: &crate::state::EventTarget,
    event: &str,
    source_arn: &str,
    rule_arn: Option<&str>,
    account_id: &str,
    error_code: &str,
    error_message: &str,
) -> Option<bool> {
    let dlq_arn = target
        .dead_letter_config
        .as_ref()
        .and_then(|d| d["Arn"].as_str())
        .filter(|a| !a.is_empty())?;
    let string_attr = |value: &str| fakecloud_core::delivery::SqsMessageAttribute {
        data_type: "String".to_string(),
        string_value: Some(value.to_string()),
        binary_value: None,
    };
    let mut attrs = HashMap::new();
    attrs.insert("ERROR_CODE".to_string(), string_attr(error_code));
    attrs.insert("ERROR_MESSAGE".to_string(), string_attr(error_message));
    if let Some(rule_arn) = rule_arn {
        attrs.insert("RULE_ARN".to_string(), string_attr(rule_arn));
    }
    attrs.insert("TARGET_ARN".to_string(), string_attr(&target.arn));
    let sender = fakecloud_core::delivery::DeliverySender::Service {
        principal: "events.amazonaws.com",
        source_arn,
        source_account: account_id,
    };
    match delivery.try_send_to_sqs_with_attrs(sender, dlq_arn, event, &attrs, None, None) {
        Ok(()) => Some(true),
        Err(err) => {
            tracing::warn!(target = %target.arn, dlq = %dlq_arn, %err, "EventBridge could not send a failed event to the target's dead-letter queue");
            Some(false)
        }
    }
}

/// Single-target dispatch shared by direct PutEvents and cross-service
/// put_event_in_account so both honour the same target shape (SQS/SNS/
/// Lambda/Logs/Kinesis/StepFunctions/ApiDestination/HTTP) and the same
/// InputTransformer + InputPath body resolution.
pub(crate) fn dispatch_event_target(
    ctx: &EventDispatchContext,
    target: &crate::state::EventTarget,
    event_json: &Value,
    event_id: &str,
    detail_type: &str,
    rule_arn: Option<&str>,
) {
    let arn = &target.arn;
    let event_str = event_json.to_string();
    let body_str = if let Some(ref transformer) = target.input_transformer {
        apply_input_transformer(transformer, event_json, rule_arn)
    } else if let Some(ref input) = target.input {
        input.clone()
    } else if let Some(ref input_path) = target.input_path {
        resolve_json_path(event_json, input_path)
            .map(|v| v.to_string())
            .unwrap_or_else(|| event_str.clone())
    } else {
        event_str.clone()
    };

    if is_dispatched_target(arn) {
        count_target_invocation(ctx.delivery, rule_arn, ctx.account_id, ctx.region);
    }

    if arn.contains(":sqs:") {
        deliver_to_sqs_target(
            ctx.delivery,
            target,
            &body_str,
            &event_str,
            rule_arn.unwrap_or_default(),
            rule_arn,
            ctx.account_id,
            ctx.region,
        );
    } else if arn.contains(":sns:") {
        ctx.delivery
            .publish_to_sns(arn, &body_str, Some(detail_type));
    } else if arn.contains(":lambda:") {
        tracing::info!(
            function_arn = %arn,
            payload = %body_str,
            "EventBridge delivering to Lambda function"
        );
        let now = chrono::Utc::now();
        {
            let mut accounts = ctx.state.write();
            let s = accounts.get_or_create(ctx.account_id);
            s.lambda_invocations.push(crate::state::LambdaInvocation {
                function_arn: arn.clone(),
                payload: body_str.clone(),
                timestamp: now,
            });
        }
        if let Some(ls) = ctx.lambda_state {
            record_lambda_invocation(ls, arn, ctx.account_id, ctx.region, &body_str, now);
        }
        invoke_lambda_async(
            ctx.delivery,
            ctx.container_runtime,
            &ctx.lambda_state.cloned(),
            arn,
            &body_str,
        );
    } else if arn.contains(":logs:") {
        tracing::info!(
            log_group_arn = %arn,
            payload = %body_str,
            "EventBridge delivering to CloudWatch Logs"
        );
        let now = chrono::Utc::now();
        {
            let mut accounts = ctx.state.write();
            let s = accounts.get_or_create(ctx.account_id);
            s.log_deliveries.push(crate::state::LogDelivery {
                log_group_arn: arn.clone(),
                payload: body_str.clone(),
                timestamp: now,
            });
        }
        if let Some(log_state) = ctx.logs_state {
            deliver_to_logs_and_persist(log_state, ctx.logs_persist, arn, &body_str, now);
        } else {
            tracing::warn!(
                log_group_arn = %arn,
                "EventBridge CloudWatch Logs target skipped: Logs state is not wired into \
                 this EventBridge delivery path"
            );
        }
    } else if arn.contains(":kinesis:") {
        tracing::info!(
            stream_arn = %arn,
            "EventBridge delivering to Kinesis stream"
        );
        ctx.delivery.send_to_kinesis(arn, &body_str, event_id);
    } else if arn.contains(":states:") {
        tracing::info!(
            state_machine_arn = %arn,
            "EventBridge delivering to Step Functions"
        );
        ctx.delivery.start_stepfunctions_execution(arn, &body_str);
        let mut accounts = ctx.state.write();
        let s = accounts.get_or_create(ctx.account_id);
        s.step_function_executions
            .push(crate::state::StepFunctionExecution {
                state_machine_arn: arn.clone(),
                payload: body_str.clone(),
                timestamp: chrono::Utc::now(),
            });
    } else if arn.contains(":api-destination/") {
        let accounts = ctx.state.read();
        let empty = crate::state::EventBridgeState::new(ctx.account_id, ctx.region);
        let s = accounts.get(ctx.account_id).unwrap_or(&empty);
        let dest = s.api_destinations.values().find(|d| d.arn == *arn).cloned();
        let conn = dest.as_ref().and_then(|d| {
            s.connections
                .values()
                .find(|c| c.arn == d.connection_arn)
                .cloned()
        });
        drop(accounts);
        if let Some(dest) = dest {
            let url = dest.invocation_endpoint;
            let method = dest.http_method;
            let payload = body_str.clone();
            tokio::spawn(async move {
                let client = reqwest::Client::new();
                let mut req_builder = match method.as_str() {
                    "GET" => client.get(&url),
                    "PUT" => client.put(&url),
                    "DELETE" => client.delete(&url),
                    "PATCH" => client.patch(&url),
                    "HEAD" => client.head(&url),
                    _ => client.post(&url),
                };
                req_builder = req_builder.header("Content-Type", "application/json");
                if let Some(conn) = conn {
                    req_builder = apply_connection_auth(req_builder, &conn);
                }
                let result = req_builder.body(payload).send().await;
                if let Err(e) = result {
                    tracing::warn!(
                        endpoint = %url,
                        error = %e,
                        "EventBridge ApiDestination delivery failed"
                    );
                }
            });
        }
    } else if arn.starts_with("https://") || arn.starts_with("http://") {
        let url = arn.clone();
        let payload = body_str.clone();
        tokio::spawn(async move {
            let client = reqwest::Client::new();
            let result = client
                .post(&url)
                .header("Content-Type", "application/json")
                .body(payload)
                .send()
                .await;
            if let Err(e) = result {
                tracing::warn!(
                    endpoint = %url,
                    error = %e,
                    "EventBridge HTTP target delivery failed"
                );
            }
        });
    }
}

#[cfg(test)]
mod logs_persist_tests {
    use super::*;
    use std::sync::Arc;

    fn empty_logs_state() -> fakecloud_logs::SharedLogsState {
        Arc::new(parking_lot::RwLock::new(
            fakecloud_core::multi_account::MultiAccountState::new(
                "123456789012",
                "us-east-1",
                "http://localhost:4566",
            ),
        ))
    }

    /// Delivering an EventBridge event to a CloudWatch Logs target must persist
    /// the mutated Logs state through the snapshot hook, so the LogEvent
    /// survives a restart. Every other target type persists via the
    /// DeliveryBus; the Logs path is a direct `logs_state.write()` that
    /// previously had no persistence at all.
    #[tokio::test]
    async fn deliver_to_logs_persists_through_hook() {
        let logs_state = empty_logs_state();
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(fakecloud_logs::persistence::SegmentedLogsStore::new(
            dir.path().to_path_buf(),
        ));

        // Build the same persist hook shape the server wires from main.rs.
        let hook: fakecloud_persistence::SnapshotHook = {
            let state = logs_state.clone();
            let store = store.clone();
            let lock = Arc::new(tokio::sync::Mutex::new(()));
            Arc::new(move || {
                let state = state.clone();
                let store = store.clone();
                let lock = lock.clone();
                Box::pin(async move {
                    fakecloud_logs::save_logs_state(&state, Some(store), &lock)
                        .await
                        .unwrap();
                })
            })
        };

        let arn = "arn:aws:logs:us-east-1:123456789012:log-group:/eb/target:*";
        deliver_to_logs_and_persist(
            &logs_state,
            Some(&hook),
            arn,
            "{\"hello\":\"world\"}",
            chrono::Utc::now(),
        );

        // The persist is a detached task; poll the directory until the manifest
        // commits (bounded so a regression fails fast).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !dir.path().join("manifest.json").exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "logs persist hook never fired after a Logs-target delivery"
            );
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }

        // A fresh store (as after a restart) must restore the delivered event.
        let snapshot = fakecloud_logs::persistence::SegmentedLogsStore::new(dir.path().into())
            .load()
            .unwrap()
            .expect("manifest committed");
        let accounts = snapshot.accounts.expect("multi-account snapshot");
        let logs = accounts
            .regional("123456789012", "us-east-1")
            .expect("account present");
        let group = logs
            .log_groups
            .get("/eb/target")
            .expect("auto-created log group persisted");
        let stream = group
            .log_streams
            .get("events")
            .expect("events stream persisted");
        assert_eq!(stream.events.len(), 1, "one delivered event persisted");
        assert_eq!(stream.events[0].message, "{\"hello\":\"world\"}");
    }

    /// Without a persist hook (memory mode), delivery still writes to the live
    /// Logs state and does not panic.
    #[tokio::test]
    async fn deliver_to_logs_without_hook_still_writes_state() {
        let logs_state = empty_logs_state();
        let arn = "arn:aws:logs:us-east-1:123456789012:log-group:/eb/nohook:*";
        deliver_to_logs_and_persist(&logs_state, None, arn, "payload", chrono::Utc::now());

        let accounts = logs_state.read();
        let logs = accounts.regional("123456789012", "us-east-1").unwrap();
        assert!(logs.log_groups.contains_key("/eb/nohook"));
    }

    #[test]
    fn deliver_to_logs_honors_target_arn_account_and_region() {
        // A target log-group ARN in a non-default account/region must deliver
        // into THAT account with a correctly-scoped group ARN, not collapse
        // into the default account with a wrong-region ARN.
        let logs_state = empty_logs_state();
        let arn = "arn:aws:logs:eu-central-1:999999999999:log-group:/eb/xacct:*";
        deliver_to_logs(&logs_state, arn, "payload", chrono::Utc::now());

        let accounts = logs_state.read();
        let logs = accounts
            .regional("999999999999", "eu-central-1")
            .expect("group must land in the target account and region, not the default");
        let group = logs
            .log_groups
            .get("/eb/xacct")
            .expect("group created in target account");
        assert!(
            group.arn.contains(":eu-central-1:999999999999:"),
            "group ARN must carry the target region+account: {}",
            group.arn
        );
        // Stored in the same `:*` form CreateLogGroup stores, and the stream
        // ARN hangs off the suffix-less group ARN.
        assert_eq!(
            group.arn,
            "arn:aws:logs:eu-central-1:999999999999:log-group:/eb/xacct:*"
        );
        assert_eq!(
            group.log_streams["events"].arn,
            "arn:aws:logs:eu-central-1:999999999999:log-group:/eb/xacct:log-stream:events"
        );
    }
}
