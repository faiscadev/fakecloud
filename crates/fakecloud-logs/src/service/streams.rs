use http::StatusCode;
use serde_json::{json, Value};

use crate::validation::*;
use fakecloud_core::service::{AwsRequest, AwsResponse, AwsServiceError};

use super::{validation_error, LogsService};
use base64::Engine;
use chrono::Utc;
use flate2::write::GzEncoder;
use flate2::Compression;
use std::collections::HashMap;
use std::io::Write;

use super::{extract_log_group_from_arn, generate_sequence_token, matches_filter_pattern};
use crate::state::{LogEvent, LogStream};
use crate::transformer;

impl LogsService {
    // ---- Log Streams ----

    pub(crate) fn create_log_stream(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();
        let group_name = body["logGroupName"].as_str().ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "logGroupName is required",
            )
        })?;
        let stream_name = body["logStreamName"]
            .as_str()
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "logStreamName is required",
                )
            })?
            .to_string();

        validate_string_length("logGroupName", group_name, 1, 512)?;
        validate_string_length("logStreamName", &stream_name, 1, 512)?;

        let mut accounts = self.state.write();
        let state = accounts.regional_mut(&req.account_id, &req.region);
        let region = req.region.clone();
        let account_id = state.account_id.clone();

        let group = state.log_groups.get_mut(group_name).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                format!("The specified log group does not exist: {group_name}"),
            )
        })?;

        if group.log_streams.contains_key(&stream_name) {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ResourceAlreadyExistsException",
                format!("The specified log stream already exists: {stream_name}"),
            ));
        }

        let arn = format!(
            "arn:{partition}:logs:{region}:{account_id}:log-group:{group_name}:log-stream:{stream_name}",
            partition = fakecloud_aws::arn::partition_for(&region),
        );
        let now = Utc::now().timestamp_millis();

        group.log_streams.insert(
            stream_name.clone(),
            LogStream {
                persistence_id: uuid::Uuid::new_v4().to_string(),
                last_sequence: 0,
                name: stream_name,
                arn,
                creation_time: now,
                first_event_timestamp: None,
                last_event_timestamp: None,
                last_ingestion_time: None,
                upload_sequence_token: generate_sequence_token(),
                events: Vec::new(),
            },
        );

        Ok(AwsResponse::json(StatusCode::OK, "{}"))
    }

    pub(crate) fn delete_log_stream(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();
        let group_name = body["logGroupName"].as_str().ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "logGroupName is required",
            )
        })?;
        let stream_name = body["logStreamName"].as_str().ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "logStreamName is required",
            )
        })?;

        validate_string_length("logGroupName", group_name, 1, 512)?;
        validate_string_length("logStreamName", stream_name, 1, 512)?;

        let mut accounts = self.state.write();
        let state = accounts.regional_mut(&req.account_id, &req.region);
        let group = state.log_groups.get_mut(group_name).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                format!("The specified log group does not exist: {group_name}"),
            )
        })?;

        let Some(removed) = group.log_streams.remove(stream_name) else {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                format!("The specified log stream does not exist: {stream_name}"),
            ));
        };
        let removed_bytes: i64 = removed
            .events
            .iter()
            .map(|e| e.message.len() as i64 + crate::persistence::EVENT_OVERHEAD_BYTES)
            .sum();
        group.stored_bytes = group.stored_bytes.saturating_sub(removed_bytes).max(0);

        Ok(AwsResponse::json(StatusCode::OK, "{}"))
    }

    pub(crate) fn describe_log_streams(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();

        // Support both logGroupName and logGroupIdentifier
        let group_name = if let Some(name) = body["logGroupName"].as_str() {
            name.to_string()
        } else if let Some(identifier) = body["logGroupIdentifier"].as_str() {
            // Validate: must not end with :*
            if identifier.ends_with(":*") {
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    format!(
                        "1 validation error detected: Value '{}' at 'logGroupIdentifier' failed to satisfy constraint: Member must satisfy regular expression pattern: [\\w#+=/:,.@-]*",
                        identifier
                    ),
                ));
            }
            // If it's an ARN, extract the log group name
            if fakecloud_aws::arn::arn_resource(identifier, "logs").is_some() {
                extract_log_group_from_arn(identifier).unwrap_or_else(|| identifier.to_string())
            } else {
                identifier.to_string()
            }
        } else {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "logGroupName is required",
            ));
        };

        let prefix = body["logStreamNamePrefix"].as_str().unwrap_or("");
        let limit = body["limit"].as_i64().unwrap_or(50) as usize;
        let order_by = body["orderBy"].as_str().unwrap_or("LogStreamName");
        let next_token = body["nextToken"].as_str();

        validate_optional_string_length("logGroupName", body["logGroupName"].as_str(), 1, 512)?;
        validate_optional_string_length(
            "logGroupIdentifier",
            body["logGroupIdentifier"].as_str(),
            1,
            2048,
        )?;
        validate_optional_string_length(
            "logStreamNamePrefix",
            body["logStreamNamePrefix"].as_str(),
            1,
            512,
        )?;

        // Validate limit
        if limit > 50 {
            return Err(validation_error(
                "limit",
                &limit.to_string(),
                "Member must have value less than or equal to 50",
            ));
        }

        // Validate orderBy
        if order_by != "LogStreamName" && order_by != "LastEventTime" {
            return Err(validation_error(
                "orderBy",
                order_by,
                "Member must satisfy enum value set: [LogStreamName, LastEventTime]",
            ));
        }

        // Cannot use prefix with LastEventTime ordering
        if order_by == "LastEventTime" && !prefix.is_empty() {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "Cannot order by LastEventTime with a logStreamNamePrefix.",
            ));
        }

        let accounts = self.state.read();
        let empty = crate::state::LogsState::new(&req.account_id, &req.region);
        let state = accounts
            .regional(&req.account_id, &req.region)
            .unwrap_or(&empty);
        let group = state.log_groups.get(group_name.as_str()).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                format!("The specified log group does not exist: {group_name}"),
            )
        })?;

        let descending = body["descending"].as_bool().unwrap_or(false);
        let mut streams: Vec<&LogStream> = group
            .log_streams
            .values()
            .filter(|s| prefix.is_empty() || s.name.starts_with(prefix))
            .collect();
        // orderBy=LastEventTime is the canonical "find the newest stream" query;
        // streams with no events sort first (None < Some), as AWS does. Default
        // ascending; `descending` flips it.
        if order_by == "LastEventTime" {
            streams.sort_by(|a, b| {
                a.last_event_timestamp
                    .cmp(&b.last_event_timestamp)
                    .then_with(|| a.name.cmp(&b.name))
            });
        } else {
            streams.sort_by(|a, b| a.name.cmp(&b.name));
        }
        if descending {
            streams.reverse();
        }

        // Handle pagination with token format: logGroupName@lastStreamName.
        // Resume after the named stream in whatever sorted order is in effect
        // (positional, so LastEventTime ordering paginates correctly too).
        let start_idx = if let Some(token) = next_token {
            if let Some((_group, last_stream)) = token.split_once('@') {
                streams
                    .iter()
                    .position(|s| s.name.as_str() == last_stream)
                    .map(|p| p + 1)
                    .unwrap_or(streams.len())
            } else {
                streams.len() // invalid token -> empty results
            }
        } else {
            0
        };

        let page = &streams[start_idx..];
        let has_more = page.len() > limit;
        let page = if has_more { &page[..limit] } else { page };

        let log_streams: Vec<Value> = page
            .iter()
            .map(|s| {
                let mut obj = json!({
                    "logStreamName": s.name,
                    "arn": s.arn,
                    "creationTime": s.creation_time,
                    "uploadSequenceToken": s.upload_sequence_token,
                });
                if let Some(ts) = s.first_event_timestamp {
                    obj["firstEventTimestamp"] = json!(ts);
                }
                if let Some(ts) = s.last_event_timestamp {
                    obj["lastEventTimestamp"] = json!(ts);
                }
                if let Some(ts) = s.last_ingestion_time {
                    obj["lastIngestionTime"] = json!(ts);
                }
                obj
            })
            .collect();

        let mut result = json!({ "logStreams": log_streams });
        if has_more {
            if let Some(last) = page.last() {
                result["nextToken"] = json!(format!("{}@{}", group_name, last.name));
            }
        }

        Ok(AwsResponse::json(
            StatusCode::OK,
            serde_json::to_string(&result).unwrap(),
        ))
    }

    // ---- Log Events ----

    pub(crate) fn put_log_events(&self, req: &AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();
        let group_name = body["logGroupName"].as_str().ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "logGroupName is required",
            )
        })?;
        let stream_name = body["logStreamName"].as_str().ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "logStreamName is required",
            )
        })?;

        validate_string_length("logGroupName", group_name, 1, 512)?;
        validate_string_length("logStreamName", stream_name, 1, 512)?;

        let log_events = body["logEvents"].as_array().ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "logEvents is required",
            )
        })?;

        // A PutLogEvents batch must contain at least one event, and every event
        // must carry both a timestamp and a message (AWS rejects a batch that
        // omits either rather than silently defaulting them).
        if log_events.is_empty() {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "logEvents must contain at least one log event",
            ));
        }
        for e in log_events.iter() {
            if !e["timestamp"].is_i64() && !e["timestamp"].is_u64() {
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "each log event requires an integer timestamp",
                ));
            }
            if !e["message"].is_string() {
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "each log event requires a message",
                ));
            }
        }

        let now = Utc::now().timestamp_millis();

        // Check chronological order
        let timestamps: Vec<i64> = log_events
            .iter()
            .map(|e| e["timestamp"].as_i64().unwrap_or(now))
            .collect();
        for i in 1..timestamps.len() {
            if timestamps[i] < timestamps[i - 1] {
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "Log events in a single PutLogEvents request must be in chronological order.",
                ));
            }
        }

        // Check for too old (14 days) and too new (2 hours) events
        let fourteen_days_ms = 14 * 24 * 60 * 60 * 1000i64;
        let two_hours_ms = 2 * 60 * 60 * 1000i64;
        let mut too_old_end_index: Option<usize> = None;
        let mut too_new_start_index: Option<usize> = None;

        for (i, ts) in timestamps.iter().enumerate() {
            if now.saturating_sub(*ts) > fourteen_days_ms {
                too_old_end_index = Some(i);
            } else if ts.saturating_sub(now) > two_hours_ms && too_new_start_index.is_none() {
                too_new_start_index = Some(i);
            }
        }

        // Build events list (only accepted ones)
        let mut new_events: Vec<LogEvent> = Vec::new();
        let mut rejected_info = json!({});
        let mut has_rejected = false;

        for (i, e) in log_events.iter().enumerate() {
            let ts = e["timestamp"].as_i64().unwrap_or(now);
            let is_too_old = too_old_end_index.is_some() && i <= too_old_end_index.unwrap();
            let is_too_new = too_new_start_index.is_some() && i >= too_new_start_index.unwrap();

            if is_too_old || is_too_new {
                continue;
            }

            new_events.push(LogEvent {
                timestamp: ts,
                message: e["message"].as_str().unwrap_or("").to_string(),
                ingestion_time: now,
                // Assigned from the stream's counter once the stream is
                // resolved below.
                seq: 0,
            });
        }

        if let Some(idx) = too_old_end_index {
            rejected_info["tooOldLogEventEndIndex"] = json!(idx);
            has_rejected = true;
        }
        if let Some(idx) = too_new_start_index {
            rejected_info["tooNewLogEventStartIndex"] = json!(idx);
            has_rejected = true;
        }

        let mut accounts = self.state.write();
        let state = accounts.regional_mut(&req.account_id, &req.region);
        let group = state.log_groups.get_mut(group_name).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                format!("The specified log group does not exist: {group_name}"),
            )
        })?;

        // Events older than the group's retention are rejected, not stored and
        // silently pruned. Batches are chronological, so the accepted events are
        // the contiguous input range after the too-old prefix and expired events
        // are a prefix of that range.
        if let Some(days) = crate::retention::effective_retention(&state.account_policies, group) {
            let cutoff = now.saturating_sub(i64::from(days).saturating_mul(86_400_000));
            let expired = new_events
                .iter()
                .take_while(|e| e.timestamp < cutoff)
                .count();
            if expired > 0 {
                let first_accepted = too_old_end_index.map_or(0, |i| i + 1);
                new_events.drain(..expired);
                rejected_info["expiredLogEventEndIndex"] = json!(first_accepted + expired - 1);
                has_rejected = true;
            }
        }

        // Apply transformer if configured on the log group
        if let Some(ref tx) = group.transformer {
            for event in &mut new_events {
                let transformed =
                    transformer::apply_transformer(&tx.transformer_config, &event.message);
                event.message = serde_json::to_string(&transformed).unwrap();
            }
        }

        let stream = group.log_streams.get_mut(stream_name).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                "The specified log stream does not exist.",
            )
        })?;

        // Assign each new event a stable, monotonically-increasing per-stream
        // sequence number so a FilterLogEvents pagination cursor stays valid
        // even after the stream is re-sorted by timestamp.
        let base_seq = stream
            .events
            .iter()
            .map(|e| e.seq)
            .max()
            .unwrap_or(0)
            .max(stream.last_sequence);
        for (i, event) in new_events.iter_mut().enumerate() {
            event.seq = base_seq + 1 + i as u64;
        }

        // Update stream metadata
        for event in &new_events {
            if stream.first_event_timestamp.is_none()
                || Some(event.timestamp) < stream.first_event_timestamp
            {
                stream.first_event_timestamp = Some(event.timestamp);
            }
            if stream.last_event_timestamp.is_none()
                || Some(event.timestamp) > stream.last_event_timestamp
            {
                stream.last_event_timestamp = Some(event.timestamp);
            }
            group.stored_bytes +=
                event.message.len() as i64 + crate::persistence::EVENT_OVERHEAD_BYTES;
        }
        stream.last_ingestion_time = Some(now);

        // Generate new sequence token
        stream.upload_sequence_token = generate_sequence_token();

        let accepted_events: Vec<LogEvent> = new_events.clone();
        stream.events.append(&mut new_events);
        stream.events.sort_by_key(|e| e.timestamp);

        let sequence_token = stream.upload_sequence_token.clone();

        // Collect subscription filter info for delivery (while we hold the lock)
        let filters_to_deliver: Vec<(String, String, String)> = group
            .subscription_filters
            .iter()
            .map(|f| {
                (
                    f.filter_name.clone(),
                    f.filter_pattern.clone(),
                    f.destination_arn.clone(),
                )
            })
            .collect();
        let group_name_owned = group_name.to_string();
        let stream_name_owned = stream_name.to_string();

        // Snapshot metric filters bound to this log group; eval happens
        // after we drop the lock so PutMetricData can re-lock cloudwatch
        // state without blocking other PutLogEvents calls.
        let metric_filters_for_group: Vec<crate::state::MetricFilter> = state
            .metric_filters
            .iter()
            .filter(|f| f.log_group_name == group_name_owned)
            .cloned()
            .collect();
        let region_owned = req.region.clone();
        let account_id_for_metrics = state.account_id.clone();

        // Collect delivery pipeline info: find active deliveries whose source
        // resource ARN matches this log group's ARN.
        let group_arn = group.log_group_arn().to_string();
        let delivery_targets: Vec<String> = state
            .deliveries
            .values()
            .filter_map(|d| {
                // Check if the delivery source references this log group
                if let Some(source) = state.delivery_sources.get(&d.delivery_source_name) {
                    if source
                        .resource_arns
                        .iter()
                        .any(|a| a.strip_suffix(":*").unwrap_or(a) == group_arn)
                    {
                        // Find the destination's S3 bucket configuration
                        if let Some(dest) = state
                            .delivery_destinations
                            .values()
                            .find(|dd| dd.arn == d.delivery_destination_arn)
                        {
                            if let Some(dest_arn) = dest
                                .delivery_destination_configuration
                                .get("destinationResourceArn")
                            {
                                if dest_arn.contains(":s3:") {
                                    return Some(dest_arn.clone());
                                }
                            }
                        }
                    }
                }
                None
            })
            .collect();

        // Write delivery pipeline events to the destination S3 bucket
        // via the delivery bus so subscribers can read them with real
        // S3 GetObject. Falls back to the internal export_storage map
        // when no S3 writer is wired (in-process tests). Output is
        // gzip-compressed JSONL (`.gz`), matching real CloudWatch Logs
        // delivery to S3.
        if !delivery_targets.is_empty() && !accepted_events.is_empty() {
            let mut data = String::new();
            for event in &accepted_events {
                let line = serde_json::to_string(&json!({
                    "timestamp": event.timestamp,
                    "message": event.message,
                }))
                .unwrap();
                data.push_str(&line);
                data.push('\n');
            }
            let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
            encoder.write_all(data.as_bytes()).expect("gzip write");
            let gz_body = encoder.finish().expect("gzip finish");
            let now_dt = Utc::now();
            let date_part = now_dt.format("%Y/%m/%d").to_string();
            let now_str = now_dt.format("%Y%m%dT%H%M%SZ").to_string();
            let account_id_owned = state.account_id.clone();
            for dest_arn in &delivery_targets {
                let bucket = fakecloud_aws::arn::arn_resource(dest_arn, "s3")
                    .and_then(|r| r.strip_prefix("::"))
                    .unwrap_or(dest_arn);
                // Mirror the CloudWatch Logs delivery key shape:
                // `aws-logs-write/<accountId>/<group>/<date>/<stream>-<ts>.gz`.
                let s3_key = format!(
                    "aws-logs-write/{}/{}/{}/{}-{}.gz",
                    account_id_owned, group_name_owned, date_part, stream_name_owned, now_str,
                );
                if self
                    .delivery_bus
                    .put_object_to_s3(
                        &account_id_owned,
                        bucket,
                        &s3_key,
                        gz_body.clone(),
                        Some("application/x-gzip"),
                    )
                    .is_err()
                {
                    let fallback_key = format!("{bucket}/{s3_key}");
                    state.export_storage.insert(fallback_key, gz_body.clone());
                }
            }
        }

        drop(accounts);

        if !filters_to_deliver.is_empty() && !accepted_events.is_empty() {
            for (filter_name, filter_pattern, destination_arn) in &filters_to_deliver {
                self.deliver_to_subscription_filter(
                    filter_name,
                    filter_pattern,
                    destination_arn,
                    &group_name_owned,
                    &stream_name_owned,
                    &accepted_events,
                );
            }
        }

        // Metric filter eval: per filter, per matching event, publish a
        // CloudWatch metric data point. Real CloudWatch does this on
        // ingestion; downstream alarms read those points.
        if !metric_filters_for_group.is_empty() && !accepted_events.is_empty() {
            self.publish_metric_filter_data(
                &account_id_for_metrics,
                &region_owned,
                &metric_filters_for_group,
                &accepted_events,
            );
        }

        let mut response = json!({
            "nextSequenceToken": sequence_token,
        });
        if has_rejected {
            response["rejectedLogEventsInfo"] = rejected_info;
        }

        Ok(AwsResponse::json(
            StatusCode::OK,
            serde_json::to_string(&response).unwrap(),
        ))
    }

    /// Apply a subscription filter's pattern to a batch of accepted log
    /// events and deliver the matches to the filter's destination ARN.
    /// CloudWatch wraps the matches in the documented DATA_MESSAGE
    /// envelope and gzip-compresses it. Kinesis and Firehose records carry
    /// those GZIP bytes themselves; only Lambda's JSON event wraps them in
    /// base64 (`{"awslogs":{"data":"<base64>"}}`). SQS, which AWS does not
    /// offer as a subscription destination, gets the base64 text as the
    /// message body because SQS bodies are text.
    fn deliver_to_subscription_filter(
        &self,
        filter_name: &str,
        filter_pattern: &str,
        destination_arn: &str,
        group_name: &str,
        stream_name: &str,
        accepted_events: &[LogEvent],
    ) {
        let matching_events: Vec<&LogEvent> = accepted_events
            .iter()
            .filter(|e| matches_filter_pattern(filter_pattern, &e.message))
            .collect();
        if matching_events.is_empty() {
            return;
        }

        let log_events_json: Vec<Value> = matching_events
            .iter()
            .enumerate()
            .map(|(i, e)| {
                json!({
                    "id": format!("{:032}", i),
                    "timestamp": e.timestamp,
                    "message": e.message,
                })
            })
            .collect();

        let payload = json!({
            "messageType": "DATA_MESSAGE",
            "owner": "123456789012",
            "logGroup": group_name,
            "logStream": stream_name,
            "subscriptionFilters": [filter_name],
            "logEvents": log_events_json,
        });

        let payload_str = serde_json::to_string(&payload).unwrap();
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(payload_str.as_bytes()).unwrap();
        let compressed = encoder.finish().unwrap();
        let base64_text = || base64::engine::general_purpose::STANDARD.encode(&compressed);

        if destination_arn.contains(":sqs:") {
            // CloudWatch Logs delivers as its service principal, for the log
            // group, like the AWS destinations it supports.
            let account = fakecloud_aws::arn::account_of(destination_arn).unwrap_or_default();
            let region = fakecloud_aws::arn::region_of(destination_arn).unwrap_or_default();
            let group_arn = fakecloud_aws::arn::Arn::regional(
                "logs",
                region,
                account,
                &format!("log-group:{group_name}"),
            )
            .to_string();
            self.delivery_bus.send_to_sqs(
                fakecloud_core::delivery::DeliverySender::Service {
                    principal: "logs.amazonaws.com",
                    source_arn: &group_arn,
                    source_account: account,
                },
                destination_arn,
                &base64_text(),
                &HashMap::new(),
            );
        } else if destination_arn.contains(":lambda:") {
            let lambda_event = json!({
                "awslogs": {
                    "data": base64_text(),
                }
            });
            let lambda_payload = serde_json::to_string(&lambda_event).unwrap();
            // CloudWatch Logs invokes a subscription function asynchronously:
            // once Lambda queues the event, a function error is retried and
            // routed by Lambda's async error handling, not by Logs.
            match self
                .delivery_bus
                .invoke_lambda_async(destination_arn, &lambda_payload)
            {
                Some(Ok(())) => {
                    tracing::debug!(
                        function_arn = %destination_arn,
                        "CloudWatch Logs -> Lambda subscription delivered"
                    );
                }
                Some(Err(e)) => {
                    tracing::error!(
                        function_arn = %destination_arn,
                        error = %e,
                        "CloudWatch Logs -> Lambda subscription failed"
                    );
                }
                None => {}
            }
        } else if destination_arn.contains(":kinesis:") {
            // The record's Data is the GZIP bytes; base64 appears only in
            // GetRecords' JSON wire encoding, which SDKs decode. The
            // `KinesisDelivery` handoff is a `&str` that carries binary data
            // as base64 transport and is decoded before the record is stored.
            let partition_key = format!("{}-{}", group_name, stream_name);
            self.delivery_bus
                .send_to_kinesis(destination_arn, &base64_text(), &partition_key);
        } else if destination_arn.contains(":firehose:") {
            // The Firehose record is the GZIP bytes themselves ("already
            // compressed with gzip"), so buffering several deliveries into
            // one S3 object yields concatenated GZIP members, readable with
            // any multi-member reader such as `zcat`.
            self.delivery_bus
                .put_record_to_firehose(destination_arn, &compressed);
        }
    }

    /// Run each metric filter against the accepted events and publish
    /// CloudWatch metric data points for matches. Mirrors real
    /// CloudWatch Logs: one datum per matching event, value resolved
    /// from the transformation's `MetricValue` (literal or `$.path`).
    fn publish_metric_filter_data(
        &self,
        account_id: &str,
        region: &str,
        metric_filters: &[crate::state::MetricFilter],
        accepted_events: &[LogEvent],
    ) {
        for filter in metric_filters {
            for event in accepted_events {
                if !crate::filter_pattern::matches(&filter.filter_pattern, &event.message) {
                    continue;
                }
                for tx in &filter.metric_transformations {
                    let value = crate::filter_pattern::resolve_metric_value(
                        &tx.metric_value,
                        tx.default_value,
                        &event.message,
                    );
                    self.delivery_bus.put_cloudwatch_metric(
                        account_id,
                        region,
                        &tx.metric_namespace,
                        &tx.metric_name,
                        value,
                        None,
                        std::collections::BTreeMap::new(),
                        event.timestamp,
                    );
                }
            }
        }
    }

    pub(crate) fn get_log_events(&self, req: &AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();

        // Support both logGroupName and logGroupIdentifier
        let group_name = if let Some(name) = body["logGroupName"].as_str() {
            name.to_string()
        } else if let Some(identifier) = body["logGroupIdentifier"].as_str() {
            if identifier.ends_with(":*") {
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    format!(
                        "1 validation error detected: Value '{}' at 'logGroupIdentifier' failed to satisfy constraint: Member must satisfy regular expression pattern: [\\w#+=/:,.@-]*",
                        identifier
                    ),
                ));
            }
            if fakecloud_aws::arn::arn_resource(identifier, "logs").is_some() {
                extract_log_group_from_arn(identifier).unwrap_or_else(|| identifier.to_string())
            } else {
                identifier.to_string()
            }
        } else {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "logGroupName is required",
            ));
        };

        let stream_name = body["logStreamName"].as_str().ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "logStreamName is required",
            )
        })?;

        validate_optional_string_length("logGroupName", body["logGroupName"].as_str(), 1, 512)?;
        validate_optional_string_length(
            "logGroupIdentifier",
            body["logGroupIdentifier"].as_str(),
            1,
            2048,
        )?;
        validate_string_length("logStreamName", stream_name, 1, 512)?;

        let start_time = body["startTime"].as_i64();
        let end_time = body["endTime"].as_i64();
        let limit = body["limit"].as_i64().unwrap_or(10000) as usize;
        let start_from_head = body["startFromHead"].as_bool().unwrap_or(false);
        let next_token = body["nextToken"].as_str();

        // Validate limit
        if limit > 10000 {
            return Err(validation_error(
                "limit",
                &limit.to_string(),
                "Member must have value less than or equal to 10000",
            ));
        }

        // Validate nextToken format
        if let Some(token) = next_token {
            if !token.starts_with("f/") && !token.starts_with("b/") {
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "The specified nextToken is invalid.",
                ));
            }
            let num_part = &token[2..];
            if num_part.len() != 56 || num_part.parse::<u128>().is_err() {
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "The specified nextToken is invalid.",
                ));
            }
        }

        let accounts = self.state.read();
        let empty = crate::state::LogsState::new(&req.account_id, &req.region);
        let state = accounts
            .regional(&req.account_id, &req.region)
            .unwrap_or(&empty);
        let group = state.log_groups.get(group_name.as_str()).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                format!("The specified log group does not exist: {group_name}"),
            )
        })?;

        let stream = group.log_streams.get(stream_name).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                format!("The specified log stream does not exist: {stream_name}"),
            )
        })?;

        let retention_cutoff =
            crate::retention::effective_retention(&state.account_policies, group)
                .map(|d| Utc::now().timestamp_millis() - (d as i64) * 86_400_000);

        // All events are indexed 0..n
        let all_events: Vec<&LogEvent> = stream
            .events
            .iter()
            .filter(|e| {
                if let Some(cutoff) = retention_cutoff {
                    if e.timestamp < cutoff {
                        return false;
                    }
                }
                if let Some(start) = start_time {
                    if e.timestamp < start {
                        return false;
                    }
                }
                if let Some(end) = end_time {
                    if e.timestamp >= end {
                        return false;
                    }
                }
                true
            })
            .collect();

        let total = all_events.len();

        // Tokens carry a cursor position into the (filtered) event list:
        // `f/N` reads forward starting at index N (the first event not yet
        // returned) and `b/N` reads the `limit` events before index N. A
        // forward poll that finds nothing new hands back the same token, so a
        // tailing client resumes exactly at the next unseen event, including
        // when the stream was empty on the first call.
        let cursor = match next_token {
            Some(token) => Some(parse_get_log_events_token(token)?),
            None => None,
        };

        let (events_slice, next_forward_idx, next_backward_idx): (Vec<&LogEvent>, usize, usize) =
            match cursor {
                Some((true, pos)) => {
                    let begin = pos.min(total);
                    let end_idx = begin.saturating_add(limit).min(total);
                    (all_events[begin..end_idx].to_vec(), end_idx, begin)
                }
                Some((false, pos)) => {
                    let end_idx = pos.min(total);
                    let begin = end_idx.saturating_sub(limit);
                    (all_events[begin..end_idx].to_vec(), end_idx, begin)
                }
                None if start_from_head => {
                    let end_idx = limit.min(total);
                    (all_events[..end_idx].to_vec(), end_idx, 0)
                }
                None => {
                    let begin = total.saturating_sub(limit);
                    (all_events[begin..].to_vec(), total, begin)
                }
            };

        let events_json: Vec<Value> = events_slice
            .iter()
            .map(|e| {
                json!({
                    "timestamp": e.timestamp,
                    "message": e.message,
                    "ingestionTime": e.ingestion_time,
                })
            })
            .collect();

        let forward_token = format!("f/{:056}", next_forward_idx);
        let backward_token = format!("b/{:056}", next_backward_idx);

        Ok(AwsResponse::json(
            StatusCode::OK,
            serde_json::to_string(&json!({
                "events": events_json,
                "nextForwardToken": forward_token,
                "nextBackwardToken": backward_token,
            }))
            .unwrap(),
        ))
    }

    pub(crate) fn filter_log_events(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();
        let log_group_identifier = body["logGroupIdentifier"].as_str();
        let log_group_name = body["logGroupName"].as_str();
        let filter_pattern = body["filterPattern"].as_str().unwrap_or("");
        let start_time = body["startTime"].as_i64();
        let end_time = body["endTime"].as_i64();
        let limit = body["limit"].as_i64().unwrap_or(10000) as usize;
        let next_token = body["nextToken"].as_str();
        let stream_names: Vec<&str> = body["logStreamNames"]
            .as_array()
            .map(|a| a.iter().filter_map(|v| v.as_str()).collect())
            .unwrap_or_default();
        let stream_name_prefix = body["logStreamNamePrefix"].as_str().unwrap_or("");

        if let Some(name) = log_group_name {
            validate_string_length("logGroupName", name, 1, 512)?;
        }
        validate_optional_string_length("logGroupIdentifier", log_group_identifier, 1, 2048)?;
        validate_optional_string_length(
            "logStreamNamePrefix",
            body["logStreamNamePrefix"].as_str(),
            1,
            512,
        )?;
        validate_optional_string_length("filterPattern", Some(filter_pattern), 0, 1024)?;

        // Resolve the effective log group name: logGroupIdentifier takes precedence,
        // and can be either a name or an ARN.
        let resolved_group_name = if let Some(identifier) = log_group_identifier {
            if identifier.starts_with("arn:") {
                extract_log_group_from_arn(identifier).ok_or_else(|| {
                    AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "InvalidParameterException",
                        format!("Invalid ARN: {identifier}"),
                    )
                })?
            } else {
                identifier.to_string()
            }
        } else if let Some(name) = log_group_name {
            name.to_string()
        } else {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "Either logGroupName or logGroupIdentifier is required",
            ));
        };

        // Validate limit
        if limit > 10000 {
            return Err(validation_error(
                "limit",
                &limit.to_string(),
                "Member must have value less than or equal to 10000",
            ));
        }

        let accounts = self.state.read();
        let empty = crate::state::LogsState::new(&req.account_id, &req.region);
        let state = accounts
            .regional(&req.account_id, &req.region)
            .unwrap_or(&empty);
        let group = state
            .log_groups
            .get(resolved_group_name.as_str())
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "ResourceNotFoundException",
                    format!("The specified log group does not exist: {resolved_group_name}"),
                )
            })?;

        let mut filtered_events: Vec<Value> = Vec::new();

        let retention_cutoff =
            crate::retention::effective_retention(&state.account_policies, group)
                .map(|d| Utc::now().timestamp_millis() - (d as i64) * 86_400_000);

        let streams: Vec<(&String, &LogStream)> = if !stream_names.is_empty() {
            group
                .log_streams
                .iter()
                .filter(|(name, _)| stream_names.contains(&name.as_str()))
                .collect()
        } else if !stream_name_prefix.is_empty() {
            group
                .log_streams
                .iter()
                .filter(|(name, _)| name.starts_with(stream_name_prefix))
                .collect()
        } else {
            group.log_streams.iter().collect()
        };

        for (_, stream) in streams {
            for event in stream.events.iter() {
                if let Some(cutoff) = retention_cutoff {
                    if event.timestamp < cutoff {
                        continue;
                    }
                }
                if let Some(start) = start_time {
                    if event.timestamp < start {
                        continue;
                    }
                }
                if let Some(end) = end_time {
                    // FilterLogEvents endTime is inclusive: only events with a
                    // timestamp *later* than endTime are dropped (unlike
                    // GetLogEvents, whose endTime is exclusive).
                    if event.timestamp > end {
                        continue;
                    }
                }
                // Filter pattern matching
                if !filter_pattern.is_empty()
                    && !matches_filter_pattern(filter_pattern, &event.message)
                {
                    continue;
                }

                // Build the eventId from the event's stable per-stream sequence
                // number rather than its array index. The index shifts whenever
                // an earlier event is inserted and the stream is re-sorted,
                // which would break a nextToken cursor and silently drop the
                // remaining page; the sequence number never shifts.
                let event_id = format!("{}-{}-{}", stream.name, event.timestamp, event.seq);

                filtered_events.push(json!({
                    "logStreamName": stream.name,
                    "timestamp": event.timestamp,
                    "message": event.message,
                    "ingestionTime": event.ingestion_time,
                    "eventId": event_id,
                }));
            }
        }

        filtered_events.sort_by_key(|e| e["timestamp"].as_i64().unwrap_or(0));

        // Handle pagination
        // Token format: groupName@streamName@eventId
        // A token this API never issued (wrong shape, another group, or an
        // event id that is not in the result set) is rejected, as AWS does,
        // rather than silently returning an empty page.
        let start_idx = if let Some(token) = next_token {
            let invalid = || {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "The specified nextToken is invalid.",
                )
            };
            // Token format: `group@stream@eventId`. Group names cannot contain
            // `@` but stream names can, so match the `stream@eventId` tail
            // whole instead of splitting it.
            let rest = match token.split_once('@') {
                Some((group, rest)) if group == resolved_group_name => rest,
                _ => return Err(invalid()),
            };
            filtered_events
                .iter()
                .position(|e| {
                    let stream = e["logStreamName"].as_str().unwrap_or("");
                    let id = e["eventId"].as_str().unwrap_or("");
                    rest.len() == stream.len() + 1 + id.len()
                        && rest.starts_with(stream)
                        && rest[stream.len()..].starts_with('@')
                        && rest.ends_with(id)
                })
                .map(|pos| pos + 1)
                .ok_or_else(invalid)?
        } else {
            0
        };

        let remaining = &filtered_events[start_idx..];
        let has_more = remaining.len() > limit;
        let page: Vec<Value> = if has_more {
            remaining[..limit].to_vec()
        } else {
            remaining.to_vec()
        };

        let mut result = json!({
            "events": page,
            "searchedLogStreams": [],
        });

        if has_more {
            if let Some(last) = page.last() {
                let event_id = last["eventId"].as_str().unwrap_or("");
                result["nextToken"] = json!(format!(
                    "{}@{}@{}",
                    resolved_group_name,
                    last["logStreamName"].as_str().unwrap_or(""),
                    event_id
                ));
            }
        }

        Ok(AwsResponse::json(
            StatusCode::OK,
            serde_json::to_string(&result).unwrap(),
        ))
    }

    pub(crate) fn get_log_record(&self, req: &AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        let body = req.json_body();
        let pointer = body["logRecordPointer"].as_str().ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "InvalidParameterException",
                "logRecordPointer is required",
            )
        })?;

        // fakecloud-issued pointers are base64 of `<group>|<stream>|<index>`,
        // matching the GetLogObject pointer encoding. Real CWL pointers are
        // opaque tokens minted by Insights queries — callers cannot
        // legitimately construct them without first observing them, so we
        // only need to round-trip what other operations produced.
        let (group_name, stream_name, idx) =
            parse_log_record_pointer(pointer).ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "InvalidParameterException",
                    "logRecordPointer is not a fakecloud-issued pointer",
                )
            })?;
        let accounts = self.state.read();
        let state = accounts
            .regional(&req.account_id, &req.region)
            .ok_or_else(|| {
                AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "ResourceNotFoundException",
                    "log record not found",
                )
            })?;
        let group = state.log_groups.get(&group_name).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                format!("log group '{group_name}' not found"),
            )
        })?;
        let stream = group.log_streams.get(&stream_name).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                format!("log stream '{stream_name}' not found"),
            )
        })?;
        let ev = stream.events.get(idx).ok_or_else(|| {
            AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ResourceNotFoundException",
                "log event index out of range",
            )
        })?;
        let mut record = serde_json::Map::new();
        record.insert("@timestamp".into(), Value::String(ev.timestamp.to_string()));
        record.insert(
            "@ingestionTime".into(),
            Value::String(ev.ingestion_time.to_string()),
        );
        record.insert("@logStream".into(), Value::String(stream_name));
        record.insert("@logGroup".into(), Value::String(group_name));
        record.insert("@message".into(), Value::String(ev.message.clone()));
        // If the event message is JSON, expose its top-level keys alongside
        // the synthetic ones — matches what CWL Insights does for
        // discovered fields.
        if let Ok(parsed) = serde_json::from_str::<serde_json::Map<String, Value>>(&ev.message) {
            for (k, v) in parsed {
                if !record.contains_key(&k) {
                    let stringified = match &v {
                        Value::String(s) => s.clone(),
                        other => other.to_string(),
                    };
                    record.insert(k, Value::String(stringified));
                }
            }
        }
        Ok(AwsResponse::json(
            StatusCode::OK,
            serde_json::to_string(&json!({ "logRecord": record })).unwrap(),
        ))
    }
}

/// Pointer format mirrors GetLogObject: base64(`<group>|<stream>|<index>`).
fn parse_log_record_pointer(pointer: &str) -> Option<(String, String, usize)> {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(pointer)
        .ok()?;
    let raw = String::from_utf8(bytes).ok()?;
    let parts: Vec<&str> = raw.splitn(3, '|').collect();
    if parts.len() != 3 {
        return None;
    }
    let idx = parts[2].parse::<usize>().ok()?;
    Some((parts[0].to_string(), parts[1].to_string(), idx))
}

/// Parse a `GetLogEvents` `nextToken` (`f/<digits>` or `b/<digits>`) into
/// `(is_forward, position)`. Anything else is rejected the way AWS rejects a
/// token it did not issue.
fn parse_get_log_events_token(token: &str) -> Result<(bool, usize), AwsServiceError> {
    let invalid = || {
        AwsServiceError::aws_error(
            StatusCode::BAD_REQUEST,
            "InvalidParameterException",
            "The specified nextToken is invalid.",
        )
    };
    let (is_forward, digits) = if let Some(d) = token.strip_prefix("f/") {
        (true, d)
    } else if let Some(d) = token.strip_prefix("b/") {
        (false, d)
    } else {
        return Err(invalid());
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    let pos = digits.parse::<usize>().map_err(|_| invalid())?;
    Ok((is_forward, pos))
}

#[cfg(test)]
pub(crate) fn encode_log_record_pointer(group: &str, stream: &str, idx: usize) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(format!("{group}|{stream}|{idx}").as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::service::test_helpers::*;
    use serde_json::{json, Value};

    // ---- get_log_record ----

    #[test]
    fn get_log_record_rejects_garbage_pointer() {
        let svc = make_service();
        let req = make_request("GetLogRecord", json!({ "logRecordPointer": "not-base64" }));
        match svc.get_log_record(&req) {
            Err(e) => assert_eq!(e.code(), "InvalidParameterException"),
            Ok(_) => panic!("expected InvalidParameterException"),
        }
    }

    #[test]
    fn get_log_record_returns_event_for_valid_pointer() {
        let svc = make_service();
        create_group(&svc, "/test/getrec");
        create_stream(&svc, "/test/getrec", "s1");
        put_events(
            &svc,
            "/test/getrec",
            "s1",
            &["{\"level\":\"info\",\"msg\":\"hi\"}"],
        );

        let pointer = super::encode_log_record_pointer("/test/getrec", "s1", 0);
        let req = make_request("GetLogRecord", json!({ "logRecordPointer": pointer }));
        let resp = svc.get_log_record(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["logRecord"]["@logStream"], "s1");
        assert_eq!(body["logRecord"]["@logGroup"], "/test/getrec");
        assert!(body["logRecord"]["@message"]
            .as_str()
            .unwrap()
            .contains("hi"));
        // JSON keys discovered from the message body.
        assert_eq!(body["logRecord"]["level"], "info");
        assert_eq!(body["logRecord"]["msg"], "hi");
    }

    // ---- filter_log_events: logGroupIdentifier ----

    #[test]
    fn filter_log_events_uses_log_group_identifier_as_name() {
        let svc = make_service();
        create_group(&svc, "my-group");
        create_stream(&svc, "my-group", "stream-1");
        put_events(&svc, "my-group", "stream-1", &["hello"]);

        let req = make_request(
            "FilterLogEvents",
            json!({ "logGroupIdentifier": "my-group" }),
        );
        let resp = svc.filter_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["events"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn filter_log_events_uses_log_group_identifier_as_arn() {
        let svc = make_service();
        create_group(&svc, "my-group");
        create_stream(&svc, "my-group", "stream-1");
        put_events(&svc, "my-group", "stream-1", &["hello"]);

        let req = make_request(
            "FilterLogEvents",
            json!({ "logGroupIdentifier": "arn:aws:logs:us-east-1:123456789012:log-group:my-group:*" }),
        );
        let resp = svc.filter_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["events"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn filter_log_events_errors_without_group_name_or_identifier() {
        let svc = make_service();
        let req = make_request("FilterLogEvents", json!({}));
        assert!(svc.filter_log_events(&req).is_err());
    }

    // ---- filter_log_events: logStreamNamePrefix ----

    #[test]
    fn filter_log_events_filters_by_stream_name_prefix() {
        let svc = make_service();
        create_group(&svc, "grp");
        create_stream(&svc, "grp", "web-1");
        create_stream(&svc, "grp", "web-2");
        create_stream(&svc, "grp", "api-1");
        put_events(&svc, "grp", "web-1", &["a"]);
        put_events(&svc, "grp", "web-2", &["b"]);
        put_events(&svc, "grp", "api-1", &["c"]);

        let req = make_request(
            "FilterLogEvents",
            json!({ "logGroupName": "grp", "logStreamNamePrefix": "web" }),
        );
        let resp = svc.filter_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let events = body["events"].as_array().unwrap();
        assert_eq!(events.len(), 2);
        for e in events {
            assert!(e["logStreamName"].as_str().unwrap().starts_with("web"));
        }
    }

    #[test]
    fn filter_log_events_paginates_same_timestamp_without_duplicates() {
        let svc = make_service();
        create_group(&svc, "dup");
        create_stream(&svc, "dup", "s1");
        // Three events sharing one millisecond timestamp (recent, so they
        // aren't dropped as too-old by PutLogEvents).
        let ts = chrono::Utc::now().timestamp_millis();
        let req = make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "dup",
                "logStreamName": "s1",
                "logEvents": [
                    {"timestamp": ts, "message": "a"},
                    {"timestamp": ts, "message": "b"},
                    {"timestamp": ts, "message": "c"},
                ],
            }),
        );
        svc.put_log_events(&req).unwrap();

        // Page through one at a time; every event must appear exactly once.
        let mut seen: Vec<String> = Vec::new();
        let mut token: Option<String> = None;
        for _ in 0..5 {
            let mut body = json!({"logGroupName": "dup", "limit": 1});
            if let Some(t) = &token {
                body["nextToken"] = json!(t);
            }
            let resp = svc
                .filter_log_events(&make_request("FilterLogEvents", body))
                .unwrap();
            let out: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
            for e in out["events"].as_array().unwrap() {
                seen.push(e["message"].as_str().unwrap().to_string());
            }
            match out["nextToken"].as_str() {
                Some(t) => token = Some(t.to_string()),
                None => break,
            }
        }
        seen.sort();
        assert_eq!(
            seen,
            vec!["a", "b", "c"],
            "same-timestamp events must each be delivered exactly once across pages"
        );
    }

    #[test]
    fn filter_log_events_pagination_survives_concurrent_earlier_insert() {
        // Regression: an index-based eventId cursor dropped the remaining page
        // when an earlier-timestamped event was inserted between paginated
        // calls (it shifted every subsequent array index). A stable per-event
        // sequence number keeps the cursor valid.
        let svc = make_service();
        create_group(&svc, "reorder");
        create_stream(&svc, "reorder", "s1");
        let base = chrono::Utc::now().timestamp_millis();

        let put = |ts: i64, msg: &str| {
            svc.put_log_events(&make_request(
                "PutLogEvents",
                json!({
                    "logGroupName": "reorder",
                    "logStreamName": "s1",
                    "logEvents": [{"timestamp": ts, "message": msg}],
                }),
            ))
            .unwrap();
        };

        put(base + 1000, "first");
        put(base + 2000, "second");

        // Page 1: fetch a single event and a cursor.
        let resp = svc
            .filter_log_events(&make_request(
                "FilterLogEvents",
                json!({"logGroupName": "reorder", "limit": 1}),
            ))
            .unwrap();
        let page1: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(page1["events"][0]["message"], "first");
        let token = page1["nextToken"].as_str().unwrap().to_string();

        // Insert an event with an EARLIER timestamp, forcing a re-sort that
        // would shift array indices.
        put(base + 500, "earlier");

        // Page 2 must still deliver "second" rather than an empty page.
        let resp = svc
            .filter_log_events(&make_request(
                "FilterLogEvents",
                json!({"logGroupName": "reorder", "limit": 10, "nextToken": token}),
            ))
            .unwrap();
        let page2: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let msgs: Vec<&str> = page2["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["message"].as_str().unwrap())
            .collect();
        assert!(
            msgs.contains(&"second"),
            "page 2 must still contain the later event after a reorder, got {msgs:?}"
        );
    }

    #[test]
    fn put_log_events_rejects_empty_and_malformed_batch() {
        let svc = make_service();
        create_group(&svc, "val");
        create_stream(&svc, "val", "s1");
        let ts = chrono::Utc::now().timestamp_millis();

        // Empty logEvents.
        let empty = svc.put_log_events(&make_request(
            "PutLogEvents",
            json!({"logGroupName": "val", "logStreamName": "s1", "logEvents": []}),
        ));
        assert!(empty.is_err());

        // Missing timestamp.
        let no_ts = svc.put_log_events(&make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "val", "logStreamName": "s1",
                "logEvents": [{"message": "hi"}]
            }),
        ));
        assert!(no_ts.is_err());

        // Missing message.
        let no_msg = svc.put_log_events(&make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "val", "logStreamName": "s1",
                "logEvents": [{"timestamp": ts}]
            }),
        ));
        assert!(no_msg.is_err());
    }

    // ---- FilterLogEvents pattern matching tests ----

    #[test]
    fn filter_pattern_empty_matches_everything() {
        assert!(matches_filter_pattern("", "any message"));
        assert!(matches_filter_pattern("  ", "any message"));
    }

    #[test]
    fn filter_pattern_simple_text_matches() {
        assert!(matches_filter_pattern("ERROR", "This is an ERROR message"));
        assert!(!matches_filter_pattern("ERROR", "This is a warning"));
    }

    #[test]
    fn filter_pattern_multiple_terms_and() {
        assert!(matches_filter_pattern(
            "ERROR Exception",
            "ERROR: NullPointerException occurred"
        ));
        assert!(!matches_filter_pattern(
            "ERROR Exception",
            "ERROR: something broke"
        ));
        assert!(!matches_filter_pattern(
            "ERROR Exception",
            "Exception in thread"
        ));
    }

    #[test]
    fn filter_pattern_or_and_exclude_terms() {
        assert!(matches_filter_pattern("?ERROR ?WARN", "WARN slow"));
        assert!(!matches_filter_pattern("?ERROR ?WARN", "INFO ok"));
        assert!(matches_filter_pattern(
            "ERROR -healthcheck",
            "ERROR db down"
        ));
        assert!(!matches_filter_pattern(
            "ERROR -healthcheck",
            "ERROR healthcheck failed"
        ));
    }

    #[test]
    fn filter_pattern_quoted_exact_phrase() {
        assert!(matches_filter_pattern(
            "\"error occurred\"",
            "An error occurred in module X"
        ));
        assert!(!matches_filter_pattern(
            "\"error occurred\"",
            "An error has occurred in module X"
        ));
    }

    #[test]
    fn filter_pattern_json_field_equals_string() {
        assert!(matches_filter_pattern(
            "{ $.level = \"ERROR\" }",
            r#"{"level":"ERROR","message":"boom"}"#
        ));
        assert!(!matches_filter_pattern(
            "{ $.level = \"ERROR\" }",
            r#"{"level":"INFO","message":"ok"}"#
        ));
    }

    #[test]
    fn filter_pattern_json_field_not_equals() {
        assert!(matches_filter_pattern(
            "{ $.level != \"INFO\" }",
            r#"{"level":"ERROR","message":"boom"}"#
        ));
        assert!(!matches_filter_pattern(
            "{ $.level != \"INFO\" }",
            r#"{"level":"INFO","message":"ok"}"#
        ));
    }

    #[test]
    fn filter_pattern_json_numeric_comparison() {
        assert!(matches_filter_pattern(
            "{ $.status = 500 }",
            r#"{"status":500,"msg":"error"}"#
        ));
        assert!(!matches_filter_pattern(
            "{ $.status = 500 }",
            r#"{"status":200,"msg":"ok"}"#
        ));
        assert!(matches_filter_pattern(
            "{ $.latency > 100 }",
            r#"{"latency":250}"#
        ));
        assert!(!matches_filter_pattern(
            "{ $.latency > 100 }",
            r#"{"latency":50}"#
        ));
    }

    #[test]
    fn filter_pattern_json_nested_field() {
        assert!(matches_filter_pattern(
            "{ $.request.method = \"POST\" }",
            r#"{"request":{"method":"POST","path":"/api"}}"#
        ));
        assert!(!matches_filter_pattern(
            "{ $.request.method = \"POST\" }",
            r#"{"request":{"method":"GET","path":"/api"}}"#
        ));
    }

    #[test]
    fn filter_pattern_json_non_json_message_no_match() {
        assert!(!matches_filter_pattern(
            "{ $.level = \"ERROR\" }",
            "This is a plain text message"
        ));
    }

    #[test]
    fn filter_log_events_applies_pattern() {
        let svc = make_service();

        // Create log group and stream
        let req = make_request(
            "CreateLogGroup",
            json!({ "logGroupName": "/filter-pattern/test" }),
        );
        svc.create_log_group(&req).unwrap();

        let req = make_request(
            "CreateLogStream",
            json!({
                "logGroupName": "/filter-pattern/test",
                "logStreamName": "stream-1"
            }),
        );
        svc.create_log_stream(&req).unwrap();

        // Put events with mixed content
        let now = chrono::Utc::now().timestamp_millis();
        let req = make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "/filter-pattern/test",
                "logStreamName": "stream-1",
                "logEvents": [
                    { "timestamp": now, "message": "ERROR: disk full" },
                    { "timestamp": now + 1000, "message": "INFO: request complete" },
                    { "timestamp": now + 2000, "message": "ERROR: connection timeout" },
                    { "timestamp": now + 3000, "message": "WARN: high latency" }
                ]
            }),
        );
        svc.put_log_events(&req).unwrap();

        // Filter for ERROR
        let req = make_request(
            "FilterLogEvents",
            json!({
                "logGroupName": "/filter-pattern/test",
                "filterPattern": "ERROR"
            }),
        );
        let resp = svc.filter_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let events = body["events"].as_array().unwrap();
        assert_eq!(events.len(), 2);
        assert!(events[0]["message"].as_str().unwrap().contains("ERROR"));
        assert!(events[1]["message"].as_str().unwrap().contains("ERROR"));

        // Filter for multiple terms (AND)
        let req = make_request(
            "FilterLogEvents",
            json!({
                "logGroupName": "/filter-pattern/test",
                "filterPattern": "ERROR timeout"
            }),
        );
        let resp = svc.filter_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let events = body["events"].as_array().unwrap();
        assert_eq!(events.len(), 1);
        assert!(events[0]["message"].as_str().unwrap().contains("timeout"));

        // Filter for quoted phrase
        let req = make_request(
            "FilterLogEvents",
            json!({
                "logGroupName": "/filter-pattern/test",
                "filterPattern": "\"request complete\""
            }),
        );
        let resp = svc.filter_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let events = body["events"].as_array().unwrap();
        assert_eq!(events.len(), 1);
        assert!(events[0]["message"]
            .as_str()
            .unwrap()
            .contains("request complete"));
    }

    #[test]
    fn filter_log_events_json_pattern() {
        let svc = make_service();

        let req = make_request(
            "CreateLogGroup",
            json!({ "logGroupName": "/json-filter/test" }),
        );
        svc.create_log_group(&req).unwrap();

        let req = make_request(
            "CreateLogStream",
            json!({
                "logGroupName": "/json-filter/test",
                "logStreamName": "s1"
            }),
        );
        svc.create_log_stream(&req).unwrap();

        let now = chrono::Utc::now().timestamp_millis();
        let req = make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "/json-filter/test",
                "logStreamName": "s1",
                "logEvents": [
                    { "timestamp": now, "message": r#"{"level":"ERROR","msg":"fail"}"# },
                    { "timestamp": now + 1000, "message": r#"{"level":"INFO","msg":"ok"}"# },
                    { "timestamp": now + 2000, "message": r#"{"level":"ERROR","msg":"crash"}"# },
                    { "timestamp": now + 3000, "message": "not json at all" }
                ]
            }),
        );
        svc.put_log_events(&req).unwrap();

        // Filter with JSON pattern
        let req = make_request(
            "FilterLogEvents",
            json!({
                "logGroupName": "/json-filter/test",
                "filterPattern": "{ $.level = \"ERROR\" }"
            }),
        );
        let resp = svc.filter_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let events = body["events"].as_array().unwrap();
        assert_eq!(events.len(), 2);
        assert!(events[0]["message"].as_str().unwrap().contains("ERROR"));
        assert!(events[1]["message"].as_str().unwrap().contains("ERROR"));
    }

    // ---- Query language (StartQuery / GetQueryResults) tests ----

    #[test]
    fn logs_query_filters_events() {
        let svc = make_service();
        create_group(&svc, "/query/test");
        create_stream(&svc, "/query/test", "stream-1");

        let now = chrono::Utc::now().timestamp_millis();
        let events: Vec<Value> = vec![
            json!({ "timestamp": now, "message": "ERROR: something broke" }),
            json!({ "timestamp": now + 1, "message": "INFO: all good" }),
            json!({ "timestamp": now + 2, "message": "ERROR: another failure" }),
        ];
        let req = make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "/query/test",
                "logStreamName": "stream-1",
                "logEvents": events,
            }),
        );
        svc.put_log_events(&req).unwrap();

        // Start a query with filter
        let start_secs = (now / 1000) - 1;
        let end_secs = (now / 1000) + 10;
        let req = make_request(
            "StartQuery",
            json!({
                "logGroupName": "/query/test",
                "startTime": start_secs,
                "endTime": end_secs,
                "queryString": "filter @message like /ERROR/ | limit 10",
            }),
        );
        let resp = svc.start_query(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let query_id = body["queryId"].as_str().unwrap();

        // Get results
        let req = make_request("GetQueryResults", json!({ "queryId": query_id }));
        let resp = svc.get_query_results(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let results = body["results"].as_array().unwrap();
        assert_eq!(results.len(), 2, "Should only return ERROR events");
        assert_eq!(body["status"].as_str().unwrap(), "Complete");
    }

    #[test]
    fn logs_query_fields_selection() {
        let svc = make_service();
        create_group(&svc, "/qfields/test");
        create_stream(&svc, "/qfields/test", "s1");

        let now = chrono::Utc::now().timestamp_millis();
        let req = make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "/qfields/test",
                "logStreamName": "s1",
                "logEvents": [{ "timestamp": now, "message": "hello" }],
            }),
        );
        svc.put_log_events(&req).unwrap();

        let start_secs = (now / 1000) - 1;
        let end_secs = (now / 1000) + 10;
        let req = make_request(
            "StartQuery",
            json!({
                "logGroupName": "/qfields/test",
                "startTime": start_secs,
                "endTime": end_secs,
                "queryString": "fields @message",
            }),
        );
        let resp = svc.start_query(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let query_id = body["queryId"].as_str().unwrap();

        let req = make_request("GetQueryResults", json!({ "queryId": query_id }));
        let resp = svc.get_query_results(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let results = body["results"].as_array().unwrap();
        assert_eq!(results.len(), 1);

        let row = results[0].as_array().unwrap();
        let field_names: Vec<&str> = row.iter().map(|f| f["field"].as_str().unwrap()).collect();
        assert!(field_names.contains(&"@message"));
        assert!(field_names.contains(&"@ptr"));
        assert!(!field_names.contains(&"@timestamp"));
    }

    #[test]
    fn logs_query_sort_and_limit() {
        let svc = make_service();
        create_group(&svc, "/qsort/test");
        create_stream(&svc, "/qsort/test", "s1");

        let now = chrono::Utc::now().timestamp_millis();
        let req = make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "/qsort/test",
                "logStreamName": "s1",
                "logEvents": [
                    { "timestamp": now, "message": "first" },
                    { "timestamp": now + 1000, "message": "second" },
                    { "timestamp": now + 2000, "message": "third" },
                ],
            }),
        );
        svc.put_log_events(&req).unwrap();

        let start_secs = (now / 1000) - 1;
        let end_secs = (now / 1000) + 10;
        let req = make_request(
            "StartQuery",
            json!({
                "logGroupName": "/qsort/test",
                "startTime": start_secs,
                "endTime": end_secs,
                "queryString": "sort @timestamp desc | limit 2",
            }),
        );
        let resp = svc.start_query(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let query_id = body["queryId"].as_str().unwrap();

        let req = make_request("GetQueryResults", json!({ "queryId": query_id }));
        let resp = svc.get_query_results(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let results = body["results"].as_array().unwrap();
        assert_eq!(results.len(), 2, "Should be limited to 2");

        // First result should be the latest (desc sort)
        let first_msg = results[0]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["field"].as_str() == Some("@message"))
            .unwrap();
        assert_eq!(first_msg["value"].as_str().unwrap(), "third");
    }

    #[test]
    fn logs_query_json_field_filter() {
        let svc = make_service();
        create_group(&svc, "/qjson/test");
        create_stream(&svc, "/qjson/test", "s1");

        let now = chrono::Utc::now().timestamp_millis();
        let req = make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "/qjson/test",
                "logStreamName": "s1",
                "logEvents": [
                    { "timestamp": now, "message": r#"{"level":"ERROR","msg":"fail"}"# },
                    { "timestamp": now + 1, "message": r#"{"level":"INFO","msg":"ok"}"# },
                    { "timestamp": now + 2, "message": r#"{"level":"ERROR","msg":"crash"}"# },
                ],
            }),
        );
        svc.put_log_events(&req).unwrap();

        let start_secs = (now / 1000) - 1;
        let end_secs = (now / 1000) + 10;
        let req = make_request(
            "StartQuery",
            json!({
                "logGroupName": "/qjson/test",
                "startTime": start_secs,
                "endTime": end_secs,
                "queryString": r#"filter level = "ERROR""#,
            }),
        );
        let resp = svc.start_query(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let query_id = body["queryId"].as_str().unwrap();

        let req = make_request("GetQueryResults", json!({ "queryId": query_id }));
        let resp = svc.get_query_results(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let results = body["results"].as_array().unwrap();
        assert_eq!(results.len(), 2, "Should only match ERROR JSON events");
    }

    // ── create_log_stream validation ──

    #[test]
    fn create_log_stream_missing_group_errors() {
        let svc = make_service();
        let req = make_request("CreateLogStream", json!({"logStreamName": "s"}));
        assert!(svc.create_log_stream(&req).is_err());
    }

    #[test]
    fn create_log_stream_missing_stream_errors() {
        let svc = make_service();
        create_group(&svc, "g1");
        let req = make_request("CreateLogStream", json!({"logGroupName": "g1"}));
        assert!(svc.create_log_stream(&req).is_err());
    }

    #[test]
    fn create_log_stream_nonexistent_group_errors() {
        let svc = make_service();
        let req = make_request(
            "CreateLogStream",
            json!({"logGroupName": "missing", "logStreamName": "s"}),
        );
        assert!(svc.create_log_stream(&req).is_err());
    }

    #[test]
    fn create_log_stream_duplicate_errors() {
        let svc = make_service();
        create_group(&svc, "dup");
        create_stream(&svc, "dup", "s");
        let req = make_request(
            "CreateLogStream",
            json!({"logGroupName": "dup", "logStreamName": "s"}),
        );
        assert!(svc.create_log_stream(&req).is_err());
    }

    // ── delete_log_stream validation ──

    #[test]
    fn delete_log_stream_missing_group_errors() {
        let svc = make_service();
        let req = make_request("DeleteLogStream", json!({"logStreamName": "s"}));
        assert!(svc.delete_log_stream(&req).is_err());
    }

    #[test]
    fn delete_log_stream_missing_stream_errors() {
        let svc = make_service();
        let req = make_request("DeleteLogStream", json!({"logGroupName": "g"}));
        assert!(svc.delete_log_stream(&req).is_err());
    }

    #[test]
    fn delete_log_stream_nonexistent_group() {
        let svc = make_service();
        let req = make_request(
            "DeleteLogStream",
            json!({"logGroupName": "missing", "logStreamName": "s"}),
        );
        assert!(svc.delete_log_stream(&req).is_err());
    }

    #[test]
    fn delete_log_stream_nonexistent_stream() {
        let svc = make_service();
        create_group(&svc, "g2");
        let req = make_request(
            "DeleteLogStream",
            json!({"logGroupName": "g2", "logStreamName": "missing"}),
        );
        assert!(svc.delete_log_stream(&req).is_err());
    }

    #[test]
    fn delete_log_stream_succeeds() {
        let svc = make_service();
        create_group(&svc, "gd");
        create_stream(&svc, "gd", "s");
        let req = make_request(
            "DeleteLogStream",
            json!({"logGroupName": "gd", "logStreamName": "s"}),
        );
        svc.delete_log_stream(&req).unwrap();
    }

    // ── describe_log_streams ──

    #[test]
    fn describe_log_streams_missing_group_errors() {
        let svc = make_service();
        let req = make_request("DescribeLogStreams", json!({}));
        assert!(svc.describe_log_streams(&req).is_err());
    }

    #[test]
    fn describe_log_streams_identifier_ending_in_colon_star_errors() {
        let svc = make_service();
        let req = make_request(
            "DescribeLogStreams",
            json!({"logGroupIdentifier": "arn:aws:logs:us-east-1:123456789012:log-group:x:*"}),
        );
        assert!(svc.describe_log_streams(&req).is_err());
    }

    #[test]
    fn describe_log_streams_identifier_as_arn() {
        let svc = make_service();
        create_group(&svc, "ident");
        create_stream(&svc, "ident", "s1");
        let req = make_request(
            "DescribeLogStreams",
            json!({"logGroupIdentifier": "arn:aws:logs:us-east-1:123456789012:log-group:ident"}),
        );
        let resp = svc.describe_log_streams(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["logStreams"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn describe_log_streams_limit_over_50_errors() {
        let svc = make_service();
        let req = make_request(
            "DescribeLogStreams",
            json!({"logGroupName": "g", "limit": 100}),
        );
        assert!(svc.describe_log_streams(&req).is_err());
    }

    #[test]
    fn describe_log_streams_invalid_order_by_errors() {
        let svc = make_service();
        let req = make_request(
            "DescribeLogStreams",
            json!({"logGroupName": "g", "orderBy": "Bogus"}),
        );
        assert!(svc.describe_log_streams(&req).is_err());
    }

    #[test]
    fn describe_log_streams_last_event_time_with_prefix_errors() {
        let svc = make_service();
        let req = make_request(
            "DescribeLogStreams",
            json!({
                "logGroupName": "g",
                "orderBy": "LastEventTime",
                "logStreamNamePrefix": "abc"
            }),
        );
        assert!(svc.describe_log_streams(&req).is_err());
    }

    #[test]
    fn describe_log_streams_missing_group_resource_error() {
        let svc = make_service();
        let req = make_request("DescribeLogStreams", json!({"logGroupName": "missing"}));
        assert!(svc.describe_log_streams(&req).is_err());
    }

    #[test]
    fn describe_log_streams_with_prefix_filter() {
        let svc = make_service();
        create_group(&svc, "pref");
        create_stream(&svc, "pref", "web-1");
        create_stream(&svc, "pref", "api-1");
        let req = make_request(
            "DescribeLogStreams",
            json!({"logGroupName": "pref", "logStreamNamePrefix": "web"}),
        );
        let resp = svc.describe_log_streams(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["logStreams"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn describe_log_streams_pagination() {
        let svc = make_service();
        create_group(&svc, "pg");
        for i in 0..5 {
            create_stream(&svc, "pg", &format!("s{i}"));
        }
        let req = make_request(
            "DescribeLogStreams",
            json!({"logGroupName": "pg", "limit": 2}),
        );
        let resp = svc.describe_log_streams(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["logStreams"].as_array().unwrap().len(), 2);
        assert!(body["nextToken"].is_string());

        let token = body["nextToken"].as_str().unwrap().to_string();
        let req = make_request(
            "DescribeLogStreams",
            json!({"logGroupName": "pg", "limit": 2, "nextToken": token}),
        );
        let resp = svc.describe_log_streams(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["logStreams"].as_array().unwrap().len(), 2);
    }

    // ── put_log_events ──

    #[test]
    fn put_log_events_missing_group() {
        let svc = make_service();
        let req = make_request("PutLogEvents", json!({"logStreamName": "s"}));
        assert!(svc.put_log_events(&req).is_err());
    }

    #[test]
    fn put_log_events_missing_stream() {
        let svc = make_service();
        let req = make_request("PutLogEvents", json!({"logGroupName": "g"}));
        assert!(svc.put_log_events(&req).is_err());
    }

    #[test]
    fn put_log_events_missing_events() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");
        let req = make_request(
            "PutLogEvents",
            json!({"logGroupName": "g", "logStreamName": "s"}),
        );
        assert!(svc.put_log_events(&req).is_err());
    }

    #[test]
    fn put_log_events_non_chronological_errors() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");
        let now = chrono::Utc::now().timestamp_millis();
        let req = make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "g",
                "logStreamName": "s",
                "logEvents": [
                    {"timestamp": now, "message": "b"},
                    {"timestamp": now - 1000, "message": "a"}
                ]
            }),
        );
        assert!(svc.put_log_events(&req).is_err());
    }

    #[test]
    fn put_log_events_too_old_rejected() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");
        let now = chrono::Utc::now().timestamp_millis();
        let old = now - 20 * 24 * 60 * 60 * 1000;
        let req = make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "g",
                "logStreamName": "s",
                "logEvents": [
                    {"timestamp": old, "message": "old"},
                    {"timestamp": now, "message": "new"}
                ]
            }),
        );
        let resp = svc.put_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert!(body["rejectedLogEventsInfo"].is_object());
    }

    #[test]
    fn put_log_events_too_new_rejected() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");
        let now = chrono::Utc::now().timestamp_millis();
        let future = now + 10 * 60 * 60 * 1000;
        let req = make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "g",
                "logStreamName": "s",
                "logEvents": [
                    {"timestamp": now, "message": "now"},
                    {"timestamp": future, "message": "future"}
                ]
            }),
        );
        let resp = svc.put_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert!(body["rejectedLogEventsInfo"].is_object());
    }

    #[test]
    fn put_log_events_nonexistent_group_errors() {
        let svc = make_service();
        let req = make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "missing",
                "logStreamName": "s",
                "logEvents": [{"timestamp": 1000, "message": "x"}]
            }),
        );
        assert!(svc.put_log_events(&req).is_err());
    }

    #[test]
    fn put_log_events_nonexistent_stream_errors() {
        let svc = make_service();
        create_group(&svc, "g");
        let req = make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "g",
                "logStreamName": "missing",
                "logEvents": [{"timestamp": 1000, "message": "x"}]
            }),
        );
        assert!(svc.put_log_events(&req).is_err());
    }

    // ── get_log_events ──

    fn gle(svc: &LogsService, extra: Value) -> Value {
        let mut body = json!({"logGroupName": "g", "logStreamName": "s"});
        for (k, v) in extra.as_object().unwrap() {
            body[k] = v.clone();
        }
        let resp = svc
            .get_log_events(&make_request("GetLogEvents", body))
            .unwrap();
        serde_json::from_slice(resp.body.expect_bytes()).unwrap()
    }

    fn messages(body: &Value) -> Vec<String> {
        body["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["message"].as_str().unwrap().to_string())
            .collect()
    }

    #[test]
    fn get_log_events_polling_from_empty_stream_does_not_skip_first_event() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");

        let first = gle(&svc, json!({"startFromHead": true}));
        assert!(messages(&first).is_empty());
        let token = first["nextForwardToken"].as_str().unwrap().to_string();

        // Nothing new: the same token comes back.
        let again = gle(&svc, json!({"nextToken": token}));
        assert!(messages(&again).is_empty());
        assert_eq!(again["nextForwardToken"].as_str().unwrap(), token);

        let now = chrono::Utc::now().timestamp_millis();
        put_events_at(&svc, "g", "s", &["one", "two"], now);
        let page = gle(&svc, json!({"nextToken": token}));
        assert_eq!(messages(&page), vec!["one", "two"]);
        let token = page["nextForwardToken"].as_str().unwrap().to_string();

        put_events_at(&svc, "g", "s", &["three"], now + 10);
        let page = gle(&svc, json!({"nextToken": token}));
        assert_eq!(messages(&page), vec!["three"]);
        let token = page["nextForwardToken"].as_str().unwrap().to_string();
        let page = gle(&svc, json!({"nextToken": token.clone()}));
        assert!(messages(&page).is_empty());
        assert_eq!(page["nextForwardToken"].as_str().unwrap(), token);
    }

    #[test]
    fn get_log_events_forward_and_backward_pagination() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");
        put_events(&svc, "g", "s", &["a", "b", "c", "d", "e"]);

        let p1 = gle(&svc, json!({"startFromHead": true, "limit": 2}));
        assert_eq!(messages(&p1), vec!["a", "b"]);
        let p2 = gle(
            &svc,
            json!({"limit": 2, "nextToken": p1["nextForwardToken"]}),
        );
        assert_eq!(messages(&p2), vec!["c", "d"]);
        let p3 = gle(
            &svc,
            json!({"limit": 2, "nextToken": p2["nextForwardToken"]}),
        );
        assert_eq!(messages(&p3), vec!["e"]);

        // Tail first, then walk backward without overlap or gaps.
        let t1 = gle(&svc, json!({"limit": 2}));
        assert_eq!(messages(&t1), vec!["d", "e"]);
        let t2 = gle(
            &svc,
            json!({"limit": 2, "nextToken": t1["nextBackwardToken"]}),
        );
        assert_eq!(messages(&t2), vec!["b", "c"]);
        let t3 = gle(
            &svc,
            json!({"limit": 2, "nextToken": t2["nextBackwardToken"]}),
        );
        assert_eq!(messages(&t3), vec!["a"]);
        let t4 = gle(
            &svc,
            json!({"limit": 2, "nextToken": t3["nextBackwardToken"]}),
        );
        assert!(messages(&t4).is_empty());
        // Forward from a backward page resumes right after it.
        let f = gle(
            &svc,
            json!({"limit": 2, "nextToken": t2["nextForwardToken"]}),
        );
        assert_eq!(messages(&f), vec!["d", "e"]);
    }

    #[test]
    fn filter_log_events_unknown_token_is_invalid_parameter() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");
        put_events(&svc, "g", "s", &["a"]);
        for token in ["garbage", "g@s@no-such-event", "other@s@x"] {
            let req = make_request(
                "FilterLogEvents",
                json!({"logGroupName": "g", "nextToken": token}),
            );
            match svc.filter_log_events(&req) {
                Err(e) => assert_eq!(e.code(), "InvalidParameterException", "{token}"),
                Ok(_) => panic!("expected InvalidParameterException for {token}"),
            }
        }
    }

    #[test]
    fn filter_log_events_token_round_trips_with_at_in_stream_name() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "a@b");
        put_events(&svc, "g", "a@b", &["1", "2", "3"]);
        let req = make_request("FilterLogEvents", json!({"logGroupName": "g", "limit": 2}));
        let resp = svc.filter_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["events"].as_array().unwrap().len(), 2);
        let req = make_request(
            "FilterLogEvents",
            json!({"logGroupName": "g", "limit": 2, "nextToken": body["nextToken"]}),
        );
        let resp = svc.filter_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["events"][0]["message"], "3");
    }

    #[test]
    fn get_log_events_basic_returns_events() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");
        put_events(&svc, "g", "s", &["a", "b", "c"]);

        let req = make_request(
            "GetLogEvents",
            json!({"logGroupName": "g", "logStreamName": "s"}),
        );
        let resp = svc.get_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["events"].as_array().unwrap().len(), 3);
        assert!(body["nextForwardToken"].is_string());
        assert!(body["nextBackwardToken"].is_string());
    }

    #[test]
    fn get_log_events_start_from_head() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");
        put_events(&svc, "g", "s", &["a", "b", "c"]);

        let req = make_request(
            "GetLogEvents",
            json!({
                "logGroupName": "g",
                "logStreamName": "s",
                "startFromHead": true,
                "limit": 2
            }),
        );
        let resp = svc.get_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["events"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn get_log_events_missing_group_errors() {
        let svc = make_service();
        let req = make_request("GetLogEvents", json!({"logStreamName": "s"}));
        assert!(svc.get_log_events(&req).is_err());
    }

    #[test]
    fn get_log_events_missing_stream_errors() {
        let svc = make_service();
        let req = make_request("GetLogEvents", json!({"logGroupName": "g"}));
        assert!(svc.get_log_events(&req).is_err());
    }

    #[test]
    fn get_log_events_limit_over_10000() {
        let svc = make_service();
        let req = make_request(
            "GetLogEvents",
            json!({"logGroupName": "g", "logStreamName": "s", "limit": 20000}),
        );
        assert!(svc.get_log_events(&req).is_err());
    }

    #[test]
    fn get_log_events_invalid_next_token_format() {
        let svc = make_service();
        let req = make_request(
            "GetLogEvents",
            json!({
                "logGroupName": "g",
                "logStreamName": "s",
                "nextToken": "bogus"
            }),
        );
        assert!(svc.get_log_events(&req).is_err());
    }

    #[test]
    fn get_log_events_identifier_colon_star_errors() {
        let svc = make_service();
        let req = make_request(
            "GetLogEvents",
            json!({
                "logGroupIdentifier": "arn:aws:logs:us-east-1:123456789012:log-group:g:*",
                "logStreamName": "s"
            }),
        );
        assert!(svc.get_log_events(&req).is_err());
    }

    #[test]
    fn get_log_events_identifier_as_arn_resolves() {
        let svc = make_service();
        create_group(&svc, "ga");
        create_stream(&svc, "ga", "s");
        put_events(&svc, "ga", "s", &["x"]);
        let req = make_request(
            "GetLogEvents",
            json!({
                "logGroupIdentifier": "arn:aws:logs:us-east-1:123456789012:log-group:ga",
                "logStreamName": "s"
            }),
        );
        let resp = svc.get_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["events"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn get_log_events_time_range_filters() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");
        put_events(&svc, "g", "s", &["a", "b", "c"]);

        let req = make_request(
            "GetLogEvents",
            json!({
                "logGroupName": "g",
                "logStreamName": "s",
                "startTime": 0,
                "endTime": i64::MAX
            }),
        );
        let resp = svc.get_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["events"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn get_log_events_missing_group_resource_error() {
        let svc = make_service();
        let req = make_request(
            "GetLogEvents",
            json!({"logGroupName": "missing", "logStreamName": "s"}),
        );
        assert!(svc.get_log_events(&req).is_err());
    }

    #[test]
    fn get_log_events_missing_stream_resource_error() {
        let svc = make_service();
        create_group(&svc, "g");
        let req = make_request(
            "GetLogEvents",
            json!({"logGroupName": "g", "logStreamName": "missing"}),
        );
        assert!(svc.get_log_events(&req).is_err());
    }

    // ── retention enforcement ──

    #[test]
    fn get_log_events_drops_events_older_than_retention() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");
        let now = chrono::Utc::now().timestamp_millis();
        // 12 days ago: still inside the 14-day PutLogEvents window,
        // but older than a 1-day retention.
        let twelve_days_ago = now - 12 * 86_400_000;
        put_events_at(&svc, "g", "s", &["old1", "old2"], twelve_days_ago);
        put_events(&svc, "g", "s", &["fresh"]);
        put_retention(&svc, "g", 1);

        let req = make_request(
            "GetLogEvents",
            json!({"logGroupName": "g", "logStreamName": "s", "startFromHead": true}),
        );
        let resp = svc.get_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let events = body["events"].as_array().unwrap();
        assert_eq!(events.len(), 1, "expected only the fresh event");
        assert_eq!(events[0]["message"].as_str().unwrap(), "fresh");
    }

    #[test]
    fn put_log_events_rejects_events_older_than_retention() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");
        put_retention(&svc, "g", 1);
        let now = chrono::Utc::now().timestamp_millis();
        let req = make_request(
            "PutLogEvents",
            json!({
                "logGroupName": "g",
                "logStreamName": "s",
                "logEvents": [
                    {"timestamp": now - 3 * 86_400_000, "message": "expired-a"},
                    {"timestamp": now - 2 * 86_400_000, "message": "expired-b"},
                    {"timestamp": now, "message": "kept"},
                ],
            }),
        );
        let resp = svc.put_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["rejectedLogEventsInfo"]["expiredLogEventEndIndex"], 1);
        let accounts = svc.state.read();
        let events = &accounts.default_regional().unwrap().log_groups["g"].log_streams["s"].events;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].message, "kept");
    }

    #[test]
    fn get_log_events_no_retention_returns_all_events() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");
        let now = chrono::Utc::now().timestamp_millis();
        put_events_at(&svc, "g", "s", &["old"], now - 12 * 86_400_000);
        put_events(&svc, "g", "s", &["fresh"]);

        let req = make_request(
            "GetLogEvents",
            json!({"logGroupName": "g", "logStreamName": "s", "startFromHead": true}),
        );
        let resp = svc.get_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert_eq!(body["events"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn filter_log_events_drops_events_older_than_retention() {
        let svc = make_service();
        create_group(&svc, "g");
        create_stream(&svc, "g", "s");
        let now = chrono::Utc::now().timestamp_millis();
        put_events_at(&svc, "g", "s", &["stale"], now - 12 * 86_400_000);
        put_events(&svc, "g", "s", &["recent"]);
        put_retention(&svc, "g", 1);

        let req = make_request("FilterLogEvents", json!({"logGroupName": "g"}));
        let resp = svc.filter_log_events(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let events = body["events"].as_array().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0]["message"].as_str().unwrap(), "recent");
    }

    // ── deliveries coverage ──

    #[test]
    fn put_delivery_destination_missing_name_errors() {
        let svc = make_service();
        let req = make_request(
            "PutDeliveryDestination",
            json!({"deliveryDestinationType": "S3"}),
        );
        assert!(svc.put_delivery_destination(&req).is_err());
    }

    #[test]
    fn put_delivery_destination_invalid_type_errors() {
        let svc = make_service();
        let req = make_request(
            "PutDeliveryDestination",
            json!({"name": "d1", "deliveryDestinationType": "BOGUS"}),
        );
        assert!(svc.put_delivery_destination(&req).is_err());
    }

    #[test]
    fn put_delivery_destination_invalid_output_format_errors() {
        let svc = make_service();
        let req = make_request(
            "PutDeliveryDestination",
            json!({"name": "d1", "outputFormat": "xml"}),
        );
        assert!(svc.put_delivery_destination(&req).is_err());
    }

    #[test]
    fn get_delivery_destination_unknown_errors() {
        let svc = make_service();
        let req = make_request("GetDeliveryDestination", json!({"name": "ghost"}));
        assert!(svc.get_delivery_destination(&req).is_err());
    }

    #[test]
    fn delete_delivery_destination_unknown_errors() {
        let svc = make_service();
        let req = make_request("DeleteDeliveryDestination", json!({"name": "ghost"}));
        assert!(svc.delete_delivery_destination(&req).is_err());
    }

    #[test]
    fn put_delivery_source_missing_name_errors() {
        let svc = make_service();
        let req = make_request(
            "PutDeliverySource",
            json!({"resourceArn": "arn:aws:logs:us-east-1:123:log-group:g"}),
        );
        assert!(svc.put_delivery_source(&req).is_err());
    }

    #[test]
    fn get_delivery_source_unknown_errors() {
        let svc = make_service();
        let req = make_request("GetDeliverySource", json!({"name": "ghost"}));
        assert!(svc.get_delivery_source(&req).is_err());
    }

    #[test]
    fn delete_delivery_source_unknown_errors() {
        let svc = make_service();
        let req = make_request("DeleteDeliverySource", json!({"name": "ghost"}));
        assert!(svc.delete_delivery_source(&req).is_err());
    }

    #[test]
    fn get_delivery_unknown_errors() {
        let svc = make_service();
        let req = make_request("GetDelivery", json!({"id": "ghost"}));
        assert!(svc.get_delivery(&req).is_err());
    }

    #[test]
    fn delete_delivery_unknown_errors() {
        let svc = make_service();
        let req = make_request("DeleteDelivery", json!({"id": "ghost"}));
        assert!(svc.delete_delivery(&req).is_err());
    }

    #[test]
    fn put_delivery_destination_policy_unknown_errors() {
        let svc = make_service();
        let req = make_request(
            "PutDeliveryDestinationPolicy",
            json!({
                "deliveryDestinationName": "ghost",
                "deliveryDestinationPolicy": "{\"Version\":\"2012-10-17\",\"Statement\":[]}"
            }),
        );
        assert!(svc.put_delivery_destination_policy(&req).is_err());
    }

    #[test]
    fn get_delivery_destination_policy_unknown_errors() {
        let svc = make_service();
        let req = make_request(
            "GetDeliveryDestinationPolicy",
            json!({"deliveryDestinationName": "ghost"}),
        );
        assert!(svc.get_delivery_destination_policy(&req).is_err());
    }

    #[test]
    fn delete_delivery_destination_policy_unknown_errors() {
        let svc = make_service();
        let req = make_request(
            "DeleteDeliveryDestinationPolicy",
            json!({"deliveryDestinationName": "ghost"}),
        );
        assert!(svc.delete_delivery_destination_policy(&req).is_err());
    }

    #[test]
    fn delete_resource_policy_unknown_errors() {
        let svc = make_service();
        let req = make_request("DeleteResourcePolicy", json!({"policyName": "ghost"}));
        assert!(svc.delete_resource_policy(&req).is_err());
    }

    #[test]
    fn delete_account_policy_unknown_errors() {
        let svc = make_service();
        let req = make_request(
            "DeleteAccountPolicy",
            json!({"policyName": "ghost", "policyType": "DATA_PROTECTION_POLICY"}),
        );
        assert!(svc.delete_account_policy(&req).is_err());
    }

    #[test]
    fn get_data_protection_policy_unknown_errors() {
        let svc = make_service();
        let req = make_request(
            "GetDataProtectionPolicy",
            json!({"logGroupIdentifier": "ghost"}),
        );
        assert!(svc.get_data_protection_policy(&req).is_err());
    }

    #[test]
    fn delete_data_protection_policy_unknown_errors() {
        let svc = make_service();
        let req = make_request(
            "DeleteDataProtectionPolicy",
            json!({"logGroupIdentifier": "ghost"}),
        );
        assert!(svc.delete_data_protection_policy(&req).is_err());
    }

    #[test]
    fn list_log_anomaly_detectors_empty_ok() {
        let svc = make_service();
        let req = make_request("ListLogAnomalyDetectors", json!({}));
        let resp = svc.list_log_anomaly_detectors(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert!(body["anomalyDetectors"].is_array());
    }

    #[test]
    fn put_destination_missing_name_errors() {
        let svc = make_service();
        let req = make_request(
            "PutDestination",
            json!({"targetArn": "arn:foo", "roleArn": "arn:bar"}),
        );
        assert!(svc.put_destination(&req).is_err());
    }

    #[test]
    fn delete_destination_unknown_errors() {
        let svc = make_service();
        let req = make_request("DeleteDestination", json!({"destinationName": "ghost"}));
        assert!(svc.delete_destination(&req).is_err());
    }

    #[test]
    fn describe_destinations_empty_ok() {
        let svc = make_service();
        let req = make_request("DescribeDestinations", json!({}));
        let resp = svc.describe_destinations(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        assert!(body["destinations"].is_array());
    }

    // ---- Subscription filter delivers raw gzip to Firehose ----

    #[derive(Default)]
    struct FirehoseRecorder {
        records: parking_lot::Mutex<Vec<(String, Vec<u8>)>>,
    }

    impl fakecloud_core::delivery::FirehoseDelivery for FirehoseRecorder {
        fn put_record(&self, delivery_stream_arn: &str, data: &[u8]) {
            self.records
                .lock()
                .push((delivery_stream_arn.to_string(), data.to_vec()));
        }
    }

    #[test]
    fn subscription_filter_delivers_gzip_payload_to_firehose() {
        use std::io::Read;
        let recorder = std::sync::Arc::new(FirehoseRecorder::default());
        let state = std::sync::Arc::new(parking_lot::RwLock::new(
            fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
        ));
        let bus = fakecloud_core::delivery::DeliveryBus::new().with_firehose(recorder.clone());
        let svc = LogsService::new(state, std::sync::Arc::new(bus));
        create_group(&svc, "sub-fh");
        create_stream(&svc, "sub-fh", "s1");
        let stream_arn = "arn:aws:firehose:us-east-1:123456789012:deliverystream/logs";
        let req = make_request(
            "PutSubscriptionFilter",
            json!({
                "logGroupName": "sub-fh",
                "filterName": "to-firehose",
                "filterPattern": "",
                "destinationArn": stream_arn,
                "roleArn": "arn:aws:iam::123456789012:role/cwl-to-firehose",
            }),
        );
        svc.put_subscription_filter(&req).unwrap();

        put_events(&svc, "sub-fh", "s1", &["hello firehose"]);

        let records = recorder.records.lock();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].0, stream_arn);
        // The record is gzip itself, not base64 text of it.
        assert_eq!(&records[0].1[..2], &[0x1f, 0x8b]);
        let mut decoded = String::new();
        flate2::read::GzDecoder::new(&records[0].1[..])
            .read_to_string(&mut decoded)
            .unwrap();
        let payload: Value = serde_json::from_str(&decoded).unwrap();
        assert_eq!(payload["messageType"], "DATA_MESSAGE");
        assert_eq!(payload["logGroup"], "sub-fh");
        assert_eq!(payload["subscriptionFilters"][0], "to-firehose");
        assert_eq!(payload["logEvents"][0]["message"], "hello firehose");
    }

    // ---- Metric filter publishes data to CloudWatch ----

    #[derive(Default)]
    struct MetricRecorder {
        calls: parking_lot::Mutex<Vec<(String, String, f64, i64)>>,
    }

    impl fakecloud_core::delivery::CloudwatchDelivery for MetricRecorder {
        fn put_metric(
            &self,
            _account_id: &str,
            _region: &str,
            namespace: &str,
            metric_name: &str,
            value: f64,
            _unit: Option<&str>,
            _dimensions: std::collections::BTreeMap<String, String>,
            timestamp_ms: i64,
        ) {
            self.calls.lock().push((
                namespace.to_string(),
                metric_name.to_string(),
                value,
                timestamp_ms,
            ));
        }
    }

    fn make_service_with_metrics(recorder: std::sync::Arc<MetricRecorder>) -> LogsService {
        use fakecloud_core::delivery::DeliveryBus;
        let state = std::sync::Arc::new(parking_lot::RwLock::new(
            fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
        ));
        let bus = DeliveryBus::new().with_cloudwatch_metrics(recorder);
        LogsService::new(state, std::sync::Arc::new(bus))
    }

    fn put_metric_filter(
        svc: &LogsService,
        group: &str,
        name: &str,
        pattern: &str,
        namespace: &str,
        metric: &str,
        value: &str,
    ) {
        let req = make_request(
            "PutMetricFilter",
            json!({
                "filterName": name,
                "filterPattern": pattern,
                "logGroupName": group,
                "metricTransformations": [
                    {
                        "metricName": metric,
                        "metricNamespace": namespace,
                        "metricValue": value,
                    }
                ],
            }),
        );
        svc.put_metric_filter(&req).unwrap();
    }

    #[test]
    fn put_log_events_publishes_metric_for_matching_filter() {
        let recorder = std::sync::Arc::new(MetricRecorder::default());
        let svc = make_service_with_metrics(recorder.clone());
        create_group(&svc, "mf-publish");
        create_stream(&svc, "mf-publish", "s1");
        put_metric_filter(
            &svc,
            "mf-publish",
            "errors-filter",
            "ERROR",
            "MyApp",
            "ErrorCount",
            "1",
        );

        put_events(&svc, "mf-publish", "s1", &["ERROR: timeout"]);

        let calls = recorder.calls.lock();
        assert_eq!(calls.len(), 1, "expected one metric data point");
        assert_eq!(calls[0].0, "MyApp");
        assert_eq!(calls[0].1, "ErrorCount");
        assert_eq!(calls[0].2, 1.0);
    }

    #[test]
    fn put_log_events_skips_metric_when_pattern_does_not_match() {
        let recorder = std::sync::Arc::new(MetricRecorder::default());
        let svc = make_service_with_metrics(recorder.clone());
        create_group(&svc, "mf-skip");
        create_stream(&svc, "mf-skip", "s1");
        put_metric_filter(
            &svc,
            "mf-skip",
            "errors-filter",
            "ERROR",
            "MyApp",
            "ErrorCount",
            "1",
        );

        put_events(&svc, "mf-skip", "s1", &["INFO: ok"]);

        assert!(
            recorder.calls.lock().is_empty(),
            "non-matching event must not publish a metric"
        );
    }

    #[test]
    fn put_log_events_extracts_metric_value_from_json_path() {
        let recorder = std::sync::Arc::new(MetricRecorder::default());
        let svc = make_service_with_metrics(recorder.clone());
        create_group(&svc, "mf-json");
        create_stream(&svc, "mf-json", "s1");
        put_metric_filter(
            &svc,
            "mf-json",
            "bytes-filter",
            "{ $.bytes > 0 }",
            "MyApp",
            "BytesProcessed",
            "$.bytes",
        );

        put_events(&svc, "mf-json", "s1", &[r#"{"bytes": 2048}"#]);

        let calls = recorder.calls.lock();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].2, 2048.0);
    }

    #[test]
    fn get_query_results_drops_events_older_than_retention() {
        let svc = make_service();
        create_group(&svc, "ret-q");
        create_stream(&svc, "ret-q", "s");
        let now = chrono::Utc::now().timestamp_millis();
        put_events_at(&svc, "ret-q", "s", &["stale"], now - 12 * 86_400_000);
        put_events(&svc, "ret-q", "s", &["recent"]);
        put_retention(&svc, "ret-q", 1);

        let req = make_request(
            "StartQuery",
            json!({
                "logGroupName": "ret-q",
                "queryString": "fields @message",
                "startTime": (now / 1000) - 30 * 86_400,
                "endTime": now / 1000,
            }),
        );
        let resp = svc.start_query(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let qid = body["queryId"].as_str().unwrap().to_string();

        let req = make_request("GetQueryResults", json!({"queryId": qid}));
        let resp = svc.get_query_results(&req).unwrap();
        let body: Value = serde_json::from_slice(resp.body.expect_bytes()).unwrap();
        let scanned = body["statistics"]["recordsScanned"].as_f64().unwrap();
        assert_eq!(scanned, 1.0, "retention should hide the 12-day-old event");
    }

    #[test]
    fn china_region_log_arns_use_the_aws_cn_partition() {
        let svc = make_service();
        let in_china = |action: &str, body: Value| fakecloud_core::service::AwsRequest {
            region: "cn-north-1".to_string(),
            ..make_request(action, body)
        };
        svc.create_log_group(&in_china(
            "CreateLogGroup",
            json!({ "logGroupName": "cn-g" }),
        ))
        .unwrap();
        svc.create_log_stream(&in_china(
            "CreateLogStream",
            json!({ "logGroupName": "cn-g", "logStreamName": "s1" }),
        ))
        .unwrap();
        let groups: Value = serde_json::from_slice(
            svc.describe_log_groups(&in_china(
                "DescribeLogGroups",
                json!({ "logGroupNamePrefix": "cn-g" }),
            ))
            .unwrap()
            .body
            .expect_bytes(),
        )
        .unwrap();
        assert_eq!(
            groups["logGroups"][0]["arn"],
            "arn:aws-cn:logs:cn-north-1:123456789012:log-group:cn-g:*"
        );

        let streams: Value = serde_json::from_slice(
            svc.describe_log_streams(&in_china(
                "DescribeLogStreams",
                json!({ "logGroupIdentifier": "arn:aws-cn:logs:cn-north-1:123456789012:log-group:cn-g" }),
            ))
            .unwrap()
            .body
            .expect_bytes(),
        )
        .unwrap();
        assert_eq!(
            streams["logStreams"][0]["arn"],
            "arn:aws-cn:logs:cn-north-1:123456789012:log-group:cn-g:log-stream:s1"
        );

        let source: Value = serde_json::from_slice(
            svc.put_delivery_source(&in_china(
                "PutDeliverySource",
                json!({
                    "name": "cn-src",
                    "resourceArn": "arn:aws-cn:bedrock:cn-north-1:123456789012:knowledge-base/kb",
                    "logType": "APPLICATION_LOGS"
                }),
            ))
            .unwrap()
            .body
            .expect_bytes(),
        )
        .unwrap();
        assert_eq!(
            source["deliverySource"]["arn"],
            "arn:aws-cn:logs:cn-north-1:123456789012:delivery-source:cn-src"
        );
    }

    // ---- Subscription filter delivery payloads ----

    const SUB_FIREHOSE_ARN: &str = "arn:aws:firehose:us-east-1:123456789012:deliverystream/sub";
    const SUB_KINESIS_ARN: &str = "arn:aws:kinesis:us-east-1:123456789012:stream/sub";
    const SUB_LAMBDA_ARN: &str = "arn:aws:lambda:us-east-1:123456789012:function:sub";

    /// Records exactly what each subscription destination is handed.
    #[derive(Default)]
    struct SubscriptionRecorder {
        firehose: parking_lot::Mutex<Vec<(String, Vec<u8>)>>,
        kinesis: parking_lot::Mutex<Vec<(String, String)>>,
        lambda: parking_lot::Mutex<Vec<(String, String)>>,
    }

    impl fakecloud_core::delivery::FirehoseDelivery for SubscriptionRecorder {
        fn put_record(&self, delivery_stream_arn: &str, data: &[u8]) {
            self.firehose
                .lock()
                .push((delivery_stream_arn.to_string(), data.to_vec()));
        }
    }

    impl fakecloud_core::delivery::KinesisDelivery for SubscriptionRecorder {
        fn put_record(&self, stream_arn: &str, data: &str, _partition_key: &str) {
            self.kinesis
                .lock()
                .push((stream_arn.to_string(), data.to_string()));
        }
    }

    impl fakecloud_core::delivery::LambdaDelivery for SubscriptionRecorder {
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
            Box::pin(async { Err("subscriptions invoke asynchronously".to_string()) })
        }

        fn invoke_lambda_async(&self, function_arn: &str, payload: &str) -> Result<(), String> {
            self.lambda
                .lock()
                .push((function_arn.to_string(), payload.to_string()));
            Ok(())
        }
    }

    fn make_service_with_subscriptions(
        recorder: &std::sync::Arc<SubscriptionRecorder>,
    ) -> LogsService {
        use fakecloud_core::delivery::DeliveryBus;
        let state = std::sync::Arc::new(parking_lot::RwLock::new(
            fakecloud_core::multi_account::MultiAccountState::new("123456789012", "us-east-1", ""),
        ));
        let bus = DeliveryBus::new()
            .with_firehose(recorder.clone())
            .with_kinesis(recorder.clone())
            .with_lambda(recorder.clone());
        LogsService::new(state, std::sync::Arc::new(bus))
    }

    fn subscribe(svc: &LogsService, group: &str, filter: &str, destination: &str) {
        let req = make_request(
            "PutSubscriptionFilter",
            json!({
                "logGroupName": group,
                "filterName": filter,
                "filterPattern": "",
                "destinationArn": destination,
            }),
        );
        svc.put_subscription_filter(&req).unwrap();
    }

    /// Decode exactly one GZIP member (no base64 layer) into its JSON envelope.
    fn gunzip_one_envelope(raw: &[u8]) -> Value {
        use std::io::Read;
        assert!(
            raw.starts_with(&[0x1f, 0x8b, 0x08]),
            "expected raw GZIP bytes, got {:?}",
            &raw[..raw.len().min(8)]
        );
        let mut decoder = flate2::bufread::GzDecoder::new(raw);
        let mut json = Vec::new();
        decoder.read_to_end(&mut json).unwrap();
        assert!(
            decoder.into_inner().is_empty(),
            "expected exactly one GZIP member"
        );
        serde_json::from_slice(&json).unwrap()
    }

    fn assert_data_message(envelope: &Value, group: &str, filter: &str, messages: &[&str]) {
        assert_eq!(envelope["messageType"], "DATA_MESSAGE");
        assert_eq!(envelope["owner"], "123456789012");
        assert_eq!(envelope["logGroup"], group);
        assert_eq!(envelope["logStream"], "s1");
        assert_eq!(envelope["subscriptionFilters"], json!([filter]));
        let got: Vec<&str> = envelope["logEvents"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["message"].as_str().unwrap())
            .collect();
        assert_eq!(got, messages);
    }

    // AWS: "Data sent from CloudWatch Logs to Amazon Data Firehose is already
    // compressed with gzip", and an UNCOMPRESSED stream's S3 object is read
    // with `zcat`. Each delivery is one record of raw GZIP bytes, so a
    // buffered object of several deliveries is concatenated GZIP members.
    #[test]
    fn subscription_firehose_records_are_raw_gzip_members() {
        use std::io::Read;
        let recorder = std::sync::Arc::new(SubscriptionRecorder::default());
        let svc = make_service_with_subscriptions(&recorder);
        create_group(&svc, "sub-fh");
        create_stream(&svc, "sub-fh", "s1");
        subscribe(&svc, "sub-fh", "to-firehose", SUB_FIREHOSE_ARN);

        put_events(&svc, "sub-fh", "s1", &["first", "second"]);
        put_events(&svc, "sub-fh", "s1", &["third"]);

        let records = recorder.firehose.lock().clone();
        assert_eq!(records.len(), 2, "one Firehose record per delivery");
        assert!(records.iter().all(|(arn, _)| arn == SUB_FIREHOSE_ARN));
        assert_data_message(
            &gunzip_one_envelope(&records[0].1),
            "sub-fh",
            "to-firehose",
            &["first", "second"],
        );
        assert_data_message(
            &gunzip_one_envelope(&records[1].1),
            "sub-fh",
            "to-firehose",
            &["third"],
        );

        // Byte-for-byte concatenation (what Firehose buffering writes) is
        // readable with a standard multi-member GZIP reader.
        let object = [records[0].1.clone(), records[1].1.clone()].concat();
        let mut text = Vec::new();
        flate2::read::MultiGzDecoder::new(&object[..])
            .read_to_end(&mut text)
            .unwrap();
        let envelopes: Vec<Value> = serde_json::Deserializer::from_slice(&text)
            .into_iter::<Value>()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(envelopes.len(), 2);
        assert_data_message(&envelopes[1], "sub-fh", "to-firehose", &["third"]);
    }

    // The Kinesis record's Data is the GZIP bytes themselves; base64 only
    // appears in the GetRecords JSON wire encoding, which SDKs decode. The
    // `KinesisDelivery` handoff carries binary data as base64 text that the
    // Kinesis side decodes before storing, so exactly one base64 layer may
    // sit on top of the raw GZIP member.
    #[test]
    fn subscription_kinesis_record_data_is_raw_gzip() {
        use base64::Engine;
        let recorder = std::sync::Arc::new(SubscriptionRecorder::default());
        let svc = make_service_with_subscriptions(&recorder);
        create_group(&svc, "sub-kds");
        create_stream(&svc, "sub-kds", "s1");
        subscribe(&svc, "sub-kds", "to-kinesis", SUB_KINESIS_ARN);

        put_events(&svc, "sub-kds", "s1", &["kinesis event"]);

        let records = recorder.kinesis.lock().clone();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].0, SUB_KINESIS_ARN);
        let stored = base64::engine::general_purpose::STANDARD
            .decode(&records[0].1)
            .expect("KinesisDelivery handoff is base64 transport");
        assert_data_message(
            &gunzip_one_envelope(&stored),
            "sub-kds",
            "to-kinesis",
            &["kinesis event"],
        );
    }

    // Lambda is the one destination AWS documents as base64 text:
    // `{"awslogs": {"data": "BASE64ENCODED_GZIP_COMPRESSED_DATA"}}`.
    #[tokio::test]
    async fn subscription_lambda_event_keeps_base64_awslogs_data() {
        use base64::Engine;
        let recorder = std::sync::Arc::new(SubscriptionRecorder::default());
        let svc = make_service_with_subscriptions(&recorder);
        create_group(&svc, "sub-fn");
        create_stream(&svc, "sub-fn", "s1");
        subscribe(&svc, "sub-fn", "to-lambda", SUB_LAMBDA_ARN);

        put_events(&svc, "sub-fn", "s1", &["lambda event"]);

        // The invocation is spawned; wait (bounded) for it to be handed over.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while recorder.lambda.lock().is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("Lambda subscription invocation within 5s");
        let invocations = recorder.lambda.lock().clone();
        assert_eq!(invocations.len(), 1);
        assert_eq!(invocations[0].0, SUB_LAMBDA_ARN);
        let event: Value = serde_json::from_str(&invocations[0].1).unwrap();
        assert_eq!(event.as_object().unwrap().len(), 1);
        assert_eq!(event["awslogs"].as_object().unwrap().len(), 1);
        let data = event["awslogs"]["data"].as_str().expect("base64 string");
        let compressed = base64::engine::general_purpose::STANDARD
            .decode(data)
            .unwrap();
        assert_data_message(
            &gunzip_one_envelope(&compressed),
            "sub-fn",
            "to-lambda",
            &["lambda event"],
        );
    }
}
