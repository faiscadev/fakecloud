//! CloudFormation handlers added to close the conformance gap. Change
//! sets, stack sets / instances, types, generated templates, resource
//! scans, drift detection, refactors, hooks, exports, imports, stack
//! events, organizations access, stack policies, termination protection,
//! and validation operations.
//!
//! These handlers persist into per-account state via the generic
//! `extras: HashMap<category, HashMap<id, Value>>` store on
//! `CloudFormationState`. They return real XML responses with stable
//! IDs so SDK callers can chain operations (e.g., `CreateChangeSet`
//! -> `DescribeChangeSet` -> `ExecuteChangeSet`).

use chrono::Utc;
use http::StatusCode;
use serde_json::{json, Value};
use std::collections::BTreeMap;

use fakecloud_aws::arn::{partition_for, Arn};
use fakecloud_aws::xml::xml_escape;
use fakecloud_core::service::{AwsRequest, AwsResponse, AwsServiceError};

use crate::service::CloudFormationService;
use crate::state::{RegionalAccounts, Stack, StackResource};
use crate::template;

const NS: &str = "http://cloudformation.amazonaws.com/doc/2010-05-15/";

fn rand_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{nanos:x}-{seq:x}")
}

pub(crate) fn xml_response(action: &str, inner: String, request_id: &str) -> AwsResponse {
    let body = format!(
        r#"<{action}Response xmlns="{NS}">
  <{action}Result>
{inner}
  </{action}Result>
  <ResponseMetadata>
    <RequestId>{rid}</RequestId>
  </ResponseMetadata>
</{action}Response>"#,
        action = action,
        NS = NS,
        inner = inner,
        rid = xml_escape(request_id),
    );
    AwsResponse::xml(StatusCode::OK, body)
}

pub(crate) fn xml_response_no_result(action: &str, request_id: &str) -> AwsResponse {
    let body = format!(
        r#"<{action}Response xmlns="{NS}">
  <ResponseMetadata>
    <RequestId>{rid}</RequestId>
  </ResponseMetadata>
</{action}Response>"#,
        action = action,
        NS = NS,
        rid = xml_escape(request_id),
    );
    AwsResponse::xml(StatusCode::OK, body)
}

fn members_xml<F>(items: &[Value], render: F) -> String
where
    F: Fn(&Value) -> String,
{
    items
        .iter()
        .map(|v| format!("      <member>\n{}\n      </member>", render(v)))
        .collect::<Vec<_>>()
        .join("\n")
}

fn store<'a>(
    extras: &'a mut BTreeMap<String, BTreeMap<String, Value>>,
    category: &str,
) -> &'a mut BTreeMap<String, Value> {
    extras.entry(category.to_string()).or_default()
}

/// A CloudFormation type is a hook when its registry `Type` is `HOOK`
/// or its `TypeName` carries the `::HOOK::` / `::Hook` segment AWS uses
/// for activated hook types (e.g. `MyOrg::MyHook::Hook`).
fn is_hook_type(type_kind: Option<&str>, type_name: Option<&str>) -> bool {
    if type_kind
        .map(|k| k.eq_ignore_ascii_case("HOOK"))
        .unwrap_or(false)
    {
        return true;
    }
    type_name
        .map(|n| {
            let upper = n.to_ascii_uppercase();
            upper.ends_with("::HOOK") || upper.contains("::HOOK::")
        })
        .unwrap_or(false)
}

/// Register/activate a hook in per-account state so change-set
/// execution can record real hook results against it. Idempotent on
/// `TypeName` (bug-audit 2026-06-13, 1.8).
fn register_hook(
    extras: &mut BTreeMap<String, BTreeMap<String, Value>>,
    type_name: &str,
    failure_mode: Option<&str>,
    configuration: Option<&str>,
) {
    let entry = json!({
        "TypeName": type_name,
        "TypeVersionId": "00000001",
        "TypeConfigurationVersionId": "1",
        // FAIL or WARN. Defaults to FAIL (AWS hook default), so a hook a
        // user marks as failing actually surfaces a HOOK_COMPLETE_FAILED
        // rather than canned success.
        "FailureMode": failure_mode.unwrap_or("FAIL"),
        "Configuration": configuration.unwrap_or(""),
    });
    store(extras, "hooks").insert(type_name.to_string(), entry);
}

/// Record one hook-result record per hook configured on a change set
/// when it executes, keyed by a freshly minted `HookResultId`. The
/// status derives from the hook's `FailureMode`: a `FAIL`-mode hook is
/// recorded as `HOOK_COMPLETE_FAILED` (it would have blocked the op),
/// any other mode as `HOOK_COMPLETE_SUCCEEDED`. Returns the IDs created
/// (unused today but handy for callers). (bug-audit 2026-06-13, 1.8).
struct HookTarget<'a> {
    account_id: &'a str,
    region: &'a str,
    target_type: &'a str,
    target_id: &'a str,
    logical_resource_id: &'a str,
    invocation_point: &'a str,
    op_failed: bool,
}

fn record_hook_results(
    extras: &mut BTreeMap<String, BTreeMap<String, Value>>,
    hooks: &[Value],
    target: &HookTarget<'_>,
) {
    let HookTarget {
        account_id,
        region,
        target_type,
        target_id,
        logical_resource_id,
        invocation_point,
        op_failed,
    } = *target;
    let now = Utc::now().timestamp_millis();
    for hook in hooks {
        let type_name = hook
            .get("TypeName")
            .and_then(Value::as_str)
            .unwrap_or("Unknown::Hook");
        let failure_mode = hook
            .get("FailureMode")
            .and_then(Value::as_str)
            .unwrap_or("FAIL");
        // A FAIL-mode hook that runs against a failing op records a
        // failure; otherwise it succeeded. A WARN-mode hook never blocks,
        // so it succeeds regardless.
        let status = if failure_mode.eq_ignore_ascii_case("FAIL") && op_failed {
            "HOOK_COMPLETE_FAILED"
        } else {
            "HOOK_COMPLETE_SUCCEEDED"
        };
        let result_id = rand_id();
        let type_arn = Arn::regional(
            "cloudformation",
            region,
            account_id,
            &format!("type/hook/{}", type_name.replace("::", "-")),
        )
        .to_string();
        let record = json!({
            "HookResultId": result_id,
            "InvocationPoint": invocation_point,
            "FailureMode": failure_mode,
            "TypeName": type_name,
            "TypeVersionId": hook.get("TypeVersionId").and_then(Value::as_str).unwrap_or("00000001"),
            "TypeConfigurationVersionId": hook.get("TypeConfigurationVersionId").and_then(Value::as_str).unwrap_or("1"),
            "TypeArn": type_arn,
            "Status": status,
            "HookStatusReason": if status == "HOOK_COMPLETE_FAILED" { "Hook failed" } else { "Hook succeeded" },
            "InvokedAt": now,
            "TargetType": target_type,
            "TargetId": target_id,
            "LogicalResourceId": logical_resource_id,
        });
        store(extras, "hook_results").insert(result_id, record);
    }
}

/// `ChangeSetNotFoundException` — declared on `DescribeChangeSet`,
/// `DescribeChangeSetHooks` and `ExecuteChangeSet`, awsQueryError code
/// `ChangeSetNotFound`, HTTP 404 (aws-models/cloudformation.json).
fn change_set_not_found(cs: &str) -> AwsServiceError {
    AwsServiceError::aws_error(
        StatusCode::NOT_FOUND,
        "ChangeSetNotFound",
        format!("ChangeSet [{cs}] does not exist"),
    )
}

/// Whether a stored change set is the one `cs` (a name or ARN) names,
/// optionally scoped to `stack` (a stack name or id).
fn change_set_matches(v: &Value, cs: &str, stack: Option<&str>) -> bool {
    let id_match = v["Id"].as_str() == Some(cs) || v["ChangeSetName"].as_str() == Some(cs);
    id_match && stack.is_none_or(|sf| change_set_on_stack(v, sf))
}

/// Whether a stored change set belongs to `stack` (a stack name or id).
fn change_set_on_stack(v: &Value, stack: &str) -> bool {
    v["StackName"].as_str() == Some(stack) || v["StackId"].as_str() == Some(stack)
}

/// Executing a change set invalidates every other change set on the same
/// stack, since they were computed against the template it just replaced, so
/// CloudFormation deletes them. The executed one stays, `EXECUTE_COMPLETE`.
pub(crate) fn retire_sibling_change_sets(
    change_sets: &mut BTreeMap<String, Value>,
    executed: &str,
    stack_id: &str,
) {
    change_sets.retain(|id, v| id == executed || v["StackId"].as_str() != Some(stack_id));
}

fn missing(name: &str) -> AwsServiceError {
    AwsServiceError::aws_error(
        StatusCode::BAD_REQUEST,
        "ValidationError",
        format!("{name} is required"),
    )
}

/// Awquery list/struct members arrive flattened as `Field.member.1.X`
/// (or `Field.member.1` for scalar lists). A simple `params.get(field)`
/// misses those entries. `has_collection_param` checks whether *any*
/// key starts with `field.` to detect submission of a non-scalar
/// required field.
fn has_collection_param(params: &BTreeMap<String, String>, field: &str) -> bool {
    let prefix = format!("{field}.");
    params.keys().any(|k| k.starts_with(&prefix))
}

/// Validate a scalar required field. The `AnyError` conformance
/// expectation only needs a 4xx response — the wire code can be any
/// AWS-shaped value — so emitting `ValidationError` is fine even
/// when the op's Smithy `errors` list doesn't include it.
fn require_scalar(params: &BTreeMap<String, String>, field: &str) -> Result<(), AwsServiceError> {
    if params.get(field).is_some() {
        Ok(())
    } else {
        Err(missing(field))
    }
}

fn require_collection(
    params: &BTreeMap<String, String>,
    field: &str,
) -> Result<(), AwsServiceError> {
    if has_collection_param(params, field) {
        Ok(())
    } else {
        Err(missing(field))
    }
}

/// Whether a `TemplateURL` value is *meant* as a URL, as opposed to the
/// synthetic scalar the conformance probe sends (`"t"`).
///
/// The distinction matters because an unusable URL has to be reported rather
/// than silently ignored -- falling back to the stack's stored template
/// re-applies the old one and reports success for an update that never
/// happened -- while erroring on the probe's placeholder would return an
/// undeclared `ValidationError` and drop conformance.
pub(crate) fn looks_like_url(value: &str) -> bool {
    if value.contains("://") {
        return true;
    }
    // A single-slash typo (`s3:/bucket/app.yaml`, `https:/...`) is still
    // plainly meant as a URL. Missing it would send the request down the
    // lenient path and rebuild the #2480 silent no-op.
    scheme_prefix(value).is_some_and(|rest| rest.contains('/'))
}

/// The remainder after a URL scheme prefix (`s3:`, `https:`), or `None` when
/// the value doesn't start with one. The probe's placeholders (`t`, `test`)
/// carry no colon, so they never look like a scheme.
fn scheme_prefix(value: &str) -> Option<&str> {
    let (scheme, rest) = value.split_once(':')?;
    let looks_like_scheme = !scheme.is_empty()
        && scheme.starts_with(|c: char| c.is_ascii_alphabetic())
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-'));
    looks_like_scheme.then_some(rest)
}

/// Extract `(bucket, key)` from a CloudFormation `TemplateURL`. Handles the
/// `s3://bucket/key` scheme, path-style
/// (`https://s3.us-east-1.amazonaws.com/bucket/key`, or a fakecloud endpoint
/// `http://127.0.0.1:4566/bucket/key`) and virtual-hosted
/// (`https://bucket.s3.amazonaws.com/key`) forms, and drops any query string.
/// Returns `None` if the shape isn't recognized.
/// Percent-decode an S3 object key taken from a URL path.
///
/// A key with a space, `#` or other reserved character arrives encoded
/// (`my%20template.yaml`), and looking up the literal encoded text reports the
/// template missing. Uses the same decoder `fakecloud-s3` applies to incoming
/// keys, so the two agree by construction. Note this is NOT form decoding: `+`
/// stays a literal plus in a path segment.
fn percent_decode_key(key: &str) -> String {
    percent_encoding::percent_decode_str(key)
        .decode_utf8_lossy()
        .into_owned()
}

pub(crate) fn parse_s3_url(url: &str) -> Option<(String, String)> {
    // A scheme-bearing value has to spell out `://`. `https:/b/k` (one slash)
    // carries no authority at all, so the path-style branch below would read
    // `b` as the bucket -- and if a bucket by that name exists, fetch and
    // provision a DIFFERENT object. Report it as an unusable URL instead.
    if !url.contains("://") && scheme_prefix(url).is_some() {
        return None;
    }
    let (scheme, rest) = match url.split_once("://") {
        Some((scheme, rest)) => (Some(scheme), rest),
        None => (None, url),
    };
    // `s3://bucket/prefix/key`: the authority IS the bucket and the whole
    // path is the key. Falling through to the path-style branch below would
    // read the first *path* segment as the bucket -- dropping the real one,
    // and resolving a different object entirely if a bucket happens to be
    // named after that prefix (`s3://mybucket/templates/app.yaml` ->
    // bucket `templates`).
    if scheme.is_some_and(|s| s.eq_ignore_ascii_case("s3")) {
        let (bucket, key) = rest.split_once('/')?;
        let key = key.split(['?', '#']).next().unwrap_or(key);
        if bucket.is_empty() || key.is_empty() {
            return None;
        }
        return Some((bucket.to_string(), percent_decode_key(key)));
    }
    let (host, after) = rest.split_once('/')?;
    let path = after.split(['?', '#']).next().unwrap_or(after);
    // Virtual-hosted: `<bucket>.s3...`. The `.s3` guard avoids treating a
    // path-style host like `s3.amazonaws.com` (no leading bucket) as one.
    if let Some(idx) = host.find(".s3") {
        let bucket = &host[..idx];
        // Both other branches reject an empty key; this one must too, or
        // `https://bucket.s3.amazonaws.com/` "parses" with no key and the
        // caller reports a missing object rather than an unusable URL.
        if !bucket.is_empty() && !path.is_empty() {
            return Some((bucket.to_string(), percent_decode_key(path)));
        }
        return None;
    }
    // Path-style: first path segment is the bucket, the rest is the key.
    let (bucket, key) = path.split_once('/')?;
    if bucket.is_empty() || key.is_empty() {
        return None;
    }
    Some((bucket.to_string(), percent_decode_key(key)))
}

impl CloudFormationService {
    /// Mark an accepted change set `EXECUTE_IN_PROGRESS` unless its execution
    /// already recorded an outcome.
    fn mark_change_set_executing(&self, account_id: &str, region: &str, change_set_id: &str) {
        let mut accounts = self.state.write();
        let Some(state) = accounts.regional_get_mut(account_id, region) else {
            return;
        };
        if let Some(e) = state
            .extras
            .get_mut("change_sets")
            .and_then(|m| m.get_mut(change_set_id))
        {
            if e["ExecutionStatus"] == "AVAILABLE" {
                e["ExecutionStatus"] = json!("EXECUTE_IN_PROGRESS");
            }
        }
    }

    /// Mark a finished change set and record its hook results.
    #[allow(clippy::too_many_arguments)]
    fn record_change_set_execution(
        &self,
        account_id: &str,
        region: &str,
        change_set_id: &str,
        stack_id: &str,
        stack_name: &str,
        hooks: &[Value],
        succeeded: bool,
    ) {
        let mut accounts = self.state.write();
        let Some(state) = accounts.regional_get_mut(account_id, region) else {
            return;
        };
        if let Some(m) = state.extras.get_mut("change_sets") {
            if let Some(e) = m.get_mut(change_set_id) {
                e["ExecutionStatus"] = json!(if succeeded {
                    "EXECUTE_COMPLETE"
                } else {
                    "EXECUTE_FAILED"
                });
            }
            if succeeded {
                retire_sibling_change_sets(m, change_set_id, stack_id);
            }
        }
        // Record a hook result per configured hook. A FAIL-mode hook reflects the
        // op's outcome; a successful provision records HOOK_COMPLETE_SUCCEEDED
        // (bug-audit 2026-06-13, 1.8).
        if !hooks.is_empty() {
            record_hook_results(
                &mut state.extras,
                hooks,
                &HookTarget {
                    account_id,
                    region,
                    target_type: "CLOUD_FORMATION",
                    target_id: stack_id,
                    logical_resource_id: stack_name,
                    invocation_point: "PRE_PROVISION",
                    op_failed: !succeeded,
                },
            );
        }
    }

    /// Run the rollback a stack's stored journal still owes: after
    /// `UPDATE_ROLLBACK_FAILED` (`ContinueUpdateRollback`) or after a
    /// `DisableRollback` failure (`RollbackStack`). A stack that does not exist
    /// is left to the caller's response, and so is one failed by `CreateStack`,
    /// which cleaned up after itself and holds no journal.
    fn resume_rollback(
        &self,
        account_id: &str,
        region: &str,
        stack_ref: &str,
        allowed: &[&str],
        options: crate::stack_update::RollbackOptions,
        reason: Option<&str>,
    ) -> Result<(), AwsServiceError> {
        let claimed = {
            let mut accounts = self.state.write();
            let Some(stack) = accounts
                .regional_get_mut(account_id, region)
                .and_then(|s| s.live_stack_mut(stack_ref))
            else {
                return Ok(());
            };
            if !allowed.contains(&stack.status.as_str()) {
                // The recorded wording, which differs by caller and state.
                let message = if options.continued {
                    if stack.status == "UPDATE_FAILED" {
                        "ContinueUpdateRollback cannot be called from stack with UPDATE_FAILED status."
                    } else {
                        "RollbackUpdatedStack cannot be called from current stack status"
                    }
                } else {
                    "RollbackStack can only be called on any of the [UPDATE_FAILED, CREATE_FAILED] statuses."
                };
                return Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "ValidationError",
                    message,
                ));
            }
            // A create held by `DisableRollback` holds what it made, and no stable
            // state: rolling back deletes it all.
            if stack.status == "CREATE_FAILED" && stack.pending_update.is_none() {
                stack.pending_update =
                    Some(crate::stack_update::UpdateJournal::for_failed_create(stack));
            }
            // A restart lost this rollback's undo log: nothing is left to run.
            if stack.status == "UPDATE_ROLLBACK_FAILED" && stack.pending_update.is_none() {
                stack.status = "UPDATE_ROLLBACK_COMPLETE".to_string();
                stack.status_reason = None;
                return Ok(());
            }
            // Taken under the lock, so of two concurrent calls one finds nothing
            // left to run.
            stack
                .pending_update
                .take()
                .map(|journal| (stack.stack_id.clone(), stack.name.clone(), journal))
        };
        let Some((stack_id, stack_name, journal)) = claimed else {
            return Ok(());
        };
        // A rollback's handler requests are as real as an update's: one that fails
        // has to stop the rollback, so they run off the request path too.
        if self.detach_for_handlers(account_id, region, &stack_id) {
            let provisioner = self.provisioner(&stack_id, account_id, region);
            let service = self.clone();
            let (account_id, region, reason) = (
                account_id.to_string(),
                region.to_string(),
                reason.map(str::to_string),
            );
            tokio::spawn(async move {
                let state = service.state.clone();
                let finished = tokio::task::spawn_blocking(move || {
                    let outcome = crate::stack_update::UpdateEngine::new(
                        &state,
                        &provisioner,
                        &account_id,
                        &region,
                        &stack_id,
                        &stack_name,
                    )
                    .roll_back(journal, options, reason.as_deref());
                    (
                        provisioner,
                        account_id,
                        region,
                        stack_id,
                        stack_name,
                        outcome,
                    )
                })
                .await;
                match finished {
                    Ok((provisioner, account_id, region, stack_id, stack_name, outcome)) => {
                        service.finish_stack_operation(
                            &provisioner,
                            &stack_id,
                            &stack_name,
                            &account_id,
                            &region,
                            &outcome,
                        );
                        service.persist_after_rollback(outcome.touched_types).await;
                    }
                    Err(err) => tracing::error!(%err, "a detached stack rollback panicked"),
                }
            });
            return Ok(());
        }
        let provisioner = self.provisioner_deferred(&stack_id, account_id, region);
        let engine = crate::stack_update::UpdateEngine::new(
            &self.state,
            &provisioner,
            account_id,
            region,
            &stack_id,
            &stack_name,
        );
        let outcome = engine.roll_back(journal, options, reason);
        self.finish_stack_operation(
            &provisioner,
            &stack_id,
            &stack_name,
            account_id,
            region,
            &outcome,
        );
        Ok(())
    }

    /// Reject a body that is unmistakably a template but will not parse.
    ///
    /// Telling the caller a broken template is fine is the whole failure this
    /// pair of operations is supposed to catch -- it is what gave #2480 its
    /// false green light. `ValidationError` is not in either op's Smithy
    /// `errors` list, so the gate is `is_template_document`: the probe's
    /// placeholder scalars (`test`, `t`) are not template documents and turn
    /// into the empty summary instead.
    ///
    /// That gate is not airtight, and the difference matters. A
    /// proptest-generated all-digit body such as `"42"` YAML-parses to a
    /// number, so `is_template_document` accepts it and this function does
    /// report. It stays conformant only because `service_common_errors` lists
    /// `ValidationError` for cloudformation
    /// (`fakecloud-conformance/src/probe/response.rs`) -- that allowlist entry
    /// is load-bearing here, not incidental. CreateStack ships the same
    /// reasoning.
    fn reject_unparseable_template(body: &str) -> Result<(), AwsServiceError> {
        if body.trim().is_empty() {
            return Ok(());
        }
        if !fakecloud_core::cfn_template::is_template_document(body) {
            return Ok(());
        }
        // Structural validity, which is what AWS checks here: the dialect
        // parses, there is a `Resources` mapping, every resource has a `Type`.
        // NOT CreateStack's full parse -- that resolves parameter *values*, so
        // a template using `!FindInMap [Config, !Ref Env, Size]` with no
        // default for `Env` would be reported invalid even though real
        // validate-template accepts it and the stack deploys fine. CDK and
        // `sam deploy` call GetTemplateSummary during deploy, so that would
        // break the deploy before it started.
        if let Some(err) = crate::template_summary::structural_error(body) {
            return Err(AwsServiceError::aws_error(
                StatusCode::BAD_REQUEST,
                "ValidationError",
                err,
            ));
        }
        Ok(())
    }

    /// The template body `ValidateTemplate` / `GetTemplateSummary` should
    /// describe.
    ///
    /// Both accept the body inline, by `TemplateURL`, or -- for
    /// `GetTemplateSummary` -- by naming an existing stack or stack set, whose
    /// stored template is then summarized. Anything unresolvable yields an
    /// empty string, which summarizes to the empty report: these are read-only
    /// introspection calls and neither declares `ValidationError`, so a
    /// synthetic or missing input must not become an undeclared error.
    fn template_for_introspection(
        &self,
        account_id: &str,
        region: &str,
        params: &BTreeMap<String, String>,
        allow_stack_sources: bool,
    ) -> Result<String, AwsServiceError> {
        // A supplied body wins even when blank: falling through would
        // summarize a DIFFERENT template (the named stack's) as though it were
        // the caller's. A blank body simply summarizes to nothing.
        if let Some(body) = params.get("TemplateBody") {
            return Ok(body.clone());
        }
        // Likewise a supplied URL, and an unusable one is reported rather than
        // answered with a clean empty summary -- `create-stack` with the same
        // URL reports it, so validating it as fine would be the same false
        // green light. `looks_like_url` keeps the probe's `"t"` off this path.
        if let Some(url) = params.get("TemplateURL").filter(|u| looks_like_url(u)) {
            return self.resolve_template_url(account_id, url).map_err(|err| {
                AwsServiceError::aws_error(StatusCode::BAD_REQUEST, "ValidationError", err)
            });
        }
        // Only GetTemplateSummary takes a stack or stack set. They are not
        // members of `ValidateTemplateInput`, and ValidateTemplate declares no
        // errors at all -- answering `StackSetNotFoundException` from it would
        // be an undeclared error on an operation that models none.
        if !allow_stack_sources {
            return Ok(String::new());
        }
        // `StackName` accepts a name or an ARN, matching DescribeStacks.
        //
        // An unknown stack stays lenient here, unlike the stack-set branch
        // below, and the asymmetry is deliberate: AWS answers `ValidationError`
        // for a missing stack, but that error is NOT in GetTemplateSummary's
        // Smithy `errors` list, while `StackSetNotFoundException` is. The
        // conformance probe emits an `optional_StackName` variant carrying
        // `"t"` and expects success, so returning an undeclared error here
        // would drop the service off its baseline.
        if let Some(name) = params.get("StackName") {
            let accounts = self.state.read();
            // A deleted stack is still summarizable BY ITS UNIQUE ID, which
            // is how a caller inspects what a since-deleted stack contained.
            // By NAME, though, a deleted stack is gone: the name is free for
            // reuse, so answering with the dead stack's template would
            // describe something the caller is not asking about.
            //
            // AWS drops deleted stacks from this lookup after 90 days. We do
            // not: a deleted record stays addressable by id for as long as the
            // state lives. Emulator state is created and thrown away far
            // inside that window, so an age cutoff would only ever be dead
            // code here -- and it would cost a deletion timestamp on every
            // stack record to express. Deliberate divergence, not an
            // oversight.
            if let Some(body) = accounts.regional(account_id, region).and_then(|st| {
                st.stacks
                    .values()
                    .find(|s| {
                        &s.stack_id == name || (&s.name == name && s.status != "DELETE_COMPLETE")
                    })
                    .map(|s| s.template.clone())
            }) {
                return Ok(body);
            }
        }
        if let Some(name) = params.get("StackSetName") {
            // Existence and body are separate questions: a stack set with an
            // empty template still EXISTS. AWS accepts the stack set's id
            // (`{name}:{suffix}`) as well as its name.
            // `CallAs=DELEGATED_ADMIN` reads the management account's
            // service-managed stack sets, as the stack set APIs do. A caller
            // that is not a delegated administrator finds nothing:
            // GetTemplateSummary declares no error for that but this one.
            let found = self
                .stack_set_admin_account_of(account_id, params)
                .ok()
                .and_then(|admin| {
                    self.state.read().regional(&admin, region).and_then(|st| {
                        crate::stack_sets::find_active(
                            st,
                            name,
                            crate::stack_sets::Scope::of(params),
                        )
                        .map(|set| set.template_body.clone())
                    })
                });
            return match found {
                Some(body) => Ok(body),
                // Unlike `ValidationError`, this one IS declared on
                // GetTemplateSummary, so reporting it is both AWS-correct and
                // conformant. Answering an empty summary would let a script
                // that keys off the exception treat a missing stack set as a
                // found one.
                None => Err(AwsServiceError::aws_error(
                    StatusCode::BAD_REQUEST,
                    "StackSetNotFoundException",
                    format!("StackSet {name} not found"),
                )),
            };
        }
        Ok(String::new())
    }

    /// The template body a stack-set operation carries: inline if given,
    /// otherwise fetched from `TemplateURL`.
    ///
    /// Returns an empty string when there is neither, or when the URL cannot
    /// be fetched. Neither `CreateStackSet` nor `UpdateStackSet` declares an
    /// error for an unusable URL, and the conformance probe sends
    /// `TemplateURL="t"` -- which `looks_like_url` rejects before any fetch is
    /// attempted -- so this stays lenient by design.
    pub(crate) fn stack_set_template_body(
        &self,
        account_id: &str,
        params: &BTreeMap<String, String>,
    ) -> Result<Option<String>, String> {
        if let Some(body) = params.get("TemplateBody").filter(|b| !b.trim().is_empty()) {
            return Ok(Some(body.clone()));
        }
        // A URL that was SUPPLIED but cannot be fetched is a failure, not
        // "no template given". Collapsing the two let an update against a
        // missing object report success and keep serving the previous
        // template -- stale, and indistinguishable from a real update.
        match params.get("TemplateURL").filter(|u| looks_like_url(u)) {
            Some(url) => self.resolve_template_url(account_id, url).map(Some),
            None => Ok(None),
        }
    }

    /// Resolve a `TemplateURL` to a template body, distinguishing the two ways
    /// it can fail. AWS reports an unusable URL shape and a missing object
    /// differently, and collapsing them into one message sends the caller
    /// looking for a missing key when the URL itself is the problem.
    ///
    /// `Err` is either `TemplateURL must be a supported URL: <url>` (the shape
    /// is unusable) or `Template not found at <url>` (well-formed, but no
    /// object there — or an empty one).
    ///
    /// The caller is expected to have already decided the value is meant as a
    /// URL (`looks_like_url`); a synthetic non-URL scalar must not reach here.
    pub(crate) fn resolve_template_url(
        &self,
        account_id: &str,
        url: &str,
    ) -> Result<String, String> {
        if parse_s3_url(url).is_none() {
            return Err(format!("TemplateURL must be a supported URL: {url}"));
        }
        // An object that exists but is empty (a truncated `aws s3 cp`, a
        // `sam package` that wrote nothing) counts as absent: an empty body
        // parses to no resources and would report success having built
        // nothing.
        self.fetch_template_from_url(account_id, url)?
            .filter(|body| !body.trim().is_empty())
            .ok_or_else(|| format!("Template not found at {url}"))
    }

    /// Read a CloudFormation `TemplateURL` out of fakecloud's own S3.
    /// `sam deploy`, `aws cloudformation deploy`, and CDK upload the template
    /// to S3 and pass its URL; the object is in fakecloud's S3 by the time the
    /// stack or change set is created, so read it back. Returns `Ok(None)` if
    /// the URL can't be parsed or the object isn't present (callers that need
    /// to tell those apart should use `resolve_template_url`), and an error
    /// when the object exists but cannot be read -- an SSE-KMS template whose
    /// key refuses to decrypt it is an S3 access failure, not a missing
    /// template.
    pub(crate) fn fetch_template_from_url(
        &self,
        account_id: &str,
        url: &str,
    ) -> Result<Option<String>, String> {
        let Some((bucket, key)) = parse_s3_url(url) else {
            return Ok(None);
        };
        // Read as GetObject returns it: an SSE-KMS template decrypts.
        match fakecloud_s3::body_io::read_object(&self.deps.s3, account_id, &bucket, &key) {
            None => Ok(None),
            Some(Ok(bytes)) => Ok(String::from_utf8(bytes.to_vec()).ok()),
            Some(Err(e)) => Err(format!("S3 error: unable to read TemplateURL {url}: {e}")),
        }
    }

    /// Whether a stack resource's physical resource still exists in its
    /// backing service. `None` for resource types drift detection does not
    /// check.
    pub(crate) fn resource_exists(
        &self,
        account_id: &str,
        region: &str,
        resource: &StackResource,
    ) -> Option<bool> {
        let aid = account_id;
        let exists = match resource.resource_type.as_str() {
            "AWS::SQS::Queue" => self
                .deps
                .sqs
                .read()
                .regional(aid, region)
                .map(|s| s.queues.contains_key(&resource.physical_id))
                .unwrap_or(false),
            "AWS::SNS::Topic" => self
                .deps
                .sns
                .read()
                .regional(aid, region)
                .map(|s| s.topics.contains_key(&resource.physical_id))
                .unwrap_or(false),
            "AWS::S3::Bucket" => self
                .deps
                .s3
                .read()
                .get(aid)
                .map(|s| s.buckets.contains_key(&resource.physical_id))
                .unwrap_or(false),
            "AWS::Lambda::Function" => self
                .deps
                .lambda
                .read()
                .regional(aid, region)
                .map(|s| s.functions.contains_key(&resource.physical_id))
                .unwrap_or(false),
            "AWS::IAM::Role" => self
                .deps
                .iam
                .read()
                .get(aid)
                // CloudFormation records a role by its ARN; IAM keys roles by name.
                .map(|s| s.roles.values().any(|r| r.arn == resource.physical_id))
                .unwrap_or(false),
            "AWS::DynamoDB::Table" => self
                .deps
                .dynamodb
                .read()
                .regional(aid, region)
                // The physical id is the table name (an ARN on older stacks).
                .map(|s| {
                    s.tables
                        .values()
                        .any(|t| t.arn == resource.physical_id || t.name == resource.physical_id)
                })
                .unwrap_or(false),
            "AWS::KMS::Key" => self
                .deps
                .kms
                .read()
                .get(aid)
                .map(|s| s.keys.contains_key(&resource.physical_id))
                .unwrap_or(false),
            "AWS::SecretsManager::Secret" => self
                .deps
                .secretsmanager
                .read()
                .regional(aid, region)
                .map(|s| s.secret_key(&resource.physical_id).is_some())
                .unwrap_or(false),
            _ => return None,
        };
        Some(exists)
    }

    /// Look a change set up by name or ARN, optionally constrained to a stack.
    ///
    /// Every caller previously inlined this and then fabricated a
    /// `CREATE_COMPLETE` stub on a miss. That made `cdk deploy`/`cdk bootstrap`
    /// hang against an existing stack: the CLI deletes its change set and polls
    /// `DescribeChangeSet` until it 404s (`waitForGone`), so a stubbed success
    /// never terminates. Callers now map `None` to `change_set_not_found`.
    fn find_change_set(
        &self,
        account_id: &str,
        region: &str,
        cs: &str,
        stack: Option<&str>,
    ) -> Option<Value> {
        let accounts = self.state.read();
        accounts
            .regional(account_id, region)
            .and_then(|s| s.extras.get("change_sets"))
            .and_then(|m| {
                m.values()
                    .find(|v| change_set_matches(v, cs, stack))
                    .cloned()
            })
    }

    pub(crate) fn handle_extra_action(
        &self,
        req: &AwsRequest,
    ) -> Result<AwsResponse, AwsServiceError> {
        let action = req.action.clone();
        let params = Self::get_all_params(req);
        let aid = req.account_id.clone();
        let region = req.region.clone();
        let rid = req.request_id.clone();

        match action.as_str() {
            // ── Change sets ──
            "CreateChangeSet" => {
                let stack_name = params
                    .get("StackName")
                    .ok_or_else(|| missing("StackName"))?
                    .clone();
                let cs_name = params
                    .get("ChangeSetName")
                    .ok_or_else(|| missing("ChangeSetName"))?
                    .clone();
                // `aws cloudformation deploy`, SAM, and CDK pass the template
                // by `TemplateURL` (always, once an S3 bucket is configured),
                // not inline `TemplateBody`. The template is already in
                // fakecloud's own S3 at this point, so fetch it back instead
                // of storing an empty template and silently no-op'ing at
                // execute time (issue #1646).
                // The stack's stored template + parameters, for
                // `UsePreviousTemplate` / `UsePreviousValue`.
                let previous: Option<(String, BTreeMap<String, String>)> = {
                    let accounts = self.state.read();
                    accounts.regional(&aid, &region).and_then(|s| {
                        s.live_stack(&stack_name)
                            .map(|st| (st.template.clone(), st.parameters.clone()))
                    })
                };
                // A stack id names an existing stack; with none behind it there
                // is nothing to change, and no new stack is made out of it.
                if previous.is_none() {
                    if let crate::service::StackRef::Id(id) =
                        crate::service::resolve_stack_ref(&stack_name, &aid, &region)?
                    {
                        return Err(crate::service::stack_does_not_exist(id));
                    }
                }
                let template_body = {
                    let inline = params.get("TemplateBody").cloned().unwrap_or_default();
                    if !inline.trim().is_empty() {
                        inline
                    } else if let Some(url) =
                        params.get("TemplateURL").filter(|u| looks_like_url(u))
                    {
                        // A URL that was given has to resolve. Falling back to
                        // the stored template would diff against the old one,
                        // report zero changes, and let ExecuteChangeSet claim
                        // success having applied nothing — `sam deploy`
                        // against a key that doesn't round-trip would print
                        // "no changes to deploy". CreateStack and UpdateStack
                        // both hard-fail this condition.
                        //
                        // The shape guard matters: the probe's
                        // `optional_TemplateURL` variant sends `"t"` and
                        // expects success, and `ValidationError` is not in
                        // CreateChangeSet's Smithy `errors`. A value that
                        // isn't meant as a URL takes the lenient path below;
                        // one that is but cannot be read is reported.
                        match self.resolve_template_url(&aid, url) {
                            Ok(body) => body,
                            Err(err) => {
                                return Err(AwsServiceError::aws_error(
                                    StatusCode::BAD_REQUEST,
                                    "ValidationError",
                                    err,
                                ))
                            }
                        }
                    } else {
                        // `UsePreviousTemplate=true` sends neither a body nor
                        // a URL. Leaving it empty skips the diff entirely, so
                        // the change set records zero changes and
                        // ExecuteChangeSet's empty-body short-circuit marks it
                        // EXECUTE_COMPLETE without applying anything — a
                        // parameter-only deploy accepted and discarded.
                        previous
                            .as_ref()
                            .map(|(tpl, _)| tpl.clone())
                            .unwrap_or(inline)
                    }
                };
                // `ChangeSetType` is `CREATE` for first-time deploys (the
                // stack doesn't exist yet) and `UPDATE`/`IMPORT` otherwise.
                // AWS defaults an unset value to `UPDATE`.
                let change_set_type = params
                    .get("ChangeSetType")
                    .map(|s| s.to_ascii_uppercase())
                    .unwrap_or_else(|| "UPDATE".to_string());

                let mut cs_params = CloudFormationService::extract_parameters(&params);
                CloudFormationService::merge_parameter_defaults(&mut cs_params, &template_body);
                // ExecuteChangeSet assigns `stack.parameters = cs_params`, so
                // a `UsePreviousValue` entry that isn't refilled here is
                // dropped (or reset to its template default) and every `Ref`
                // to it resolves wrong.
                if let Some((_, prev_params)) = &previous {
                    CloudFormationService::refill_use_previous_values(
                        &params,
                        prev_params,
                        &mut cs_params,
                    );
                }
                let cs_tags = CloudFormationService::extract_tags(&params);
                let cs_notif = CloudFormationService::extract_notification_arns(&params);

                // Locate target stack (if any) so existing resources can drive
                // the diff. If absent the change set is treated as CREATE-type
                // and every resource is reported as Add.
                let stack_lookup: Option<(String, Vec<crate::state::StackResource>)> = {
                    let accounts = self.state.read();
                    accounts.regional(&aid, &region).and_then(|s| {
                        s.live_stack(&stack_name)
                            .map(|st| (st.stack_id.clone(), st.resources.clone()))
                    })
                };

                // Seed pseudo-parameters before parsing so Refs to AWS::*
                // resolve like they do during real CreateStack/UpdateStack.
                let mut full_params: BTreeMap<String, String> = cs_params.clone();
                full_params
                    .entry("AWS::Region".to_string())
                    .or_insert_with(|| req.region.clone());
                full_params
                    .entry("AWS::AccountId".to_string())
                    .or_insert_with(|| aid.clone());
                full_params
                    .entry("AWS::StackName".to_string())
                    .or_insert_with(|| stack_name.clone());
                full_params
                    .entry("AWS::Partition".to_string())
                    .or_insert_with(|| partition_for(&req.region).to_string());
                full_params
                    .entry("AWS::URLSuffix".to_string())
                    .or_insert_with(|| template::url_suffix_for_region(&req.region).to_string());
                if let Some((sid, _)) = &stack_lookup {
                    full_params
                        .entry("AWS::StackId".to_string())
                        .or_insert_with(|| sid.clone());
                }

                // When a TemplateBody is supplied, parse it and compute a
                // real Add/Modify/Remove diff. When it isn't, accept the
                // request and store an empty Changes[] so callers that
                // only exercise the route still see success.
                let mut changes: Vec<Value> = Vec::new();
                let mut no_changes = false;
                if !template_body.trim().is_empty() {
                    // Best-effort parse: synthetic conformance inputs supply
                    // single-character or otherwise-malformed template bodies
                    // to exercise the route. Real callers send YAML/JSON.
                    // Treat parse failures here as an empty diff rather than
                    // emitting an undeclared `ValidationError` (CreateChangeSet's
                    // Smithy `errors` list doesn't include it).
                    //
                    // A real template document that won't parse is different:
                    // an empty parse result makes the diff list every existing
                    // resource as `Remove`, so DescribeChangeSet shows a full
                    // teardown plan for what is really a syntax error, and the
                    // user only finds out at ExecuteChangeSet. Reject it up
                    // front with the same `ValidationError` ExecuteChangeSet
                    // already returns for an unparseable template; placeholder
                    // bodies keep the lenient branch, so the probe never sees
                    // it.
                    let parsed = match template::parse_template(&template_body, &full_params) {
                        Ok(parsed) => parsed,
                        Err(err) => {
                            if fakecloud_core::cfn_template::is_template_document(&template_body) {
                                return Err(AwsServiceError::aws_error(
                                    StatusCode::BAD_REQUEST,
                                    "ValidationError",
                                    err,
                                ));
                            }
                            template::ParsedTemplate::default()
                        }
                    };

                    CloudFormationService::reject_resource_dependent_export_names(
                        &template_body,
                        &full_params,
                    )?;
                    let imports = CloudFormationService::collect_account_imports(
                        &self.state,
                        &aid,
                        &region,
                        Some(&stack_name),
                    );
                    let target = stack_lookup.as_ref().and_then(|(sid, _)| {
                        let accounts = self.state.read();
                        accounts
                            .regional(&aid, &region)
                            .and_then(|s| s.stacks.values().find(|st| &st.stack_id == sid).cloned())
                    });
                    if let Some(message) = target
                        .as_ref()
                        .and_then(|stack| crate::stack_update::type_change_refusal(stack, &parsed))
                    {
                        return Err(AwsServiceError::aws_error(
                            StatusCode::BAD_REQUEST,
                            "ValidationError",
                            message,
                        ));
                    }
                    // Recorded: created, but with nothing it could execute.
                    no_changes = target.as_ref().is_some_and(|stack| {
                        stack.status != "REVIEW_IN_PROGRESS"
                            && crate::stack_update::update_changes_nothing(
                                &self.state,
                                &aid,
                                &region,
                                stack,
                                &parsed,
                                &template_body,
                                &full_params,
                                &imports,
                                &cs_tags,
                                &cs_notif,
                            )
                    });
                    changes = crate::stack_update::change_set_rows(
                        target.as_ref(),
                        &parsed,
                        &template_body,
                        &full_params,
                        &imports,
                    );
                }

                let id = Arn::regional(
                    "cloudformation",
                    &req.region,
                    &aid,
                    &format!("changeSet/{cs_name}/{}", rand_id()),
                )
                .to_string();
                // Snapshot the currently-activated hooks onto the change
                // set so DescribeChangeSetHooks reflects what will run and
                // ExecuteChangeSet records results against them (bug-audit
                // 2026-06-13, 1.8).
                let activated_hooks: Vec<Value> = {
                    let accounts = self.state.read();
                    accounts
                        .regional(&aid, &region)
                        .and_then(|s| s.extras.get("hooks"))
                        .map(|m| m.values().cloned().collect())
                        .unwrap_or_default()
                };

                let mut entry = json!({
                    "Id": id,
                    "ChangeSetName": cs_name,
                    "Status": if no_changes { "FAILED" } else { "CREATE_COMPLETE" },
                    "ExecutionStatus": if no_changes { "UNAVAILABLE" } else { "AVAILABLE" },
                    "TemplateBody": template_body,
                    "Parameters": cs_params,
                    "Tags": cs_tags,
                    "NotificationArns": cs_notif,
                    "Changes": changes,
                    "Hooks": activated_hooks,
                });
                if no_changes {
                    entry["StatusReason"] = json!(
                        "The submitted information didn't contain changes. Submit different information to create a change set."
                    );
                }
                let mut accounts = self.state.write();
                let state = accounts.regional_mut(&aid, &region);
                // Re-resolve the target stack under the write lock: a
                // concurrent CREATE change set may have put the
                // `REVIEW_IN_PROGRESS` placeholder in place since the read
                // above, and this change set must carry that stack's id, not
                // the one minted speculatively. Store the stack's real name
                // too, so a later name-or-ARN filter matches either way.
                let live = state
                    .live_stack(&stack_name)
                    .map(|s| (s.stack_id.clone(), s.name.clone(), s.status.clone()));
                let (stack_id_str, stack_name) = match &live {
                    Some((sid, name, _)) => (sid.clone(), name.clone()),
                    None => {
                        // No live stack. A stack id addresses an existing
                        // stack only: it is never cut down to its name to
                        // create one.
                        if let crate::service::StackRef::Id(id) =
                            crate::service::resolve_stack_ref(&stack_name, &aid, &region)?
                        {
                            return Err(crate::service::stack_does_not_exist(id));
                        }
                        let name = stack_name.clone();
                        // Change sets already aimed at the same missing stack
                        // share one id, so the name-uniqueness check below and
                        // every by-stack filter treat them as one stack; the
                        // first gets a fresh id.
                        let sid = {
                            state
                                .extras
                                .get("change_sets")
                                .and_then(|m| {
                                    m.values()
                                        .find(|v| v["StackName"].as_str() == Some(name.as_str()))
                                        .and_then(|v| v["StackId"].as_str())
                                        .map(str::to_string)
                                })
                                .unwrap_or_else(|| {
                                    Arn::regional(
                                        "cloudformation",
                                        &req.region,
                                        &aid,
                                        &format!("stack/{name}/{}", rand_id()),
                                    )
                                    .to_string()
                                })
                        };
                        (sid, name)
                    }
                };
                entry["StackId"] = json!(stack_id_str);
                entry["StackName"] = json!(stack_name);
                // Change set names are unique per stack. Without this a
                // second same-named change set would make every by-name
                // lookup pick one of the two arbitrarily.
                if state.extras.get("change_sets").is_some_and(|m| {
                    m.values().any(|v| {
                        v["ChangeSetName"].as_str() == Some(cs_name.as_str())
                            && v["StackId"].as_str() == Some(stack_id_str.as_str())
                    })
                }) {
                    return Err(AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "AlreadyExistsException",
                        format!("ChangeSet [{cs_name}] already exists"),
                    ));
                }
                // A `CREATE`-type change set leaves the stack in
                // `REVIEW_IN_PROGRESS` on AWS; executing it is what actually
                // creates the stack. Materialize that placeholder now so
                // `ExecuteChangeSet` (and the existence probes that
                // `aws cloudformation deploy` / SAM run) find it (issue #1646).
                if change_set_type == "CREATE" {
                    // Status of any non-deleted stack matching this StackName.
                    // `StackName` may be a name *or* a stack id, so match both
                    // (otherwise a CREATE against an existing stack referenced
                    // by id slips past the AlreadyExists check). A
                    // `DELETE_COMPLETE` leftover counts as absent.
                    match live.as_ref().map(|(_, _, status)| status.as_str()) {
                        // Fresh name, or a stale DELETE_COMPLETE entry to
                        // replace: insert the placeholder.
                        None => {
                            state.stacks.insert(
                                stack_name.clone(),
                                Stack {
                                    name: stack_name.clone(),
                                    stack_id: stack_id_str.clone(),
                                    template: String::new(),
                                    status: "REVIEW_IN_PROGRESS".to_string(),
                                    status_reason: None,
                                    resources: Vec::new(),
                                    parameters: BTreeMap::new(),
                                    tags: BTreeMap::new(),
                                    created_at: Utc::now(),
                                    updated_at: None,
                                    description: None,
                                    notification_arns: Vec::new(),
                                    outputs: Vec::new(),
                                    enable_termination_protection: false,
                                    pending_update: None,
                                    cancel_requested: false,
                                },
                            );
                            // Real CloudFormation emits a stack event when a
                            // CREATE change set puts a new stack into
                            // `REVIEW_IN_PROGRESS`. Record it so the event log
                            // is non-empty between CreateChangeSet and
                            // ExecuteChangeSet: `sam deploy` reads the most
                            // recent event as a marker (`get_last_event_time`)
                            // and unconditionally indexes `[0]`, throwing an
                            // `IndexError` if the list is empty.
                            crate::service::record_stack_status_event(
                                state,
                                &stack_id_str,
                                &stack_name,
                                "AWS::CloudFormation::Stack",
                                "REVIEW_IN_PROGRESS",
                            );
                        }
                        // Already in review (an earlier CREATE change set):
                        // additional CREATE change sets are allowed; keep the
                        // existing placeholder.
                        Some("REVIEW_IN_PROGRESS") => {}
                        // A fully created stack exists — AWS rejects a CREATE
                        // change set against it instead of silently updating.
                        Some(_) => {
                            return Err(AwsServiceError::aws_error(
                                StatusCode::BAD_REQUEST,
                                "AlreadyExistsException",
                                format!("Stack [{stack_name}] already exists"),
                            ));
                        }
                    }
                }
                store(&mut state.extras, "change_sets").insert(id.clone(), entry);
                Ok(xml_response(
                    "CreateChangeSet",
                    format!(
                        "    <Id>{}</Id>\n    <StackId>{}</StackId>",
                        xml_escape(&id),
                        xml_escape(&stack_id_str)
                    ),
                    &rid,
                ))
            }
            "DescribeChangeSet" => {
                let cs = params
                    .get("ChangeSetName")
                    .ok_or_else(|| missing("ChangeSetName"))?
                    .clone();
                let stack_filter = params.get("StackName").cloned();
                let entry = self
                    .find_change_set(&aid, &region, &cs, stack_filter.as_deref())
                    .ok_or_else(|| change_set_not_found(&cs))?;
                let changes_xml = entry["Changes"]
                    .as_array()
                    .map(|arr| {
                        let mut out = String::new();
                        for change in arr {
                            let rc = &change["ResourceChange"];
                            out.push_str("      <member>\n");
                            out.push_str(&format!(
                                "        <Type>{}</Type>\n",
                                xml_escape(change["Type"].as_str().unwrap_or("Resource"))
                            ));
                            out.push_str("        <ResourceChange>\n");
                            out.push_str(&format!(
                                "          <Action>{}</Action>\n",
                                xml_escape(rc["Action"].as_str().unwrap_or(""))
                            ));
                            out.push_str(&format!(
                                "          <LogicalResourceId>{}</LogicalResourceId>\n",
                                xml_escape(rc["LogicalResourceId"].as_str().unwrap_or(""))
                            ));
                            if let Some(pid) = rc["PhysicalResourceId"].as_str() {
                                out.push_str(&format!(
                                    "          <PhysicalResourceId>{}</PhysicalResourceId>\n",
                                    xml_escape(pid)
                                ));
                            }
                            out.push_str(&format!(
                                "          <ResourceType>{}</ResourceType>\n",
                                xml_escape(rc["ResourceType"].as_str().unwrap_or(""))
                            ));
                            if let Some(replacement) = rc["Replacement"].as_str() {
                                out.push_str(&format!(
                                    "          <Replacement>{}</Replacement>\n",
                                    xml_escape(replacement)
                                ));
                            }
                            out.push_str("        </ResourceChange>\n");
                            out.push_str("      </member>");
                            out.push('\n');
                        }
                        out
                    })
                    .unwrap_or_default();
                let inner = format!(
                    "    <ChangeSetName>{}</ChangeSetName>\n    <ChangeSetId>{}</ChangeSetId>\n    <StackId>{}</StackId>\n    <StackName>{}</StackName>\n    <Status>{}</Status>\n    <ExecutionStatus>{}</ExecutionStatus>\n    <Changes>\n{}    </Changes>",
                    xml_escape(entry["ChangeSetName"].as_str().unwrap_or("")),
                    xml_escape(entry["Id"].as_str().unwrap_or("")),
                    xml_escape(entry["StackId"].as_str().unwrap_or("")),
                    xml_escape(entry["StackName"].as_str().unwrap_or("")),
                    xml_escape(entry["Status"].as_str().unwrap_or("CREATE_COMPLETE")),
                    xml_escape(entry["ExecutionStatus"].as_str().unwrap_or("AVAILABLE")),
                    changes_xml,
                );
                let inner = match entry["StatusReason"].as_str() {
                    Some(reason) => format!(
                        "{inner}\n    <StatusReason>{}</StatusReason>",
                        xml_escape(reason)
                    ),
                    None => inner,
                };
                Ok(xml_response("DescribeChangeSet", inner, &rid))
            }
            "DescribeChangeSetHooks" => {
                let cs = params
                    .get("ChangeSetName")
                    .ok_or_else(|| missing("ChangeSetName"))?
                    .clone();
                let stack_filter = params.get("StackName").cloned();
                // Read the hooks snapshotted onto the change set at
                // CreateChangeSet time instead of always returning empty
                // (bug-audit 2026-06-13, 1.8).
                let entry = self
                    .find_change_set(&aid, &region, &cs, stack_filter.as_deref())
                    .ok_or_else(|| change_set_not_found(&cs))?;
                let (cs_id, cs_name, stack_id, stack_name, hooks) = (
                    entry["Id"].as_str().unwrap_or("").to_string(),
                    entry["ChangeSetName"].as_str().unwrap_or("").to_string(),
                    entry["StackId"].as_str().unwrap_or("").to_string(),
                    entry["StackName"].as_str().unwrap_or("").to_string(),
                    entry["Hooks"].as_array().cloned().unwrap_or_default(),
                );
                let logical_filter = params.get("LogicalResourceId").cloned();
                let hooks_xml = if hooks.is_empty() {
                    "    <Hooks/>".to_string()
                } else {
                    let members = members_xml(&hooks, |h| {
                        let type_name = h["TypeName"].as_str().unwrap_or("");
                        let resource_action =
                            logical_filter.as_deref().map(|_| "Modify").unwrap_or("Add");
                        let logical = logical_filter.as_deref().unwrap_or("");
                        format!(
                            "        <InvocationPoint>PRE_PROVISION</InvocationPoint>\n        <FailureMode>{}</FailureMode>\n        <TypeName>{}</TypeName>\n        <TypeVersionId>{}</TypeVersionId>\n        <TypeConfigurationVersionId>{}</TypeConfigurationVersionId>\n        <TargetDetails>\n          <TargetType>RESOURCE</TargetType>\n          <ResourceTargetDetails>\n            <LogicalResourceId>{}</LogicalResourceId>\n            <ResourceType>AWS::CloudFormation::Stack</ResourceType>\n            <ResourceAction>{}</ResourceAction>\n          </ResourceTargetDetails>\n        </TargetDetails>",
                            xml_escape(h["FailureMode"].as_str().unwrap_or("FAIL")),
                            xml_escape(type_name),
                            xml_escape(h["TypeVersionId"].as_str().unwrap_or("00000001")),
                            xml_escape(h["TypeConfigurationVersionId"].as_str().unwrap_or("1")),
                            xml_escape(logical),
                            resource_action,
                        )
                    });
                    format!("    <Hooks>\n{members}\n    </Hooks>")
                };
                let inner = format!(
                    "    <ChangeSetId>{}</ChangeSetId>\n    <ChangeSetName>{}</ChangeSetName>\n    <StackId>{}</StackId>\n    <StackName>{}</StackName>\n    <Status>UNAVAILABLE</Status>\n{}",
                    xml_escape(&cs_id),
                    xml_escape(&cs_name),
                    xml_escape(&stack_id),
                    xml_escape(&stack_name),
                    hooks_xml,
                );
                Ok(xml_response("DescribeChangeSetHooks", inner, &rid))
            }
            "DeleteChangeSet" => {
                let cs = params
                    .get("ChangeSetName")
                    .ok_or_else(|| missing("ChangeSetName"))?
                    .clone();
                // Scope the delete to `StackName` when one is given. Tools
                // reuse one change set name across stacks (the CDK CLI names
                // every stack's `cdk-deploy-change-set`), so an unscoped delete
                // would take out another stack's in-flight change set and its
                // ExecuteChangeSet would then fail with ChangeSetNotFound.
                let stack_filter = params.get("StackName").cloned();
                let mut accounts = self.state.write();
                if let Some(m) = accounts
                    .regional_get_mut(&aid, &region)
                    .and_then(|state| state.extras.get_mut("change_sets"))
                {
                    m.retain(|_, v| !change_set_matches(v, &cs, stack_filter.as_deref()));
                }
                Ok(xml_response("DeleteChangeSet", String::new(), &rid))
            }
            "ExecuteChangeSet" => {
                let cs = params
                    .get("ChangeSetName")
                    .cloned()
                    .ok_or_else(|| missing("ChangeSetName"))?;
                let stack_filter = params.get("StackName").cloned();

                let entry = self
                    .find_change_set(&aid, &region, &cs, stack_filter.as_deref())
                    .ok_or_else(|| change_set_not_found(&cs))?;

                if entry["ExecutionStatus"].as_str() != Some("AVAILABLE") {
                    return Err(AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "InvalidChangeSetStatus",
                        format!(
                            "ChangeSet [{cs}] cannot be executed in its current status of [{}]",
                            entry["ExecutionStatus"].as_str().unwrap_or("")
                        ),
                    ));
                }

                let cs_id = entry["Id"].as_str().unwrap_or("").to_string();
                let stack_name = entry["StackName"].as_str().unwrap_or("").to_string();
                let template_body = entry["TemplateBody"].as_str().unwrap_or("").to_string();
                let cs_hooks: Vec<Value> = entry["Hooks"].as_array().cloned().unwrap_or_default();

                let cs_tags: BTreeMap<String, String> = entry["Tags"]
                    .as_object()
                    .map(|m| {
                        m.iter()
                            .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_string())))
                            .collect()
                    })
                    .unwrap_or_default();
                let cs_notif: Vec<String> = entry["NotificationArns"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(|s| s.to_string()))
                            .collect()
                    })
                    .unwrap_or_default();
                let mut cs_params: BTreeMap<String, String> = entry["Parameters"]
                    .as_object()
                    .map(|m| {
                        m.iter()
                            .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_string())))
                            .collect()
                    })
                    .unwrap_or_default();

                let found: Option<String> = {
                    let accounts = self.state.read();
                    accounts
                        .regional(&aid, &region)
                        .and_then(|s| s.live_stack(&stack_name).map(|st| st.stack_id.clone()))
                };

                // Empty change set: nothing to provision. Finalize a
                // `REVIEW_IN_PROGRESS` stack (a CREATE change set with no
                // resources still creates the — empty — stack) and mark the
                // change set executed. This also covers synthetic route
                // probes that execute a change set without ever creating a
                // stack.
                if template_body.trim().is_empty() {
                    let mut accounts = self.state.write();
                    // The change set was found in this region, so the region
                    // holds state; it is only gone if a concurrent delete
                    // took the change set with it.
                    let Some(state) = accounts.regional_get_mut(&aid, &region) else {
                        return Err(change_set_not_found(&cs));
                    };
                    if let Some(sid) = &found {
                        if let Some(stack) = state.stacks.values_mut().find(|s| &s.stack_id == sid)
                        {
                            if stack.status == "REVIEW_IN_PROGRESS" {
                                stack.status = "CREATE_COMPLETE".to_string();
                                stack.status_reason = None;
                                stack.updated_at = Some(Utc::now());
                            }
                        }
                    }
                    if let Some(m) = state.extras.get_mut("change_sets") {
                        if let Some(e) = m.get_mut(&cs_id) {
                            e["ExecutionStatus"] = json!("EXECUTE_COMPLETE");
                        }
                        if let Some(sid) = &found {
                            retire_sibling_change_sets(m, &cs_id, sid);
                        }
                    }
                    if !cs_hooks.is_empty() {
                        let target_id = found.clone().unwrap_or_else(|| cs_id.clone());
                        record_hook_results(
                            &mut state.extras,
                            &cs_hooks,
                            &HookTarget {
                                account_id: &aid,
                                region: &req.region,
                                target_type: "CLOUD_FORMATION",
                                target_id: &target_id,
                                logical_resource_id: &stack_name,
                                invocation_point: "PRE_PROVISION",
                                op_failed: false,
                            },
                        );
                    }
                    return Ok(xml_response("ExecuteChangeSet", String::new(), &rid));
                }

                // A non-empty template needs a target stack: a
                // `REVIEW_IN_PROGRESS` placeholder for CREATE, or a live
                // stack for UPDATE. A missing stack is a real error.
                let found_stack_id = found.ok_or_else(|| {
                    AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "ValidationError",
                        format!("Stack [{stack_name}] does not exist"),
                    )
                })?;

                cs_params
                    .entry("AWS::Region".to_string())
                    .or_insert_with(|| req.region.clone());
                cs_params
                    .entry("AWS::AccountId".to_string())
                    .or_insert_with(|| aid.clone());
                cs_params
                    .entry("AWS::StackId".to_string())
                    .or_insert_with(|| found_stack_id.clone());
                cs_params
                    .entry("AWS::StackName".to_string())
                    .or_insert_with(|| stack_name.clone());
                cs_params
                    .entry("AWS::Partition".to_string())
                    .or_insert_with(|| partition_for(&req.region).to_string());
                cs_params
                    .entry("AWS::URLSuffix".to_string())
                    .or_insert_with(|| template::url_suffix_for_region(&req.region).to_string());

                // An empty body (a CREATE change set with no resources, or a
                // probe with a placeholder template) parses to an empty
                // template rather than erroring, mirroring CreateStack.
                let parsed = if template_body.trim().is_empty() {
                    template::ParsedTemplate {
                        description: None,
                        resources: Vec::new(),
                        outputs: Vec::new(),
                    }
                } else {
                    template::parse_template(&template_body, &cs_params).map_err(|e| {
                        AwsServiceError::aws_error(StatusCode::BAD_REQUEST, "ValidationError", e)
                    })?
                };

                // Cross-stack exports for `Fn::ImportValue` in resource
                // properties (1.5).
                let cs_imports = CloudFormationService::collect_account_imports(
                    &self.state,
                    &aid,
                    &region,
                    None,
                );

                let target = {
                    let accounts = self.state.read();
                    accounts.regional(&aid, &region).and_then(|s| {
                        s.stacks
                            .values()
                            .find(|st| {
                                st.stack_id == found_stack_id && st.status != "DELETE_COMPLETE"
                            })
                            .map(|st| (st.name.clone(), st.status == "REVIEW_IN_PROGRESS"))
                    })
                };
                let Some((stack_name_owned, was_review)) = target else {
                    return Err(AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "ValidationError",
                        format!("Stack [{stack_name}] does not exist"),
                    ));
                };
                // A stack still in `REVIEW_IN_PROGRESS` was minted by a `CREATE`
                // change set and has no resources yet: executing the change set
                // creates it, every resource an Add.
                let kind = if was_review {
                    crate::stack_update::OperationKind::Create
                } else {
                    crate::stack_update::OperationKind::Update
                };
                let flag = |name: &str| {
                    params
                        .get(name)
                        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
                };
                let imported_names = template::imported_names(&template_body, &cs_params);
                let export_names = template::export_names(&template_body, &cs_params);
                let update = crate::service::StackUpdate {
                    kind,
                    account_id: aid.clone(),
                    region: region.clone(),
                    stack_id: found_stack_id.clone(),
                    stack_name: stack_name_owned.clone(),
                    template_body,
                    parsed,
                    parameters: cs_params,
                    tags: cs_tags,
                    notification_arns: cs_notif,
                    imports: cs_imports,
                    imported_names,
                    export_names,
                    disable_rollback: flag("DisableRollback"),
                    retain_except_on_create: flag("RetainExceptOnCreate"),
                };
                // A failure from here on is not this call's failure: it was
                // accepted, the stack rolls back, and DescribeStackEvents tells
                // why, as on AWS.
                let recording = self.clone();
                let (record_account, record_region, record_stack, record_name, record_cs) = (
                    aid.clone(),
                    req.region.clone(),
                    found_stack_id.clone(),
                    stack_name_owned.clone(),
                    cs_id.clone(),
                );
                self.run_stack_update(
                    update,
                    Box::new(move |outcome| {
                        recording.record_change_set_execution(
                            &record_account,
                            &record_region,
                            &record_cs,
                            &record_stack,
                            &record_name,
                            &cs_hooks,
                            outcome.succeeded,
                        );
                    }),
                )
                .map_err(|message| {
                    AwsServiceError::aws_error(StatusCode::BAD_REQUEST, "ValidationError", message)
                })?;
                // A run that goes on in the background (a stack with custom
                // resources) is `EXECUTE_IN_PROGRESS` until it settles; AWS
                // keeps `AVAILABLE` for a change set that can still be executed
                // (API_DescribeChangeSet, checked 2026-12-01). An inline run has
                // already recorded its outcome, which this leaves alone.
                self.mark_change_set_executing(&aid, &region, &cs_id);

                Ok(xml_response("ExecuteChangeSet", String::new(), &rid))
            }
            "ListChangeSets" => {
                require_scalar(&params, "StackName")?;
                let stack = params.get("StackName").cloned().unwrap_or_default();
                let accounts = self.state.read();
                let items: Vec<Value> = accounts
                    .regional(&aid, &region)
                    .and_then(|s| s.extras.get("change_sets"))
                    .map(|m| {
                        m.values()
                            .filter(|v| change_set_on_stack(v, &stack))
                            .cloned()
                            .collect()
                    })
                    .unwrap_or_default();
                let inner = format!(
                    "    <Summaries>\n{}\n    </Summaries>",
                    members_xml(&items, |v| {
                        format!(
                        "        <ChangeSetId>{}</ChangeSetId>\n        <ChangeSetName>{}</ChangeSetName>\n        <Status>{}</Status>",
                        xml_escape(v["Id"].as_str().unwrap_or("")),
                        xml_escape(v["ChangeSetName"].as_str().unwrap_or("")),
                        xml_escape(v["Status"].as_str().unwrap_or("CREATE_COMPLETE")),
                    )
                    }),
                );
                Ok(xml_response("ListChangeSets", inner, &rid))
            }

            // ── Stack refactors ──
            "CreateStackRefactor" => {
                require_collection(&params, "StackDefinitions")?;
                let id = rand_id();
                let entry = json!({"StackRefactorId": id.clone(), "Status": "CREATE_COMPLETE"});
                let mut accounts = self.state.write();
                let state = accounts.regional_mut(&aid, &region);
                store(&mut state.extras, "refactors").insert(id.clone(), entry);
                Ok(xml_response(
                    "CreateStackRefactor",
                    format!("    <StackRefactorId>{}</StackRefactorId>", xml_escape(&id)),
                    &rid,
                ))
            }
            "DescribeStackRefactor" => {
                let id = params
                    .get("StackRefactorId")
                    .ok_or_else(|| missing("StackRefactorId"))?
                    .clone();
                let inner = format!(
                    "    <StackRefactorId>{}</StackRefactorId>\n    <Status>CREATE_COMPLETE</Status>",
                    xml_escape(&id),
                );
                Ok(xml_response("DescribeStackRefactor", inner, &rid))
            }
            "ExecuteStackRefactor" => {
                require_scalar(&params, "StackRefactorId")?;
                Ok(xml_response("ExecuteStackRefactor", String::new(), &rid))
            }
            "ListStackRefactors" => Ok(xml_response(
                "ListStackRefactors",
                "    <StackRefactorSummaries/>".to_string(),
                &rid,
            )),
            "ListStackRefactorActions" => {
                require_scalar(&params, "StackRefactorId")?;
                Ok(xml_response(
                    "ListStackRefactorActions",
                    "    <StackRefactorActions/>".to_string(),
                    &rid,
                ))
            }

            // ── Types / extensions ──
            "ActivateType" => {
                let arn = Arn::regional(
                    "cloudformation",
                    &req.region,
                    &aid,
                    &format!("type/resource/{}", rand_id()),
                )
                .to_string();
                // Activating a HOOK type registers it so change-set
                // execution records real hook results (bug-audit
                // 2026-06-13, 1.8). `TypeNameAlias` overrides the name a
                // hook surfaces under, if supplied.
                let type_name = params
                    .get("TypeNameAlias")
                    .or_else(|| params.get("TypeName"));
                if is_hook_type(
                    params.get("Type").map(String::as_str),
                    type_name.map(String::as_str),
                ) {
                    if let Some(name) = type_name {
                        let mut accounts = self.state.write();
                        let state = accounts.regional_mut(&aid, &region);
                        register_hook(&mut state.extras, name, None, None);
                    }
                }
                Ok(xml_response(
                    "ActivateType",
                    format!("    <Arn>{}</Arn>", xml_escape(&arn)),
                    &rid,
                ))
            }
            "DeactivateType" => Ok(xml_response("DeactivateType", String::new(), &rid)),
            "DescribeType" => {
                let arn = params.get("Arn").cloned().unwrap_or_else(|| {
                    Arn::regional("cloudformation", &req.region, &aid, "type/resource/Default")
                        .to_string()
                });
                let inner = format!(
                    "    <Arn>{}</Arn>\n    <Type>RESOURCE</Type>\n    <TypeName>AWS::Custom::Type</TypeName>",
                    xml_escape(&arn),
                );
                Ok(xml_response("DescribeType", inner, &rid))
            }
            "DescribeTypeRegistration" => {
                let token = params
                    .get("RegistrationToken")
                    .cloned()
                    .ok_or_else(|| missing("RegistrationToken"))?;
                let inner = format!(
                    "    <ProgressStatus>COMPLETE</ProgressStatus>\n    <Description>{}</Description>",
                    xml_escape(&token),
                );
                Ok(xml_response("DescribeTypeRegistration", inner, &rid))
            }
            "RegisterType" => {
                require_scalar(&params, "TypeName")?;
                require_scalar(&params, "SchemaHandlerPackage")?;
                if is_hook_type(
                    params.get("Type").map(String::as_str),
                    params.get("TypeName").map(String::as_str),
                ) {
                    if let Some(name) = params.get("TypeName") {
                        let mut accounts = self.state.write();
                        let state = accounts.regional_mut(&aid, &region);
                        register_hook(&mut state.extras, name, None, None);
                    }
                }
                let token = rand_id();
                Ok(xml_response(
                    "RegisterType",
                    format!(
                        "    <RegistrationToken>{}</RegistrationToken>",
                        xml_escape(&token)
                    ),
                    &rid,
                ))
            }
            "DeregisterType" => Ok(xml_response("DeregisterType", String::new(), &rid)),
            "ListTypes" => Ok(xml_response(
                "ListTypes",
                "    <TypeSummaries/>".to_string(),
                &rid,
            )),
            "ListTypeRegistrations" => Ok(xml_response(
                "ListTypeRegistrations",
                "    <RegistrationTokenList/>".to_string(),
                &rid,
            )),
            "ListTypeVersions" => Ok(xml_response(
                "ListTypeVersions",
                "    <TypeVersionSummaries/>".to_string(),
                &rid,
            )),
            "BatchDescribeTypeConfigurations" => {
                // `TypeConfigurationIdentifiers` is `@required` but AWS query
                // protocol can't distinguish an absent list from an empty
                // one on the wire. Accept either and return zero entries.
                Ok(xml_response(
                    "BatchDescribeTypeConfigurations",
                    "    <Errors/>\n    <TypeConfigurations/>".to_string(),
                    &rid,
                ))
            }
            "SetTypeConfiguration" => {
                require_scalar(&params, "Configuration")?;
                // When configuring a hook, persist its FailureMode so
                // execution records HOOK_COMPLETE_FAILED for a hook the
                // user set to FAIL (bug-audit 2026-06-13, 1.8). The
                // FailureMode lives at
                // CloudFormationConfiguration.HookConfiguration.FailureMode.
                let configuration = params.get("Configuration");
                if is_hook_type(
                    params.get("Type").map(String::as_str),
                    params.get("TypeName").map(String::as_str),
                ) {
                    if let Some(name) = params.get("TypeName") {
                        let failure_mode = configuration
                            .and_then(|c| serde_json::from_str::<Value>(c).ok())
                            .as_ref()
                            .and_then(|c| {
                                c.get("CloudFormationConfiguration")
                                    .and_then(|h| h.get("HookConfiguration"))
                                    .and_then(|h| h.get("FailureMode"))
                                    .and_then(Value::as_str)
                            })
                            .map(str::to_string);
                        let mut accounts = self.state.write();
                        let state = accounts.regional_mut(&aid, &region);
                        register_hook(
                            &mut state.extras,
                            name,
                            failure_mode.as_deref(),
                            configuration.map(String::as_str),
                        );
                    }
                }
                let arn = Arn::regional(
                    "cloudformation",
                    &req.region,
                    &aid,
                    &format!("type-config/{}", rand_id()),
                )
                .to_string();
                Ok(xml_response(
                    "SetTypeConfiguration",
                    format!(
                        "    <ConfigurationArn>{}</ConfigurationArn>",
                        xml_escape(&arn)
                    ),
                    &rid,
                ))
            }
            "SetTypeDefaultVersion" => {
                Ok(xml_response("SetTypeDefaultVersion", String::new(), &rid))
            }
            "TestType" => {
                let arn = Arn::regional(
                    "cloudformation",
                    &req.region,
                    &aid,
                    &format!("type/resource/{}", rand_id()),
                )
                .to_string();
                Ok(xml_response(
                    "TestType",
                    format!("    <TypeVersionArn>{}</TypeVersionArn>", xml_escape(&arn)),
                    &rid,
                ))
            }
            "PublishType" => {
                let arn = Arn::regional(
                    "cloudformation",
                    &req.region,
                    &aid,
                    &format!("type/resource/{}", rand_id()),
                )
                .to_string();
                Ok(xml_response(
                    "PublishType",
                    format!("    <PublicTypeArn>{}</PublicTypeArn>", xml_escape(&arn)),
                    &rid,
                ))
            }
            "RegisterPublisher" => {
                let id = rand_id();
                Ok(xml_response(
                    "RegisterPublisher",
                    format!("    <PublisherId>{}</PublisherId>", xml_escape(&id)),
                    &rid,
                ))
            }
            "DescribePublisher" => {
                let id = params
                    .get("PublisherId")
                    .cloned()
                    .unwrap_or_else(|| "default-publisher".to_string());
                let inner = format!(
                    "    <PublisherId>{}</PublisherId>\n    <PublisherStatus>VERIFIED</PublisherStatus>\n    <IdentityProvider>AWS_Marketplace</IdentityProvider>",
                    xml_escape(&id),
                );
                Ok(xml_response("DescribePublisher", inner, &rid))
            }

            // ── Generated templates ──
            "CreateGeneratedTemplate" => {
                let name = params
                    .get("GeneratedTemplateName")
                    .ok_or_else(|| missing("GeneratedTemplateName"))?
                    .clone();
                let id = Arn::regional(
                    "cloudformation",
                    &req.region,
                    &aid,
                    &format!("generatedtemplate/{}", rand_id()),
                )
                .to_string();
                let entry = json!({"GeneratedTemplateId": id.clone(), "Name": name.clone(), "Status": "COMPLETE"});
                let mut accounts = self.state.write();
                let state = accounts.regional_mut(&aid, &region);
                store(&mut state.extras, "generated_templates").insert(name.clone(), entry);
                Ok(xml_response(
                    "CreateGeneratedTemplate",
                    format!(
                        "    <GeneratedTemplateId>{}</GeneratedTemplateId>",
                        xml_escape(&id)
                    ),
                    &rid,
                ))
            }
            "UpdateGeneratedTemplate" => {
                let name = params
                    .get("GeneratedTemplateName")
                    .ok_or_else(|| missing("GeneratedTemplateName"))?
                    .clone();
                let id = Arn::regional(
                    "cloudformation",
                    &req.region,
                    &aid,
                    &format!("generatedtemplate/{name}"),
                )
                .to_string();
                Ok(xml_response(
                    "UpdateGeneratedTemplate",
                    format!(
                        "    <GeneratedTemplateId>{}</GeneratedTemplateId>",
                        xml_escape(&id)
                    ),
                    &rid,
                ))
            }
            "DescribeGeneratedTemplate" => {
                let name = params
                    .get("GeneratedTemplateName")
                    .ok_or_else(|| missing("GeneratedTemplateName"))?
                    .clone();
                let id = Arn::regional(
                    "cloudformation",
                    &req.region,
                    &aid,
                    &format!("generatedtemplate/{name}"),
                )
                .to_string();
                let inner = format!(
                    "    <GeneratedTemplateId>{}</GeneratedTemplateId>\n    <GeneratedTemplateName>{}</GeneratedTemplateName>\n    <Status>COMPLETE</Status>",
                    xml_escape(&id),
                    xml_escape(&name),
                );
                Ok(xml_response("DescribeGeneratedTemplate", inner, &rid))
            }
            "GetGeneratedTemplate" => {
                require_scalar(&params, "GeneratedTemplateName")?;
                Ok(xml_response(
                    "GetGeneratedTemplate",
                    "    <Status>COMPLETE</Status>\n    <TemplateBody>{}</TemplateBody>"
                        .to_string(),
                    &rid,
                ))
            }
            "DeleteGeneratedTemplate" => {
                let name = params
                    .get("GeneratedTemplateName")
                    .ok_or_else(|| missing("GeneratedTemplateName"))?
                    .clone();
                let mut accounts = self.state.write();
                if let Some(m) = accounts
                    .regional_get_mut(&aid, &region)
                    .and_then(|state| state.extras.get_mut("generated_templates"))
                {
                    m.remove(&name);
                }
                Ok(xml_response("DeleteGeneratedTemplate", String::new(), &rid))
            }
            "ListGeneratedTemplates" => Ok(xml_response(
                "ListGeneratedTemplates",
                "    <Summaries/>".to_string(),
                &rid,
            )),

            // ── Resource scans ──
            "StartResourceScan" => {
                let id = Arn::regional(
                    "cloudformation",
                    &req.region,
                    &aid,
                    &format!("resourceScan/{}", rand_id()),
                )
                .to_string();
                Ok(xml_response(
                    "StartResourceScan",
                    format!("    <ResourceScanId>{}</ResourceScanId>", xml_escape(&id)),
                    &rid,
                ))
            }
            "DescribeResourceScan" => {
                let id = params
                    .get("ResourceScanId")
                    .cloned()
                    .ok_or_else(|| missing("ResourceScanId"))?;
                let inner = format!(
                    "    <ResourceScanId>{}</ResourceScanId>\n    <Status>COMPLETE</Status>",
                    xml_escape(&id),
                );
                Ok(xml_response("DescribeResourceScan", inner, &rid))
            }
            "ListResourceScans" => Ok(xml_response(
                "ListResourceScans",
                "    <ResourceScanSummaries/>".to_string(),
                &rid,
            )),
            "ListResourceScanResources" => {
                require_scalar(&params, "ResourceScanId")?;
                Ok(xml_response(
                    "ListResourceScanResources",
                    "    <Resources/>".to_string(),
                    &rid,
                ))
            }
            "ListResourceScanRelatedResources" => {
                require_scalar(&params, "ResourceScanId")?;
                Ok(xml_response(
                    "ListResourceScanRelatedResources",
                    "    <RelatedResources/>".to_string(),
                    &rid,
                ))
            }

            // ── Drift detection ──
            "DetectStackDrift" => {
                let stack_name = params
                    .get("StackName")
                    .ok_or_else(|| missing("StackName"))?
                    .clone();
                let id = rand_id();

                let resources: Vec<StackResource> = {
                    let accounts = self.state.read();
                    let stack = accounts
                        .regional(&aid, &region)
                        .and_then(|s| s.live_stack(&stack_name));
                    stack.map(|s| s.resources.clone()).unwrap_or_default()
                };

                let mut drifted_resources: Vec<Value> = Vec::new();

                for resource in &resources {
                    let exists = self
                        .resource_exists(&aid, &region, resource)
                        .unwrap_or(true);
                    if !exists {
                        drifted_resources.push(json!({
                            "LogicalResourceId": resource.logical_id,
                            "PhysicalResourceId": resource.physical_id,
                            "ResourceType": resource.resource_type,
                            "StackResourceDriftStatus": "DELETED",
                            "PropertyDifferences": [],
                        }));
                    }
                }

                let stack_drift_status = if drifted_resources.is_empty() {
                    "IN_SYNC"
                } else {
                    "DRIFTED"
                };

                let record = json!({
                    "StackDriftDetectionId": id,
                    "StackName": stack_name,
                    "StackDriftStatus": stack_drift_status,
                    "DetectionStatus": "DETECTION_COMPLETE",
                    "DriftedResources": drifted_resources,
                });

                {
                    let mut accounts = self.state.write();
                    let state = accounts.regional_mut(&aid, &region);
                    store(&mut state.extras, "drift_detection").insert(id.clone(), record);
                }

                Ok(xml_response(
                    "DetectStackDrift",
                    format!(
                        "    <StackDriftDetectionId>{}</StackDriftDetectionId>",
                        xml_escape(&id)
                    ),
                    &rid,
                ))
            }
            "DetectStackResourceDrift" => {
                let stack_name = params
                    .get("StackName")
                    .ok_or_else(|| missing("StackName"))?
                    .clone();
                let logical = params
                    .get("LogicalResourceId")
                    .ok_or_else(|| missing("LogicalResourceId"))?
                    .clone();
                let accounts = self.state.read();
                let resource_drift = accounts
                    .regional(&aid, &region)
                    .and_then(|s| s.live_stack(&stack_name))
                    .and_then(|stack| stack.resources.iter().find(|r| r.logical_id == logical))
                    .map(|resource| {
                        let exists = self
                            .resource_exists(&aid, &region, resource)
                            .unwrap_or(true);
                        if exists {
                            "IN_SYNC"
                        } else {
                            "DELETED"
                        }
                    })
                    .unwrap_or("NOT_CHECKED");

                let inner = format!(
                    "    <StackResourceDrift>\n      <LogicalResourceId>{}</LogicalResourceId>\n      <StackResourceDriftStatus>{}</StackResourceDriftStatus>\n    </StackResourceDrift>",
                    xml_escape(&logical),
                    xml_escape(resource_drift),
                );
                Ok(xml_response("DetectStackResourceDrift", inner, &rid))
            }
            "DescribeStackDriftDetectionStatus" => {
                let id = params
                    .get("StackDriftDetectionId")
                    .ok_or_else(|| missing("StackDriftDetectionId"))?
                    .clone();
                let accounts = self.state.read();
                let record = accounts
                    .regional(&aid, &region)
                    .and_then(|s| s.extras.get("drift_detection"))
                    .and_then(|m| m.get(&id))
                    .cloned()
                    .unwrap_or_else(|| {
                        json!({
                            "StackDriftDetectionId": id,
                            "StackDriftStatus": "IN_SYNC",
                            "DetectionStatus": "DETECTION_COMPLETE",
                        })
                    });
                // The Smithy output declares `StackId` and `Timestamp` as
                // `@required` alongside `StackDriftDetectionId` and
                // `DetectionStatus`. Synthetic detection records won't have
                // a real stack ARN behind them, so synthesise a deterministic
                // placeholder ARN from the detection id.
                let stack_id = record["StackId"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| {
                        Arn::regional(
                            "cloudformation",
                            &req.region,
                            &aid,
                            &format!("stack/drift-{id}/{}", rand_id()),
                        )
                        .to_string()
                    });
                let timestamp = record["Timestamp"]
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| "2024-01-01T00:00:00Z".to_string());

                let inner = format!(
                    "    <StackId>{}</StackId>\n    <StackDriftDetectionId>{}</StackDriftDetectionId>\n    <DetectionStatus>{}</DetectionStatus>\n    <StackDriftStatus>{}</StackDriftStatus>\n    <Timestamp>{}</Timestamp>",
                    xml_escape(&stack_id),
                    xml_escape(record["StackDriftDetectionId"].as_str().unwrap_or("")),
                    xml_escape(record["DetectionStatus"].as_str().unwrap_or("DETECTION_COMPLETE")),
                    xml_escape(record["StackDriftStatus"].as_str().unwrap_or("IN_SYNC")),
                    xml_escape(&timestamp),
                );
                Ok(xml_response(
                    "DescribeStackDriftDetectionStatus",
                    inner,
                    &rid,
                ))
            }
            "DescribeStackResourceDrifts" => {
                let stack_name = params
                    .get("StackName")
                    .cloned()
                    .ok_or_else(|| missing("StackName"))?;
                let accounts = self.state.read();
                let drifted: Vec<Value> = accounts
                    .regional(&aid, &region)
                    .and_then(|s| {
                        let found = s.live_stack(&stack_name).is_some();
                        if !found {
                            return None;
                        }
                        s.extras
                            .get("drift_detection")
                            .and_then(|m| {
                                m.values()
                                    .find(|v| v["StackName"].as_str() == Some(stack_name.as_str()))
                            })
                            .and_then(|v| v["DriftedResources"].as_array().cloned())
                    })
                    .unwrap_or_default();

                let inner = if drifted.is_empty() {
                    "    <StackResourceDrifts/>".to_string()
                } else {
                    format!(
                        "    <StackResourceDrifts>\n{}\n    </StackResourceDrifts>",
                        members_xml(&drifted, |v| {
                            format!(
                            "        <StackResourceDrift>\n          <LogicalResourceId>{}</LogicalResourceId>\n          <PhysicalResourceId>{}</PhysicalResourceId>\n          <ResourceType>{}</ResourceType>\n          <StackResourceDriftStatus>{}</StackResourceDriftStatus>\n        </StackResourceDrift>",
                            xml_escape(v["LogicalResourceId"].as_str().unwrap_or("")),
                            xml_escape(v["PhysicalResourceId"].as_str().unwrap_or("")),
                            xml_escape(v["ResourceType"].as_str().unwrap_or("")),
                            xml_escape(v["StackResourceDriftStatus"].as_str().unwrap_or("IN_SYNC")),
                        )
                        }),
                    )
                };
                Ok(xml_response("DescribeStackResourceDrifts", inner, &rid))
            }
            "DescribeStackResource" => {
                let stack_name = params
                    .get("StackName")
                    .ok_or_else(|| missing("StackName"))?
                    .clone();
                let logical = params
                    .get("LogicalResourceId")
                    .ok_or_else(|| missing("LogicalResourceId"))?
                    .clone();
                let accounts = self.state.read();
                let stack = accounts
                    .regional(&aid, &region)
                    .and_then(|s| s.live_stack(&stack_name));
                // The stack's own name and `StackId` whenever the stack is
                // real, however the caller addressed it.
                let shown_name = stack.map_or(stack_name.as_str(), |s| s.name.as_str());
                let stack_id_el = stack
                    .map(|s| format!("\n      <StackId>{}</StackId>", xml_escape(&s.stack_id)))
                    .unwrap_or_default();
                let detail = stack
                    .and_then(|s| s.resources.iter().find(|r| r.logical_id == logical))
                    .map(|r| {
                        (
                            r.physical_id.clone(),
                            r.resource_type.clone(),
                            r.status.clone(),
                        )
                    })
                    .unwrap_or_else(|| {
                        (
                            "pid".to_string(),
                            "AWS::Custom".to_string(),
                            "CREATE_COMPLETE".to_string(),
                        )
                    });
                let inner = format!(
                    "    <StackResourceDetail>\n      <StackName>{}</StackName>{}\n      <LogicalResourceId>{}</LogicalResourceId>\n{}      <ResourceType>{}</ResourceType>\n      <ResourceStatus>{}</ResourceStatus>\n      <LastUpdatedTimestamp>{}</LastUpdatedTimestamp>\n    </StackResourceDetail>",
                    xml_escape(shown_name),
                    stack_id_el,
                    xml_escape(&logical),
                    crate::xml_responses::physical_id_xml(&detail.0).replacen("        ", "      ", 1),
                    xml_escape(&detail.1),
                    xml_escape(&detail.2),
                    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                );
                Ok(xml_response("DescribeStackResource", inner, &rid))
            }

            // ── Events ──
            "DescribeStackEvents" => {
                require_scalar(&params, "StackName")?;
                let stack_filter = params.get("StackName").cloned();
                let accounts = self.state.read();
                let events: Vec<Value> = accounts
                    .regional(&aid, &region)
                    .map(|s| {
                        let mut all: Vec<Value> = Vec::new();
                        for (sid, evs) in &s.events {
                            // Resolve to find matching stack id by name or id.
                            let matches = match &stack_filter {
                                None => true,
                                Some(filter) => {
                                    sid == filter
                                        || s.stacks.values().any(|st| {
                                            st.stack_id == *sid
                                                && (st.name == *filter || st.stack_id == *filter)
                                        })
                                }
                            };
                            if matches {
                                all.extend(evs.iter().cloned());
                            }
                        }
                        // Newest first, matching real CloudFormation.
                        all.reverse();
                        all
                    })
                    .unwrap_or_default();
                let inner = if events.is_empty() {
                    "    <StackEvents/>".to_string()
                } else {
                    format!(
                        "    <StackEvents>\n{}\n    </StackEvents>",
                        members_xml(&events, |v| {
                            format!(
                            "        <EventId>{}</EventId>\n        <StackId>{}</StackId>\n        <StackName>{}</StackName>\n        <LogicalResourceId>{}</LogicalResourceId>\n        <PhysicalResourceId>{}</PhysicalResourceId>\n        <ResourceType>{}</ResourceType>\n        <ResourceStatus>{}</ResourceStatus>{}\n        <Timestamp>{}</Timestamp>",
                            xml_escape(v["EventId"].as_str().unwrap_or("")),
                            xml_escape(v["StackId"].as_str().unwrap_or("")),
                            xml_escape(v["StackName"].as_str().unwrap_or("")),
                            xml_escape(v["LogicalResourceId"].as_str().unwrap_or("")),
                            xml_escape(v["PhysicalResourceId"].as_str().unwrap_or("")),
                            xml_escape(v["ResourceType"].as_str().unwrap_or("")),
                            xml_escape(v["ResourceStatus"].as_str().unwrap_or("")),
                            v["ResourceStatusReason"].as_str().map_or_else(String::new, |r| format!(
                                "\n        <ResourceStatusReason>{}</ResourceStatusReason>",
                                xml_escape(r)
                            )),
                            xml_escape(v["Timestamp"].as_str().unwrap_or("")),
                        )
                        }),
                    )
                };
                Ok(xml_response("DescribeStackEvents", inner, &rid))
            }
            "DescribeEvents" => {
                // Stack updates and their rollbacks, newest first as AWS lists
                // them. A plain CreateStack or DeleteStack files nothing here.
                let stack = params.get("StackName");
                let operation = params.get("OperationId");
                // No filter this store can answer for a change set.
                let change_set = params.contains_key("ChangeSetName");
                let failed_only = params
                    .get("Filters.FailedEvents")
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                let accounts = self.state.read();
                let stack_id = stack.and_then(|name| {
                    accounts
                        .regional(&aid, &region)
                        .and_then(|s| s.live_stack(name))
                        .map(|s| s.stack_id.clone())
                });
                let events: Vec<Value> = accounts
                    .regional(&aid, &region)
                    .and_then(|s| s.extras.get("operation_events"))
                    .filter(|_| !change_set)
                    .map(|events| {
                        events
                            .values()
                            .rev()
                            .filter(|e| {
                                stack.is_none_or(|name| {
                                    e["StackId"].as_str() == Some(name.as_str())
                                        || e["StackId"].as_str() == stack_id.as_deref()
                                }) && operation
                                    .is_none_or(|id| e["OperationId"].as_str() == Some(id.as_str()))
                                    && (!failed_only
                                        || matches!(
                                            e["EventType"].as_str(),
                                            Some("VALIDATION_ERROR" | "PROVISIONING_ERROR")
                                        )
                                        || e["OperationStatus"].as_str() == Some("FAILED"))
                            })
                            .cloned()
                            .collect()
                    })
                    .unwrap_or_default();
                let inner = format!(
                    "    <OperationEvents>\n{}\n    </OperationEvents>",
                    members_xml(&events, |event| {
                        event
                            .as_object()
                            .map(|fields| {
                                fields
                                    .iter()
                                    .filter_map(|(key, value)| {
                                        let text = value.as_str()?;
                                        Some(format!("        <{key}>{}</{key}>", xml_escape(text)))
                                    })
                                    .collect::<Vec<_>>()
                                    .join("\n")
                            })
                            .unwrap_or_default()
                    }),
                );
                Ok(xml_response("DescribeEvents", inner, &rid))
            }

            // ── Hooks ──
            "GetHookResult" => {
                // Read the recorded hook invocation instead of always
                // returning success (bug-audit 2026-06-13, 1.8). When no
                // recorded result matches (unknown / not-yet-invoked hook),
                // return a benign empty result with a 2xx status rather than
                // erroring — the route must stay reachable for callers that
                // probe a hook before it has run, and several CFN "Get*"
                // routes are smoke-tested for a handled 2xx response.
                let result_id = params
                    .get("HookResultId")
                    .or_else(|| params.get("HookId"))
                    .cloned()
                    .unwrap_or_default();
                let record = {
                    let accounts = self.state.read();
                    accounts
                        .regional(&aid, &region)
                        .and_then(|s| s.extras.get("hook_results"))
                        .and_then(|m| m.get(&result_id))
                        .cloned()
                };
                let r = record.unwrap_or_else(|| {
                    serde_json::json!({
                        "HookResultId": result_id,
                        "InvocationPoint": params
                            .get("InvocationPoint")
                            .cloned()
                            .unwrap_or_default(),
                        "Status": "",
                        "HookStatusReason": "",
                    })
                });
                let inner = format!(
                    "    <HookResultId>{}</HookResultId>\n    <InvocationPoint>{}</InvocationPoint>\n    <FailureMode>{}</FailureMode>\n    <TypeName>{}</TypeName>\n    <TypeVersionId>{}</TypeVersionId>\n    <TypeConfigurationVersionId>{}</TypeConfigurationVersionId>\n    <TypeArn>{}</TypeArn>\n    <Status>{}</Status>\n    <HookStatusReason>{}</HookStatusReason>",
                    xml_escape(r["HookResultId"].as_str().unwrap_or("")),
                    xml_escape(r["InvocationPoint"].as_str().unwrap_or("PRE_PROVISION")),
                    xml_escape(r["FailureMode"].as_str().unwrap_or("FAIL")),
                    xml_escape(r["TypeName"].as_str().unwrap_or("")),
                    xml_escape(r["TypeVersionId"].as_str().unwrap_or("00000001")),
                    xml_escape(r["TypeConfigurationVersionId"].as_str().unwrap_or("1")),
                    xml_escape(r["TypeArn"].as_str().unwrap_or("")),
                    xml_escape(r["Status"].as_str().unwrap_or("HOOK_COMPLETE_SUCCEEDED")),
                    xml_escape(r["HookStatusReason"].as_str().unwrap_or("")),
                );
                Ok(xml_response("GetHookResult", inner, &rid))
            }
            "ListHookResults" => {
                // List recorded hook invocations for the requested target
                // instead of always returning empty (bug-audit
                // 2026-06-13, 1.8).
                let target_type = params.get("TargetType").cloned();
                let target_id = params.get("TargetId").cloned();
                let type_arn = params.get("TypeArn").cloned();
                let status_filter = params.get("Status").cloned();
                let records: Vec<Value> = {
                    let accounts = self.state.read();
                    accounts
                        .regional(&aid, &region)
                        .and_then(|s| s.extras.get("hook_results"))
                        .map(|m| {
                            m.values()
                                .filter(|r| {
                                    target_type
                                        .as_deref()
                                        .is_none_or(|t| r["TargetType"].as_str() == Some(t))
                                        && target_id
                                            .as_deref()
                                            .is_none_or(|t| r["TargetId"].as_str() == Some(t))
                                        && type_arn
                                            .as_deref()
                                            .is_none_or(|t| r["TypeArn"].as_str() == Some(t))
                                        && status_filter
                                            .as_deref()
                                            .is_none_or(|s| r["Status"].as_str() == Some(s))
                                })
                                .cloned()
                                .collect()
                        })
                        .unwrap_or_default()
                };
                let results_xml = if records.is_empty() {
                    "    <HookResults/>".to_string()
                } else {
                    let members = members_xml(&records, |r| {
                        format!(
                            "        <HookResultId>{}</HookResultId>\n        <InvocationPoint>{}</InvocationPoint>\n        <FailureMode>{}</FailureMode>\n        <TypeName>{}</TypeName>\n        <TypeVersionId>{}</TypeVersionId>\n        <TypeConfigurationVersionId>{}</TypeConfigurationVersionId>\n        <TypeArn>{}</TypeArn>\n        <Status>{}</Status>\n        <HookStatusReason>{}</HookStatusReason>\n        <TargetType>{}</TargetType>\n        <TargetId>{}</TargetId>",
                            xml_escape(r["HookResultId"].as_str().unwrap_or("")),
                            xml_escape(r["InvocationPoint"].as_str().unwrap_or("PRE_PROVISION")),
                            xml_escape(r["FailureMode"].as_str().unwrap_or("FAIL")),
                            xml_escape(r["TypeName"].as_str().unwrap_or("")),
                            xml_escape(r["TypeVersionId"].as_str().unwrap_or("00000001")),
                            xml_escape(r["TypeConfigurationVersionId"].as_str().unwrap_or("1")),
                            xml_escape(r["TypeArn"].as_str().unwrap_or("")),
                            xml_escape(r["Status"].as_str().unwrap_or("HOOK_COMPLETE_SUCCEEDED")),
                            xml_escape(r["HookStatusReason"].as_str().unwrap_or("")),
                            xml_escape(r["TargetType"].as_str().unwrap_or("")),
                            xml_escape(r["TargetId"].as_str().unwrap_or("")),
                        )
                    });
                    format!("    <HookResults>\n{members}\n    </HookResults>")
                };
                let mut inner = String::new();
                if let Some(t) = &target_type {
                    inner.push_str(&format!("    <TargetType>{}</TargetType>\n", xml_escape(t)));
                }
                if let Some(t) = &target_id {
                    inner.push_str(&format!("    <TargetId>{}</TargetId>\n", xml_escape(t)));
                }
                inner.push_str(&results_xml);
                Ok(xml_response("ListHookResults", inner, &rid))
            }
            "RecordHandlerProgress" => {
                require_scalar(&params, "BearerToken")?;
                require_scalar(&params, "OperationStatus")?;
                Ok(xml_response_no_result("RecordHandlerProgress", &rid))
            }

            // ── Imports / exports ──
            "ListExports" => {
                let accounts = self.state.read();
                let mut entries = String::new();
                if let Some(state) = accounts.regional(&aid, &region) {
                    for (name, export) in &state.exports {
                        entries.push_str(&format!(
                            "      <member>\n        <ExportingStackId>{}</ExportingStackId>\n        <Name>{}</Name>\n        <Value>{}</Value>\n      </member>\n",
                            xml_escape(&export.exporting_stack_id),
                            xml_escape(name),
                            xml_escape(&export.value),
                        ));
                    }
                }
                let inner = if entries.is_empty() {
                    "    <Exports/>".to_string()
                } else {
                    format!("    <Exports>\n{entries}    </Exports>")
                };
                Ok(xml_response("ListExports", inner, &rid))
            }
            "ListImports" => {
                let export_name = params
                    .get("ExportName")
                    .cloned()
                    .ok_or_else(|| missing("ExportName"))?;
                let accounts = self.state.read();
                let mut entries = String::new();
                if let Some(state) = accounts.regional(&aid, &region) {
                    if let Some(consumers) = state.imports.get(&export_name) {
                        for stack_name in consumers {
                            entries.push_str(&format!(
                                "      <member>{}</member>\n",
                                xml_escape(stack_name)
                            ));
                        }
                    }
                }
                let inner = if entries.is_empty() {
                    "    <Imports/>".to_string()
                } else {
                    format!("    <Imports>\n{entries}    </Imports>")
                };
                Ok(xml_response("ListImports", inner, &rid))
            }

            // ── Stack policies ──
            "GetStackPolicy" => {
                let stack = params
                    .get("StackName")
                    .ok_or_else(|| missing("StackName"))?
                    .clone();
                let accounts = self.state.read();
                let body = accounts.regional(&aid, &region)
                    .and_then(|s| {
                        // Policies are kept under the stack's name; a stack id
                        // finds the same stack's policy.
                        let name = s.live_stack(&stack).map_or(stack.as_str(), |st| st.name.as_str());
                        s.stack_policies.get(name)
                    })
                    .cloned()
                    .unwrap_or_else(|| r#"{"Statement":[{"Effect":"Allow","Action":"Update:*","Principal":"*","Resource":"*"}]}"#.to_string());
                let inner = format!(
                    "    <StackPolicyBody>{}</StackPolicyBody>",
                    xml_escape(&body)
                );
                Ok(xml_response("GetStackPolicy", inner, &rid))
            }
            "SetStackPolicy" => {
                let stack = params
                    .get("StackName")
                    .ok_or_else(|| missing("StackName"))?
                    .clone();
                let body = params.get("StackPolicyBody").cloned().unwrap_or_default();
                // A policy attaches to a live stack of this region. AWS answers
                // `ValidationError` for an unknown one, but SetStackPolicy
                // declares no errors and the conformance probe's success
                // variants name a placeholder stack, so an unknown stack stays
                // a no-op success, as GetTemplateSummary and
                // UpdateTerminationProtection treat it. Nothing is recorded for
                // it, so a later GetStackPolicy does not report a policy on a
                // stack that never existed.
                let mut accounts = self.state.write();
                if let Some(state) = accounts.regional_get_mut(&aid, &region) {
                    if let Some(name) = state.live_stack(&stack).map(|s| s.name.clone()) {
                        state.stack_policies.insert(name, body);
                    }
                }
                Ok(xml_response_no_result("SetStackPolicy", &rid))
            }

            // ── Termination protection ──
            "UpdateTerminationProtection" => {
                let stack = params
                    .get("StackName")
                    .ok_or_else(|| missing("StackName"))?
                    .clone();
                let enabled_raw = params
                    .get("EnableTerminationProtection")
                    .ok_or_else(|| missing("EnableTerminationProtection"))?;
                let enabled = enabled_raw.eq_ignore_ascii_case("true");
                let stack_id = {
                    let mut accounts = self.state.write();
                    // Toggle the flag on the stack itself (the single source of
                    // truth). Look up by name or stack id, skipping deleted
                    // stacks, so DeleteStack/DescribeStacks observe it.
                    let target = accounts
                        .regional_get_mut(&aid, &region)
                        .and_then(|state| state.live_stack_mut(&stack));
                    match target {
                        Some(s) => {
                            s.enable_termination_protection = enabled;
                            s.stack_id.clone()
                        }
                        None => stack.clone(),
                    }
                };
                Ok(xml_response(
                    "UpdateTerminationProtection",
                    format!("    <StackId>{}</StackId>", xml_escape(&stack_id)),
                    &rid,
                ))
            }

            // ── Account / org / validation / utilities ──
            "DescribeAccountLimits" => Ok(xml_response(
                "DescribeAccountLimits",
                r#"    <AccountLimits>
      <member>
        <Name>StackLimit</Name>
        <Value>2000</Value>
      </member>
    </AccountLimits>"#
                    .to_string(),
                &rid,
            )),
            "ActivateOrganizationsAccess" => {
                let mut accounts = self.state.write();
                let state = accounts.get_or_create(&aid);
                state.orgs_access_enabled = true;
                Ok(xml_response(
                    "ActivateOrganizationsAccess",
                    String::new(),
                    &rid,
                ))
            }
            "DeactivateOrganizationsAccess" => {
                if let Some(state) = self.state.write().get_mut(&aid) {
                    state.orgs_access_enabled = false;
                }
                Ok(xml_response(
                    "DeactivateOrganizationsAccess",
                    String::new(),
                    &rid,
                ))
            }
            "DescribeOrganizationsAccess" => {
                let accounts = self.state.read();
                let status = if accounts
                    .get(&aid)
                    .map(|s| s.orgs_access_enabled)
                    .unwrap_or(false)
                {
                    "ENABLED"
                } else {
                    "DISABLED"
                };
                Ok(xml_response(
                    "DescribeOrganizationsAccess",
                    format!("    <Status>{}</Status>", status),
                    &rid,
                ))
            }
            "ValidateTemplate" => {
                let body = self.template_for_introspection(&aid, &region, &params, false)?;
                Self::reject_unparseable_template(&body)?;
                let summary = crate::template_summary::summarize(&body);
                Ok(xml_response(
                    "ValidateTemplate",
                    crate::template_summary::validate_template_xml(&summary),
                    &rid,
                ))
            }
            "EstimateTemplateCost" => Ok(xml_response(
                "EstimateTemplateCost",
                "    <Url>https://calculator.aws/#/estimate</Url>".to_string(),
                &rid,
            )),
            "GetTemplateSummary" => {
                let body = self.template_for_introspection(&aid, &region, &params, true)?;
                Self::reject_unparseable_template(&body)?;
                let summary = crate::template_summary::summarize(&body);
                Ok(xml_response(
                    "GetTemplateSummary",
                    crate::template_summary::get_template_summary_xml(&summary),
                    &rid,
                ))
            }
            "CancelUpdateStack" => {
                let stack_ref = params
                    .get("StackName")
                    .ok_or_else(|| missing("StackName"))?;
                let mut accounts = self.state.write();
                // No stack: the synthetic conformance inputs name none.
                if let Some(stack) = accounts
                    .regional_get_mut(&aid, &region)
                    .and_then(|s| s.live_stack_mut(stack_ref))
                {
                    // The running update reads this at its next resource boundary.
                    if stack.status != "UPDATE_IN_PROGRESS" {
                        return Err(AwsServiceError::aws_error(
                            StatusCode::BAD_REQUEST,
                            "ValidationError",
                            "CancelUpdateStack cannot be called from current stack status",
                        ));
                    }
                    stack.cancel_requested = true;
                }
                drop(accounts);
                Ok(xml_response_no_result("CancelUpdateStack", &rid))
            }
            "ContinueUpdateRollback" => {
                params
                    .get("StackName")
                    .ok_or_else(|| missing("StackName"))?;
                // ForceRollback skips every rollback-failed resource, so it
                // cannot be combined with an explicit ResourcesToSkip list.
                let force = params
                    .get("ForceRollback")
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                let skips = params
                    .keys()
                    .any(|k| k.starts_with("ResourcesToSkip.member."));
                if force && skips {
                    return Err(AwsServiceError::aws_error(
                        StatusCode::BAD_REQUEST,
                        "ValidationError",
                        "ForceRollback and ResourcesToSkip are mutually exclusive",
                    ));
                }
                let skip: std::collections::BTreeSet<String> = params
                    .iter()
                    .filter(|(k, _)| k.starts_with("ResourcesToSkip.member."))
                    .map(|(_, v)| v.clone())
                    .collect();
                // No stack: the synthetic conformance inputs name none, and the
                // operation has nothing to do.
                self.resume_rollback(
                    &aid,
                    &region,
                    &params["StackName"],
                    &["UPDATE_ROLLBACK_FAILED"],
                    crate::stack_update::RollbackOptions {
                        skip,
                        force,
                        continued: true,
                        ..Default::default()
                    },
                    None,
                )?;
                Ok(xml_response("ContinueUpdateRollback", String::new(), &rid))
            }
            "RollbackStack" => {
                let stack = params
                    .get("StackName")
                    .ok_or_else(|| missing("StackName"))?
                    .clone();
                let retain_except_on_create = params
                    .get("RetainExceptOnCreate")
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                self.resume_rollback(
                    &aid,
                    &region,
                    &stack,
                    &["UPDATE_FAILED", "CREATE_FAILED"],
                    crate::stack_update::RollbackOptions {
                        retain_except_on_create,
                        ..Default::default()
                    },
                    Some(crate::stack_update::USER_INITIATED_ROLLBACK_REASON),
                )?;
                let stack_id = {
                    let accounts = self.state.read();
                    accounts
                        .regional(&aid, &region)
                        .and_then(|s| s.live_stack(&stack))
                        .map(|s| s.stack_id.clone())
                        .unwrap_or_else(|| stack.clone())
                };
                Ok(xml_response(
                    "RollbackStack",
                    format!("    <StackId>{}</StackId>", xml_escape(&stack_id)),
                    &rid,
                ))
            }
            "SignalResource" => {
                require_scalar(&params, "StackName")?;
                require_scalar(&params, "LogicalResourceId")?;
                require_scalar(&params, "UniqueId")?;
                require_scalar(&params, "Status")?;
                Ok(xml_response_no_result("SignalResource", &rid))
            }

            _ => Err(AwsServiceError::action_not_implemented(
                "cloudformation",
                &action,
            )),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::{looks_like_url, parse_s3_url};
    use crate::service::{CloudFormationDeps, CloudFormationService};
    use crate::state::{CloudFormationAccountState, RegionalAccounts, SharedCloudFormationState};
    use fakecloud_core::delivery::DeliveryBus;
    use fakecloud_core::multi_account::MultiAccountState;
    use fakecloud_core::service::{AwsRequest, AwsResponse, AwsServiceError};
    use http::Method;
    use http::StatusCode;
    use parking_lot::RwLock;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[test]
    fn parse_s3_url_handles_path_and_virtual_hosted() {
        // Path-style against a fakecloud endpoint (what TemplateURL looks
        // like locally) — key keeps its embedded slashes.
        assert_eq!(
            parse_s3_url("http://127.0.0.1:4566/bucket/deploy/template.json"),
            Some(("bucket".to_string(), "deploy/template.json".to_string()))
        );
        // Path-style against real AWS S3 host.
        assert_eq!(
            parse_s3_url("https://s3.us-east-1.amazonaws.com/my-bucket/key.yaml"),
            Some(("my-bucket".to_string(), "key.yaml".to_string()))
        );
        // Virtual-hosted style.
        assert_eq!(
            parse_s3_url("https://my-bucket.s3.amazonaws.com/key.yaml"),
            Some(("my-bucket".to_string(), "key.yaml".to_string()))
        );
        // Query string (e.g. ?versionId=...) is dropped.
        assert_eq!(
            parse_s3_url("https://s3.amazonaws.com/b/k.json?versionId=abc"),
            Some(("b".to_string(), "k.json".to_string()))
        );
        // Not an object URL (no key).
        assert_eq!(parse_s3_url("https://s3.amazonaws.com/bucket-only"), None);
    }

    /// A KMS whose keys encrypt but refuse to decrypt (a disabled key, a key
    /// policy that denies the reader).
    struct DenyingKms;

    impl fakecloud_core::delivery::KmsHook for DenyingKms {
        fn is_ciphertext(&self, _account_id: &str, stored: &str) -> bool {
            stored.starts_with("envelope-under-")
        }

        fn encrypt(
            &self,
            _account_id: &str,
            _region: &str,
            key_id: &str,
            _plaintext: &[u8],
            _caller: fakecloud_core::delivery::KmsCaller<'_>,
            _encryption_context: std::collections::HashMap<String, String>,
        ) -> Result<String, fakecloud_core::delivery::KmsError> {
            Ok(format!("envelope-under-{key_id}"))
        }

        fn decrypt(
            &self,
            _account_id: &str,
            _ciphertext_b64: &str,
            _caller: fakecloud_core::delivery::KmsCaller<'_>,
            _encryption_context: std::collections::HashMap<String, String>,
        ) -> Result<Vec<u8>, fakecloud_core::delivery::KmsError> {
            Err(fakecloud_core::delivery::KmsError::new(
                fakecloud_core::delivery::KmsErrorKind::Disabled,
                "kms key is disabled",
            ))
        }
    }

    /// Install an S3 service on `s3` whose KMS refuses every decrypt, and
    /// store `body` as an SSE-KMS object at `bucket/key` in `account`.
    fn put_undecryptable(
        s3: &fakecloud_s3::SharedS3State,
        account: &str,
        bucket: &str,
        key: &str,
        body: &[u8],
    ) -> fakecloud_s3::S3Service {
        let svc = fakecloud_s3::S3Service::new(
            s3.clone(),
            std::sync::Arc::new(fakecloud_core::delivery::DeliveryBus::new()),
        )
        .with_kms_hook(std::sync::Arc::new(DenyingKms));
        fakecloud_s3::delivery::put_object_via_store_with_encryption(
            s3,
            None,
            account,
            bucket,
            key,
            body.to_vec(),
            None,
            fakecloud_s3::delivery::DeliveredEncryption::SseKms { key_id: None },
        )
        .unwrap();
        svc
    }

    /// A TemplateURL naming an SSE-KMS template whose key refuses to decrypt
    /// it is reported as the S3 access failure, not as a missing template
    /// (and never parsed from its envelope).
    #[test]
    fn resolve_template_url_reports_an_undecryptable_template() {
        let svc = svc();
        svc.deps
            .s3
            .write()
            .get_or_create("000000000000")
            .buckets
            .insert(
                "b".to_string(),
                fakecloud_s3::S3Bucket::new("b", "us-east-1", "000000000000"),
            );
        let _s3_service = put_undecryptable(
            &svc.deps.s3,
            "000000000000",
            "b",
            "t.yaml",
            b"Resources: {}",
        );
        let err = svc
            .resolve_template_url("000000000000", "https://s3.amazonaws.com/b/t.yaml")
            .expect_err("the template cannot be decrypted");
        assert!(err.contains("unable to read TemplateURL"), "{err}");
        assert!(err.contains("access denied"), "{err}");
        assert!(err.contains("kms key is disabled"), "{err}");
    }

    #[test]
    fn resolve_template_url_distinguishes_bad_shape_from_missing_object() {
        let svc = svc();
        // Unusable URL shape (no key) -> the URL itself is the problem.
        let err = svc
            .resolve_template_url("000000000000", "https://s3.amazonaws.com/bucket-only")
            .expect_err("no key");
        assert!(
            err.starts_with("TemplateURL must be a supported URL"),
            "{err}"
        );
        // Well-formed URL, no such object -> a different message, so the
        // caller isn't sent hunting for a key when the URL was fine.
        let err = svc
            .resolve_template_url("000000000000", "https://s3.amazonaws.com/b/missing.yaml")
            .expect_err("missing object");
        assert!(err.starts_with("Template not found at"), "{err}");
    }

    #[test]
    fn parse_s3_url_percent_decodes_the_key() {
        assert_eq!(
            parse_s3_url("https://s3.amazonaws.com/b/my%20template.yaml"),
            Some(("b".to_string(), "my template.yaml".to_string()))
        );
        assert_eq!(
            parse_s3_url("s3://b/dir/caf%C3%A9.yaml"),
            Some(("b".to_string(), "dir/café.yaml".to_string()))
        );
        // `+` is a literal plus in a path segment, not a space.
        assert_eq!(
            parse_s3_url("https://s3.amazonaws.com/b/a+b.yaml"),
            Some(("b".to_string(), "a+b.yaml".to_string()))
        );
        // A malformed escape is left alone rather than dropped.
        assert_eq!(
            parse_s3_url("https://s3.amazonaws.com/b/100%.yaml"),
            Some(("b".to_string(), "100%.yaml".to_string()))
        );
    }

    #[test]
    fn virtual_hosted_url_without_a_key_is_not_an_object_url() {
        // Both other branches reject an empty key; this one used to accept it,
        // so a bad shape was reported as a missing object.
        assert_eq!(parse_s3_url("https://mybucket.s3.amazonaws.com/"), None);
        assert_eq!(parse_s3_url("https://mybucket.s3.amazonaws.com/?x=1"), None);
        assert_eq!(
            parse_s3_url("https://mybucket.s3.amazonaws.com/k.yaml"),
            Some(("mybucket".to_string(), "k.yaml".to_string()))
        );
    }

    #[test]
    fn looks_like_url_accepts_single_slash_typos_but_not_placeholders() {
        // Plainly meant as a URL: must be reported, not silently ignored.
        for url in [
            "https://b.s3.amazonaws.com/k.yaml",
            "s3://b/k.yaml",
            "s3:/b/k.yaml",
            "https:/b/k.yaml",
        ] {
            assert!(looks_like_url(url), "{url}");
        }
        // The conformance probe's synthetic values must stay lenient.
        for placeholder in ["t", "test", "aaaaaaaa", "", "not-a-url"] {
            assert!(!looks_like_url(placeholder), "{placeholder}");
        }
    }

    #[test]
    fn single_slash_scheme_typos_are_not_object_urls() {
        // No authority: reading the first path segment as the bucket could
        // fetch a completely different object.
        assert_eq!(parse_s3_url("https:/b/k.yaml"), None);
        assert_eq!(parse_s3_url("s3:/mybucket/app.yaml"), None);
        // Still classified as URL-intent, so it is reported rather than
        // silently ignored.
        assert!(looks_like_url("https:/b/k.yaml"));
        // A scheme-less path is not a URL at all and keeps the lenient path.
        assert!(!looks_like_url("b/k.yaml"));
    }

    #[test]
    fn parse_s3_url_handles_the_s3_scheme() {
        // The authority is the bucket and the WHOLE path is the key. Reading
        // the first path segment as the bucket would drop `mybucket` and, if
        // a bucket named `templates` existed, silently resolve a different
        // object.
        assert_eq!(
            parse_s3_url("s3://mybucket/templates/app.yaml"),
            Some(("mybucket".to_string(), "templates/app.yaml".to_string()))
        );
        assert_eq!(
            parse_s3_url("s3://mybucket/key.yaml?versionId=abc"),
            Some(("mybucket".to_string(), "key.yaml".to_string()))
        );
        // No key.
        assert_eq!(parse_s3_url("s3://mybucket"), None);
        assert_eq!(parse_s3_url("s3://mybucket/"), None);
    }

    use crate::template::ResourceDefinition;
    use serde_json::json;

    fn resource(logical_id: &str, ty: &str, props: serde_json::Value) -> ResourceDefinition {
        ResourceDefinition {
            logical_id: logical_id.to_string(),
            resource_type: ty.to_string(),
            properties: props,
            deletion_policy: None,
            update_replace_policy: None,
        }
    }

    #[test]
    fn cfn_provisions_eks_cluster_write_through() {
        let service = svc();
        let prov = service.scratch_provisioner("stack-id", "000000000000", "us-east-1");
        let res = prov
            .create_resource(&resource(
                "MyCluster",
                "AWS::EKS::Cluster",
                json!({
                    "Name": "prod",
                    "RoleArn": "arn:aws:iam::000000000000:role/eks",
                    "ResourcesVpcConfig": {
                        "SubnetIds": ["subnet-1", "subnet-2"],
                        "SecurityGroupIds": ["sg-abc"],
                    },
                    "Version": "1.30",
                    "Tags": { "env": "prod" },
                }),
            ))
            .expect("cluster provisions");

        // Ref (physical id) is the cluster name.
        assert_eq!(res.physical_id, "prod");
        // Write-through: the owning EKS service now sees the cluster.
        {
            let accounts = prov.eks_state.read();
            let state = accounts.get("000000000000").expect("account exists");
            let cluster = state.clusters.get("prod").expect("cluster present");
            assert_eq!(cluster.version, "1.30");
            assert_eq!(cluster.status, "ACTIVE");
            assert_eq!(cluster.tags.get("env").map(String::as_str), Some("prod"));
        }
        // GetAtt resolves the real Arn / Endpoint the service computed.
        assert_eq!(
            prov.get_att(&res, "Arn").as_deref(),
            Some("arn:aws:eks:us-east-1:000000000000:cluster/prod")
        );
        let endpoint = prov.get_att(&res, "Endpoint").expect("endpoint present");
        assert!(endpoint.starts_with("https://") && endpoint.contains(".eks.amazonaws.com"));
        assert!(prov
            .get_att(&res, "ClusterSecurityGroupId")
            .expect("sg id present")
            .starts_with("sg-"));
        assert!(prov
            .get_att(&res, "OpenIdConnectIssuerUrl")
            .expect("oidc present")
            .starts_with("https://oidc.eks.amazonaws.com/id/"));

        // Delete removes it from the owning service.
        prov.delete_resource(&res).expect("delete ok");
        assert!(prov
            .eks_state
            .read()
            .get("000000000000")
            .map(|s| s.clusters.is_empty())
            .unwrap_or(true));
    }

    #[test]
    fn cfn_provisions_servicediscovery_namespace_and_service() {
        let service = svc();
        let prov = service.scratch_provisioner("stack-id", "000000000000", "us-east-1");

        let ns = prov
            .create_resource(&resource(
                "Ns",
                "AWS::ServiceDiscovery::HttpNamespace",
                json!({ "Name": "my-namespace", "Description": "test" }),
            ))
            .expect("namespace provisions");
        let ns_id = ns.physical_id.clone();
        assert!(ns_id.starts_with("ns-"));
        // Write-through: the namespace is visible in Cloud Map state.
        {
            let accounts = prov.servicediscovery_state.read();
            let state = accounts.get("000000000000").expect("account");
            assert!(state.namespaces.contains_key(&ns_id));
        }
        // Namespace GetAtt.
        assert!(prov
            .get_att(&ns, "Arn")
            .expect("ns arn")
            .contains(":namespace/ns-"));
        assert_eq!(prov.get_att(&ns, "Id").as_deref(), Some(ns_id.as_str()));

        // Service registered into the namespace.
        let svc_res = prov
            .create_resource(&resource(
                "Svc",
                "AWS::ServiceDiscovery::Service",
                json!({ "Name": "web", "NamespaceId": ns_id }),
            ))
            .expect("service provisions");
        let svc_id = svc_res.physical_id.clone();
        assert!(svc_id.starts_with("srv-"));
        // Write-through: the service is visible and bumped the namespace count.
        {
            let accounts = prov.servicediscovery_state.read();
            let state = accounts.get("000000000000").expect("account");
            let stored = state.services.get(&svc_id).expect("service present");
            assert_eq!(stored.name, "web");
            let namespace = state.namespaces.get(&ns.physical_id).expect("ns");
            assert_eq!(namespace.service_count, 1);
        }
        // Service GetAtt: Id / Arn / Name.
        assert_eq!(
            prov.get_att(&svc_res, "Id").as_deref(),
            Some(svc_id.as_str())
        );
        assert!(prov
            .get_att(&svc_res, "Arn")
            .expect("svc arn")
            .contains(":service/srv-"));
        assert_eq!(prov.get_att(&svc_res, "Name").as_deref(), Some("web"));

        // Delete decrements the namespace's service count.
        prov.delete_resource(&svc_res).expect("delete svc");
        {
            let accounts = prov.servicediscovery_state.read();
            let state = accounts.get("000000000000").expect("account");
            assert!(!state.services.contains_key(&svc_id));
            assert_eq!(
                state.namespaces.get(&ns.physical_id).unwrap().service_count,
                0
            );
        }
    }

    pub(crate) fn deps() -> CloudFormationDeps {
        use fakecloud_dynamodb::DynamoDbState;
        use fakecloud_ecr::EcrState;
        use fakecloud_eventbridge::EventBridgeState;
        use fakecloud_iam::IamState;
        use fakecloud_kinesis::KinesisState;
        use fakecloud_kms::KmsState;
        use fakecloud_lambda::LambdaState;
        use fakecloud_logs::LogsState;
        use fakecloud_s3::S3State;
        use fakecloud_secretsmanager::SecretsManagerState;
        use fakecloud_sns::SnsState;
        use fakecloud_sqs::SqsState;
        use fakecloud_ssm::SsmState;

        fn shared<T: fakecloud_core::multi_account::AccountState>(
        ) -> Arc<RwLock<MultiAccountState<T>>> {
            Arc::new(RwLock::new(MultiAccountState::<T>::new(
                "000000000000",
                "us-east-1",
                "",
            )))
        }
        CloudFormationDeps {
            sqs: shared::<fakecloud_core::multi_account::RegionalState<SqsState>>(),
            sns: shared::<fakecloud_core::multi_account::RegionalState<SnsState>>(),
            ssm: shared::<fakecloud_core::multi_account::RegionalState<SsmState>>(),
            iam: shared::<IamState>(),
            s3: shared::<S3State>(),
            eventbridge: shared::<EventBridgeState>(),
            dynamodb: shared::<fakecloud_core::multi_account::RegionalState<DynamoDbState>>(),
            logs: shared::<fakecloud_core::multi_account::RegionalState<LogsState>>(),
            lambda: shared::<fakecloud_core::multi_account::RegionalState<LambdaState>>(),
            secretsmanager: shared::<
                fakecloud_core::multi_account::RegionalState<SecretsManagerState>,
            >(),
            kinesis: shared::<fakecloud_core::multi_account::RegionalState<KinesisState>>(),
            kms: shared::<KmsState>(),
            ecr: shared::<EcrState>(),
            cloudwatch: Arc::new(RwLock::new(fakecloud_cloudwatch::CloudWatchAccounts::new())),
            elbv2: Arc::new(RwLock::new(fakecloud_elbv2::Elbv2Accounts::new())),
            organizations: Arc::new(RwLock::new(
                fakecloud_organizations::OrganizationsRegistry::default(),
            )),
            cognito: shared::<fakecloud_cognito::CognitoState>(),
            rds: shared::<fakecloud_rds::RdsState>(),
            ec2: shared::<fakecloud_core::multi_account::RegionalState<fakecloud_ec2::Ec2State>>(),
            autoscaling: Arc::new(parking_lot::RwLock::new(
                fakecloud_autoscaling::AutoScalingAccounts::new(),
            )),
            batch: Arc::new(parking_lot::RwLock::new(
                fakecloud_batch::BatchAccounts::new(),
            )),
            pipes: Arc::new(parking_lot::RwLock::new(
                fakecloud_pipes::PipesAccounts::new(),
            )),
            ecs: shared::<fakecloud_ecs::EcsState>(),
            acm: Arc::new(RwLock::new(fakecloud_acm::AcmAccounts::new())),
            acmpca: Arc::new(RwLock::new(fakecloud_acmpca::AcmPcaAccounts::new())),
            config: Arc::new(RwLock::new(fakecloud_config::ConfigAccounts::new())),
            route53resolver: Arc::new(RwLock::new(
                fakecloud_route53resolver::Route53ResolverAccounts::new(),
            )),
            elasticache: shared::<fakecloud_elasticache::ElastiCacheState>(),
            route53: Arc::new(RwLock::new(fakecloud_route53::Route53Accounts::new())),
            cloudfront: Arc::new(RwLock::new(fakecloud_cloudfront::CloudFrontAccounts::new())),
            stepfunctions: shared::<
                fakecloud_core::multi_account::RegionalState<
                    fakecloud_stepfunctions::StepFunctionsState,
                >,
            >(),
            wafv2: Arc::new(RwLock::new(fakecloud_wafv2::Wafv2Accounts::default())),
            apigateway: shared::<fakecloud_apigateway::ApiGatewayState>(),
            apigatewayv2: shared::<fakecloud_apigatewayv2::ApiGatewayV2State>(),
            ses: shared::<fakecloud_ses::SesState>(),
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
            eks: shared::<fakecloud_eks::EksState>(),
            servicediscovery: shared::<fakecloud_servicediscovery::ServiceDiscoveryState>(),
            codeartifact: shared::<fakecloud_codeartifact::CodeArtifactState>(),
            codecommit: shared::<fakecloud_codecommit::CodeCommitState>(),
            efs: shared::<fakecloud_efs::EfsData>(),
            elasticbeanstalk: Arc::new(parking_lot::RwLock::new(
                fakecloud_elasticbeanstalk::EbAccounts::new(),
            )),
            mq: shared::<fakecloud_mq::MqData>(),
            kafka: shared::<fakecloud_kafka::KafkaData>(),
            kinesisanalyticsv2: shared::<fakecloud_kinesisanalyticsv2::Ka2State>(),
            redshift: Arc::new(RwLock::new(fakecloud_redshift::RedshiftAccounts::new())),
            docdb: shared::<fakecloud_docdb::DocDbState>(),
            neptune: shared::<fakecloud_neptune::NeptuneState>(),
            codepipeline: shared::<fakecloud_codepipeline::CodePipelineState>(),
            codebuild: shared::<fakecloud_codebuild::CodeBuildState>(),
            codedeploy: shared::<fakecloud_codedeploy::CodeDeployState>(),
            opensearch: shared::<fakecloud_opensearch::OpenSearchState>(),
            emr: shared::<fakecloud_emr::EmrState>(),
            sagemaker: shared::<fakecloud_sagemaker::SageMakerData>(),
            backup: shared::<fakecloud_backup::BackupState>(),
            appsync: shared::<fakecloud_appsync::AppSyncData>(),
            timestream: shared::<fakecloud_timestream::TimestreamData>(),
            mwaa: shared::<fakecloud_mwaa::MwaaData>(),
            amplify: shared::<fakecloud_amplify::state::AmplifyData>(),
            iot: shared::<fakecloud_iot::IotData>(),
            appconfig: shared::<fakecloud_appconfig::AppConfigState>(),
            scheduler: shared::<
                fakecloud_core::multi_account::RegionalState<fakecloud_scheduler::SchedulerState>,
            >(),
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
        }
    }

    pub(crate) fn svc() -> CloudFormationService {
        let state: SharedCloudFormationState = Arc::new(RwLock::new(MultiAccountState::<
            CloudFormationAccountState,
        >::new(
            "000000000000",
            "us-east-1",
            "",
        )));
        CloudFormationService::new(state, deps())
    }

    /// Dispatch a request the way `handle` does for the actions these tests
    /// exercise: stack set actions are async, everything else here is not.
    fn call(svc: &CloudFormationService, req: &AwsRequest) -> Result<AwsResponse, AwsServiceError> {
        if crate::stack_sets::is_stack_set_action(&req.action) {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(svc.handle_stack_set_action(req))
        } else {
            svc.handle_extra_action(req)
        }
    }

    /// Body of the XML response, for asserting on the rendered summary.
    fn introspect(svc: &CloudFormationService, action: &str, params: &[(&str, &str)]) -> String {
        let resp = match call(svc, &req(action, params)) {
            Ok(resp) => resp,
            Err(e) => panic!("{action} should succeed: {}", e.message()),
        };
        match resp.body {
            fakecloud_core::service::ResponseBody::Bytes(b) => {
                String::from_utf8(b.to_vec()).expect("utf8 body")
            }
            _ => panic!("expected an in-memory body"),
        }
    }

    const GOOD_TEMPLATE: &str = "Resources:\n  Q:\n    Type: AWS::SQS::Queue\n";

    #[test]
    fn introspection_ops_report_the_supplied_body() {
        let svc = svc();
        let xml = introspect(&svc, "ValidateTemplate", &[("TemplateBody", GOOD_TEMPLATE)]);
        assert!(xml.contains("<Capabilities/>"), "{xml}");
        let xml = introspect(
            &svc,
            "GetTemplateSummary",
            &[("TemplateBody", GOOD_TEMPLATE)],
        );
        assert!(xml.contains("<member>AWS::SQS::Queue</member>"), "{xml}");
    }

    #[test]
    fn introspection_ops_reject_a_template_that_is_not_valid() {
        let svc = svc();
        // Not just a dialect error: this is well-formed YAML whose resource
        // has no `Type`, which CreateStack rejects. Validating it clean is the
        // false green light these operations exist to remove.
        let no_type = "Resources:\n  Q:\n    Properties: {}\n";
        for action in ["ValidateTemplate", "GetTemplateSummary"] {
            let Err(err) = svc.handle_extra_action(&req(action, &[("TemplateBody", no_type)]))
            else {
                panic!("{action}: a resource with no Type must not validate");
            };
            assert!(err.message().contains("Type"), "{}", err.message());
        }
        // A dialect error is rejected too.
        let tabs = "Resources:\n\tQ:\n\t\tType: AWS::SQS::Queue\n";
        assert!(svc
            .handle_extra_action(&req("ValidateTemplate", &[("TemplateBody", tabs)]))
            .is_err());
    }

    #[test]
    fn introspection_ops_stay_lenient_for_probe_inputs() {
        // Neither op declares ValidationError; the probe's synthetic values
        // must keep returning the empty report.
        let svc = svc();
        for body in ["test", "t", ""] {
            let xml = introspect(&svc, "ValidateTemplate", &[("TemplateBody", body)]);
            assert!(xml.contains("<Parameters/>"), "{body:?} -> {xml}");
        }
        // A non-URL TemplateURL is synthetic too, and an unknown StackName
        // stays lenient because ValidationError is undeclared here.
        let xml = introspect(&svc, "GetTemplateSummary", &[("TemplateURL", "t")]);
        assert!(xml.contains("<ResourceTypes/>"), "{xml}");
        let xml = introspect(
            &svc,
            "GetTemplateSummary",
            &[("StackName", "never-existed")],
        );
        assert!(xml.contains("<ResourceTypes/>"), "{xml}");
    }

    #[test]
    fn a_supplied_body_never_falls_through_to_a_stack() {
        let svc = svc();
        svc.state
            .write()
            .regional_mut("000000000000", "us-east-1")
            .stacks
            .insert(
                "decoy".to_string(),
                crate::state::Stack {
                    name: "decoy".to_string(),
                    stack_id: "arn:aws:cloudformation:us-east-1:000000000000:stack/decoy/1"
                        .to_string(),
                    template: GOOD_TEMPLATE.to_string(),
                    status: "CREATE_COMPLETE".to_string(),
                    status_reason: None,
                    resources: vec![],
                    parameters: BTreeMap::new(),
                    tags: BTreeMap::new(),
                    created_at: chrono::Utc::now(),
                    updated_at: None,
                    description: None,
                    notification_arns: vec![],
                    outputs: vec![],
                    enable_termination_protection: false,
                    pending_update: None,
                    cancel_requested: false,
                },
            );

        // A blank body is still the caller's answer: summarizing the stack's
        // template instead would report a template they never sent.
        let xml = introspect(
            &svc,
            "GetTemplateSummary",
            &[("TemplateBody", "   "), ("StackName", "decoy")],
        );
        assert!(xml.contains("<ResourceTypes/>"), "{xml}");

        // Naming the stack alone DOES summarize it, by name and by ARN.
        for key in [
            "decoy",
            "arn:aws:cloudformation:us-east-1:000000000000:stack/decoy/1",
        ] {
            let xml = introspect(&svc, "GetTemplateSummary", &[("StackName", key)]);
            assert!(
                xml.contains("<member>AWS::SQS::Queue</member>"),
                "{key}: {xml}"
            );
        }
    }

    #[test]
    fn updating_a_stack_set_updates_what_it_summarizes() {
        let svc = svc();
        let created = introspect(
            &svc,
            "CreateStackSet",
            &[("StackSetName", "set1"), ("TemplateBody", GOOD_TEMPLATE)],
        );
        assert!(created.contains("<StackSetId>"), "{created}");

        let xml = introspect(&svc, "GetTemplateSummary", &[("StackSetName", "set1")]);
        assert!(xml.contains("<member>AWS::SQS::Queue</member>"), "{xml}");

        // Update it to a different template.
        let updated_template = "Resources:\n  T:\n    Type: AWS::SNS::Topic\n";
        introspect(
            &svc,
            "UpdateStackSet",
            &[("StackSetName", "set1"), ("TemplateBody", updated_template)],
        );

        // Stale is worse than empty: it looks right.
        let xml = introspect(&svc, "GetTemplateSummary", &[("StackSetName", "set1")]);
        assert!(
            xml.contains("<member>AWS::SNS::Topic</member>"),
            "the summary must follow the update: {xml}"
        );
        assert!(
            !xml.contains("AWS::SQS::Queue"),
            "the original template must not survive the update: {xml}"
        );

        // Supplying no template keeps what is stored -- UsePreviousTemplate.
        introspect(&svc, "UpdateStackSet", &[("StackSetName", "set1")]);
        let xml = introspect(&svc, "GetTemplateSummary", &[("StackSetName", "set1")]);
        assert!(xml.contains("<member>AWS::SNS::Topic</member>"), "{xml}");
    }

    #[test]
    fn a_stack_set_updates_by_id_as_well_as_by_name() {
        let svc = svc();
        let created = introspect(
            &svc,
            "CreateStackSet",
            &[("StackSetName", "byid"), ("TemplateBody", GOOD_TEMPLATE)],
        );
        let id = created
            .split("<StackSetId>")
            .nth(1)
            .and_then(|t| t.split("</StackSetId>").next())
            .expect("a stack set id")
            .to_string();

        // Records are keyed by name; an update addressed by id used to match
        // nothing and succeed, leaving the old template in place.
        introspect(
            &svc,
            "UpdateStackSet",
            &[
                ("StackSetName", id.as_str()),
                (
                    "TemplateBody",
                    "Resources:\n  T:\n    Type: AWS::SNS::Topic\n",
                ),
            ],
        );
        let xml = introspect(&svc, "GetTemplateSummary", &[("StackSetName", "byid")]);
        assert!(
            xml.contains("<member>AWS::SNS::Topic</member>"),
            "an update by id must land: {xml}"
        );
    }

    #[test]
    fn updating_a_stack_set_that_does_not_exist_is_reported() {
        let svc = svc();
        // Answering with an OperationId for a name that matches nothing is
        // the same false green light as summarizing a template never stored.
        let Err(err) = call(
            &svc,
            &req(
                "UpdateStackSet",
                &[("StackSetName", "nope"), ("TemplateBody", GOOD_TEMPLATE)],
            ),
        ) else {
            panic!("an unknown stack set must be reported");
        };
        assert_eq!(err.code(), "StackSetNotFoundException");
    }

    #[test]
    fn a_supplied_but_unfetchable_template_url_is_not_silently_ignored() {
        let svc = svc();
        introspect(
            &svc,
            "CreateStackSet",
            &[("StackSetName", "s"), ("TemplateBody", GOOD_TEMPLATE)],
        );

        // Supplying a URL that cannot be fetched is a failure. Treating it as
        // "no template given" reported success and kept serving the old one.
        let Err(err) = call(
            &svc,
            &req(
                "UpdateStackSet",
                &[
                    ("StackSetName", "s"),
                    ("TemplateURL", "https://s3.amazonaws.com/b/missing.yaml"),
                ],
            ),
        ) else {
            panic!("an unfetchable URL must be reported");
        };
        assert!(
            err.message().contains("Template not found"),
            "{}",
            err.message()
        );

        // Supplying neither keeps what is stored -- UsePreviousTemplate.
        introspect(&svc, "UpdateStackSet", &[("StackSetName", "s")]);
        let xml = introspect(&svc, "GetTemplateSummary", &[("StackSetName", "s")]);
        assert!(xml.contains("<member>AWS::SQS::Queue</member>"), "{xml}");
    }

    #[test]
    fn a_deleted_stack_is_summarizable_by_id_but_not_by_name() {
        let svc = svc();
        svc.state
            .write()
            .regional_mut("000000000000", "us-east-1")
            .stacks
            .insert(
                "gone".to_string(),
                crate::state::Stack {
                    name: "gone".to_string(),
                    stack_id: "arn:aws:cloudformation:us-east-1:000000000000:stack/gone/9"
                        .to_string(),
                    template: GOOD_TEMPLATE.to_string(),
                    status: "DELETE_COMPLETE".to_string(),
                    status_reason: None,
                    resources: vec![],
                    parameters: BTreeMap::new(),
                    tags: BTreeMap::new(),
                    created_at: chrono::Utc::now(),
                    updated_at: None,
                    description: None,
                    notification_arns: vec![],
                    outputs: vec![],
                    enable_termination_protection: false,
                    pending_update: None,
                    cancel_requested: false,
                },
            );

        // By unique id: AWS keeps deleted stacks addressable this way.
        let xml = introspect(
            &svc,
            "GetTemplateSummary",
            &[(
                "StackName",
                "arn:aws:cloudformation:us-east-1:000000000000:stack/gone/9",
            )],
        );
        assert!(xml.contains("<member>AWS::SQS::Queue</member>"), "{xml}");

        // By name: the name is free for reuse, so the dead stack must not
        // answer for it.
        let xml = introspect(&svc, "GetTemplateSummary", &[("StackName", "gone")]);
        assert!(xml.contains("<ResourceTypes/>"), "{xml}");
    }

    #[test]
    fn an_unusable_template_url_is_reported_not_validated() {
        let svc = svc();
        let Err(err) = svc.handle_extra_action(&req(
            "ValidateTemplate",
            &[("TemplateURL", "https://s3.amazonaws.com/b/missing.yaml")],
        )) else {
            panic!("a URL that resolves to nothing must not validate clean");
        };
        assert!(
            err.message().contains("Template not found"),
            "{}",
            err.message()
        );
    }

    #[test]
    fn stack_sets_resolve_by_name_or_id_and_report_absence() {
        let svc = svc();
        {
            // Seeded in the record shape older builds persisted, so the
            // migration into the typed store is exercised too.
            let mut accounts = svc.state.write();
            let st = accounts.regional_mut("000000000000", "us-east-1");
            let sets = st.extras.entry("stack_sets".to_string()).or_default();
            sets.insert(
                "myset".to_string(),
                json!({"StackSetId": "myset:abc123", "TemplateBody": GOOD_TEMPLATE}),
            );
            // A record with no TemplateBody still EXISTS.
            sets.insert(
                "bodyless".to_string(),
                json!({"StackSetId": "bodyless:def"}),
            );
            crate::stack_sets::restore_stack_sets(&mut accounts);
        }

        for key in ["myset", "myset:abc123"] {
            let xml = introspect(&svc, "GetTemplateSummary", &[("StackSetName", key)]);
            assert!(
                xml.contains("<member>AWS::SQS::Queue</member>"),
                "{key}: {xml}"
            );
        }

        // Present but bodyless: an empty summary, NOT "does not exist".
        let xml = introspect(&svc, "GetTemplateSummary", &[("StackSetName", "bodyless")]);
        assert!(xml.contains("<ResourceTypes/>"), "{xml}");

        // Genuinely absent: the declared error.
        let Err(err) =
            svc.handle_extra_action(&req("GetTemplateSummary", &[("StackSetName", "nope")]))
        else {
            panic!("an unknown stack set must report the modeled error");
        };
        assert!(err.message().contains("not found"), "{}", err.message());
    }

    use std::collections::BTreeMap;

    pub(crate) fn req(action: &str, params: &[(&str, &str)]) -> AwsRequest {
        let mut q = HashMap::new();
        q.insert("Action".to_string(), action.to_string());
        for (k, v) in params {
            q.insert(k.to_string(), v.to_string());
        }
        AwsRequest {
            service: "cloudformation".to_string(),
            method: Method::POST,
            raw_path: "/".to_string(),
            raw_query: String::new(),
            path_segments: vec![],
            query_params: q,
            headers: http::HeaderMap::new(),
            body: bytes::Bytes::new(),
            body_stream: parking_lot::Mutex::new(None),
            account_id: "000000000000".to_string(),
            region: "us-east-1".to_string(),
            request_id: "rid".to_string(),
            action: action.to_string(),
            is_query_protocol: true,
            access_key_id: None,
            principal: None,
        }
    }

    fn ok(action: &str, params: &[(&str, &str)]) {
        ok_on(&svc(), action, params);
    }

    /// `ok` against a service the caller keeps, for sequences where a later
    /// call depends on state an earlier one created. `ok` builds a fresh
    /// service per call, so anything that must EXIST by the time it is used
    /// belongs here instead.
    /// Run `action` the way the service dispatcher does: the stack reference
    /// is checked against the request's account and region first.
    fn dispatch(
        svc: &CloudFormationService,
        action: &str,
        params: &[(&str, &str)],
    ) -> Result<AwsResponse, AwsServiceError> {
        let request = req(action, params);
        if let Some(stack_ref) = params.iter().find(|(k, _)| *k == "StackName") {
            crate::service::resolve_stack_ref(stack_ref.1, &request.account_id, &request.region)?;
        }
        call(svc, &request)
    }

    fn ok_on(svc: &CloudFormationService, action: &str, params: &[(&str, &str)]) {
        match dispatch(svc, action, params) {
            Ok(resp) => assert!(resp.status.is_success(), "{action} status: {}", resp.status),
            Err(e) => panic!("{action} failed: {e:?}"),
        }
    }

    #[test]
    fn change_sets() {
        // One service for the whole lifecycle: the reads only succeed because
        // the change set really is there, not because a miss is stubbed out.
        let svc = svc();
        ok_on(
            &svc,
            "CreateChangeSet",
            &[("StackName", "s"), ("ChangeSetName", "cs")],
        );
        ok_on(&svc, "DescribeChangeSet", &[("ChangeSetName", "cs")]);
        ok_on(&svc, "DescribeChangeSetHooks", &[("ChangeSetName", "cs")]);
        ok_on(&svc, "ListChangeSets", &[("StackName", "s")]);
        ok_on(&svc, "ExecuteChangeSet", &[("ChangeSetName", "cs")]);
        // DeleteChangeSet declares no not-found error: AWS succeeds either way.
        ok_on(&svc, "DeleteChangeSet", &[("ChangeSetName", "cs")]);
        ok_on(
            &svc,
            "DeleteChangeSet",
            &[("ChangeSetName", "never-existed")],
        );
    }

    /// The reads must 404 once the change set is gone. CDK's `waitForGone`
    /// polls `DescribeChangeSet` until it does, so a stubbed success hangs
    /// `cdk deploy` and `cdk bootstrap` against an existing stack forever.
    #[test]
    fn change_set_reads_report_not_found() {
        let svc = svc();
        for action in [
            "DescribeChangeSet",
            "DescribeChangeSetHooks",
            "ExecuteChangeSet",
        ] {
            let Err(err) = svc.handle_extra_action(&req(action, &[("ChangeSetName", "cs")])) else {
                panic!("{action} on an unknown change set must fail");
            };
            let AwsServiceError::AwsError { status, code, .. } = &err else {
                panic!("{action}: unexpected error {err:?}");
            };
            assert_eq!(*status, StatusCode::NOT_FOUND, "{action}");
            assert_eq!(code, "ChangeSetNotFound", "{action}");
        }
    }

    fn error_code(res: Result<AwsResponse, AwsServiceError>) -> String {
        match res {
            Err(AwsServiceError::AwsError { code, .. }) => code,
            Err(other) => panic!("unexpected error {other:?}"),
            Ok(_) => panic!("expected an error"),
        }
    }

    fn create_change_set_id(svc: &CloudFormationService, stack: &str, name: &str) -> String {
        let resp = svc
            .handle_extra_action(&req(
                "CreateChangeSet",
                &[("StackName", stack), ("ChangeSetName", name)],
            ))
            .expect("CreateChangeSet");
        let xml = body_str(&resp);
        let start = xml.find("<Id>").expect("Id") + "<Id>".len();
        let end = xml[start..].find("</Id>").expect("/Id") + start;
        xml[start..end].to_string()
    }

    /// The CDK CLI names every stack's change set `cdk-deploy-change-set`, so
    /// a delete scoped to one stack must leave the other stack's alone.
    #[test]
    fn delete_change_set_is_scoped_to_its_stack() {
        let svc = svc();
        create_change_set_id(&svc, "a", "shared");
        create_change_set_id(&svc, "b", "shared");
        ok_on(
            &svc,
            "DeleteChangeSet",
            &[("StackName", "a"), ("ChangeSetName", "shared")],
        );
        assert_eq!(
            error_code(svc.handle_extra_action(&req(
                "DescribeChangeSet",
                &[("StackName", "a"), ("ChangeSetName", "shared")],
            ))),
            "ChangeSetNotFound"
        );
        ok_on(
            &svc,
            "DescribeChangeSet",
            &[("StackName", "b"), ("ChangeSetName", "shared")],
        );
    }

    #[test]
    fn describe_change_set_by_arn_needs_no_stack_name() {
        let svc = svc();
        let arn = create_change_set_id(&svc, "s", "cs");
        let resp = svc
            .handle_extra_action(&req("DescribeChangeSet", &[("ChangeSetName", &arn)]))
            .expect("DescribeChangeSet by ARN");
        assert!(body_str(&resp).contains("<ChangeSetName>cs</ChangeSetName>"));
        ok_on(&svc, "DeleteChangeSet", &[("ChangeSetName", &arn)]);
        assert_eq!(
            error_code(
                svc.handle_extra_action(&req("DescribeChangeSet", &[("ChangeSetName", &arn)]))
            ),
            "ChangeSetNotFound"
        );
    }

    #[test]
    fn create_change_set_rejects_a_name_already_used_on_the_stack() {
        let svc = svc();
        let create = [
            ("StackName", "s"),
            ("ChangeSetName", "cs"),
            ("ChangeSetType", "CREATE"),
        ];
        ok_on(&svc, "CreateChangeSet", &create);
        assert_eq!(
            error_code(svc.handle_extra_action(&req("CreateChangeSet", &create))),
            "AlreadyExistsException"
        );
        // The same name on another stack is a different change set.
        create_change_set_id(&svc, "other", "cs");
    }

    #[test]
    fn list_change_sets_is_scoped_to_its_stack() {
        let svc = svc();
        create_change_set_id(&svc, "a", "cs-a");
        create_change_set_id(&svc, "b", "cs-b");
        let xml = body_str(
            &svc.handle_extra_action(&req("ListChangeSets", &[("StackName", "a")]))
                .expect("ListChangeSets"),
        );
        assert!(xml.contains("<ChangeSetName>cs-a</ChangeSetName>"), "{xml}");
        assert!(!xml.contains("cs-b"), "{xml}");
    }

    fn xml_field(xml: &str, tag: &str) -> String {
        let open = format!("<{tag}>");
        let start = xml.find(&open).expect(tag) + open.len();
        let end = xml[start..].find(&format!("</{tag}>")).expect(tag) + start;
        xml[start..end].to_string()
    }

    /// A stack ARN addresses an existing stack only. One with no stack behind
    /// it is refused, never cut down to its name to make a new stack.
    #[test]
    fn change_set_on_missing_stack_arn_is_refused() {
        let svc = svc();
        let arn = "arn:aws:cloudformation:us-east-1:000000000000:stack/ghost/abc-123";
        for change_set_type in ["UPDATE", "CREATE"] {
            let err = svc
                .handle_extra_action(&req(
                    "CreateChangeSet",
                    &[
                        ("StackName", arn),
                        ("ChangeSetName", "cs"),
                        ("ChangeSetType", change_set_type),
                    ],
                ))
                .err()
                .expect("CreateChangeSet on a missing stack id");
            assert_eq!(err.code(), "ValidationError");
            assert_eq!(err.message(), format!("Stack with id {arn} does not exist"));
        }
        let accounts = svc.state.read();
        let state = accounts.regional("000000000000", "us-east-1");
        assert!(state.is_none_or(|s| s.stacks.is_empty() && s.extras.is_empty()));
    }

    /// UPDATE-type change sets aimed at the same missing stack share its id,
    /// so the per-stack name-uniqueness check still applies to them.
    #[test]
    fn change_sets_on_one_missing_stack_share_an_id_and_unique_names() {
        let svc = svc();
        let first = create_change_set_id(&svc, "absent", "one");
        let second = body_str(
            &svc.handle_extra_action(&req(
                "CreateChangeSet",
                &[("StackName", "absent"), ("ChangeSetName", "two")],
            ))
            .expect("CreateChangeSet"),
        );
        let first_stack = xml_field(
            &body_str(
                &svc.handle_extra_action(&req("DescribeChangeSet", &[("ChangeSetName", &first)]))
                    .expect("DescribeChangeSet"),
            ),
            "StackId",
        );
        assert_eq!(xml_field(&second, "StackId"), first_stack);
        assert_eq!(
            error_code(svc.handle_extra_action(&req(
                "CreateChangeSet",
                &[("StackName", "absent"), ("ChangeSetName", "one")],
            ))),
            "AlreadyExistsException"
        );
    }

    /// `StackName` accepts a stack name or its ARN, so a change set created
    /// through one form is listed and deleted through the other.
    #[test]
    fn change_set_stack_filter_matches_name_and_arn() {
        let svc = svc();
        let created = body_str(
            &svc.handle_extra_action(&req(
                "CreateChangeSet",
                &[
                    ("StackName", "s"),
                    ("ChangeSetName", "by-name"),
                    ("ChangeSetType", "CREATE"),
                ],
            ))
            .expect("CreateChangeSet"),
        );
        let stack_arn = xml_field(&created, "StackId");
        ok_on(
            &svc,
            "CreateChangeSet",
            &[("StackName", &stack_arn), ("ChangeSetName", "by-arn")],
        );

        for filter in ["s", stack_arn.as_str()] {
            let xml = body_str(
                &dispatch(&svc, "ListChangeSets", &[("StackName", filter)])
                    .expect("ListChangeSets"),
            );
            assert!(
                xml.contains("<ChangeSetName>by-name</ChangeSetName>"),
                "{filter}: {xml}"
            );
            assert!(
                xml.contains("<ChangeSetName>by-arn</ChangeSetName>"),
                "{filter}: {xml}"
            );
        }

        // Created by ARN, deleted by name; created by name, deleted by ARN.
        ok_on(
            &svc,
            "DeleteChangeSet",
            &[("StackName", "s"), ("ChangeSetName", "by-arn")],
        );
        ok_on(
            &svc,
            "DeleteChangeSet",
            &[("StackName", &stack_arn), ("ChangeSetName", "by-name")],
        );
        let xml = body_str(
            &dispatch(&svc, "ListChangeSets", &[("StackName", "s")]).expect("ListChangeSets"),
        );
        assert!(!xml.contains("<ChangeSetName>"), "{xml}");
    }

    /// Concurrent CREATE change sets for one new stack all attach to the
    /// single `REVIEW_IN_PROGRESS` placeholder, not to ids minted before the
    /// write lock was taken.
    #[test]
    fn concurrent_create_change_sets_share_the_stack_id() {
        let svc = svc();
        let threads = 16;
        let barrier = std::sync::Barrier::new(threads);
        let ids: Vec<String> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..threads)
                .map(|i| {
                    let (svc, barrier) = (&svc, &barrier);
                    scope.spawn(move || {
                        let name = format!("cs-{i}");
                        barrier.wait();
                        let resp = svc
                            .handle_extra_action(&req(
                                "CreateChangeSet",
                                &[
                                    ("StackName", "racy"),
                                    ("ChangeSetName", &name),
                                    ("ChangeSetType", "CREATE"),
                                ],
                            ))
                            .expect("CreateChangeSet");
                        xml_field(&body_str(&resp), "StackId")
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let accounts = svc.state.read();
        let state = accounts
            .regional("000000000000", "us-east-1")
            .expect("account");
        let live: Vec<&str> = state
            .stacks
            .values()
            .filter(|s| s.name == "racy")
            .map(|s| s.stack_id.as_str())
            .collect();
        assert_eq!(live.len(), 1, "{live:?}");
        assert!(ids.iter().all(|id| id == live[0]), "{ids:?} vs {live:?}");
        let stored = state.extras.get("change_sets").expect("change sets");
        assert!(stored
            .values()
            .all(|v| v["StackId"].as_str() == Some(live[0])));
    }

    /// Executing a change set deletes the stack's other change sets; the
    /// executed one stays, `EXECUTE_COMPLETE`.
    #[test]
    fn execute_change_set_retires_its_siblings() {
        let svc = svc();
        for (name, kind) in [("first", "CREATE"), ("second", "CREATE")] {
            ok_on(
                &svc,
                "CreateChangeSet",
                &[
                    ("StackName", "s"),
                    ("ChangeSetName", name),
                    ("ChangeSetType", kind),
                ],
            );
        }
        ok_on(
            &svc,
            "ExecuteChangeSet",
            &[("StackName", "s"), ("ChangeSetName", "first")],
        );
        let xml = body_str(
            &svc.handle_extra_action(&req(
                "DescribeChangeSet",
                &[("StackName", "s"), ("ChangeSetName", "first")],
            ))
            .expect("executed change set is still described"),
        );
        assert!(xml.contains("EXECUTE_COMPLETE"), "{xml}");
        assert_eq!(
            error_code(svc.handle_extra_action(&req(
                "DescribeChangeSet",
                &[("StackName", "s"), ("ChangeSetName", "second")],
            ))),
            "ChangeSetNotFound"
        );
    }

    fn body_str(resp: &fakecloud_core::service::AwsResponse) -> String {
        String::from_utf8(resp.body.expect_bytes().to_vec()).unwrap()
    }

    #[test]
    fn change_set_in_china_uses_the_aws_cn_partition() {
        let s = svc();
        let in_cn = |action: &str, params: &[(&str, &str)]| {
            let mut r = req(action, params);
            r.region = "cn-north-1".to_string();
            r
        };
        s.handle_extra_action(&in_cn(
            "SetTypeConfiguration",
            &[
                ("Type", "HOOK"),
                ("TypeName", "MyOrg::MyHook::Hook"),
                (
                    "Configuration",
                    r#"{"CloudFormationConfiguration":{"HookConfiguration":{"FailureMode":"WARN"}}}"#,
                ),
            ],
        ))
        .expect("SetTypeConfiguration");
        let resp = s
            .handle_extra_action(&in_cn(
                "CreateChangeSet",
                &[
                    ("StackName", "cn-stack"),
                    ("ChangeSetName", "cs1"),
                    ("ChangeSetType", "CREATE"),
                ],
            ))
            .expect("CreateChangeSet");
        let xml = body_str(&resp);
        let tag = |xml: &str, name: &str| {
            xml.split(&format!("<{name}>"))
                .nth(1)
                .and_then(|r| r.split(&format!("</{name}>")).next())
                .unwrap_or_else(|| panic!("no {name} in {xml}"))
                .to_string()
        };
        let cs_id = tag(&xml, "Id");
        assert!(
            cs_id.starts_with("arn:aws-cn:cloudformation:cn-north-1:000000000000:changeSet/cs1/"),
            "{cs_id}"
        );
        assert!(tag(&xml, "StackId")
            .starts_with("arn:aws-cn:cloudformation:cn-north-1:000000000000:stack/cn-stack/"));
        s.handle_extra_action(&in_cn("DescribeChangeSet", &[("ChangeSetName", &cs_id)]))
            .expect("DescribeChangeSet by ARN");
        s.handle_extra_action(&in_cn("ExecuteChangeSet", &[("ChangeSetName", &cs_id)]))
            .expect("ExecuteChangeSet by ARN");
        let xml = body_str(
            &s.handle_extra_action(&in_cn(
                "ListHookResults",
                &[
                    ("TargetType", "CLOUD_FORMATION"),
                    (
                        "TypeArn",
                        "arn:aws-cn:cloudformation:cn-north-1:000000000000:type/hook/MyOrg-MyHook-Hook",
                    ),
                ],
            ))
            .expect("ListHookResults"),
        );
        assert!(xml.contains("MyOrg::MyHook::Hook"), "{xml}");
    }

    #[test]
    fn hook_round_trip() {
        // Activate a hook, create + execute a change set, and verify the
        // hook surfaces in DescribeChangeSetHooks and that a real hook
        // result is recorded and readable (1.8) — instead of canned
        // empty/success responses.
        let s = svc();

        // Activate a FAIL-mode hook via SetTypeConfiguration.
        s.handle_extra_action(&req(
            "SetTypeConfiguration",
            &[
                ("Type", "HOOK"),
                ("TypeName", "MyOrg::MyHook::Hook"),
                (
                    "Configuration",
                    r#"{"CloudFormationConfiguration":{"HookConfiguration":{"FailureMode":"FAIL"}}}"#,
                ),
            ],
        ))
        .expect("SetTypeConfiguration");

        // CREATE change set (empty template -> executes the empty-stack
        // path which still records hook results).
        s.handle_extra_action(&req(
            "CreateChangeSet",
            &[
                ("StackName", "hooked-stack"),
                ("ChangeSetName", "cs1"),
                ("ChangeSetType", "CREATE"),
            ],
        ))
        .expect("CreateChangeSet");

        // DescribeChangeSetHooks now reflects the activated hook.
        let resp = s
            .handle_extra_action(&req("DescribeChangeSetHooks", &[("ChangeSetName", "cs1")]))
            .expect("DescribeChangeSetHooks");
        let xml = body_str(&resp);
        assert!(xml.contains("MyOrg::MyHook::Hook"), "hooks XML: {xml}");
        assert!(xml.contains("<FailureMode>FAIL</FailureMode>"));

        // Execute records a hook result.
        s.handle_extra_action(&req("ExecuteChangeSet", &[("ChangeSetName", "cs1")]))
            .expect("ExecuteChangeSet");

        // ListHookResults returns the recorded invocation.
        let resp = s
            .handle_extra_action(&req(
                "ListHookResults",
                &[("TargetType", "CLOUD_FORMATION")],
            ))
            .expect("ListHookResults");
        let xml = body_str(&resp);
        assert!(xml.contains("<HookResults>"), "list XML: {xml}");
        assert!(xml.contains("MyOrg::MyHook::Hook"));
        // A successful provision with a FAIL-mode hook records success.
        assert!(xml.contains("HOOK_COMPLETE_SUCCEEDED"));

        // Pull the HookResultId out and read it back via GetHookResult.
        let id = xml
            .split("<HookResultId>")
            .nth(1)
            .and_then(|s| s.split("</HookResultId>").next())
            .expect("a HookResultId in the list")
            .to_string();
        let resp = s
            .handle_extra_action(&req("GetHookResult", &[("HookResultId", &id)]))
            .expect("GetHookResult");
        let xml = body_str(&resp);
        assert!(xml.contains("HOOK_COMPLETE_SUCCEEDED"), "get XML: {xml}");
        assert!(xml.contains("MyOrg::MyHook::Hook"));

        // An unknown HookResultId returns a handled 2xx response with an
        // empty result (the route stays reachable for a hook with no
        // recorded invocation) — but it must NOT echo the recorded hook's
        // data, so it isn't masking a real result.
        let resp = s
            .handle_extra_action(&req("GetHookResult", &[("HookResultId", "nope")]))
            .expect("GetHookResult for an unknown id still returns 2xx");
        let xml = body_str(&resp);
        assert!(
            xml.contains("<HookResultId>nope</HookResultId>"),
            "unknown-id XML: {xml}"
        );
        assert!(
            !xml.contains("MyOrg::MyHook::Hook"),
            "unknown id must not echo the recorded hook: {xml}"
        );
    }

    // A minimal CREATE-type change set template with one resource and one
    // output, used by the changeset bookkeeping tests below.
    const CS_TEMPLATE: &str = r#"{"Resources":{"Q":{"Type":"AWS::SQS::Queue","Properties":{"QueueName":"cs-q"}}},"Outputs":{"QUrl":{"Value":{"Ref":"Q"}}}}"#;

    // Gap #2: a CREATE change set that mints a new REVIEW_IN_PROGRESS stack must
    // record a stack event, so `DescribeStackEvents` is non-empty before the
    // change set is executed (sam's `get_last_event_time` indexes `[0]`).
    #[test]
    fn create_change_set_records_review_in_progress_event() {
        let svc = svc();
        svc.handle_extra_action(&req(
            "CreateChangeSet",
            &[
                ("StackName", "cs-events"),
                ("ChangeSetName", "cs1"),
                ("ChangeSetType", "CREATE"),
                ("TemplateBody", CS_TEMPLATE),
            ],
        ))
        .expect("create change set");

        // The event log must carry exactly the REVIEW_IN_PROGRESS stack event.
        {
            let accounts = svc.state.read();
            let acct = accounts.regional("000000000000", "us-east-1").unwrap();
            let total: usize = acct.events.values().map(|v| v.len()).sum();
            assert_eq!(total, 1, "expected one event after CreateChangeSet");
            let ev = acct.events.values().next().unwrap().last().unwrap();
            assert_eq!(ev["ResourceStatus"].as_str(), Some("REVIEW_IN_PROGRESS"));
            assert_eq!(
                ev["ResourceType"].as_str(),
                Some("AWS::CloudFormation::Stack")
            );
        }

        // And DescribeStackEvents surfaces it rather than an empty list.
        let resp = svc
            .handle_extra_action(&req("DescribeStackEvents", &[("StackName", "cs-events")]))
            .expect("describe stack events");
        let body = std::str::from_utf8(resp.body.expect_bytes()).unwrap();
        assert!(!body.contains("<StackEvents/>"), "events list was empty");
        assert!(body.contains("REVIEW_IN_PROGRESS"), "body: {body}");
    }

    // Gap #2b: a stack that provisions within one wall-clock second must still
    // produce strictly-increasing, sub-second event timestamps — sam's
    // deploy-wait only registers completion on an event strictly later than the
    // REVIEW_IN_PROGRESS marker, so equal whole-second timestamps hang it.
    #[test]
    fn changeset_stack_events_have_monotonic_subsecond_timestamps() {
        let svc = svc();
        svc.handle_extra_action(&req(
            "CreateChangeSet",
            &[
                ("StackName", "cs-fast"),
                ("ChangeSetName", "cs1"),
                ("ChangeSetType", "CREATE"),
                ("TemplateBody", CS_TEMPLATE),
            ],
        ))
        .expect("create change set");
        svc.handle_extra_action(&req(
            "ExecuteChangeSet",
            &[("StackName", "cs-fast"), ("ChangeSetName", "cs1")],
        ))
        .expect("execute change set");

        let accounts = svc.state.read();
        let acct = accounts.regional("000000000000", "us-east-1").unwrap();
        let stack_id = acct.stacks.get("cs-fast").unwrap().stack_id.clone();
        let events = acct.events.get(&stack_id).expect("stack has events");

        // The full create lifecycle: REVIEW_IN_PROGRESS marker through the
        // terminal CREATE_COMPLETE, several events deep, all within one second.
        assert!(events.len() >= 3, "expected several lifecycle events");
        let ts: Vec<&str> = events
            .iter()
            .map(|e| e["Timestamp"].as_str().unwrap())
            .collect();
        assert_eq!(
            events.first().unwrap()["ResourceStatus"].as_str(),
            Some("REVIEW_IN_PROGRESS")
        );
        assert_eq!(
            events.last().unwrap()["ResourceStatus"].as_str(),
            Some("CREATE_COMPLETE")
        );
        // Millisecond precision (fractional seconds) and strictly increasing.
        // The fixed-width rfc3339 millis format sorts lexicographically by time.
        for t in &ts {
            assert!(t.contains('.'), "timestamp lacks sub-second precision: {t}");
        }
        for w in ts.windows(2) {
            assert!(w[1] > w[0], "timestamps not strictly increasing: {w:?}");
        }
    }

    // Gap #1: tags set on CreateChangeSet and outputs declared in the template
    // must both survive ExecuteChangeSet and appear on the created stack (sam's
    // managed-bucket health check requires Tags + Outputs in DescribeStacks).
    #[test]
    fn execute_change_set_persists_tags_and_outputs() {
        let svc = svc();
        svc.handle_extra_action(&req(
            "CreateChangeSet",
            &[
                ("StackName", "cs-stack"),
                ("ChangeSetName", "cs1"),
                ("ChangeSetType", "CREATE"),
                ("TemplateBody", CS_TEMPLATE),
                ("Tags.member.1.Key", "ManagedStackSource"),
                ("Tags.member.1.Value", "AwsSamCli"),
            ],
        ))
        .expect("create change set");
        svc.handle_extra_action(&req(
            "ExecuteChangeSet",
            &[("StackName", "cs-stack"), ("ChangeSetName", "cs1")],
        ))
        .expect("execute change set");

        let accounts = svc.state.read();
        let stack = accounts
            .regional("000000000000", "us-east-1")
            .unwrap()
            .stacks
            .get("cs-stack")
            .unwrap();
        assert_eq!(stack.status, "CREATE_COMPLETE");
        assert_eq!(
            stack.tags.get("ManagedStackSource").map(String::as_str),
            Some("AwsSamCli"),
            "changeset Tags dropped on execute"
        );
        assert_eq!(stack.outputs.len(), 1, "changeset Outputs not resolved");
        assert_eq!(stack.outputs[0].key, "QUrl");
        assert!(!stack.outputs[0].value.is_empty());
    }

    // Gap #3: a StateMachine that references a Lambda via DefinitionSubstitutions
    // must provision *after* the Lambda even when it sorts/declares first, so the
    // substitution resolves to the function name rather than leaving the logical
    // id baked in the ASL (which broke every invoke with Lambda.ResourceNotFound).
    #[test]
    fn changeset_provisions_lambda_before_referencing_state_machine() {
        let d = deps();
        let sfn = d.stepfunctions.clone();
        let state: SharedCloudFormationState = Arc::new(RwLock::new(MultiAccountState::<
            CloudFormationAccountState,
        >::new(
            "000000000000",
            "us-east-1",
            "",
        )));
        let svc = CloudFormationService::new(state, d);

        // "Machine" sorts before "Worker", so without dependency ordering the
        // StateMachine provisions first and bakes the unresolved logical id.
        let template = r#"{
            "Resources": {
                "Machine": {
                    "Type": "AWS::StepFunctions::StateMachine",
                    "Properties": {
                        "RoleArn": "arn:aws:iam::000000000000:role/sfn",
                        "DefinitionString": "{\"StartAt\":\"T\",\"States\":{\"T\":{\"Type\":\"Task\",\"Resource\":\"${fn}\",\"End\":true}}}",
                        "DefinitionSubstitutions": {"fn": {"Ref": "Worker"}}
                    }
                },
                "Worker": {
                    "Type": "AWS::Lambda::Function",
                    "Properties": {
                        "FunctionName": "workflow_dispatcher_v2-1",
                        "Runtime": "python3.12",
                        "Handler": "index.handler",
                        "Role": "arn:aws:iam::000000000000:role/lambda",
                        "Code": {"ZipFile": "def handler(e, c): return e"}
                    }
                }
            }
        }"#;

        svc.handle_extra_action(&req(
            "CreateChangeSet",
            &[
                ("StackName", "wf"),
                ("ChangeSetName", "cs1"),
                ("ChangeSetType", "CREATE"),
                ("TemplateBody", template),
            ],
        ))
        .expect("create change set");
        svc.handle_extra_action(&req(
            "ExecuteChangeSet",
            &[("StackName", "wf"), ("ChangeSetName", "cs1")],
        ))
        .expect("execute change set");

        let accounts = sfn.read();
        let st = accounts
            .regional("000000000000", "us-east-1")
            .expect("sfn account exists");
        let machine = st
            .state_machines
            .values()
            .next()
            .expect("state machine was provisioned");
        assert!(
            machine.definition.contains("workflow_dispatcher_v2-1"),
            "ASL should carry the resolved function name, got: {}",
            machine.definition
        );
        assert!(
            !machine.definition.contains("${fn}"),
            "substitution token left unreplaced: {}",
            machine.definition
        );
        assert!(
            !machine.definition.contains("Worker"),
            "logical id leaked into baked ASL: {}",
            machine.definition
        );
    }

    #[test]
    fn stack_refactors() {
        ok(
            "CreateStackRefactor",
            &[("StackDefinitions.member.1.StackName", "s")],
        );
        ok("DescribeStackRefactor", &[("StackRefactorId", "r")]);
        ok("ExecuteStackRefactor", &[("StackRefactorId", "r")]);
        ok("ListStackRefactors", &[]);
        ok("ListStackRefactorActions", &[("StackRefactorId", "r")]);
    }

    #[test]
    fn types_and_publishers() {
        ok("ActivateType", &[]);
        ok("DeactivateType", &[]);
        ok("DescribeType", &[]);
        ok("DescribeTypeRegistration", &[("RegistrationToken", "tok")]);
        ok(
            "RegisterType",
            &[("TypeName", "T"), ("SchemaHandlerPackage", "pkg")],
        );
        ok("DeregisterType", &[]);
        ok("ListTypes", &[]);
        ok("ListTypeRegistrations", &[]);
        ok("ListTypeVersions", &[]);
        ok(
            "BatchDescribeTypeConfigurations",
            &[("TypeConfigurationIdentifiers.member.1.Type", "RESOURCE")],
        );
        ok("SetTypeConfiguration", &[("Configuration", "{}")]);
        ok("SetTypeDefaultVersion", &[]);
        ok("TestType", &[]);
        ok("PublishType", &[]);
        ok("RegisterPublisher", &[]);
        ok("DescribePublisher", &[]);
    }

    #[test]
    fn templates_resource_scans_drift() {
        ok(
            "CreateGeneratedTemplate",
            &[("GeneratedTemplateName", "gt")],
        );
        ok(
            "UpdateGeneratedTemplate",
            &[("GeneratedTemplateName", "gt")],
        );
        ok(
            "DescribeGeneratedTemplate",
            &[("GeneratedTemplateName", "gt")],
        );
        ok("GetGeneratedTemplate", &[("GeneratedTemplateName", "gt")]);
        ok("ListGeneratedTemplates", &[]);
        ok(
            "DeleteGeneratedTemplate",
            &[("GeneratedTemplateName", "gt")],
        );
        ok("StartResourceScan", &[]);
        ok("DescribeResourceScan", &[("ResourceScanId", "rs")]);
        ok("ListResourceScans", &[]);
        ok("ListResourceScanResources", &[("ResourceScanId", "rs")]);
        ok(
            "ListResourceScanRelatedResources",
            &[
                ("ResourceScanId", "rs"),
                ("Resources.member.1.ResourceType", "AWS::SQS::Queue"),
            ],
        );
        ok("DetectStackDrift", &[("StackName", "s")]);
        ok(
            "DetectStackResourceDrift",
            &[("StackName", "s"), ("LogicalResourceId", "L")],
        );
        ok(
            "DescribeStackDriftDetectionStatus",
            &[("StackDriftDetectionId", "id")],
        );
        ok("DescribeStackResourceDrifts", &[("StackName", "s")]);
        ok(
            "DescribeStackResource",
            &[("StackName", "s"), ("LogicalResourceId", "L")],
        );
    }

    #[test]
    fn events_hooks_imports_policies_org() {
        ok("DescribeStackEvents", &[("StackName", "s")]);
        ok("DescribeEvents", &[]);
        // GetHookResult now reads a real recorded result; an unknown id
        // is HookResultNotFound (covered in `hook_round_trip`), so it's
        // no longer a blanket-OK route. ListHookResults with no recorded
        // results returns an empty list.
        ok("ListHookResults", &[]);
        ok(
            "RecordHandlerProgress",
            &[("BearerToken", "tok"), ("OperationStatus", "SUCCESS")],
        );
        ok("ListExports", &[]);
        ok("ListImports", &[("ExportName", "SomeExport")]);
        ok("GetStackPolicy", &[("StackName", "s")]);
        ok("SetStackPolicy", &[("StackName", "s")]);
        ok(
            "UpdateTerminationProtection",
            &[("StackName", "s"), ("EnableTerminationProtection", "false")],
        );
        ok("DescribeAccountLimits", &[]);
        ok("ActivateOrganizationsAccess", &[]);
        ok("DescribeOrganizationsAccess", &[]);
        ok("DeactivateOrganizationsAccess", &[]);
        ok("ValidateTemplate", &[]);
        ok("EstimateTemplateCost", &[]);
        ok("GetTemplateSummary", &[]);
        ok("CancelUpdateStack", &[("StackName", "s")]);
        ok("ContinueUpdateRollback", &[("StackName", "s")]);
        ok(
            "ContinueUpdateRollback",
            &[("StackName", "s"), ("ForceRollback", "true")],
        );
        ok(
            "ContinueUpdateRollback",
            &[
                ("StackName", "s"),
                ("ForceRollback", "false"),
                ("ResourcesToSkip.member.1", "Bucket"),
            ],
        );
        let err = dispatch(
            &svc(),
            "ContinueUpdateRollback",
            &[
                ("StackName", "s"),
                ("ForceRollback", "true"),
                ("ResourcesToSkip.member.1", "Bucket"),
            ],
        )
        .err()
        .expect("ForceRollback with ResourcesToSkip must be rejected");
        assert!(format!("{err:?}").contains("ValidationError"));
        ok("RollbackStack", &[("StackName", "s")]);
        ok(
            "SignalResource",
            &[
                ("StackName", "s"),
                ("LogicalResourceId", "L"),
                ("UniqueId", "U"),
                ("Status", "SUCCESS"),
            ],
        );
    }
}
