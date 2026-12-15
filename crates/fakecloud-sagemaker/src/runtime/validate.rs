//! Input validation for the SageMaker Runtime operations.
//!
//! Every runtime input member is an HTTP label or header (plus the raw
//! payload), so the constraints of the Smithy model
//! (`aws-models/sagemaker-runtime.json`) apply to header values rather than
//! to JSON members. A violation is answered with `ValidationError` (HTTP 400)
//! in the `1 validation error detected: ...` wording the service uses.

use http::{HeaderMap, StatusCode};

use fakecloud_core::service::AwsServiceError;

/// The runtime API's input-validation error (a declared error of all three
/// operations).
pub(crate) const VALIDATION_ERROR: &str = "ValidationError";

pub(crate) fn validation_error(message: impl Into<String>) -> AwsServiceError {
    AwsServiceError::aws_error(StatusCode::BAD_REQUEST, VALIDATION_ERROR, message)
}

fn constraint_error(value: &str, member: &str, constraint: &str) -> AwsServiceError {
    validation_error(format!(
        "1 validation error detected: Value '{value}' at '{member}' failed to satisfy \
         constraint: {constraint}"
    ))
}

/// A character length, as Smithy's `@length` counts a string (code points).
fn char_len(s: &str) -> usize {
    s.chars().count()
}

fn check_length(value: &str, member: &str, min: usize, max: usize) -> Result<(), AwsServiceError> {
    let len = char_len(value);
    if len > max {
        return Err(constraint_error(
            value,
            member,
            &format!("Member must have length less than or equal to {max}"),
        ));
    }
    if len < min {
        return Err(constraint_error(
            value,
            member,
            &format!("Member must have length greater than or equal to {min}"),
        ));
    }
    Ok(())
}

/// `^[a-zA-Z0-9](-*[a-zA-Z0-9])*$`: alphanumerics, with hyphens only between
/// them. The pattern of endpoint, variant and container-hostname names (and of
/// inference-component names, whose own pattern admits the same strings).
fn is_hyphenated_name(s: &str) -> bool {
    let bytes = s.as_bytes();
    let (Some(first), Some(last)) = (bytes.first(), bytes.last()) else {
        return false;
    };
    first.is_ascii_alphanumeric()
        && last.is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'-')
}

const NAME_PATTERN: &str = "Member must satisfy regular expression pattern: \
                            ^[a-zA-Z0-9](-*[a-zA-Z0-9])*$";

fn check_name(value: &str, member: &str, max: usize) -> Result<(), AwsServiceError> {
    check_length(value, member, 0, max)?;
    if !is_hyphenated_name(value) {
        return Err(constraint_error(value, member, NAME_PATTERN));
    }
    Ok(())
}

/// `^\A\S[\p{Print}]*\z$`: a non-blank first character, then printable ones.
fn is_printable_token(s: &str) -> bool {
    let mut chars = s.chars();
    match chars.next() {
        Some(first) if !first.is_whitespace() && !first.is_control() => {
            chars.all(|c| !c.is_control())
        }
        _ => false,
    }
}

fn check_printable_token(
    value: &str,
    member: &str,
    min: usize,
    max: usize,
) -> Result<(), AwsServiceError> {
    check_length(value, member, min, max)?;
    if !is_printable_token(value) {
        return Err(constraint_error(
            value,
            member,
            "Member must satisfy regular expression pattern: ^\\A\\S[\\p{Print}]*\\z$",
        ));
    }
    Ok(())
}

/// `EndpointName`, the `{EndpointName}` label of every runtime operation.
pub(crate) fn endpoint_name(value: &str) -> Result<(), AwsServiceError> {
    check_name(value, "endpointName", 63)
}

/// The value of header `name`, `None` when absent. A value that is not valid
/// UTF-8 text cannot satisfy any of the runtime's ASCII / printable patterns.
pub(crate) fn header<'a>(
    headers: &'a HeaderMap,
    name: &str,
    member: &str,
) -> Result<Option<&'a str>, AwsServiceError> {
    match headers.get(name) {
        None => Ok(None),
        Some(v) => v
            .to_str()
            .map(Some)
            .map_err(|_| constraint_error("<binary>", member, "Member must be valid text")),
    }
}

/// `Header` / `CustomAttributesHeader`: at most 1024 ASCII characters.
pub(crate) fn ascii_header(value: &str, member: &str) -> Result<(), AwsServiceError> {
    check_length(value, member, 0, 1024)?;
    if !value.is_ascii() {
        return Err(constraint_error(
            value,
            member,
            "Member must satisfy regular expression pattern: ^\\p{ASCII}*$",
        ));
    }
    Ok(())
}

pub(crate) fn custom_attributes(value: &str) -> Result<(), AwsServiceError> {
    ascii_header(value, "customAttributes")
}

pub(crate) fn content_type(value: &str) -> Result<(), AwsServiceError> {
    ascii_header(value, "contentType")
}

pub(crate) fn accept(value: &str) -> Result<(), AwsServiceError> {
    ascii_header(value, "accept")
}

pub(crate) fn target_variant(value: &str) -> Result<(), AwsServiceError> {
    check_name(value, "targetVariant", 63)
}

pub(crate) fn target_container_hostname(value: &str) -> Result<(), AwsServiceError> {
    check_name(value, "targetContainerHostname", 63)
}

pub(crate) fn inference_component_name(value: &str) -> Result<(), AwsServiceError> {
    check_name(value, "inferenceComponentName", 63)
}

pub(crate) fn target_model(value: &str) -> Result<(), AwsServiceError> {
    check_printable_token(value, "targetModel", 1, 1024)
}

pub(crate) fn inference_id(value: &str) -> Result<(), AwsServiceError> {
    check_printable_token(value, "inferenceId", 1, 64)
}

pub(crate) fn prefix_aware_id(value: &str) -> Result<(), AwsServiceError> {
    check_printable_token(value, "prefixAwareId", 1, 64)
}

pub(crate) fn enable_explanations(value: &str) -> Result<(), AwsServiceError> {
    check_length(value, "enableExplanations", 1, 64)
}

/// `SessionIdOrNewSessionConstantHeader`: the `NEW_SESSION` constant or a
/// session id (at most 256 characters of the endpoint-name pattern).
pub(crate) fn session_id(value: &str) -> Result<(), AwsServiceError> {
    check_length(value, "sessionId", 0, 256)?;
    if value != "NEW_SESSION" && !is_hyphenated_name(value) {
        return Err(constraint_error(
            value,
            "sessionId",
            "Member must satisfy regular expression pattern: \
             ^(NEW_SESSION)$|^[a-zA-Z0-9](-*[a-zA-Z0-9])*$",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_validation_error(r: Result<(), AwsServiceError>) -> bool {
        matches!(
            r,
            Err(AwsServiceError::AwsError { status, ref code, .. })
                if status == StatusCode::BAD_REQUEST && code == VALIDATION_ERROR
        )
    }

    #[test]
    fn endpoint_names_follow_the_model_pattern() {
        for ok in ["a", "my-endpoint", "A1-b2-c3", &"a".repeat(63)] {
            assert!(endpoint_name(ok).is_ok(), "{ok}");
        }
        for bad in ["", "-a", "a-", "a_b", "a b", "a.b", &"a".repeat(64)] {
            assert!(is_validation_error(endpoint_name(bad)), "{bad:?}");
        }
    }

    #[test]
    fn the_violation_names_the_member_and_the_constraint() {
        let Err(AwsServiceError::AwsError { message, .. }) = endpoint_name("bad_name") else {
            panic!("expected a validation error");
        };
        assert!(
            message.starts_with("1 validation error detected: Value 'bad_name' at 'endpointName'")
        );
        assert!(message.contains("^[a-zA-Z0-9](-*[a-zA-Z0-9])*$"));
    }

    #[test]
    fn session_ids_accept_the_new_session_constant() {
        assert!(session_id("NEW_SESSION").is_ok());
        assert!(session_id("abc-123").is_ok());
        assert!(is_validation_error(session_id("new_session")));
        assert!(is_validation_error(session_id(&"a".repeat(257))));
    }

    #[test]
    fn printable_token_headers_reject_blank_leads_and_control_characters() {
        assert!(inference_id("req-1 with spaces").is_ok());
        assert!(is_validation_error(inference_id(" leading")));
        assert!(is_validation_error(inference_id("")));
        assert!(is_validation_error(inference_id(&"x".repeat(65))));
        assert!(is_validation_error(target_model("tab\there")));
        assert!(target_model("models/m1.tar.gz").is_ok());
    }

    #[test]
    fn custom_attributes_must_be_ascii_and_bounded() {
        assert!(ascii_header("k=v", "customAttributes").is_ok());
        assert!(is_validation_error(ascii_header("é", "customAttributes")));
        assert!(is_validation_error(ascii_header(
            &"a".repeat(1025),
            "customAttributes"
        )));
    }
}
