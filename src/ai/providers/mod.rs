// Modified by pi-runtime contributors. See LICENSE and LICENSES/MIT.txt.
//! Concrete providers. Mirrors `packages/ai/src/api/*` + the in-tree faux
//! provider (`packages/agent/src/faux.ts`, hoisted here so every crate's tests
//! can reuse it without depending on `pi-agent`).
//!
//! Faux is always available. HTTP providers are enabled by the `providers`
//! feature.

pub mod anthropic;
pub mod faux;
pub mod google;
pub mod openai_completions;
pub mod openai_responses;
mod request;

pub(crate) use request::rfc3339_after;

pub(crate) const TOOL_ARGUMENTS_TOO_LARGE: &str = "provider tool arguments exceed 4 MiB";
pub(crate) const SEMANTIC_IDLE: &str = "provider stream timed out waiting for model progress";
const MAX_TOOL_ARGUMENT_BYTES: usize = 4 * 1024 * 1024;

fn check_tool_argument_bytes(current: usize, added: usize) -> Result<(), crate::ai::AiError> {
    if current.saturating_add(added) > MAX_TOOL_ARGUMENT_BYTES {
        Err(tool_arguments_too_large())
    } else {
        Ok(())
    }
}

fn tool_arguments_too_large() -> crate::ai::AiError {
    crate::ai::AiError::Sse {
        message: TOOL_ARGUMENTS_TOO_LARGE.into(),
    }
}

/// Count compact JSON bytes without allocating a second copy. The caller uses
/// the same limit for already encoded arguments and object-shaped wire inputs.
fn check_tool_argument_json(value: &impl serde::Serialize) -> Result<(), crate::ai::AiError> {
    check_json_bytes(value, MAX_TOOL_ARGUMENT_BYTES)
}

fn check_json_bytes(value: &impl serde::Serialize, bytes: usize) -> Result<(), crate::ai::AiError> {
    struct Limit(usize);
    impl std::io::Write for Limit {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_sub(bytes.len())
                .ok_or_else(|| std::io::Error::other(TOOL_ARGUMENTS_TOO_LARGE))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    serde_json::to_writer(Limit(bytes), value).map_err(|_| tool_arguments_too_large())
}

fn nonempty_text(value: &serde_json::Value) -> bool {
    value.as_str().is_some_and(|s| !s.is_empty())
}

fn nonempty_array(value: &serde_json::Value) -> bool {
    value.as_array().is_some_and(|items| !items.is_empty())
}

/// Preserve legacy provider defaults for standard requests. Models with an explicit
/// list and provider-native requests use the same clamp as runtime selection.
fn request_reasoning_level(
    model: &crate::ai::Model,
    requested: crate::ai::ThinkingLevel,
) -> crate::ai::ThinkingLevel {
    if model.supported_thinking_levels.is_some()
        || matches!(requested, crate::ai::ThinkingLevel::Provider(_))
    {
        model.clamp_thinking_level(requested)
    } else {
        requested
    }
}
fn openai_reasoning_effort(
    model: &crate::ai::Model,
    level: crate::ai::ThinkingLevel,
) -> Option<&str> {
    use crate::ai::ThinkingLevel::*;
    if let Some(declared) = &model.supported_thinking_levels {
        return declared
            .iter()
            .find(|&&offered| offered == level)
            .map(crate::ai::ThinkingLevel::as_str);
    }
    if let Some(mapped) = model
        .thinking_level_map
        .as_ref()
        .and_then(|map| map.get(&level))
    {
        return mapped.as_deref();
    }
    match level {
        Off | Provider(_) => None,
        Minimal => Some("minimal"),
        Low => Some("low"),
        Medium => Some("medium"),
        High | Xhigh | Max => Some("high"),
    }
}

// ---------------------------------------------------------------------------
// Streaming delta batching (shared policy)
// ---------------------------------------------------------------------------

/// Bytes accumulated before a batched text/thinking delta is emitted.
///
/// Every `AssistantMessageEvent` carries a full `partial: Arc<AssistantMessage>`
/// snapshot, so emitting one event per wire delta made a long stream quadratic
/// in the message length: measured, 8000 one-byte deltas cost ~105ms and the
/// scaling was superlinear. Batching keeps per-event work proportional to the
/// *batch* rather than to the whole message so far.
///
/// Channel boundaries always flush (`TextEnd`, `ThinkingEnd`, `ToolCallEnd`,
/// `Done`/`Error`, and a switch between text and thinking), so this changes only
/// how smoothly text appears — never the final message, and never the
/// concatenation of the deltas a consumer sees.
pub(crate) const DELTA_FLUSH_BYTES: usize = 64;

/// Longest a delta may sit unemitted.
///
/// A pure byte threshold would hide output for `DELTA_FLUSH_BYTES / rate` on a
/// slow stream (a model emitting one character per 100ms would show nothing for
/// six seconds). This bounds that: a slow stream flushes on the timer, a fast
/// one on the byte count. 40ms is under three render frames, so it is
/// imperceptible.
pub(crate) const DELTA_FLUSH_INTERVAL: std::time::Duration = std::time::Duration::from_millis(40);
fn openai_auth_header(name: &str) -> bool {
    ["authorization", "x-api-key", "api-key"]
        .iter()
        .any(|s| name.eq_ignore_ascii_case(s))
}
fn apply_openai_key(
    provider: &str,
    headers: &mut std::collections::BTreeMap<String, String>,
    key: Option<String>,
) {
    if let Some(key) = key {
        headers.retain(|name, _| !openai_auth_header(name));
        if provider == "azure-openai" {
            headers.insert("api-key".into(), key);
        } else {
            headers.insert("authorization".into(), format!("Bearer {key}"));
        }
    }
}

// Some OpenAI-compatible services use versioned bases such as /api/v3.
fn openai_endpoint(base: &str, method: &str) -> String {
    let base = base.trim_end_matches('/');
    if base.ends_with(&format!("/{method}")) {
        return base.to_owned();
    }
    if base.rsplit('/').next().is_some_and(is_version_segment) {
        format!("{base}/{method}")
    } else {
        format!("{base}/v1/{method}")
    }
}
fn is_version_segment(segment: &str) -> bool {
    let Some(digits) = segment.strip_prefix('v') else {
        return false;
    };
    let digit_count = digits.chars().take_while(|ch| ch.is_ascii_digit()).count();
    digit_count > 0
        && digits
            .chars()
            .skip(digit_count)
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_')
}
