// Modified by pi-runtime contributors. See LICENSE and LICENSES/MIT.txt.
//! Concrete providers. Mirrors `packages/ai/src/api/*` + the in-tree faux
//! provider (`packages/agent/src/faux.ts`, hoisted here so every crate's tests
//! can reuse it without depending on `pi-agent`).
//!
//! Faux is always available. HTTP providers are enabled by the `providers`
//! feature.

pub mod faux;

#[cfg(feature = "providers")]
pub mod anthropic;

#[cfg(feature = "providers")]
pub mod google;

#[cfg(feature = "providers")]
pub mod openai_completions;

#[cfg(feature = "providers")]
pub mod openai_responses;

#[cfg(feature = "providers")]
mod request;

/// Preserve legacy provider defaults for standard requests. Models with an explicit
/// list and provider-native requests use the same clamp as runtime selection.
#[cfg(feature = "providers")]
fn request_reasoning_level(
    model: &crate::Model,
    requested: crate::ThinkingLevel,
) -> crate::ThinkingLevel {
    if model.supported_thinking_levels.is_some()
        || matches!(requested, crate::ThinkingLevel::Provider(_))
    {
        model.clamp_thinking_level(requested)
    } else {
        requested
    }
}

#[cfg(feature = "providers")]
fn openai_reasoning_effort(model: &crate::Model, level: crate::ThinkingLevel) -> Option<&str> {
    use crate::ThinkingLevel::*;
    if let Some(declared) = &model.supported_thinking_levels {
        return declared
            .iter()
            .find(|&&offered| offered == level)
            .map(crate::ThinkingLevel::as_str);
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
#[cfg(feature = "providers")]
pub(crate) const DELTA_FLUSH_BYTES: usize = 64;

/// Longest a delta may sit unemitted.
///
/// A pure byte threshold would hide output for `DELTA_FLUSH_BYTES / rate` on a
/// slow stream (a model emitting one character per 100ms would show nothing for
/// six seconds). This bounds that: a slow stream flushes on the timer, a fast
/// one on the byte count. 40ms is under three render frames, so it is
/// imperceptible.
#[cfg(feature = "providers")]
pub(crate) const DELTA_FLUSH_INTERVAL: std::time::Duration = std::time::Duration::from_millis(40);

#[cfg(feature = "providers")]
fn openai_auth_header(name: &str) -> bool {
    ["authorization", "x-api-key", "api-key"]
        .iter()
        .any(|s| name.eq_ignore_ascii_case(s))
}

#[cfg(feature = "providers")]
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
#[cfg(feature = "providers")]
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

#[cfg(feature = "providers")]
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
