//! Client protocol adapters: each translates between one client wire format
//! and the normalised core protocol types, never another adapter's format.
//!
//! Request-shaping input a client sent that same-format passthrough forwards
//! but the normalized request has no field for is kept where a cache keying
//! on the request can see it: a content part the core does not model is
//! carried as [`crate::core::CoreContent::Opaque`] where the wire format has
//! typed parts, and what a decoder reads past at request, tool or config
//! level it records as unmodeled input in `RequestMetadata.raw`. A cache
//! keying on the normalized request digests that map, so two requests that
//! differ only in such input never share a bucket.

use crate::core::RequestMetadata;

pub mod anthropic;
pub mod gemini;
pub mod ollama;
pub mod openai_chat;
pub mod responses;

/// Dialects that correlate tool results by name (Gemini `functionResponse`,
/// Ollama `tool` messages) synthesize ids for core `ToolUse` blocks and then
/// match each result to the earliest unmatched call with that name, in
/// conversation order. A result naming no call keeps its name as the id.
pub(crate) fn correlate_tool_results_by_name(messages: &mut [crate::core::CoreMessage]) {
    use crate::core::CoreContent;
    use std::collections::{HashMap, VecDeque};

    let mut open: HashMap<String, VecDeque<String>> = HashMap::new();
    for message in messages {
        for block in &message.content {
            if let CoreContent::ToolUse { id, name, .. } = block {
                open.entry(name.clone()).or_default().push_back(id.clone());
            }
        }
        for block in &mut message.content {
            if let CoreContent::ToolResult { tool_use_id, .. } = block
                && let Some(queue) = open.get_mut(tool_use_id.as_str())
                && let Some(matched) = queue.pop_front()
            {
                *tool_use_id = matched;
            }
        }
    }
}

/// The `RequestMetadata.raw` key under which a client decoder records the
/// request-shaping input it read past: wire fields that change what a
/// response means but have no field in the normalized request, such as a
/// server tool the core has no tool kind for, a `thinkingBudget` of zero or
/// less, or a generation setting with no mapping. The value is an object of
/// `{ kind: [raw wire JSON, ...] }`. No adapter reads it: it exists so a
/// cache keying on the normalized request (the semantic cache, which digests
/// `metadata.raw`) never treats two such requests as the same shape.
const UNMODELED_INPUT_KEY: &str = "llm_proxy_unmodeled_input";

/// Records one piece of unmodeled client input under
/// [`UNMODELED_INPUT_KEY`], in the order recorded.
pub(crate) fn record_unmodeled_input(
    metadata: &mut RequestMetadata,
    kind: &str,
    detail: serde_json::Value,
) {
    // A client field that happens to carry the reserved key is replaced.
    let record_is_object = metadata
        .raw
        .get(UNMODELED_INPUT_KEY)
        .is_some_and(serde_json::Value::is_object);
    if !record_is_object {
        metadata.raw.insert(
            UNMODELED_INPUT_KEY.to_owned(),
            serde_json::Value::Object(serde_json::Map::new()),
        );
    }
    let Some(kinds) = metadata
        .raw
        .get_mut(UNMODELED_INPUT_KEY)
        .and_then(serde_json::Value::as_object_mut)
    else {
        return;
    };
    let entries = kinds
        .entry(kind.to_owned())
        .or_insert_with(|| serde_json::Value::Array(Vec::new()));
    if let Some(list) = entries.as_array_mut() {
        list.push(detail);
    }
}

/// Records every key of `object` outside `consumed` as unmodeled client
/// input, as one object of those keys with their raw values. A `snake_case`
/// spelling of a consumed `camelCase` key counts as consumed, a key set to
/// `null` carries no input, and nothing is recorded when every key is
/// consumed.
pub(crate) fn record_unconsumed_keys(
    metadata: &mut RequestMetadata,
    kind: &str,
    object: &serde_json::Map<String, serde_json::Value>,
    consumed: &[&str],
) {
    let unconsumed: serde_json::Map<String, serde_json::Value> = object
        .iter()
        .filter(|(key, value)| {
            !value.is_null() && !consumed.iter().any(|name| same_wire_key(key, name))
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    if !unconsumed.is_empty() {
        record_unmodeled_input(metadata, kind, serde_json::Value::Object(unconsumed));
    }
}

/// Whether two wire keys name one field: equal ignoring case and `_`, so
/// `function_declarations` matches `functionDeclarations`.
fn same_wire_key(left: &str, right: &str) -> bool {
    fn letters(key: &str) -> impl Iterator<Item = u8> + '_ {
        key.bytes()
            .filter(|byte| *byte != b'_')
            .map(|byte| byte.to_ascii_lowercase())
    }

    letters(left).eq(letters(right))
}

/// Errors returned by client protocol adapters. Route handlers map
/// `InvalidRequest`/`Decode` to 400 and `Encode` to 500 (502 for
/// unrepresentable upstream data); no status is carried, so context wins.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ProtocolError {
    /// The client request could not be decoded into core types.
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    /// An error occurred while encoding core types to the client protocol.
    #[error("encode error: {0}")]
    Encode(String),
    /// An error occurred while decoding the client protocol into core types.
    #[error("decode error: {0}")]
    Decode(String),
    /// A content block was dropped because the client protocol does not support
    /// it, but the omission is safe (e.g. Document/Audio/Video in Anthropic
    /// responses). The block was already logged with a `tracing::warn!`.
    #[error("skippable encode: {0}")]
    EncodeSkippable(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unmodeled(metadata: &RequestMetadata) -> &serde_json::Value {
        metadata
            .raw
            .get(UNMODELED_INPUT_KEY)
            .expect("unmodeled input is recorded under the reserved key")
    }

    #[test]
    fn record_unmodeled_input_groups_details_by_kind_in_recording_order() {
        let mut metadata = RequestMetadata::default();
        record_unmodeled_input(
            &mut metadata,
            "tool",
            serde_json::json!({"type": "web_search"}),
        );
        record_unmodeled_input(
            &mut metadata,
            "tool",
            serde_json::json!({"type": "code_execution"}),
        );
        record_unmodeled_input(
            &mut metadata,
            "thinkingConfig",
            serde_json::json!({"thinkingBudget": 0}),
        );

        assert_eq!(
            unmodeled(&metadata),
            &serde_json::json!({
                "tool": [
                    {"type": "web_search"},
                    {"type": "code_execution"},
                ],
                "thinkingConfig": [{"thinkingBudget": 0}],
            }),
            "details accumulate per kind, in the order recorded"
        );
    }

    #[test]
    fn record_unmodeled_input_replaces_a_non_object_under_the_reserved_key() {
        // A client field that happens to carry the reserved key is replaced,
        // not merged into or panicked on.
        let mut metadata = RequestMetadata::default();
        metadata.raw.insert(
            UNMODELED_INPUT_KEY.to_owned(),
            serde_json::json!("client-supplied"),
        );
        record_unmodeled_input(
            &mut metadata,
            "tool",
            serde_json::json!({"googleSearch": {}}),
        );
        assert_eq!(
            unmodeled(&metadata),
            &serde_json::json!({"tool": [{"googleSearch": {}}]}),
            "the scalar under the reserved key is gone, the record stands alone"
        );
    }

    #[test]
    fn record_unmodeled_input_appends_to_an_existing_object_record() {
        let mut metadata = RequestMetadata::default();
        metadata.raw.insert(
            UNMODELED_INPUT_KEY.to_owned(),
            serde_json::json!({"preexisting": [1]}),
        );
        record_unmodeled_input(&mut metadata, "tool", serde_json::json!({"strict": true}));
        assert_eq!(
            unmodeled(&metadata),
            &serde_json::json!({
                "preexisting": [1],
                "tool": [{"strict": true}],
            }),
            "an object already under the reserved key keeps its entries"
        );
    }

    #[test]
    fn record_unconsumed_keys_records_only_unconsumed_non_null_keys() {
        let mut metadata = RequestMetadata::default();
        let object = serde_json::json!({
            "type": "function",
            "name": "get_weather",
            "strict": true,
            "description": null,
        });
        record_unconsumed_keys(
            &mut metadata,
            "tool",
            object.as_object().expect("object"),
            &["type", "name"],
        );
        assert_eq!(
            unmodeled(&metadata),
            &serde_json::json!({"tool": [{"strict": true}]}),
            "consumed keys and null-valued keys record nothing"
        );
    }

    #[test]
    fn record_unconsumed_keys_treats_snake_case_and_case_variants_as_consumed() {
        let mut metadata = RequestMetadata::default();
        let object = serde_json::json!({
            "function_declarations": [],
            "FunctionDeclarations": [],
            "extra": 1,
        });
        record_unconsumed_keys(
            &mut metadata,
            "tool",
            object.as_object().expect("object"),
            &["functionDeclarations"],
        );
        assert_eq!(
            unmodeled(&metadata),
            &serde_json::json!({"tool": [{"extra": 1}]}),
            "underscore/case spellings of a consumed key are consumed too"
        );
    }

    #[test]
    fn record_unconsumed_keys_records_nothing_when_every_key_is_consumed() {
        let mut metadata = RequestMetadata::default();
        let object = serde_json::json!({"type": "function", "name": null});
        record_unconsumed_keys(
            &mut metadata,
            "tool",
            object.as_object().expect("object"),
            &["type", "name"],
        );
        assert!(
            metadata.raw.get(UNMODELED_INPUT_KEY).is_none(),
            "a fully consumed object leaves no unmodeled-input record: {:?}",
            metadata.raw
        );
    }
}
