//! Ollama native client protocol adapter (plan 08, step 3): translates
//! between the Ollama wire formats (`/api/chat`, `/api/generate`) and the
//! normalised core protocol types, plus the model routes an Ollama client
//! reads before it chats (`/api/tags`, `/api/show`, `/api/version`).
//!
//! Wire shapes follow the Ollama API reference
//! (<https://github.com/ollama/ollama/blob/main/docs/api.md>): NDJSON
//! streaming (one JSON object per line, no SSE framing), `message.content`
//! deltas for `/api/chat`, `response` deltas for `/api/generate`, `tools`
//! as `{type: "function", function: {name, description, parameters}}`,
//! sampling knobs under `options`, and usage as
//! `prompt_eval_count`/`eval_count` on the final object. A request streams
//! unless it sets `stream` to `false`.

use std::sync::Arc;

use serde_json::{Map, Value};

use crate::client::ProtocolError;
use crate::core::{
    CoreContent, CoreEvent, CoreMessage, CoreRequest, CoreResponse, CoreRole, CoreTool, ModelRef,
    RequestMetadata, SamplingOptions, StopReason, Usage, json_type_name,
};

/// Top-level request keys the `/api/chat` decode consumes.
pub const OLLAMA_CHAT_REQUEST_KEYS: &[&str] = &[
    "model", "messages", "stream", "tools", "options", "format", "think",
];

/// Top-level request keys the `/api/generate` decode consumes.
pub const OLLAMA_GENERATE_REQUEST_KEYS: &[&str] = &[
    "model", "prompt", "system", "stream", "options", "format", "think",
];

/// Option keys the decode maps onto core sampling; any other `options` key is
/// an engine knob with no cross-format equivalent and is rejected by name.
const MAPPED_OPTION_KEYS: &[&str] = &["temperature", "top_p", "top_k", "num_predict", "stop"];

fn decode_options(options: Option<&Value>) -> Result<SamplingOptions, ProtocolError> {
    let mut sampling = SamplingOptions::default();
    let Some(obj) = options.and_then(Value::as_object) else {
        return Ok(sampling);
    };
    if let Some(temp) = obj.get("temperature") {
        sampling.temperature = as_finite(temp, "options.temperature")?;
    }
    if let Some(top_p) = obj.get("top_p") {
        sampling.top_p = as_finite(top_p, "options.top_p")?;
    }
    sampling.top_k = obj
        .get("top_k")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok());
    sampling.max_tokens = obj
        .get("num_predict")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok());
    if let Some(Value::Array(stops)) = obj.get("stop") {
        let mut decoded = Vec::new();
        for stop in stops {
            let Some(s) = stop.as_str() else {
                return Err(ProtocolError::InvalidRequest(
                    "options.stop entries must be strings".into(),
                ));
            };
            decoded.push(s.to_owned());
        }
        if !decoded.is_empty() {
            sampling.stop = Some(decoded);
        }
    }
    Ok(sampling)
}

fn as_finite(value: &Value, field: &str) -> Result<Option<f64>, ProtocolError> {
    match value {
        Value::Null => Ok(None),
        Value::Number(n) => n
            .as_f64()
            .filter(|v| v.is_finite())
            .map(Some)
            .ok_or_else(|| ProtocolError::InvalidRequest(format!("{field} must be finite"))),
        other => Err(ProtocolError::InvalidRequest(format!(
            "{field} must be a number, found {}",
            json_type_name(other)
        ))),
    }
}

/// Reject unmapped `options` keys by name (nothing is lost silently); the
/// known-mapped keys are consumed by [`decode_options`].
fn check_unmapped_options(options: Option<&Value>) -> Result<(), ProtocolError> {
    let Some(obj) = options.and_then(Value::as_object) else {
        return Ok(());
    };
    let unmapped: Vec<&str> = obj
        .keys()
        .map(String::as_str)
        .filter(|key| !MAPPED_OPTION_KEYS.contains(key))
        .collect();
    if unmapped.is_empty() {
        return Ok(());
    }
    Err(ProtocolError::InvalidRequest(format!(
        "options key(s) {} have no equivalent outside the Ollama engine; remove them or pick a \
         provider that accepts them",
        unmapped.join(", "),
    )))
}

fn decode_think(value: Option<&Value>) -> Result<Option<String>, ProtocolError> {
    match value {
        None | Some(Value::Null) | Some(Value::Bool(false)) => Ok(None),
        Some(Value::Bool(true)) => Ok(Some("medium".to_owned())),
        Some(Value::String(s)) if matches!(s.as_str(), "low" | "medium" | "high") => {
            Ok(Some(s.clone()))
        }
        Some(other) => Err(ProtocolError::InvalidRequest(format!(
            "think must be a boolean or \"low\"/\"medium\"/\"high\", found {}",
            json_type_name(other)
        ))),
    }
}

fn decode_tools(tools: Option<&Value>) -> Result<Vec<CoreTool>, ProtocolError> {
    let Some(Value::Array(items)) = tools else {
        return Ok(Vec::new());
    };
    items.iter().map(decode_tool).collect()
}

/// One `tools` entry. Ollama documents the wrapped shape, `{type:
/// "function", function: {name, description, parameters}}`; an entry with
/// no `type` is the flat `{name, description, parameters}` shape.
fn decode_tool(tool: &Value) -> Result<CoreTool, ProtocolError> {
    let entry = tool
        .as_object()
        .ok_or_else(|| ProtocolError::InvalidRequest("tools must be objects".into()))?;
    let definition = match entry.get("type") {
        None => entry,
        Some(Value::String(kind)) if kind == "function" => entry
            .get("function")
            .and_then(Value::as_object)
            .ok_or_else(|| {
                ProtocolError::InvalidRequest(
                    "tools entries with type \"function\" need a function object".into(),
                )
            })?,
        Some(Value::String(kind)) => {
            return Err(ProtocolError::InvalidRequest(format!(
                "tools entry type {kind:?} has no equivalent outside the Ollama engine; only \
                 \"function\" is accepted"
            )));
        }
        Some(other) => {
            return Err(ProtocolError::InvalidRequest(format!(
                "tools entry type must be a string, found {}",
                json_type_name(other)
            )));
        }
    };
    let name = definition
        .get("name")
        .and_then(Value::as_str)
        .filter(|n| !n.is_empty())
        .ok_or_else(|| ProtocolError::InvalidRequest("tools entries need a non-empty name".into()))?
        .to_owned();
    Ok(CoreTool {
        name,
        description: definition
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_owned),
        input_schema: definition
            .get("parameters")
            .cloned()
            .unwrap_or_else(|| Value::Object(Map::new())),
    })
}

/// `stream` as Ollama reads it: streaming unless the request says `false`.
fn wants_stream(request: &Map<String, Value>) -> Result<bool, ProtocolError> {
    match request.get("stream") {
        None | Some(Value::Null) => Ok(true),
        Some(Value::Bool(value)) => Ok(*value),
        Some(other) => Err(ProtocolError::InvalidRequest(format!(
            "stream must be a boolean, found {}",
            json_type_name(other)
        ))),
    }
}

fn decode_messages(messages: &Value) -> Result<Vec<CoreMessage>, ProtocolError> {
    let Value::Array(items) = messages else {
        return Err(ProtocolError::InvalidRequest(format!(
            "messages must be an array, found {}",
            json_type_name(messages)
        )));
    };
    let mut decoded = Vec::new();
    for (message_index, message) in items.iter().enumerate() {
        let obj = message
            .as_object()
            .ok_or_else(|| ProtocolError::InvalidRequest("messages must be objects".into()))?;
        let role = obj.get("role").and_then(Value::as_str).unwrap_or("user");
        let role = match role {
            "user" => CoreRole::User,
            "assistant" => CoreRole::Assistant,
            "system" => CoreRole::System,
            "tool" => CoreRole::Tool,
            other => {
                return Err(ProtocolError::InvalidRequest(format!(
                    "unknown message role: {other}"
                )));
            }
        };
        // A `tool` role message is the tool result for the n-th outstanding
        // call; Ollama correlates by order/name, not id.
        if role == CoreRole::Tool {
            let tool_name = obj
                .get("tool_name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let text = obj.get("content").and_then(Value::as_str).unwrap_or("");
            decoded.push(CoreMessage {
                role: CoreRole::Tool,
                content: vec![CoreContent::ToolResult {
                    tool_use_id: tool_name,
                    content: if text.is_empty() {
                        Vec::new()
                    } else {
                        vec![CoreContent::Text {
                            text: text.to_owned(),
                            cache: None,
                        }]
                    },
                    is_error: false,
                    cache: None,
                }],
            });
            continue;
        }
        let content = decode_message_content(obj, message_index)?;
        decoded.push(CoreMessage { role, content });
    }
    // Ollama correlates tool results by order/name, not id: match each result
    // to the earliest unmatched call with that name.
    super::correlate_tool_results_by_name(&mut decoded);
    Ok(decoded)
}

/// The content blocks of the user/assistant message at `message_index`:
/// text, `images` and `tool_calls` in order.
fn decode_message_content(
    obj: &Map<String, Value>,
    message_index: usize,
) -> Result<Vec<CoreContent>, ProtocolError> {
    let mut content = Vec::new();
    if let Some(text) = obj.get("content").and_then(Value::as_str)
        && !text.is_empty()
    {
        content.push(CoreContent::Text {
            text: text.to_owned(),
            cache: None,
        });
    }
    if let Some(Value::Array(images)) = obj.get("images") {
        for image in images {
            let Some(data) = image.as_str() else {
                return Err(ProtocolError::InvalidRequest(
                    "images entries must be base64 strings".into(),
                ));
            };
            // Ollama sends bare base64 with no MIME hint: label the image by
            // its file signature. An unrecognised signature keeps the PNG
            // label (the upstream validates the bytes), with a warning.
            let media_type = sniff_image_media_type(data).unwrap_or_else(|| {
                tracing::warn!("Ollama: unrecognised image signature; labelling it image/png");
                "image/png"
            });
            content.push(CoreContent::Image {
                source: serde_json::json!({
                    "type": "base64", "media_type": media_type, "data": data,
                }),
            });
        }
    }
    if let Some(Value::Array(calls)) = obj.get("tool_calls") {
        for (call_index, call) in calls.iter().enumerate() {
            let function = call
                .as_object()
                .and_then(|c| c.get("function"))
                .and_then(Value::as_object)
                .ok_or_else(|| {
                    ProtocolError::InvalidRequest(
                        "tool_calls entries need a function object".into(),
                    )
                })?;
            let name = function
                .get("name")
                .and_then(Value::as_str)
                .filter(|n| !n.is_empty())
                .ok_or_else(|| {
                    ProtocolError::InvalidRequest(
                        "tool_calls function needs a non-empty name".into(),
                    )
                })?
                .to_owned();
            let input = function
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| Value::Object(Map::new()));
            // Ollama tool calls carry no id; the message and call positions
            // give a synthetic id that is unique across the request (and
            // stable as the conversation grows), so adapters can correlate
            // results to calls.
            let id = format!("ollama-call-{message_index}-{call_index}");
            content.push(CoreContent::ToolUse {
                id,
                name,
                input,
                signature: None,
            });
        }
    }
    Ok(content)
}

/// The media type of base64 image data, read from its file signature.
/// Covers the formats the cross-format upstreams accept; `None` otherwise.
fn sniff_image_media_type(data: &str) -> Option<&'static str> {
    match decode_base64_prefix(data)? {
        [0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, ..] => Some("image/png"),
        [0xFF, 0xD8, 0xFF, ..] => Some("image/jpeg"),
        [b'G', b'I', b'F', b'8', b'7' | b'9', b'a', ..] => Some("image/gif"),
        [b'R', b'I', b'F', b'F', _, _, _, _, b'W', b'E', b'B', b'P'] => Some("image/webp"),
        _ => None,
    }
}

/// The first 12 bytes of base64 `data`, decoded from its first 16
/// characters: enough for a file signature, without a base64 dependency.
fn decode_base64_prefix(data: &str) -> Option<[u8; 12]> {
    let mut head = [0u8; 12];
    let chars = data.as_bytes().get(..16)?;
    for (quad, out) in chars.chunks_exact(4).zip(head.chunks_exact_mut(3)) {
        let mut word = 0u32;
        for &c in quad {
            word = (word << 6) | base64_sextet(c)?;
        }
        let [_, b0, b1, b2] = word.to_be_bytes();
        for (slot, byte) in out.iter_mut().zip([b0, b1, b2]) {
            *slot = byte;
        }
    }
    Some(head)
}

/// The 6-bit value of one base64 character (standard or URL-safe alphabet).
fn base64_sextet(c: u8) -> Option<u32> {
    let value = match c {
        b'A'..=b'Z' => c - b'A',
        b'a'..=b'z' => c - b'a' + 26,
        b'0'..=b'9' => c - b'0' + 52,
        b'+' | b'-' => 62,
        b'/' | b'_' => 63,
        _ => return None,
    };
    Some(u32::from(value))
}

/// Decode a raw `/api/chat` request body into a normalised [`CoreRequest`].
pub fn decode_chat_request(body: &Value) -> Result<CoreRequest, ProtocolError> {
    let obj = body.as_object().ok_or_else(|| {
        ProtocolError::InvalidRequest("request body must be a JSON object".into())
    })?;
    let model = obj
        .get("model")
        .and_then(Value::as_str)
        .filter(|m| !m.is_empty())
        .ok_or_else(|| ProtocolError::InvalidRequest("model is required".into()))?;
    let messages = obj
        .get("messages")
        .ok_or_else(|| ProtocolError::InvalidRequest("messages is required".into()))?;
    let messages = decode_messages(messages)?;
    let mut sampling = decode_options(obj.get("options"))?;
    check_unmapped_options(obj.get("options"))?;
    sampling.reasoning_effort = decode_think(obj.get("think"))?;

    // `format` requests structured output; a JSON-schema object maps onto the
    // chat family's response_format (carried in metadata for the adapters).
    let mut raw = Map::new();
    for (key, value) in obj {
        if !OLLAMA_CHAT_REQUEST_KEYS.contains(&key.as_str()) {
            raw.insert(key.clone(), value.clone());
        }
    }

    Ok(CoreRequest {
        model: ModelRef {
            requested: model.to_owned(),
            upstream: None,
        },
        system: Vec::new(),
        messages,
        tools: decode_tools(obj.get("tools"))?,
        // Ollama's tool semantics are auto-only; there is no tool_choice knob.
        tool_choice: None,
        sampling,
        stream: wants_stream(obj)?,
        metadata: RequestMetadata { user_id: None, raw },
        provider_hints: Default::default(),
    })
}

/// Decode a raw `/api/generate` request body into a normalised
/// [`CoreRequest`]: the prompt becomes one user turn, `system` the system
/// prompt.
pub fn decode_generate_request(body: &Value) -> Result<CoreRequest, ProtocolError> {
    let obj = body.as_object().ok_or_else(|| {
        ProtocolError::InvalidRequest("request body must be a JSON object".into())
    })?;
    let model = obj
        .get("model")
        .and_then(Value::as_str)
        .filter(|m| !m.is_empty())
        .ok_or_else(|| ProtocolError::InvalidRequest("model is required".into()))?;
    let prompt = obj
        .get("prompt")
        .and_then(Value::as_str)
        .ok_or_else(|| ProtocolError::InvalidRequest("prompt is required".into()))?;
    let mut sampling = decode_options(obj.get("options"))?;
    check_unmapped_options(obj.get("options"))?;
    sampling.reasoning_effort = decode_think(obj.get("think"))?;

    let mut raw = Map::new();
    for (key, value) in obj {
        if !OLLAMA_GENERATE_REQUEST_KEYS.contains(&key.as_str()) {
            raw.insert(key.clone(), value.clone());
        }
    }

    let mut system = Vec::new();
    if let Some(system_text) = obj.get("system").and_then(Value::as_str)
        && !system_text.is_empty()
    {
        system.push(CoreContent::Text {
            text: system_text.to_owned(),
            cache: None,
        });
    }

    Ok(CoreRequest {
        model: ModelRef {
            requested: model.to_owned(),
            upstream: None,
        },
        system,
        messages: vec![CoreMessage {
            role: CoreRole::User,
            content: vec![CoreContent::Text {
                text: prompt.to_owned(),
                cache: None,
            }],
        }],
        tools: Vec::new(),
        tool_choice: None,
        sampling,
        stream: wants_stream(obj)?,
        metadata: RequestMetadata { user_id: None, raw },
        provider_hints: Default::default(),
    })
}

fn done_reason(stop: &StopReason) -> &'static str {
    match stop {
        StopReason::MaxTokens => "length",
        _ => "stop",
    }
}

fn created_at() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    format_unix_millis(now.as_secs() as i64, now.subsec_millis())
}

/// RFC 3339 UTC with millisecond precision (the shape Ollama emits) for a
/// unix timestamp, via the civil-from-days algorithm (Hinnant,
/// <https://howardhinnant.github.io/date_algorithms.html>); this crate has no
/// date dependency and the input is our own clock.
fn format_unix_millis(secs: i64, millis: u32) -> String {
    let days = secs.div_euclid(86_400);
    let secs_of_day = secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    let month = u32::try_from(m).unwrap_or(1);
    let day = u32::try_from(d).unwrap_or(1);
    (year, month, day)
}

fn usage_counts(usage: &Usage) -> Value {
    serde_json::json!({
        "prompt_eval_count": usage.input_tokens,
        "eval_count": usage.output_tokens,
    })
}

/// Encode a [`CoreResponse`] as an `/api/chat` non-streaming response.
pub fn encode_chat_response(resp: &CoreResponse) -> Result<Value, ProtocolError> {
    let mut text = String::new();
    let mut thinking = String::new();
    let mut tool_calls = Vec::new();
    for block in &resp.content {
        match block {
            CoreContent::Text { text: t, .. } => text.push_str(t),
            CoreContent::Thinking { text: t, .. } => thinking.push_str(t),
            CoreContent::ToolUse {
                id, name, input, ..
            } => {
                tool_calls.push(serde_json::json!({
                    "id": id,
                    "function": {"name": name, "arguments": input},
                }));
            }
            CoreContent::Refusal { text: t } => text.push_str(t),
            other => {
                tracing::warn!(kind = ?other, "Ollama chat responses cannot carry this block; dropping");
            }
        }
    }
    if !thinking.is_empty() {
        tracing::warn!(
            "Ollama /api/chat responses have no thinking field unless think was enabled; including it in content"
        );
        text = format!("{thinking}\n{text}");
    }
    let mut message = serde_json::json!({"role": "assistant", "content": text});
    if !tool_calls.is_empty()
        && let Some(obj) = message.as_object_mut()
    {
        obj.insert("tool_calls".to_owned(), Value::Array(tool_calls));
    }
    let mut response = serde_json::json!({
        "model": resp.model.requested,
        "created_at": created_at(),
        "message": message,
        "done": true,
        "done_reason": done_reason(&resp.stop_reason),
    });
    if let Some(obj) = response.as_object_mut() {
        for (key, value) in usage_counts(&resp.usage)
            .as_object()
            .cloned()
            .unwrap_or_default()
        {
            obj.insert(key, value);
        }
    }
    Ok(response)
}

/// Encode a [`CoreResponse`] as an `/api/generate` non-streaming response.
pub fn encode_generate_response(resp: &CoreResponse) -> Result<Value, ProtocolError> {
    let mut text = String::new();
    let mut thinking = String::new();
    for block in &resp.content {
        match block {
            CoreContent::Text { text: t, .. } => text.push_str(t),
            CoreContent::Thinking { text: t, .. } => thinking.push_str(t),
            CoreContent::Refusal { text: t } => text.push_str(t),
            other => {
                tracing::warn!(
                    kind = ?other,
                    "Ollama /api/generate responses cannot carry this block; dropping"
                );
            }
        }
    }
    if !thinking.is_empty() {
        text = format!("{thinking}\n{text}");
    }
    let mut response = serde_json::json!({
        "model": resp.model.requested,
        "created_at": created_at(),
        "response": text,
        "done": true,
        "done_reason": done_reason(&resp.stop_reason),
    });
    if let Some(obj) = response.as_object_mut() {
        for (key, value) in usage_counts(&resp.usage)
            .as_object()
            .cloned()
            .unwrap_or_default()
        {
            obj.insert(key, value);
        }
    }
    Ok(response)
}

/// The family (and `model_info` architecture) every model is reported
/// under: none was pulled from Ollama's library, so the proxy names itself.
const FAMILY: &str = "llama-proxy";

/// When every model was last modified: none was pulled, so the catalog has
/// no time to report and a constant parses as the RFC 3339 clients expect.
const MODIFIED_AT: &str = "2025-01-01T00:00:00Z";

/// What every listed model does, in Ollama's words: the proxy forwards tool
/// definitions for every chat model, and the catalog records no per-model
/// ability to say more.
const CAPABILITIES: &[&str] = &["completion", "tools"];

/// The Ollama release `/api/version` reports: a real one whose server
/// streams unless `stream` is `false` and reports `capabilities` from
/// `/api/show`, as this codec does.
pub const OLLAMA_API_VERSION: &str = "0.12.6";

/// One catalog model as `/api/tags` and `/api/show` describe it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShowEntry<'a> {
    /// The catalog id: the client sends it back as `model`.
    pub id: &'a str,
    /// The digest standing in for a model file's (the route derives it from
    /// the id, so the same id always gives the same one).
    pub digest: &'a str,
    /// The context window the catalog records, when it records one.
    pub context_length: Option<u32>,
}

/// The `details` object of a listed or shown model.
fn details() -> Value {
    serde_json::json!({
        "parent_model": "",
        "format": "",
        "family": FAMILY,
        "families": [FAMILY],
        "parameter_size": "",
        "quantization_level": "",
    })
}

/// The `/api/tags` model list.
pub fn encode_tags_response(entries: &[ShowEntry<'_>]) -> Value {
    serde_json::json!({
        "models": entries
            .iter()
            .map(|entry| {
                serde_json::json!({
                    "name": entry.id,
                    "model": entry.id,
                    "modified_at": MODIFIED_AT,
                    "size": 0,
                    "digest": entry.digest,
                    "details": details(),
                })
            })
            .collect::<Vec<_>>(),
    })
}

/// The `/api/show` response for one model. A client reads what the model
/// does from `capabilities`, its window from `model_info`'s
/// `"<architecture>.context_length"` (present only when the catalog knows
/// one) and its name from `general.basename`.
pub fn encode_show_response(entry: &ShowEntry<'_>) -> Value {
    let mut model_info = Map::new();
    model_info.insert("general.architecture".to_owned(), serde_json::json!(FAMILY));
    model_info.insert("general.basename".to_owned(), serde_json::json!(entry.id));
    model_info.insert("general.parameter_count".to_owned(), serde_json::json!(0));
    if let Some(context_length) = entry.context_length {
        model_info.insert(
            format!("{FAMILY}.context_length"),
            serde_json::json!(context_length),
        );
    }
    model_info.insert(format!("{FAMILY}.embedding_length"), serde_json::json!(0));
    serde_json::json!({
        "modelfile": "",
        "parameters": "",
        "template": "",
        "details": details(),
        "model_info": model_info,
        "capabilities": CAPABILITIES,
        "modified_at": MODIFIED_AT,
    })
}

/// The model a `/api/show` request names: `model`, or else `name` as clients
/// before Ollama 0.5 send it; `None` when neither carries a non-empty
/// string.
#[must_use]
pub fn show_request_model(body: &Value) -> Option<&str> {
    let request = body.as_object()?;
    ["model", "name"]
        .iter()
        .filter_map(|key| request.get(*key).and_then(Value::as_str))
        .map(str::trim)
        .find(|model| !model.is_empty())
}

/// The `/api/version` response.
#[must_use]
pub fn version_response() -> Value {
    serde_json::json!({"version": OLLAMA_API_VERSION})
}

/// The Ollama error body shape (`{"error": "<message>"}`).
pub fn error_payload(message: &str) -> Value {
    serde_json::json!({"error": message})
}

/// An open tool call: the id and name from `ToolCallStart`, then the
/// argument text buffered until `ToolCallStop`, because Ollama emits
/// complete function objects.
#[derive(Debug)]
struct OpenToolCall {
    id: String,
    name: String,
    arguments: String,
}

/// Stateful encoder that converts [`CoreEvent`] values into NDJSON stream
/// objects (chat or generate framing).
#[derive(Debug)]
pub struct StreamEncoder {
    model: Arc<str>,
    generate: bool,
    /// Open tool calls keyed by core content index.
    open_tool_calls: std::collections::HashMap<usize, OpenToolCall>,
    pending_usage: Option<Usage>,
    pending_stop: Option<StopReason>,
    finished: bool,
}

impl StreamEncoder {
    /// Create a stream encoder; `generate` selects the `/api/generate`
    /// framing (`response` deltas) over `/api/chat` (`message.content`).
    pub fn new(model: String, generate: bool) -> Self {
        Self {
            model: model.into(),
            generate,
            open_tool_calls: std::collections::HashMap::new(),
            pending_usage: None,
            pending_stop: None,
            finished: false,
        }
    }

    fn delta_object(&self, delta: &str) -> Value {
        if self.generate {
            serde_json::json!({
                "model": self.model.to_string(),
                "created_at": created_at(),
                "response": delta,
                "done": false,
            })
        } else {
            serde_json::json!({
                "model": self.model.to_string(),
                "created_at": created_at(),
                "message": {"role": "assistant", "content": delta},
                "done": false,
            })
        }
    }

    /// Encode a single [`CoreEvent`] into zero or more NDJSON objects.
    pub fn encode_event(&mut self, event: CoreEvent) -> Result<Vec<Value>, ProtocolError> {
        if self.finished {
            return Ok(Vec::new());
        }
        let mut chunks = Vec::new();
        match event {
            CoreEvent::MessageStart { .. } | CoreEvent::ContentStart { .. } => {}
            CoreEvent::TextDelta { text, .. } => {
                chunks.push(self.delta_object(&text));
            }
            CoreEvent::ThinkingDelta { text, .. } => {
                chunks.push(self.delta_object(&text));
            }
            CoreEvent::ToolCallStart { index, id, name } => {
                self.open_tool_calls.insert(
                    index,
                    OpenToolCall {
                        id,
                        name,
                        arguments: String::new(),
                    },
                );
            }
            CoreEvent::ToolCallDelta { index, args_delta } => {
                if let Some(OpenToolCall { arguments, .. }) = self.open_tool_calls.get_mut(&index) {
                    arguments.push_str(&args_delta);
                } else {
                    tracing::warn!(
                        core_index = index,
                        "Ollama: ToolCallDelta without an open tool call; dropping"
                    );
                }
            }
            CoreEvent::ToolCallStop { index } => {
                if let Some(OpenToolCall {
                    id,
                    name,
                    arguments,
                }) = self.open_tool_calls.remove(&index)
                {
                    let input: Value = serde_json::from_str(&arguments).unwrap_or_else(|_| {
                        tracing::warn!(
                            arguments = %arguments,
                            "Ollama: malformed buffered tool arguments; sending an empty object"
                        );
                        Value::Object(Map::new())
                    });
                    let object = if self.generate {
                        // /api/generate has no tool-call channel; the call is
                        // rendered as text so nothing vanishes.
                        serde_json::json!({
                            "model": self.model.to_string(),
                            "created_at": created_at(),
                            "response": format!("{name}({input})"),
                            "done": false,
                        })
                    } else {
                        serde_json::json!({
                            "model": self.model.to_string(),
                            "created_at": created_at(),
                            "message": {
                                "role": "assistant",
                                "content": "",
                                "tool_calls": [{
                                    "id": id,
                                    "function": {"name": name, "arguments": input},
                                }],
                            },
                            "done": false,
                        })
                    };
                    chunks.push(object);
                }
            }
            CoreEvent::UsageDelta { usage } => {
                self.pending_usage = Some(usage);
            }
            CoreEvent::MessageStop { stop_reason, .. } => {
                self.pending_stop = Some(stop_reason);
                chunks.extend(self.terminal_objects());
            }
            CoreEvent::Error { .. } => {
                // Rendered by the route as an Ollama error object; nothing to
                // synthesize here.
                self.finished = true;
            }
            CoreEvent::Ping => {}
        }
        Ok(chunks)
    }

    fn terminal_objects(&mut self) -> Vec<Value> {
        self.finished = true;
        let stop = self.pending_stop.clone().unwrap_or_else(|| {
            tracing::warn!("Ollama: stream ended without a MessageStop; synthesizing stop");
            StopReason::EndTurn
        });
        let usage = self
            .pending_usage
            .clone()
            .unwrap_or_else(Usage::synthetic_zero);
        let mut object = if self.generate {
            serde_json::json!({
                "model": self.model.to_string(),
                "created_at": created_at(),
                "response": "",
                "done": true,
                "done_reason": done_reason(&stop),
            })
        } else {
            serde_json::json!({
                "model": self.model.to_string(),
                "created_at": created_at(),
                "message": {"role": "assistant", "content": ""},
                "done": true,
                "done_reason": done_reason(&stop),
            })
        };
        if let Some(obj) = object.as_object_mut() {
            for (key, value) in usage_counts(&usage)
                .as_object()
                .cloned()
                .unwrap_or_default()
            {
                obj.insert(key, value);
            }
        }
        vec![object]
    }

    /// Flush at the natural end of the stream.
    pub fn finish(&mut self) -> Result<Vec<Value>, ProtocolError> {
        if self.finished {
            return Ok(Vec::new());
        }
        Ok(self.terminal_objects())
    }

    /// Mark the encoder as finished so subsequent `finish()` calls return
    /// empty; used after a terminal error object has been emitted.
    pub fn mark_finished(&mut self) {
        self.finished = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn core_response(content: Vec<CoreContent>, stop: StopReason) -> CoreResponse {
        CoreResponse {
            id: None,
            model: ModelRef {
                requested: "llama3".into(),
                upstream: None,
            },
            content,
            stop_reason: stop,
            stop_sequence: None,
            usage: Usage::provider_reported(11, 7),
            provider_meta: serde_json::Map::new(),
            cost: None,
        }
    }

    #[test]
    fn chat_decode_maps_messages_tools_and_options() {
        let body = serde_json::json!({
            "model": "llama3.1",
            "messages": [
                {"role": "system", "content": "be terse"},
                {"role": "user", "content": "weather?", "images": ["aGVsbG8="]},
                {"role": "assistant", "content": "", "tool_calls": [
                    {"function": {"name": "get_weather", "arguments": {"city": "SF"}}}
                ]},
                {"role": "tool", "content": "72F", "tool_name": "get_weather"}
            ],
            "tools": [{"name": "get_weather", "parameters": {"type": "object"}}],
            "stream": true,
            "options": {"temperature": 0.4, "top_k": 5, "num_predict": 100, "stop": ["END"]},
            "think": "low",
            "keep_alive": "5m"
        });
        let core = decode_chat_request(&body).expect("decode");
        assert_eq!(core.model.requested, "llama3.1");
        assert!(core.stream);
        assert_eq!(core.messages.len(), 4);
        assert_eq!(core.sampling.temperature, Some(0.4));
        assert_eq!(core.sampling.top_k, Some(5));
        assert_eq!(core.sampling.max_tokens, Some(100));
        assert_eq!(core.sampling.stop.as_deref(), Some(&["END".to_owned()][..]));
        assert_eq!(core.sampling.reasoning_effort.as_deref(), Some("low"));
        assert_eq!(core.tools.len(), 1);
        assert!(core.metadata.raw.contains_key("keep_alive"));
        match &core.messages[2].content[0] {
            CoreContent::ToolUse { name, input, .. } => {
                assert_eq!(name, "get_weather");
                assert_eq!(input["city"], "SF");
            }
            other => panic!("expected ToolUse, got {other:?}"),
        }
        match &core.messages[3].content[0] {
            CoreContent::ToolResult { tool_use_id, .. } => {
                // The result is correlated to the call by tool name.
                assert_eq!(tool_use_id, "ollama-call-2-0");
            }
            other => panic!("expected ToolResult, got {other:?}"),
        }
    }

    #[test]
    fn parallel_tool_calls_in_one_message_get_distinct_ids() {
        // Two calls of the same tool in one assistant turn, answered in
        // order: each call needs its own id (upstreams reject or mis-pair
        // duplicates) and each result must land on its own call.
        let body = serde_json::json!({
            "model": "llama3.1",
            "messages": [
                {"role": "user", "content": "weather in SF and NYC?"},
                {"role": "assistant", "content": "", "tool_calls": [
                    {"function": {"name": "get_weather", "arguments": {"city": "SF"}}},
                    {"function": {"name": "get_weather", "arguments": {"city": "NYC"}}}
                ]},
                {"role": "tool", "content": "72F", "tool_name": "get_weather"},
                {"role": "tool", "content": "60F", "tool_name": "get_weather"}
            ]
        });
        let core = decode_chat_request(&body).expect("decode");
        let call_ids: Vec<&str> = core
            .messages
            .iter()
            .flat_map(|message| &message.content)
            .filter_map(|block| match block {
                CoreContent::ToolUse { id, .. } => Some(id.as_str()),
                _ => None,
            })
            .collect();
        let result_ids: Vec<&str> = core
            .messages
            .iter()
            .flat_map(|message| &message.content)
            .filter_map(|block| match block {
                CoreContent::ToolResult { tool_use_id, .. } => Some(tool_use_id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(call_ids.len(), 2, "{call_ids:?}");
        assert_ne!(call_ids[0], call_ids[1], "each call needs its own id");
        assert_eq!(result_ids, call_ids, "results answer the calls in order");
    }

    #[test]
    fn images_are_labelled_by_their_file_signature() {
        // Ollama `images` are bare base64; upstreams that validate media
        // types reject (or mis-decode) a JPEG labelled image/png. Each data
        // string is the base64 of a real file header.
        for (data, media_type) in [
            ("iVBORw0KGgoAAAANSUhEUg==", "image/png"),
            ("/9j/4AAQSkZJRgABAQAAAQ==", "image/jpeg"),
            ("R0lGODlhAQABAIAAAAAAAA==", "image/gif"),
            ("UklGRhoAAABXRUJQVlA4TA==", "image/webp"),
        ] {
            let body = serde_json::json!({
                "model": "llava",
                "messages": [{"role": "user", "content": "what is this?", "images": [data]}]
            });
            let core = decode_chat_request(&body).expect("decode");
            match &core.messages[0].content[1] {
                CoreContent::Image { source } => {
                    assert_eq!(source["media_type"], media_type, "{data}");
                    assert_eq!(source["data"], data, "the bytes ride unchanged");
                }
                other => panic!("expected Image, got {other:?}"),
            }
        }
    }

    #[test]
    fn unmapped_option_keys_are_rejected_by_name() {
        let body = serde_json::json!({
            "model": "m", "messages": [], "options": {"num_ctx": 4096, "temperature": 0.1}
        });
        let error = decode_chat_request(&body).expect_err("num_ctx has no equivalent");
        assert!(error.to_string().contains("num_ctx"), "{error}");
    }

    #[test]
    fn generate_decode_maps_prompt_and_system() {
        let body = serde_json::json!({
            "model": "llama3",
            "prompt": "why is the sky blue?",
            "system": "you are an astronomer",
            "stream": false,
            "options": {"temperature": 0.2}
        });
        let core = decode_generate_request(&body).expect("decode");
        assert_eq!(core.messages.len(), 1);
        assert_eq!(core.system.len(), 1);
        match &core.messages[0].content[0] {
            CoreContent::Text { text, .. } => assert_eq!(text, "why is the sky blue?"),
            other => panic!("expected text, got {other:?}"),
        }
    }

    #[test]
    fn chat_response_encodes_tools_and_usage() {
        let resp = core_response(
            vec![
                CoreContent::Text {
                    text: "checking".into(),
                    cache: None,
                },
                CoreContent::ToolUse {
                    id: "ollama-call-0".into(),
                    name: "get_weather".into(),
                    input: serde_json::json!({"city": "SF"}),
                    signature: None,
                },
            ],
            StopReason::ToolUse,
        );
        let value = encode_chat_response(&resp).expect("encode");
        assert_eq!(value["done"], true);
        assert_eq!(value["message"]["role"], "assistant");
        assert_eq!(value["message"]["content"], "checking");
        assert_eq!(
            value["message"]["tool_calls"][0]["function"]["name"],
            "get_weather"
        );
        assert_eq!(value["prompt_eval_count"], 11);
        assert_eq!(value["eval_count"], 7);
        assert_eq!(value["done_reason"], "stop");
    }

    #[test]
    fn max_tokens_maps_to_length_done_reason() {
        let resp = core_response(
            vec![CoreContent::Text {
                text: "half".into(),
                cache: None,
            }],
            StopReason::MaxTokens,
        );
        let value = encode_generate_response(&resp).expect("encode");
        assert_eq!(value["done_reason"], "length");
        assert_eq!(value["response"], "half");
    }

    #[test]
    fn stream_chat_objects_carry_content_then_terminal_usage() {
        let mut encoder = StreamEncoder::new("llama3".into(), false);
        let mut objects = Vec::new();
        for event in [
            CoreEvent::TextDelta {
                index: 0,
                text: "hi".into(),
            },
            CoreEvent::ToolCallStart {
                index: 1,
                id: "x".into(),
                name: "shell".into(),
            },
            CoreEvent::ToolCallDelta {
                index: 1,
                args_delta: "{\"cmd\":\"ls\"}".into(),
            },
            CoreEvent::ToolCallStop { index: 1 },
            CoreEvent::UsageDelta {
                usage: Usage::provider_reported(9, 3),
            },
            CoreEvent::MessageStop {
                stop_reason: StopReason::ToolUse,
                stop_sequence: None,
            },
        ] {
            objects.extend(encoder.encode_event(event).expect("encode"));
        }
        assert_eq!(objects.len(), 3, "{objects:#?}");
        assert_eq!(objects[0]["message"]["content"], "hi");
        assert_eq!(objects[0]["done"], false);
        assert_eq!(
            objects[1]["message"]["tool_calls"][0]["function"]["arguments"]["cmd"],
            "ls"
        );
        let terminal = objects.last().cloned().unwrap_or_default();
        assert_eq!(terminal["done"], true);
        assert_eq!(terminal["prompt_eval_count"], 9);
        assert_eq!(terminal["eval_count"], 3);
    }

    /// What a client requires of a `/api/tags` entry: every field here is
    /// required, so one missing from the wire fails the parse.
    #[derive(serde::Deserialize)]
    struct ListedModel {
        name: String,
        model: String,
        modified_at: String,
        size: u64,
        digest: String,
        details: ListedDetails,
    }

    #[derive(serde::Deserialize)]
    struct ListedDetails {
        parent_model: String,
        format: String,
        family: String,
        families: Vec<String>,
        parameter_size: String,
        quantization_level: String,
    }

    #[test]
    fn tags_entries_carry_what_a_client_requires() {
        let entries = [
            ShowEntry {
                id: "llama3:latest",
                digest: "sha-of-llama3",
                context_length: Some(8192),
            },
            ShowEntry {
                id: "qwen:7b",
                digest: "sha-of-qwen",
                context_length: None,
            },
        ];
        let listed: Vec<ListedModel> =
            serde_json::from_value(encode_tags_response(&entries)["models"].clone())
                .expect("every entry parses");
        assert_eq!(listed.len(), 2);
        for (model, entry) in listed.iter().zip(&entries) {
            assert_eq!(
                model.name, entry.id,
                "the client sends the name back as model"
            );
            assert_eq!(model.model, entry.id);
            assert_eq!(model.digest, entry.digest);
            assert_eq!(model.size, 0);
            assert_eq!(
                model.details.families.as_slice(),
                std::slice::from_ref(&model.details.family)
            );
            // Nothing was pulled, so no format, size or quantization is
            // claimed.
            assert_eq!(
                (
                    model.details.parent_model.as_str(),
                    model.details.format.as_str(),
                    model.details.parameter_size.as_str(),
                    model.details.quantization_level.as_str(),
                ),
                ("", "", "", "")
            );
            // `2025-01-01T00:00:00Z`: the date-time shape clients parse.
            let stamp = model.modified_at.as_bytes();
            assert!(
                stamp.len() == 20
                    && stamp.get(4) == Some(&b'-')
                    && stamp.get(10) == Some(&b'T')
                    && stamp.get(19) == Some(&b'Z'),
                "{}",
                model.modified_at
            );
        }
    }

    #[test]
    fn a_tool_call_keeps_its_core_id_on_both_paths() {
        let resp = core_response(
            vec![CoreContent::ToolUse {
                id: "callu_7".into(),
                name: "get_weather".into(),
                input: serde_json::json!({"city": "SF"}),
                signature: None,
            }],
            StopReason::ToolUse,
        );
        let value = encode_chat_response(&resp).expect("encode");
        assert_eq!(value["message"]["tool_calls"][0]["id"], "callu_7");

        // Two calls open at once: each leaves with the id it opened with.
        let mut encoder = StreamEncoder::new("llama3".into(), false);
        let mut objects = Vec::new();
        for event in [
            CoreEvent::ToolCallStart {
                index: 1,
                id: "callu_7".into(),
                name: "get_weather".into(),
            },
            CoreEvent::ToolCallStart {
                index: 2,
                id: "callu_8".into(),
                name: "get_time".into(),
            },
            CoreEvent::ToolCallDelta {
                index: 2,
                args_delta: "{}".into(),
            },
            CoreEvent::ToolCallStop { index: 2 },
            CoreEvent::ToolCallDelta {
                index: 1,
                args_delta: "{\"city\":\"SF\"}".into(),
            },
            CoreEvent::ToolCallStop { index: 1 },
        ] {
            objects.extend(encoder.encode_event(event).expect("encode"));
        }
        let calls: Vec<&Map<String, Value>> = objects
            .iter()
            .filter_map(|object| object["message"]["tool_calls"][0].as_object())
            .collect();
        assert_eq!(calls.len(), 2, "{objects:#?}");
        assert_eq!(calls[0]["id"], "callu_8");
        assert_eq!(calls[0]["function"]["name"], "get_time");
        assert_eq!(calls[1]["id"], "callu_7");
        assert_eq!(calls[1]["function"]["name"], "get_weather");
    }

    #[test]
    fn wrapped_and_flat_tools_decode_to_the_same_definition() {
        let definition = json!({
            "name": "get_weather", "description": "Weather", "parameters": {"type": "object"}
        });
        let request = |tool: Value| json!({"model": "m", "messages": [{"role": "user", "content": "hi"}], "tools": [tool]});
        let flat = decode_chat_request(&request(definition.clone())).expect("flat decodes");
        let wrapped = decode_chat_request(&request(json!({
            "type": "function", "function": definition
        })))
        .expect("wrapped decodes");
        assert_eq!(flat.tools.len(), 1);
        assert_eq!(flat.tools, wrapped.tools);
        assert_eq!(flat.tools[0].name, "get_weather");
        assert_eq!(flat.tools[0].description.as_deref(), Some("Weather"));
        assert_eq!(flat.tools[0].input_schema["type"], "object");

        let other = decode_chat_request(&request(json!({
            "type": "web_search", "function": {"name": "search"}
        })))
        .expect_err("only function tools exist outside the Ollama engine");
        assert!(other.to_string().contains("web_search"), "{other}");
        let bare = decode_chat_request(&request(json!({"type": "function"})))
            .expect_err("a function tool needs its function object");
        assert!(bare.to_string().contains("function"), "{bare}");
    }

    #[test]
    fn a_request_streams_until_it_says_not_to() {
        for stream in [None, Some(Value::Bool(true)), Some(Value::Null)] {
            let mut chat = json!({"model": "m", "messages": [{"role": "user", "content": "hi"}]});
            let mut generate = json!({"model": "m", "prompt": "hi"});
            if let Some(stream) = &stream {
                chat["stream"] = stream.clone();
                generate["stream"] = stream.clone();
            }
            assert!(
                decode_chat_request(&chat).expect("decodes").stream,
                "chat with stream {stream:?}"
            );
            assert!(
                decode_generate_request(&generate).expect("decodes").stream,
                "generate with stream {stream:?}"
            );
        }
        assert!(
            !decode_chat_request(&json!({"model": "m", "messages": [], "stream": false}))
                .expect("decodes")
                .stream
        );
        assert!(
            !decode_generate_request(&json!({"model": "m", "prompt": "hi", "stream": false}))
                .expect("decodes")
                .stream
        );
        // A value Ollama would not read is refused, not guessed at.
        let refused =
            decode_chat_request(&json!({"model": "m", "messages": [], "stream": "false"}))
                .expect_err("a string is not what Ollama reads as stream");
        assert!(refused.to_string().contains("stream"), "{refused}");
        let refused = decode_generate_request(&json!({"model": "m", "prompt": "hi", "stream": 0}))
            .expect_err("a number is not what Ollama reads as stream");
        assert!(refused.to_string().contains("stream"), "{refused}");
    }

    #[derive(serde::Deserialize)]
    struct VersionReply {
        version: String,
    }

    #[test]
    fn version_reply_names_a_release_in_the_shape_clients_compare() {
        let reply: VersionReply =
            serde_json::from_value(version_response()).expect("a version object");
        let parts: Vec<u64> = reply
            .version
            .split('.')
            .map(|part| part.parse().expect("numeric release component"))
            .collect();
        assert_eq!(parts.len(), 3, "{}", reply.version);
    }

    #[test]
    fn show_reply_tells_capabilities_and_only_a_known_window() {
        let value = encode_show_response(&ShowEntry {
            id: "qwen:7b",
            digest: "unused-here",
            context_length: Some(32768),
        });
        assert_eq!(
            value["capabilities"],
            serde_json::json!(["completion", "tools"])
        );
        assert_eq!(value["details"]["family"], value["details"]["families"][0]);
        let info = &value["model_info"];
        let architecture = info["general.architecture"].as_str().expect("architecture");
        assert_eq!(info["general.basename"], "qwen:7b");
        assert_eq!(info["general.parameter_count"], 0);
        assert_eq!(info[format!("{architecture}.context_length")], 32768);
        assert_eq!(info[format!("{architecture}.embedding_length")], 0);

        // An unknown window is left out rather than invented.
        let unknown = encode_show_response(&ShowEntry {
            id: "m",
            digest: "unused-here",
            context_length: None,
        })["model_info"]
            .clone();
        assert!(
            unknown
                .as_object()
                .expect("model_info is an object")
                .keys()
                .all(|key| !key.ends_with(".context_length")),
            "{unknown}"
        );
    }

    #[test]
    fn show_request_reads_model_then_name() {
        assert_eq!(show_request_model(&json!({"model": "a"})), Some("a"));
        assert_eq!(show_request_model(&json!({"name": "b"})), Some("b"));
        assert_eq!(
            show_request_model(&json!({"model": "a", "name": "b"})),
            Some("a")
        );
        assert_eq!(
            show_request_model(&json!({"model": "  ", "name": "b"})),
            Some("b")
        );
        assert_eq!(show_request_model(&json!({"name": " a "})), Some("a"));
        assert_eq!(show_request_model(&json!({})), None);
        assert_eq!(show_request_model(&json!({"model": 7})), None);
        assert_eq!(show_request_model(&json!("[]")), None);
    }
}
