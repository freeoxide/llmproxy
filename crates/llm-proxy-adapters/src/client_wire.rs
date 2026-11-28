//! The client side of the wire at the provider edge: which dialect a request
//! arrived in, its raw body, and the cross-format field policy.
//!
//! Same-format requests (an Anthropic-dialect client reaching an Anthropic
//! Messages upstream, an OpenAI Chat client reaching a Chat Completions
//! upstream) are forwarded from the raw body with only surgical edits, so
//! unknown fields survive byte-for-byte. Cross-format requests go through the
//! normalized core encoding, and every client field the core does not model is
//! looked up in one table per format pair: **carried** verbatim, **mapped** by
//! adapter code, or **rejected** with an error naming it (a per-route `lossy`
//! opt-in turns a rejection into a drop with a logged warning). Server tools
//! and message blocks the cross-format encoders cannot carry are rejected the
//! same way.

use std::collections::HashMap;
use std::sync::Arc;

use llm_proxy_protocol::core::{CoreContent, CoreRequest};
use serde_json::Value;

use crate::ProtocolName;
use crate::error::ProviderError;
use crate::protocols;

/// The wire dialect a client request arrived in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClientWireFormat {
    /// Anthropic Messages (`/v1/messages`).
    AnthropicMessages,
    /// OpenAI Chat Completions (`/v1/chat/completions`).
    OpenAiChatCompletions,
    /// OpenAI Responses (`/v1/responses`; plan 08 step 1).
    OpenAiResponses,
    /// Gemini native `generateContent` (plan 08 step 2).
    GeminiGenerateContent,
    /// Ollama `/api/chat` (plan 08 step 3).
    OllamaChat,
    /// Ollama `/api/generate` (plan 08 step 3).
    OllamaGenerate,
}

impl ClientWireFormat {
    /// Canonical name, for logs.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::AnthropicMessages => "anthropic_messages",
            Self::OpenAiChatCompletions => "openai_chat_completions",
            Self::OpenAiResponses => "openai_responses",
            Self::GeminiGenerateContent => "gemini_generate_content",
            Self::OllamaChat => "ollama_chat",
            Self::OllamaGenerate => "ollama_generate",
        }
    }
}

/// The client's request as it arrived: dialect, parsed raw body, and the
/// inbound headers the per-provider allowlist selected for forwarding.
///
/// The routes construct it (empty `forwarded_headers`); the pipeline fills
/// `forwarded_headers` once the target and its allowlist are resolved.
#[derive(Clone)]
pub struct ClientWireRequest {
    /// Dialect of the raw body.
    pub format: ClientWireFormat,
    /// The parsed raw request body. Same-format passthrough edits this value
    /// instead of re-encoding the normalized core request.
    pub body: Arc<Value>,
    /// Allowlisted inbound headers, applied to the upstream request.
    pub forwarded_headers: HashMap<String, String>,
    /// Set when the engine rewrote the normalized request after decoding
    /// (a masking guardrail, plan 09 step 4): the redacted core — not the
    /// client's raw bytes — is the truth, so the same-format passthrough
    /// shortcut is refused and the adapter re-encodes from the core.
    pub force_core_encode: bool,
}

impl std::fmt::Debug for ClientWireRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientWireRequest")
            .field("format", &self.format)
            .field("body", &"<opaque client body>")
            .field(
                "forwarded_header_names",
                &self.forwarded_headers.keys().collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl ClientWireRequest {
    /// Construct from the dialect and raw parsed body; `forwarded_headers`
    /// starts empty and is filled by the pipeline.
    #[must_use]
    pub fn new(format: ClientWireFormat, body: Value) -> Self {
        Self {
            format,
            body: Arc::new(body),
            forwarded_headers: HashMap::new(),
            force_core_encode: false,
        }
    }

    /// Whether this request's dialect matches the provider's protocol, i.e.
    /// same-format passthrough applies.
    #[must_use]
    pub fn same_format_as(&self, protocol: &ProtocolName) -> bool {
        if self.force_core_encode {
            return false;
        }
        matches!(
            (self.format, protocol.as_str()),
            (
                ClientWireFormat::AnthropicMessages,
                protocols::ANTHROPIC_MESSAGES
            ) | (
                ClientWireFormat::OpenAiChatCompletions,
                protocols::OPENAI_CHAT_COMPLETIONS
            ) | (
                ClientWireFormat::OpenAiResponses,
                protocols::OPENAI_RESPONSES
            ) | (
                ClientWireFormat::GeminiGenerateContent,
                protocols::GEMINI_GENERATE_CONTENT
            )
        )
    }

    /// The raw body as a JSON object, or `None` (with a warning) when the body
    /// is not an object; a non-object can never have passed typed decode, so
    /// this only guards against internal wiring mistakes.
    #[must_use]
    pub fn body_object(&self) -> Option<&serde_json::Map<String, Value>> {
        match self.body.as_object() {
            Some(obj) => Some(obj),
            None => {
                tracing::warn!(
                    format = self.format.name(),
                    "client raw body is not a JSON object; cannot passthrough"
                );
                None
            }
        }
    }
}

/// Top-level request keys the typed Anthropic Messages decode consumes.
/// Everything else on an Anthropic client body is an "extra" for the policy.
pub const ANTHROPIC_MESSAGES_REQUEST_KEYS: &[&str] = &[
    "model",
    "max_tokens",
    "system",
    "messages",
    "stream",
    "tools",
    "temperature",
    "top_p",
    "top_k",
    "stop_sequences",
    "metadata",
    "thinking",
    "tool_choice",
];

/// Top-level request keys the typed OpenAI Chat decode consumes.
pub const OPENAI_CHAT_REQUEST_KEYS: &[&str] = &[
    "model",
    "messages",
    "stream",
    "temperature",
    "top_p",
    "max_completion_tokens",
    "max_tokens",
    "reasoning_effort",
    "thinking",
    "tools",
    "tool_choice",
    "stop",
    "stream_options",
    "user",
];

/// Top-level keys of `body` that the typed decode for `format` does not
/// consume; these are the fields the cross-format policy speaks about. The
/// key lists for the plan-08 dialects live with their client codecs in
/// `llm-proxy-protocol` (one definition, one path).
#[must_use]
pub fn extra_field_names(body: &Value, format: ClientWireFormat) -> Vec<&str> {
    let Some(obj) = body.as_object() else {
        return Vec::new();
    };
    let known = match format {
        ClientWireFormat::AnthropicMessages => ANTHROPIC_MESSAGES_REQUEST_KEYS,
        ClientWireFormat::OpenAiChatCompletions => OPENAI_CHAT_REQUEST_KEYS,
        ClientWireFormat::OpenAiResponses => {
            llm_proxy_protocol::client::responses::RESPONSES_REQUEST_KEYS
        }
        ClientWireFormat::GeminiGenerateContent => {
            llm_proxy_protocol::client::gemini::GEMINI_REQUEST_KEYS
        }
        ClientWireFormat::OllamaChat => {
            llm_proxy_protocol::client::ollama::OLLAMA_CHAT_REQUEST_KEYS
        }
        ClientWireFormat::OllamaGenerate => {
            llm_proxy_protocol::client::ollama::OLLAMA_GENERATE_REQUEST_KEYS
        }
    };
    let mut extras: Vec<&str> = obj
        .keys()
        .map(String::as_str)
        .filter(|key| !known.contains(key))
        .collect();
    extras.sort_unstable();
    extras
}

/// What happens to a client field when crossing formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldDisposition {
    /// Copied verbatim onto the provider request (the provider accepts the
    /// same field name and shape).
    Carried,
    /// Translated by adapter code into the provider's equivalent. Subfields
    /// the translation does not consume are rejected by name like unmapped
    /// fields (see [`check_output_config_subkeys`]).
    Mapped,
    /// The provider has no equivalent; the request fails naming the field
    /// (dropped with a warning under the per-route `lossy` opt-in).
    Rejected,
}

/// The cross-format field policy: one disposition per (client field, provider
/// protocol) pair. Fields the typed decode already consumed into the core
/// (messages, sampling, tools, ...) are mapped by the adapters and are not
/// named here; this table answers for the leftover client fields.
#[must_use]
pub fn field_disposition(provider: &ProtocolName, field: &str) -> FieldDisposition {
    // The table covers the built-in protocols; a protocol added by an SDK
    // user has no policy table, so leftover client fields are rejected by
    // name unless the custom adapter's own same-format path handles them.
    match provider.as_str() {
        protocols::ANTHROPIC_MESSAGES => match field {
            // Anthropic accepts these OpenAI Chat fields with the same shape.
            "service_tier" | "top_k" => FieldDisposition::Carried,
            // Mapped by the Anthropic adapter from the raw client body.
            "parallel_tool_calls" => FieldDisposition::Mapped,
            _ => FieldDisposition::Rejected,
        },
        protocols::OPENAI_CHAT_COMPLETIONS => match field {
            // The Chat Completions API accepts these with the same shape.
            "service_tier" => FieldDisposition::Carried,
            // Mapped by the chat adapter from the raw client body.
            "output_config" => FieldDisposition::Mapped,
            _ => FieldDisposition::Rejected,
        },
        protocols::OPENAI_RESPONSES => match field {
            // The Responses API accepts these with the same shape.
            "service_tier" | "parallel_tool_calls" | "store" | "prompt_cache_key" => {
                FieldDisposition::Carried
            }
            // Mapped by the Responses adapter from the raw client body.
            "output_config" => FieldDisposition::Mapped,
            _ => FieldDisposition::Rejected,
        },
        protocols::GEMINI_GENERATE_CONTENT => match field {
            // Mapped by the Gemini adapter into generationConfig.topK.
            "top_k" => FieldDisposition::Mapped,
            _ => FieldDisposition::Rejected,
        },
        _ => FieldDisposition::Rejected,
    }
}

/// Applies the cross-format field policy to the client's leftover fields:
/// the top-level keys the decode did not consume and, for an Ollama client,
/// the `options` keys it left unmapped, each as `options.<key>`.
///
/// Returns the `Carried` fields (the caller injects them verbatim); `Mapped`
/// fields are the caller's translation code. A `Rejected` field fails with an
/// error naming every rejected field, unless `lossy` drops them with a logged
/// warning instead; `route` is the provider whose adapter is asked, named in
/// that warning.
pub fn apply_field_policy(
    client: &ClientWireRequest,
    route: &str,
    provider: &ProtocolName,
    lossy: bool,
) -> Result<serde_json::Map<String, Value>, ProviderError> {
    let mut carried = serde_json::Map::new();
    let mut rejected: Vec<String> = Vec::new();
    let extras = extra_field_names(&client.body, client.format);
    let body_obj = client.body.as_object();

    for field in extras {
        match field_disposition(provider, field) {
            FieldDisposition::Carried => {
                if let Some(value) = body_obj.and_then(|obj| obj.get(field)) {
                    carried.insert(field.to_owned(), value.clone());
                }
            }
            FieldDisposition::Mapped => {}
            FieldDisposition::Rejected => rejected.push(field.to_owned()),
        }
    }
    rejected.extend(unmapped_ollama_options(&client.body, client.format));

    check_cross_format_tools(client, provider, lossy)?;
    check_output_config_subkeys(client, provider, lossy)?;

    if rejected.is_empty() {
        return Ok(carried);
    }
    if lossy {
        for field in &rejected {
            tracing::warn!(
                field,
                route,
                provider = %provider,
                "lossy route: dropping client field with no provider equivalent"
            );
        }
        return Ok(carried);
    }
    Err(ProviderError::InvalidRequest(format!(
        "field(s) {} have no {provider} equivalent; remove them or enable the route's lossy mode",
        rejected.join(", "),
    )))
}

/// `options.<key>` for every Ollama option the client codec left unmapped: an
/// Ollama engine setting with no equivalent on another protocol, settled
/// like a leftover top-level field.
fn unmapped_ollama_options(body: &Value, format: ClientWireFormat) -> Vec<String> {
    if !matches!(
        format,
        ClientWireFormat::OllamaChat | ClientWireFormat::OllamaGenerate
    ) {
        return Vec::new();
    }
    body.get("options")
        .and_then(Value::as_object)
        .map(|options| {
            options
                .keys()
                .filter(|key| {
                    !llm_proxy_protocol::client::ollama::OLLAMA_MAPPED_OPTION_KEYS
                        .contains(&key.as_str())
                })
                .map(|key| format!("options.{key}"))
                .collect()
        })
        .unwrap_or_default()
}

/// Server tools (Anthropic `{"type": "web_search_...", ...}`, Responses
/// `{"type": "web_search", ...}`, Gemini `{"googleSearch": {}}`) decode as
/// bare names in the core or stay out of the core tool list; forwarding them
/// cross-format would silently change what the model can do, so they are
/// rejected by name (or dropped whole under `lossy`, which the caller must
/// then also drop from the tools list).
fn check_cross_format_tools(
    client: &ClientWireRequest,
    provider: &ProtocolName,
    lossy: bool,
) -> Result<(), ProviderError> {
    let Some(obj) = client.body.as_object() else {
        return Ok(());
    };
    let Some(Value::Array(tools)) = obj.get("tools") else {
        return Ok(());
    };
    let mut server_tools: Vec<String> = Vec::new();
    for tool in tools.iter().filter_map(Value::as_object) {
        let label = match client.format {
            // Anthropic tools carry a `type`; function tools do not.
            ClientWireFormat::AnthropicMessages => {
                tool.get("type").and_then(Value::as_str).map(|kind| {
                    let name = tool
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("<unnamed>");
                    format!("type={kind} name={name}")
                })
            }
            // Responses function tools are `{"type": "function", ...}`;
            // every other type is a server tool.
            ClientWireFormat::OpenAiResponses => match tool.get("type").and_then(Value::as_str) {
                None | Some("function") => None,
                Some(kind) => {
                    let name = tool
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("<unnamed>");
                    Some(format!("type={kind} name={name}"))
                }
            },
            // Gemini tool objects are `{"functionDeclarations": [...]}`;
            // anything else (googleSearch, codeExecution) is a server tool.
            ClientWireFormat::GeminiGenerateContent => {
                if tool.contains_key("functionDeclarations")
                    || tool.contains_key("function_declarations")
                {
                    None
                } else {
                    tool.keys().next().cloned()
                }
            }
            _ => None,
        };
        if let Some(label) = label {
            server_tools.push(label);
        }
    }
    if server_tools.is_empty() {
        return Ok(());
    }
    if lossy {
        tracing::warn!(
            tools = ?server_tools,
            provider = %provider,
            "lossy route: dropping server tools with no provider equivalent"
        );
        return Ok(());
    }
    Err(ProviderError::InvalidRequest(format!(
        "server tool(s) [{}] have no {provider} equivalent; remove them or enable the route's lossy mode",
        server_tools.join(", "),
    )))
}

/// Whether the cross-format image mappings (OpenAI `image_url` parts, Gemini
/// `inlineData`/`fileData`) can read a neutral image source: `base64` with
/// `media_type` and `data`, or `url` with `url`.
fn image_source_is_mappable(source: &Value) -> bool {
    let Some(source) = source.as_object() else {
        return false;
    };
    let has_string = |key: &str| source.get(key).is_some_and(Value::is_string);
    match source.get("type").and_then(Value::as_str) {
        Some("base64") => has_string("media_type") && has_string("data"),
        Some("url") => has_string("url"),
        _ => false,
    }
}

/// Labels a message block the cross-format encoders cannot carry, or `None`
/// when they can.
fn uncarried_block_label(content: &CoreContent) -> Option<String> {
    let wire_type = |value: &Value| {
        let found = value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("<missing>");
        llm_proxy_protocol::util::truncate_str_safe(found, 64).to_owned()
    };
    match content {
        CoreContent::Opaque { block } => Some(format!("type={}", wire_type(block))),
        CoreContent::Document { .. } => Some("type=document".to_owned()),
        CoreContent::Image { source } if !image_source_is_mappable(source) => {
            Some(format!("type=image source.type={}", wire_type(source)))
        }
        _ => None,
    }
}

/// Message blocks the cross-format encoders cannot carry: opaque blocks (a
/// client block the core does not model, e.g. a replayed Anthropic
/// `server_tool_use`), documents (no built-in provider encodes them) and
/// images without a readable `base64`/`url` source (e.g. a Files API `file`
/// source). Same-format passthrough forwards the raw client body instead;
/// every cross-format encode calls this so these blocks are rejected by name
/// rather than dropped by the encoder (dropped with a warning under `lossy`).
pub fn check_cross_format_content(
    core: &CoreRequest,
    provider: &ProtocolName,
    lossy: bool,
) -> Result<(), ProviderError> {
    let mut uncarried: Vec<String> = Vec::new();
    for (m, message) in core.messages.iter().enumerate() {
        for (b, content) in message.content.iter().enumerate() {
            if let Some(label) = uncarried_block_label(content) {
                uncarried.push(format!("messages[{m}].content[{b}] {label}"));
            }
        }
    }
    if uncarried.is_empty() {
        return Ok(());
    }
    if lossy {
        tracing::warn!(
            blocks = ?uncarried,
            provider = %provider,
            "lossy route: dropping content blocks with no provider equivalent"
        );
        return Ok(());
    }
    Err(ProviderError::InvalidRequest(format!(
        "content block(s) [{}] have no {provider} equivalent; remove them or enable the route's lossy mode",
        uncarried.join(", "),
    )))
}

/// Subkeys of `output_config` the adapter mappings translate (the `effort`
/// level becomes the chat-family `reasoning_effort`/`reasoning.effort`).
/// Keep in sync with the mappings in the chat and Responses adapters.
const OUTPUT_CONFIG_MAPPED_SUBKEYS: &[&str] = &["effort"];

/// `output_config` is declared [`FieldDisposition::Mapped`] for the
/// chat-family providers, but the mappings translate only its `effort`
/// subkey — a structured-output `format` or any other subkey has no
/// translation. Those subkeys are rejected by name (dropped with a warning
/// under `lossy`) instead of silently vanishing, and a non-object
/// `output_config` (which no mapping can read) is treated the same way.
fn check_output_config_subkeys(
    client: &ClientWireRequest,
    provider: &ProtocolName,
    lossy: bool,
) -> Result<(), ProviderError> {
    if field_disposition(provider, "output_config") != FieldDisposition::Mapped {
        return Ok(());
    }
    let Some(config) = client
        .body
        .as_object()
        .and_then(|obj| obj.get("output_config"))
    else {
        return Ok(());
    };
    if config.is_null() {
        // `output_config: null` means absent, mirroring the `thinking` decode.
        return Ok(());
    }
    let Some(subkeys) = config.as_object() else {
        if lossy {
            tracing::warn!(
                field = "output_config",
                provider = %provider,
                "lossy route: dropping non-object output_config"
            );
            return Ok(());
        }
        return Err(ProviderError::InvalidRequest(format!(
            "output_config must be an object to be translated for {provider}"
        )));
    };
    let unmapped: Vec<&str> = subkeys
        .keys()
        .map(String::as_str)
        .filter(|key| !OUTPUT_CONFIG_MAPPED_SUBKEYS.contains(key))
        .collect();
    if unmapped.is_empty() {
        return Ok(());
    }
    if lossy {
        for key in &unmapped {
            tracing::warn!(
                field = %format!("output_config.{key}"),
                provider = %provider,
                "lossy route: dropping client field with no provider equivalent"
            );
        }
        return Ok(());
    }
    Err(ProviderError::InvalidRequest(format!(
        "output_config subfield(s) {} have no {provider} equivalent; remove them or enable the route's lossy mode",
        unmapped.join(", "),
    )))
}

/// Whether the raw Anthropic client body contains at least one server tool;
/// the Anthropic adapter drops those tools from the normalized `tools` list on
/// lossy cross-format routes (they cannot be represented as functions).
#[must_use]
pub fn anthropic_body_has_server_tools(body: &Value) -> bool {
    let Some(Value::Array(tools)) = body.as_object().and_then(|obj| obj.get("tools")) else {
        return false;
    };
    tools
        .iter()
        .any(|tool| tool.as_object().is_some_and(|t| t.contains_key("type")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn wire(format: ClientWireFormat, body: Value) -> ClientWireRequest {
        ClientWireRequest::new(format, body)
    }

    #[test]
    fn same_format_detection() {
        let anthropic = wire(ClientWireFormat::AnthropicMessages, json!({}));
        let chat = wire(ClientWireFormat::OpenAiChatCompletions, json!({}));
        assert!(anthropic.same_format_as(&ProtocolName::new(protocols::ANTHROPIC_MESSAGES)));
        assert!(!anthropic.same_format_as(&ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS)));
        assert!(chat.same_format_as(&ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS)));
        assert!(!chat.same_format_as(&ProtocolName::new(protocols::ANTHROPIC_MESSAGES)));
    }

    #[test]
    fn extra_fields_are_the_unconsumed_keys() {
        let body = json!({
            "model": "m", "messages": [], "seed": 7, "response_format": {"type": "json_object"}
        });
        let extras = extra_field_names(&body, ClientWireFormat::OpenAiChatCompletions);
        assert_eq!(extras, vec!["response_format", "seed"]);
    }

    #[test]
    fn anthropic_extras_include_service_tier_and_output_config() {
        let body = json!({"model": "m", "messages": [], "service_tier": "auto"});
        let extras = extra_field_names(&body, ClientWireFormat::AnthropicMessages);
        assert_eq!(extras, vec!["service_tier"]);
    }

    #[test]
    fn carried_fields_survive_the_policy() {
        let client = wire(
            ClientWireFormat::OpenAiChatCompletions,
            json!({"model": "m", "messages": [], "service_tier": "flex"}),
        );
        let carried = apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::ANTHROPIC_MESSAGES),
            false,
        )
        .expect("service_tier is carried");
        assert_eq!(carried.get("service_tier"), Some(&json!("flex")));
    }

    #[test]
    fn rejected_fields_are_named_in_the_error() {
        let client = wire(
            ClientWireFormat::OpenAiChatCompletions,
            json!({"model": "m", "messages": [], "seed": 7, "logprobs": true}),
        );
        let err = apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::ANTHROPIC_MESSAGES),
            false,
        )
        .expect_err("seed and logprobs must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("seed"), "error must name seed: {msg}");
        assert!(msg.contains("logprobs"), "error must name logprobs: {msg}");
    }

    #[test]
    fn lossy_mode_drops_rejected_fields_instead_of_failing() {
        let client = wire(
            ClientWireFormat::OpenAiChatCompletions,
            json!({"model": "m", "messages": [], "seed": 7}),
        );
        let carried = apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::ANTHROPIC_MESSAGES),
            true,
        )
        .expect("lossy drops instead of rejecting");
        assert!(carried.is_empty());
    }

    #[test]
    fn unmapped_ollama_options_are_settled_like_leftover_fields() {
        // An Ollama engine setting no other protocol has, under its full
        // name: refused on a strict route, dropped on a lossy one, and never
        // forwarded either way.
        let chat = wire(
            ClientWireFormat::OllamaChat,
            json!({"model": "m", "messages": [], "options": {"num_ctx": 4096, "seed": 7}}),
        );
        let generate = wire(
            ClientWireFormat::OllamaGenerate,
            json!({"model": "m", "prompt": "hi", "options": {"num_ctx": 4096}}),
        );
        for (client, unmapped) in [
            (&chat, "options.num_ctx, options.seed"),
            (&generate, "options.num_ctx"),
        ] {
            let err = apply_field_policy(
                client,
                "route-a",
                &ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS),
                false,
            )
            .expect_err("a strict route refuses the unmapped options");
            assert_eq!(
                err.to_string(),
                format!(
                    "request not representable for this provider: field(s) {unmapped} have no \
                     openai_chat_completions equivalent; remove them or enable the route's lossy \
                     mode"
                )
            );
            let carried = apply_field_policy(
                client,
                "route-a",
                &ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS),
                true,
            )
            .expect("a lossy route drops the unmapped options");
            assert!(carried.is_empty(), "{carried:?}");
        }
    }

    #[test]
    fn a_mapped_ollama_option_is_no_leftover_field() {
        for client in [
            wire(
                ClientWireFormat::OllamaChat,
                json!({"model": "m", "messages": [], "options": {"temperature": 1.0}}),
            ),
            wire(
                ClientWireFormat::OllamaGenerate,
                json!({"model": "m", "prompt": "hi", "options": {"num_predict": 64}}),
            ),
        ] {
            let carried = apply_field_policy(
                &client,
                "route-a",
                &ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS),
                false,
            )
            .expect("a mapped option crosses a strict route");
            assert!(
                carried.is_empty(),
                "the adapter maps it itself: {carried:?}"
            );
        }
    }

    #[test]
    fn an_options_object_of_another_dialect_is_one_leftover_field() {
        // Only the Ollama codecs leave keys inside `options`; elsewhere the
        // whole object is one unconsumed top-level field, named as such.
        let client = wire(
            ClientWireFormat::OpenAiChatCompletions,
            json!({"model": "m", "messages": [], "options": {"num_ctx": 4096}}),
        );
        let err = apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::ANTHROPIC_MESSAGES),
            false,
        )
        .expect_err("an unknown top-level field is refused");
        let message = err.to_string();
        assert!(message.contains("field(s) options have"), "{message}");
        assert!(!message.contains("options.num_ctx"), "{message}");
    }

    #[test]
    fn mapped_fields_do_not_fail_and_are_not_carried() {
        let client = wire(
            ClientWireFormat::OpenAiChatCompletions,
            json!({"model": "m", "messages": [], "parallel_tool_calls": false}),
        );
        let carried = apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::ANTHROPIC_MESSAGES),
            false,
        )
        .expect("parallel_tool_calls is mapped, not rejected");
        assert!(carried.is_empty());
    }

    #[test]
    fn output_config_effort_subkey_passes_the_policy() {
        let client = wire(
            ClientWireFormat::AnthropicMessages,
            json!({"model": "m", "max_tokens": 8, "messages": [], "output_config": {"effort": "high"}}),
        );
        apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS),
            false,
        )
        .expect("the effort subkey is the mapped one");
    }

    #[test]
    fn unmapped_output_config_subkeys_are_rejected_by_name() {
        let client = wire(
            ClientWireFormat::AnthropicMessages,
            json!({
                "model": "m", "max_tokens": 8, "messages": [],
                "output_config": {"effort": "high", "format": {"type": "json_schema"}}
            }),
        );
        let err = apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS),
            false,
        )
        .expect_err("output_config.format has no chat translation");
        assert!(
            err.to_string().contains("format"),
            "error must name the subfield: {err}"
        );
        // Same contract on the Responses path.
        let err = apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::OPENAI_RESPONSES),
            false,
        )
        .expect_err("output_config.format has no Responses translation");
        assert!(
            err.to_string().contains("format"),
            "error must name the subfield: {err}"
        );
    }

    #[test]
    fn lossy_mode_drops_unmapped_output_config_subkeys() {
        let client = wire(
            ClientWireFormat::AnthropicMessages,
            json!({
                "model": "m", "max_tokens": 8, "messages": [],
                "output_config": {"format": {"type": "json_schema"}}
            }),
        );
        let carried = apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS),
            true,
        )
        .expect("lossy drops the unmapped subkey instead of rejecting");
        assert!(carried.is_empty());
    }

    #[test]
    fn non_object_output_config_is_rejected() {
        let client = wire(
            ClientWireFormat::AnthropicMessages,
            json!({"model": "m", "max_tokens": 8, "messages": [], "output_config": "high"}),
        );
        let err = apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS),
            false,
        )
        .expect_err("a non-object output_config cannot be translated");
        assert!(
            err.to_string().contains("output_config"),
            "error must name the field: {err}"
        );
        // `null` means absent, as with the `thinking` decode.
        let client = wire(
            ClientWireFormat::AnthropicMessages,
            json!({"model": "m", "max_tokens": 8, "messages": [], "output_config": null}),
        );
        apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS),
            false,
        )
        .expect("null output_config is absent");
    }

    #[test]
    fn server_tools_are_rejected_by_name_cross_format() {
        let client = wire(
            ClientWireFormat::AnthropicMessages,
            json!({
                "model": "m", "max_tokens": 8, "messages": [],
                "tools": [{"type": "web_search_20250305", "name": "web_search"}]
            }),
        );
        let err = apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS),
            false,
        )
        .expect_err("server tools must be rejected cross-format");
        assert!(
            err.to_string().contains("web_search_20250305"),
            "error must name the server tool: {err}"
        );
    }

    #[test]
    fn server_tools_pass_on_lossy_routes() {
        let client = wire(
            ClientWireFormat::AnthropicMessages,
            json!({
                "model": "m", "max_tokens": 8, "messages": [],
                "tools": [{"type": "web_search_20250305", "name": "web_search"}]
            }),
        );
        apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS),
            true,
        )
        .unwrap();
        assert!(anthropic_body_has_server_tools(&client.body));
    }

    #[test]
    fn plain_function_tools_are_not_server_tools() {
        let client = wire(
            ClientWireFormat::AnthropicMessages,
            json!({
                "model": "m", "max_tokens": 8, "messages": [],
                "tools": [{"name": "get_weather", "input_schema": {"type": "object"}}]
            }),
        );
        apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS),
            false,
        )
        .unwrap();
        assert!(!anthropic_body_has_server_tools(&client.body));
    }

    fn media_core_request() -> CoreRequest {
        use llm_proxy_protocol::core::{CoreMessage, CoreRole, ModelRef, SamplingOptions};
        CoreRequest {
            model: ModelRef {
                requested: "m".into(),
                upstream: None,
            },
            system: vec![],
            messages: vec![CoreMessage {
                role: CoreRole::User,
                content: vec![
                    CoreContent::Image {
                        source: json!({"type": "base64", "media_type": "image/png", "data": "iVBOR"}),
                    },
                    CoreContent::Image {
                        source: json!({"type": "url", "url": "https://example.com/cat.jpg"}),
                    },
                    CoreContent::Image {
                        source: json!({"type": "file", "file_id": "file_fixture_01"}),
                    },
                    CoreContent::Document {
                        source: json!({"type": "url", "url": "https://example.com/report.pdf"}),
                    },
                    CoreContent::Opaque {
                        block: json!({"type": "server_tool_use", "id": "srvtoolu_1", "name": "web_search", "input": {}}),
                    },
                    CoreContent::Text {
                        text: "compare".into(),
                        cache: None,
                    },
                ],
            }],
            tools: vec![],
            tool_choice: None,
            sampling: SamplingOptions::default(),
            stream: false,
            metadata: Default::default(),
            provider_hints: Default::default(),
        }
    }

    #[test]
    fn content_the_cross_format_encoders_cannot_carry_is_rejected_by_name() {
        let core = media_core_request();
        for provider in [
            protocols::OPENAI_CHAT_COMPLETIONS,
            protocols::OPENAI_RESPONSES,
            protocols::GEMINI_GENERATE_CONTENT,
        ] {
            let err = check_cross_format_content(&core, &ProtocolName::new(provider), false)
                .expect_err("opaque, document and file-sourced image blocks cannot cross formats");
            let msg = err.to_string();
            for named in [
                "messages[0].content[2] type=image source.type=file",
                "messages[0].content[3] type=document",
                "messages[0].content[4] type=server_tool_use",
            ] {
                assert!(
                    msg.contains(named),
                    "error must name {named} for {provider}: {msg}"
                );
            }
            for carried in ["content[0]", "content[1]", "content[5]"] {
                assert!(
                    !msg.contains(carried),
                    "base64/url images and text cross formats, {carried} must not be named: {msg}"
                );
            }
        }
    }

    #[test]
    fn content_the_cross_format_encoders_cannot_carry_passes_on_lossy_routes() {
        check_cross_format_content(
            &media_core_request(),
            &ProtocolName::new(protocols::OPENAI_CHAT_COMPLETIONS),
            true,
        )
        .expect("lossy drops uncarried blocks instead of rejecting");
    }

    #[test]
    fn responses_carries_its_native_knobs() {
        let client = wire(
            ClientWireFormat::OpenAiChatCompletions,
            json!({"model": "m", "messages": [], "store": false, "prompt_cache_key": "k"}),
        );
        let carried = apply_field_policy(
            &client,
            "route-a",
            &ProtocolName::new(protocols::OPENAI_RESPONSES),
            false,
        )
        .expect("store and prompt_cache_key are native Responses fields");
        assert_eq!(carried.get("store"), Some(&json!(false)));
        assert_eq!(carried.get("prompt_cache_key"), Some(&json!("k")));
    }
}
