//! Ollama-native client routes (plan 08, step 3): `/api/chat`, `/api/generate`
//! and `/api/tags` under `/providers/{provider}`, and, behind
//! `[server.ollama]`, the Ollama server API at the root for clients that
//! accept nothing but an Ollama server. Both generation routes resolve
//! through the provider's `chat_completions` adapter (they are chat
//! endpoints reached in the Ollama dialect) and reuse the same admission
//! middleware chain.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, Response, StatusCode, header};
use axum::response::IntoResponse;
use llm_proxy_core::{
    ProviderConfig, ProviderRegistry, ProviderRouteKind, StaticModelCatalogEntry,
};
use llm_proxy_protocol::client::ollama::ShowEntry;
use sha2::{Digest as _, Sha256};
use tracing::{info, warn};

use crate::middleware::RequestMeta;
use crate::state::AppState;

use super::core_pipeline;
use super::error_response::{ClientProtocol, RouteError, route_error_response};
use super::models::{map_catalog_error, models_refresh_live};

#[derive(Clone, Copy)]
struct GenerationRoute {
    generate: bool,
    resolve_root_latest: bool,
}

pub(crate) async fn handle_ollama_chat(
    State(state): State<AppState>,
    Path(provider): Path<String>,
    meta: RequestMeta,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response<Body> {
    let route = GenerationRoute {
        generate: false,
        resolve_root_latest: false,
    };
    match handle_generation_inner(state, meta, provider, headers, body, route).await {
        Ok(response) => response,
        Err(error) => {
            warn!(error = %error, "request failed");
            route_error_response(ClientProtocol::Ollama, &error)
        }
    }
}

pub(crate) async fn handle_ollama_generate(
    State(state): State<AppState>,
    Path(provider): Path<String>,
    meta: RequestMeta,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response<Body> {
    let route = GenerationRoute {
        generate: true,
        resolve_root_latest: false,
    };
    match handle_generation_inner(state, meta, provider, headers, body, route).await {
        Ok(response) => response,
        Err(error) => {
            warn!(error = %error, "request failed");
            route_error_response(ClientProtocol::Ollama, &error)
        }
    }
}

async fn handle_generation_inner(
    state: AppState,
    meta: RequestMeta,
    provider: String,
    headers: HeaderMap,
    body: axum::body::Bytes,
    route: GenerationRoute,
) -> Result<Response<Body>, RouteError> {
    let start = std::time::Instant::now();
    let event_bus = Arc::clone(&state.event_bus);
    let request_id = meta.request_id.0.clone();
    let emit_failed = |e: &RouteError| {
        core_pipeline::emit_response_failed(
            &event_bus,
            &request_id,
            Some(provider.as_str()),
            None,
            e,
            start,
        );
    };
    core_pipeline::validate_provider_name(&provider).inspect_err(&emit_failed)?;
    if !core_pipeline::route_target_exists(&state, &provider) {
        let err = RouteError::UnknownProvider(provider.clone());
        emit_failed(&err);
        return Err(err);
    }
    core_pipeline::validate_json_content_type(&headers).inspect_err(&emit_failed)?;

    let ctx =
        core_pipeline::prepare_request(&state, &meta, &headers, &body).inspect_err(&emit_failed)?;
    let mut raw: serde_json::Value = serde_json::from_slice(&body)
        .map_err(|e| RouteError::InvalidRequest(format!("invalid JSON syntax: {e}")))
        .inspect_err(&emit_failed)?;
    if route.resolve_root_latest {
        rewrite_root_latest_model(&state, &provider, &mut raw).await;
    }
    let core = if route.generate {
        llm_proxy_protocol::client::ollama::decode_generate_request(&raw)
    } else {
        llm_proxy_protocol::client::ollama::decode_chat_request(&raw)
    }
    .map_err(core_pipeline::protocol_error_to_route)
    .inspect_err(&emit_failed)?;
    let wire = llm_proxy_adapters::ClientWireRequest::new(
        if route.generate {
            llm_proxy_adapters::ClientWireFormat::OllamaGenerate
        } else {
            llm_proxy_adapters::ClientWireFormat::OllamaChat
        },
        raw,
    );

    let is_streaming = core.stream;
    info!(
        request_id = %ctx.request_id,
        provider = %provider,
        model = %core.model.requested,
        streaming = is_streaming,
        endpoint = if route.generate { "/api/generate" } else { "/api/chat" },
        "decoded Ollama request into CoreRequest"
    );
    let inbound_auth = core_pipeline::extract_inbound_auth(&headers);

    let dispatch = core_pipeline::CoreDispatch {
        provider_name: &provider,
        route_kind: ProviderRouteKind::ChatCompletions,
        client_protocol: ClientProtocol::Ollama,
        ollama_generate: route.generate,
    };
    let inbound = core_pipeline::InboundRequest {
        auth: inbound_auth,
        headers,
        wire,
    };
    if is_streaming {
        core_pipeline::handle_core_stream(
            state,
            ctx,
            dispatch,
            core,
            inbound,
            ClientProtocol::Ollama.stream_wire(),
        )
        .await
    } else {
        core_pipeline::handle_core_once(state, ctx, dispatch, core, inbound).await
    }
}

/// `GET /providers/{provider}/api/tags`: the provider's (or pool's) model
/// catalog in the Ollama list shape.
pub(crate) async fn handle_ollama_tags(
    State(state): State<AppState>,
    Path(provider): Path<String>,
    req: axum::extract::Request,
) -> Response<Body> {
    let start = std::time::Instant::now();
    let served = match models_refresh_live(&req) {
        Ok(refresh_live) => handle_tags_inner(&state, &provider, refresh_live).await,
        Err(error) => Err(error),
    };
    match served {
        Ok(response) => response,
        Err(error) => {
            warn!(error = %error, "tags request failed");
            core_pipeline::emit_response_failed(
                &state.event_bus,
                "tags",
                Some(provider.as_str()),
                None,
                &error,
                start,
            );
            route_error_response(ClientProtocol::Ollama, &error)
        }
    }
}

async fn handle_tags_inner(
    state: &AppState,
    provider_name: &str,
    refresh_live: bool,
) -> Result<Response<Body>, RouteError> {
    core_pipeline::validate_provider_name(provider_name)?;

    let entries = target_catalog(state, provider_name, refresh_live).await?;
    let listed: Vec<ShowEntry<'_>> = entries
        .iter()
        .map(|entry| ShowEntry {
            id: &entry.id,
            context_length: entry.context_length,
        })
        .collect();
    Ok(json_response(
        llm_proxy_protocol::client::ollama::encode_tags_response(&listed, digest_of),
    ))
}

/// `GET /api/version` with `[server.ollama]` on: the Ollama release this
/// server reports itself as.
pub(crate) async fn handle_ollama_version(
    State(state): State<AppState>,
    meta: RequestMeta,
) -> Response<Body> {
    if !state.app_config().server.ollama.enabled {
        return root_failure(
            &state,
            &meta.request_id.0,
            None,
            &RouteError::NotFound,
            std::time::Instant::now(),
        );
    }
    json_response(llm_proxy_protocol::client::ollama::version_response())
}

/// `GET /api/tags` with `[server.ollama]` on: the configured target's
/// catalog.
pub(crate) async fn handle_root_ollama_tags(
    State(state): State<AppState>,
    meta: RequestMeta,
    req: axum::extract::Request,
) -> Response<Body> {
    let start = std::time::Instant::now();
    let target = match root_target(&state) {
        Ok(target) => target,
        Err(error) => return root_failure(&state, &meta.request_id.0, None, &error, start),
    };
    let refresh_live = match models_refresh_live(&req) {
        Ok(refresh_live) => refresh_live,
        Err(error) => {
            return root_failure(
                &state,
                &meta.request_id.0,
                Some(target.as_str()),
                &error,
                start,
            );
        }
    };
    match handle_tags_inner(&state, &target, refresh_live).await {
        Ok(response) => response,
        Err(error) => root_failure(
            &state,
            &meta.request_id.0,
            Some(target.as_str()),
            &error,
            start,
        ),
    }
}

/// `POST /api/show` with `[server.ollama]` on: one model of the configured
/// target, as Ollama describes a pulled one.
pub(crate) async fn handle_ollama_show(
    State(state): State<AppState>,
    meta: RequestMeta,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response<Body> {
    let start = std::time::Instant::now();
    let target = match root_target(&state) {
        Ok(target) => target,
        Err(error) => return root_failure(&state, &meta.request_id.0, None, &error, start),
    };
    match show_inner(&state, &target, &headers, &body).await {
        Ok(response) => response,
        Err(error) => root_failure(
            &state,
            &meta.request_id.0,
            Some(target.as_str()),
            &error,
            start,
        ),
    }
}

async fn show_inner(
    state: &AppState,
    target: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response<Body>, RouteError> {
    core_pipeline::validate_json_content_type(headers)?;
    let raw: serde_json::Value = serde_json::from_slice(body)
        .map_err(|e| RouteError::InvalidRequest(format!("invalid JSON syntax: {e}")))?;
    let requested = llm_proxy_protocol::client::ollama::show_request_model(&raw)
        .ok_or_else(|| RouteError::InvalidRequest("model is required".into()))?;
    let entries = target_catalog(state, target, false).await?;
    let registry = state.providers();
    let id = ollama_model_id(&registry, target, requested, &entries);
    let context_length = match how_served(&registry, target, &entries, id) {
        Some(Served::Listed(context_length)) => context_length,
        // Reached through an alias alone: the chat routes take it too.
        Some(Served::Aliased) => None,
        None => return Err(RouteError::UnknownModel(requested.to_owned())),
    };
    let shown = ShowEntry { id, context_length };
    Ok(json_response(
        llm_proxy_protocol::client::ollama::encode_show_response(&shown),
    ))
}

/// `POST /api/chat` with `[server.ollama]` on: the configured target serves
/// the request the provider-scoped route would.
pub(crate) async fn handle_root_ollama_chat(
    State(state): State<AppState>,
    meta: RequestMeta,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response<Body> {
    root_generation(state, meta, headers, body, false).await
}

/// `POST /api/generate` with `[server.ollama]` on.
pub(crate) async fn handle_root_ollama_generate(
    State(state): State<AppState>,
    meta: RequestMeta,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response<Body> {
    root_generation(state, meta, headers, body, true).await
}

async fn root_generation(
    state: AppState,
    meta: RequestMeta,
    headers: HeaderMap,
    body: axum::body::Bytes,
    generate: bool,
) -> Response<Body> {
    let start = std::time::Instant::now();
    let target = match root_target(&state) {
        Ok(target) => target,
        Err(error) => return root_failure(&state, &meta.request_id.0, None, &error, start),
    };
    let route = GenerationRoute {
        generate,
        resolve_root_latest: true,
    };
    match handle_generation_inner(state, meta, target, headers, body, route).await {
        Ok(response) => response,
        Err(error) => {
            warn!(error = %error, "request failed");
            route_error_response(ClientProtocol::Ollama, &error)
        }
    }
}

/// The target of a root Ollama request: `NotFound` while `[server.ollama]`
/// is off; a target that no longer exists (a reload removed it) is a 404
/// naming it.
fn root_target(state: &AppState) -> Result<String, RouteError> {
    if !state.app_config().server.ollama.enabled {
        return Err(RouteError::NotFound);
    }
    let target = state
        .app_config()
        .server
        .ollama
        .target
        .clone()
        .ok_or_else(|| {
            RouteError::Internal("[server.ollama] is enabled but names no target".into())
        })?;
    if !core_pipeline::route_target_exists(state, &target) {
        return Err(RouteError::UnknownProvider(target));
    }
    Ok(target)
}

/// A failed root Ollama request: its ledger row, then the Ollama error body.
fn root_failure(
    state: &AppState,
    request_id: &str,
    provider: Option<&str>,
    error: &RouteError,
    start: std::time::Instant,
) -> Response<Body> {
    warn!(error = %error, "root Ollama request failed");
    core_pipeline::emit_response_failed(&state.event_bus, request_id, provider, None, error, start);
    route_error_response(ClientProtocol::Ollama, error)
}

/// Rewrites `raw["model"]` in place when a root Ollama request asks for
/// `name:latest` and the target serves only the bare `name`. Only reads the
/// catalog when `model` actually ends with `:latest`.
async fn rewrite_root_latest_model(state: &AppState, target: &str, raw: &mut serde_json::Value) {
    let Some(requested) = raw
        .get("model")
        .and_then(serde_json::Value::as_str)
        .filter(|model| model.ends_with(":latest"))
        .map(str::to_owned)
    else {
        return;
    };
    let entries = match target_catalog(state, target, false).await {
        Ok(entries) => entries,
        Err(error) => {
            warn!(
                target,
                error = %error,
                "the target's catalog could not be read; a model asked for as name:latest \
                 goes upstream as asked"
            );
            Vec::new()
        }
    };
    let served = {
        let registry = state.providers();
        ollama_model_id(&registry, target, &requested, &entries).to_owned()
    };
    if served == requested {
        return;
    }
    info!(
        requested = %requested,
        served = %served,
        "a root Ollama request names an untagged model as :latest; serving the bare name"
    );
    if let Some(request) = raw.as_object_mut() {
        request.insert("model".to_owned(), serde_json::Value::String(served));
    }
}

/// The catalog `target` serves: a pool lists the union of its members'
/// catalogs (the first listing of an id wins), a provider its own.
async fn target_catalog(
    state: &AppState,
    target: &str,
    refresh_live: bool,
) -> Result<Vec<StaticModelCatalogEntry>, RouteError> {
    // One registry snapshot answers the pool and member lookups alike, so a
    // reload landing between them cannot split the view.
    let live_providers = state.providers();
    let member_names: Vec<String> = match live_providers.pool(target) {
        Some(pool) => pool.members.clone(),
        None => {
            if live_providers.get(target).is_none() {
                return Err(RouteError::UnknownProvider(target.to_owned()));
            }
            vec![target.to_owned()]
        }
    };
    let mut entries = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for member_name in &member_names {
        let Some(provider) = live_providers.get(member_name) else {
            continue;
        };
        let member_entries = state
            .model_catalogs()
            .catalog(provider, refresh_live)
            .await
            .map_err(map_catalog_error)?;
        for entry in member_entries {
            if seen.insert(entry.id.clone()) {
                entries.push(entry);
            }
        }
    }
    Ok(entries)
}

/// How the target serves a model name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Served {
    /// The target's catalog lists it, with the window it records.
    Listed(Option<u32>),
    /// Only a member's model alias reaches it, so no window is known.
    Aliased,
}

/// The catalog id a request's model name stands for. The `ollama` CLI asks
/// for an untagged model as `name:latest`: a tagged name the target does not
/// serve stands for the bare name when it serves that.
fn ollama_model_id<'a>(
    registry: &ProviderRegistry,
    target: &str,
    requested: &'a str,
    entries: &[StaticModelCatalogEntry],
) -> &'a str {
    let Some(bare) = requested.strip_suffix(":latest") else {
        return requested;
    };
    let serves = |name: &str| how_served(registry, target, entries, name).is_some();
    if serves(requested) || !serves(bare) {
        requested
    } else {
        bare
    }
}

/// How `name` reaches the target: a catalog entry, or else a model alias a
/// provider behind the target maps to an upstream model; `None` when
/// neither does.
fn how_served(
    registry: &ProviderRegistry,
    target: &str,
    entries: &[StaticModelCatalogEntry],
    name: &str,
) -> Option<Served> {
    if let Some(entry) = entries.iter().find(|entry| entry.id == name) {
        return Some(Served::Listed(entry.context_length));
    }
    aliased(registry, target, name).then_some(Served::Aliased)
}

/// Whether a provider behind `target` maps `name` to an upstream model
/// through its model aliases.
fn aliased(registry: &ProviderRegistry, target: &str, name: &str) -> bool {
    let has_alias = |provider: &ProviderConfig| provider.model_aliases.contains_key(name);
    match registry.pool(target) {
        Some(pool) => pool
            .members
            .iter()
            .any(|member| registry.get(member).is_some_and(has_alias)),
        None => registry.get(target).is_some_and(has_alias),
    }
}

/// The digest standing in for a model file's: the sha256 hex of the id, so
/// the same model answers the same one on every request.
fn digest_of(id: &str) -> String {
    format!("{:x}", Sha256::digest(id.as_bytes()))
}

fn json_response(body: serde_json::Value) -> Response<Body> {
    let mut response = (StatusCode::OK, axum::Json(body)).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}
