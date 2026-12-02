use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, Response, StatusCode, header};
use axum::response::IntoResponse;
use llm_proxy_adapters::ProviderError;
use llm_proxy_core::{BareV1Config, ProviderRegistry, ProviderRouteKind, StaticModelCatalogEntry};
use llm_proxy_protocol::core::ModelRef;
use serde::Serialize;
use tracing::warn;

use crate::middleware::RequestMeta;
use crate::state::AppState;

use super::core_pipeline;
use super::error_response::{AuthOwner, ClientProtocol, RouteError, route_error_response};
#[derive(Serialize)]
struct ModelsResponse {
    object: &'static str,
    data: Vec<ModelCard>,
    has_more: bool,
    first_id: Option<String>,
    last_id: Option<String>,
}
#[derive(Clone, Serialize)]
struct ModelCard {
    id: String,
    object: &'static str,
    created: u64,
    owned_by: String,
    #[serde(rename = "type")]
    model_type: &'static str,
    display_name: Option<String>,
    created_at: Option<String>,
    supports: Vec<&'static str>,
    context_length: Option<u32>,
}

impl ModelCard {
    /// A card that says only which target serves `id`.
    fn new(id: impl Into<String>, owner: &str) -> Self {
        Self {
            id: id.into(),
            object: "model",
            created: 0,
            owned_by: owner.to_owned(),
            model_type: "model",
            display_name: None,
            created_at: None,
            supports: Vec::new(),
            context_length: None,
        }
    }
}

#[derive(Debug, Default, serde::Deserialize)]
pub(super) struct ModelsQuery {
    refresh: Option<String>,
}
pub(crate) async fn handle_models(
    State(state): State<AppState>,
    Path(provider): Path<String>,
    req: axum::extract::Request,
) -> Response<Body> {
    match handle_models_inner(&state, &provider, req).await {
        Ok(response) => response,
        Err(error) => {
            warn!(error = %error, "models request failed");
            route_error_response(ClientProtocol::OpenAiChat, &error)
        }
    }
}
async fn handle_models_inner(
    state: &AppState,
    provider_name: &str,
    req: axum::extract::Request,
) -> Result<Response<Body>, RouteError> {
    let start = std::time::Instant::now();
    let event_bus = Arc::clone(&state.event_bus);
    let emit_failed = |e: &RouteError| {
        core_pipeline::emit_response_failed(
            &event_bus,
            "models",
            Some(provider_name),
            None::<&ModelRef>,
            e,
            start,
        );
    };
    let refresh_live = models_refresh_live(&req).inspect_err(&emit_failed)?;
    core_pipeline::validate_provider_name(provider_name).inspect_err(&emit_failed)?;
    let live_providers = state.providers();
    if !live_providers.contains_route(provider_name) {
        let err = RouteError::UnknownProvider(provider_name.to_owned());
        emit_failed(&err);
        return Err(err);
    }
    match catalog_cards(state, &live_providers, provider_name, refresh_live).await {
        Ok(data) => Ok(models_response(data)),
        Err(error) => {
            emit_failed(&error);
            Err(error)
        }
    }
}

/// Bare `GET /v1/models`: [`bare_listing`], or `NotFound` while
/// `[server.bare_v1]` is off.
pub(crate) async fn handle_bare_models(
    State(state): State<AppState>,
    meta: RequestMeta,
    req: axum::extract::Request,
) -> Response<Body> {
    if !state.app_config().server.bare_v1.enabled {
        return route_error_response(ClientProtocol::OpenAiChat, &RouteError::NotFound);
    }
    match handle_bare_models_inner(&state, &meta.request_id.0, req).await {
        Ok(response) => response,
        Err(error) => {
            warn!(error = %error, "bare /v1/models request failed");
            route_error_response(ClientProtocol::OpenAiChat, &error)
        }
    }
}

async fn handle_bare_models_inner(
    state: &AppState,
    request_id: &str,
    req: axum::extract::Request,
) -> Result<Response<Body>, RouteError> {
    let start = std::time::Instant::now();
    let event_bus = Arc::clone(&state.event_bus);
    let emit_failed = |target: Option<&str>, e: &RouteError| {
        core_pipeline::emit_response_failed(
            &event_bus,
            request_id,
            target,
            None::<&ModelRef>,
            e,
            start,
        );
    };
    let refresh_live = models_refresh_live(&req).inspect_err(|e| emit_failed(None, e))?;
    let bare = &state.app_config().server.bare_v1;
    let registry = state.providers();

    let mut targets: Vec<&str> = bare.models.values().map(String::as_str).collect();
    targets.sort_unstable();
    targets.dedup();
    let mut catalogs: HashMap<&str, Vec<ModelCard>> = HashMap::new();
    for target in targets.into_iter().chain(bare.default_target.as_deref()) {
        if catalogs.contains_key(target) {
            continue;
        }
        if !registry.contains_route(target) {
            warn!(
                target,
                "a [server.bare_v1] target is no longer configured; it is not listed"
            );
            continue;
        }
        let cards = match catalog_cards(state, &registry, target, refresh_live).await {
            Ok(cards) => cards,
            Err(error) => {
                emit_failed(Some(target), &error);
                return Err(error);
            }
        };
        catalogs.insert(target, cards);
    }

    Ok(models_response(bare_listing(bare, catalogs)))
}

/// The bare listing, in order: the mapped models by name, each with its
/// target's card when that catalog lists it; then the default target's
/// catalog, minus the mapped names. Every listed id resolves on a bare route
/// to its `owned_by`.
fn bare_listing(
    bare: &BareV1Config,
    mut catalogs: HashMap<&str, Vec<ModelCard>>,
) -> Vec<ModelCard> {
    let mut mapped: Vec<(&str, &str)> = bare
        .models
        .iter()
        .map(|(model, target)| (model.as_str(), target.as_str()))
        .collect();
    mapped.sort_unstable();

    let mut data: Vec<ModelCard> = Vec::new();
    for (model, target) in mapped {
        let Some(cards) = catalogs.get(target) else {
            continue;
        };
        let card = cards
            .iter()
            .find(|card| card.id == model)
            .cloned()
            .unwrap_or_else(|| ModelCard::new(model, target));
        data.push(card);
    }
    if let Some(default) = bare.default_target.as_deref()
        && let Some(cards) = catalogs.remove(default)
    {
        data.extend(
            cards
                .into_iter()
                .filter(|card| !bare.models.contains_key(&card.id)),
        );
    }
    data
}

/// `?refresh=live` on a model listing; a query that does not parse is a 400.
pub(super) fn models_refresh_live(req: &axum::extract::Request) -> Result<bool, RouteError> {
    Query::<ModelsQuery>::try_from_uri(req.uri())
        .map(|query| query.0.refresh.as_deref() == Some("live"))
        .map_err(|rejection| {
            warn!(error = %rejection, path = %req.uri().path(), "malformed query string on model listing");
            RouteError::InvalidRequest("malformed query string".to_owned())
        })
}

/// The cards of `target`'s catalog, each `owned_by` the target: a pool lists
/// the union of its members' catalogs, the first listing of an id winning.
/// `registry` is the caller's snapshot, so a reload mid-listing cannot split
/// the view.
async fn catalog_cards(
    state: &AppState,
    registry: &ProviderRegistry,
    target: &str,
    refresh_live: bool,
) -> Result<Vec<ModelCard>, RouteError> {
    let member_names: Vec<&str> = match registry.pool(target) {
        Some(pool) => pool.members.iter().map(String::as_str).collect(),
        None => vec![target],
    };

    let mut cards = Vec::new();
    let mut seen_ids = HashSet::new();
    for member_name in member_names {
        let Some(provider) = registry.get(member_name) else {
            continue;
        };
        let member_entries = state
            .model_catalogs()
            .catalog(provider, refresh_live)
            .await
            .map_err(map_catalog_error)?;
        for entry in member_entries {
            if seen_ids.insert(entry.id.clone()) {
                cards.push(card_of(entry, target));
            }
        }
    }
    Ok(cards)
}

fn card_of(entry: StaticModelCatalogEntry, owner: &str) -> ModelCard {
    let mut card = ModelCard::new(entry.id, owner);
    card.display_name = entry.display_name;
    card.supports = entry.supports.into_iter().map(support_name).collect();
    card.context_length = entry.context_length;
    card
}

fn support_name(kind: ProviderRouteKind) -> &'static str {
    match kind {
        ProviderRouteKind::ChatCompletions => "chat_completions",
        ProviderRouteKind::Messages => "messages",
        ProviderRouteKind::Responses => "responses",
        ProviderRouteKind::GenerateContent => "generate_content",
        ProviderRouteKind::Embeddings => "embeddings",
        ProviderRouteKind::Rerank => "rerank",
        ProviderRouteKind::AudioTranscriptions => "audio_transcriptions",
        ProviderRouteKind::AudioSpeech => "audio_speech",
        ProviderRouteKind::ImagesGenerations => "images_generations",
        ProviderRouteKind::Files => "files",
        ProviderRouteKind::Batches => "batches",
        ProviderRouteKind::Native => "native",
    }
}

fn models_response(data: Vec<ModelCard>) -> Response<Body> {
    let first_id = data.first().map(|card| card.id.clone());
    let last_id = data.last().map(|card| card.id.clone());
    let response = ModelsResponse {
        object: "list",
        data,
        has_more: false,
        first_id,
        last_id,
    };

    let mut response = (StatusCode::OK, axum::Json(response)).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );

    response
}

pub(super) fn map_catalog_error(error: ProviderError) -> RouteError {
    match error {
        ProviderError::Api { status, body, .. } => {
            let status_code = StatusCode::from_u16(status).unwrap_or_else(|_| {
                tracing::warn!(
                    status,
                    "invalid HTTP status from catalog provider; mapping to 502"
                );
                StatusCode::BAD_GATEWAY
            });
            RouteError::Upstream {
                status: status_code,
                body,
                auth_owner: AuthOwner::Operator,
                retry_after_secs: None,
            }
        }
        ProviderError::Http { timeout: true, .. } => {
            RouteError::UpstreamTimeout("upstream request timed out".to_owned())
        }
        ProviderError::Http {
            message,
            timeout: false,
            ..
        } => {
            let sanitized = llm_proxy_engine::sanitize_upstream_error_body(&message);
            RouteError::Upstream {
                status: StatusCode::BAD_GATEWAY,
                body: sanitized,
                auth_owner: AuthOwner::Operator,
                retry_after_secs: None,
            }
        }
        ProviderError::Serialize(_)
        | ProviderError::Utf8(_)
        | ProviderError::SseFraming(_)
        | ProviderError::EmptyResponse(_)
        | ProviderError::InvalidConfig(_) => RouteError::Internal(error.to_string()),
        _ => RouteError::Internal(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use llm_proxy_core::{AuthStyle, ProviderCatalogConfig, ProviderConfig, ProviderRoutesConfig};
    fn models_request(query: &str) -> axum::extract::Request {
        let uri = if query.is_empty() {
            "/v1/models".to_owned()
        } else {
            format!("/v1/models?{query}")
        };
        axum::http::Request::builder()
            .method("GET")
            .uri(uri)
            .body(Body::empty())
            .expect("request")
    }
    fn build_state_with_catalog() -> AppState {
        let provider = ProviderConfig {
            name: "test-provider".to_owned(),
            api_key: secrecy::SecretString::from("sk-test"),
            auth_style: AuthStyle::Bearer,
            passthrough_auth: false,
            api_keys: None,
            retry: None,
            egress: None,
            adapters: HashMap::new(),
            routes: ProviderRoutesConfig::default(),
            model_aliases: HashMap::new(),
            discovery: None,
            catalog: Some(ProviderCatalogConfig {
                mode: llm_proxy_core::ProviderCatalogMode::Static,
                enforce: false,
                cache_ttl: std::time::Duration::from_secs(86400),
                allow: vec!["*".to_owned()],
                deny: vec![],
                models: vec![
                    StaticModelCatalogEntry {
                        id: "deepseek-v3.1".to_owned(),
                        display_name: Some("DeepSeek V3.1".to_owned()),
                        supports: vec![ProviderRouteKind::ChatCompletions],
                        context_length: Some(131072),
                    },
                    StaticModelCatalogEntry {
                        id: "claude-sonnet-4".to_owned(),
                        display_name: Some("Claude Sonnet 4".to_owned()),
                        supports: vec![
                            ProviderRouteKind::ChatCompletions,
                            ProviderRouteKind::Messages,
                        ],
                        context_length: Some(200000),
                    },
                ],
            }),
            pricing: Default::default(),
            concurrency: None,
            pricing_sync: None,
            prompt_cache: None,
        };

        let registry =
            llm_proxy_core::ProviderRegistry::from_providers(vec![provider]).expect("registry");
        AppState::new(
            llm_proxy_core::AppConfig {
                server: llm_proxy_core::ServerConfig {
                    bind: "127.0.0.1:3456".parse().unwrap(),
                    request_timeout: std::time::Duration::from_secs(300),
                    shutdown_timeout: std::time::Duration::from_secs(30),
                    log_level: "info".to_owned(),
                    hot_reload: false,
                    allowed_origins: None,
                    server_name: "test".to_owned(),
                    rate_limit_rpm: 100,
                    trust_forwarded_headers: false,
                    cache: Default::default(),
                    idempotency: Default::default(),
                    metrics: Default::default(),
                    log_format: Default::default(),
                    admin_bind: None,
                    admin_on_main_listener: false,
                    endpoint_families: Default::default(),
                    upstream_timeouts: Default::default(),
                    bare_v1: Default::default(),
                    ollama: Default::default(),
                    tls: None,
                    preflight: Default::default(),
                    semantic_cache: Default::default(),
                    guardrails: Default::default(),
                },
                auth: Default::default(),
                storage: None,
                replica: None,
                mcp: None,
            },
            registry,
            llm_proxy_adapters::ProviderAdapterRegistry::builtin(),
            llm_proxy_transport::ProxyClient::try_new().expect("client"),
            crate::state::BuildInfo {
                name: "test",
                version: "0.0.0",
                target: "test",
                git_sha: "test",
            },
        )
        .expect("app state")
    }
    fn build_state_without_catalog() -> AppState {
        let provider = ProviderConfig {
            name: "no-catalog".to_owned(),
            api_key: secrecy::SecretString::from("sk-test"),
            auth_style: AuthStyle::Bearer,
            passthrough_auth: false,
            api_keys: None,
            retry: None,
            egress: None,
            adapters: HashMap::new(),
            routes: ProviderRoutesConfig::default(),
            model_aliases: HashMap::new(),
            discovery: None,
            catalog: None,
            pricing: Default::default(),
            concurrency: None,
            pricing_sync: None,
            prompt_cache: None,
        };

        let registry =
            llm_proxy_core::ProviderRegistry::from_providers(vec![provider]).expect("registry");
        AppState::new(
            llm_proxy_core::AppConfig {
                server: llm_proxy_core::ServerConfig {
                    bind: "127.0.0.1:3456".parse().unwrap(),
                    request_timeout: std::time::Duration::from_secs(300),
                    shutdown_timeout: std::time::Duration::from_secs(30),
                    log_level: "info".to_owned(),
                    hot_reload: false,
                    allowed_origins: None,
                    server_name: "test".to_owned(),
                    rate_limit_rpm: 100,
                    trust_forwarded_headers: false,
                    cache: Default::default(),
                    idempotency: Default::default(),
                    metrics: Default::default(),
                    log_format: Default::default(),
                    admin_bind: None,
                    admin_on_main_listener: false,
                    endpoint_families: Default::default(),
                    upstream_timeouts: Default::default(),
                    bare_v1: Default::default(),
                    ollama: Default::default(),
                    tls: None,
                    preflight: Default::default(),
                    semantic_cache: Default::default(),
                    guardrails: Default::default(),
                },
                auth: Default::default(),
                storage: None,
                replica: None,
                mcp: None,
            },
            registry,
            llm_proxy_adapters::ProviderAdapterRegistry::builtin(),
            llm_proxy_transport::ProxyClient::try_new().expect("client"),
            crate::state::BuildInfo {
                name: "test",
                version: "0.0.0",
                target: "test",
                git_sha: "test",
            },
        )
        .expect("app state")
    }

    #[tokio::test]
    async fn models_with_catalog_returns_entries() {
        let state = build_state_with_catalog();
        let response = handle_models_inner(&state, "test-provider", models_request(""))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), 16384)
            .await
            .expect("body");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("valid JSON");

        assert_eq!(json["object"], "list");
        assert_eq!(json["data"].as_array().unwrap().len(), 2);
        assert_eq!(json["has_more"], false);
        let m1 = &json["data"][0];
        assert_eq!(m1["id"], "claude-sonnet-4");
        assert_eq!(m1["object"], "model");
        assert_eq!(m1["owned_by"], "test-provider");
        assert_eq!(m1["display_name"], "Claude Sonnet 4");
        assert_eq!(m1["context_length"], 200000);
        let m2 = &json["data"][1];
        assert_eq!(m2["id"], "deepseek-v3.1");
        assert_eq!(m2["display_name"], "DeepSeek V3.1");
        assert_eq!(m2["context_length"], 131072);
        assert_eq!(json["first_id"], "claude-sonnet-4");
        assert_eq!(json["last_id"], "deepseek-v3.1");
    }

    #[tokio::test]
    async fn models_without_catalog_returns_empty_list() {
        let state = build_state_without_catalog();
        let response = handle_models_inner(&state, "no-catalog", models_request(""))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);

        let body = axum::body::to_bytes(response.into_body(), 16384)
            .await
            .expect("body");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("valid JSON");

        assert_eq!(json["object"], "list");
        assert_eq!(json["data"].as_array().unwrap().len(), 0);
        assert_eq!(json["has_more"], false);
        assert!(json["first_id"].is_null());
        assert!(json["last_id"].is_null());
    }

    #[tokio::test]
    async fn models_unknown_provider_returns_404() {
        let state = build_state_with_catalog();
        let result = handle_models_inner(&state, "nonexistent", models_request("")).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(matches!(err, RouteError::UnknownProvider(_)));
    }

    #[test]
    fn invalid_catalog_config_maps_to_internal_error() {
        let error = ProviderError::InvalidConfig(
            "failed to parse catalog cache /Users/example/private/catalog.toml".to_owned(),
        );

        let route_error = map_catalog_error(error);

        assert!(matches!(route_error, RouteError::Internal(_)));
    }

    #[test]
    fn sanitized_upstream_api_error_remains_upstream_error() {
        let error = ProviderError::api(429, "rate limited".to_owned());

        let route_error = map_catalog_error(error);

        assert!(matches!(
            route_error,
            RouteError::Upstream {
                status: StatusCode::TOO_MANY_REQUESTS,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn model_card_has_no_credentials() {
        let state = build_state_with_catalog();
        let response = handle_models_inner(&state, "test-provider", models_request(""))
            .await
            .expect("response");

        let body = axum::body::to_bytes(response.into_body(), 16384)
            .await
            .expect("body");
        let body_str = String::from_utf8(body.to_vec()).expect("utf8");
        assert!(
            !body_str.contains("sk-test"),
            "model endpoint output must not contain credentials, got: {body_str}"
        );
    }

    #[test]
    fn source_guard_models_uses_current_architecture() {
        let source = include_str!("models.rs");
        let prod = source
            .split_once("#[cfg(test)]")
            .map(|(p, _)| p)
            .unwrap_or(source);

        assert!(!prod.contains("ApiError"), "models.rs must use RouteError");
        assert!(
            !prod.contains("crate::error::"),
            "models.rs must not import from crate::error"
        );
    }
}
