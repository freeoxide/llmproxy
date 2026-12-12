//! Core types shared across all `llm-proxy` crates: configuration, routing,
//! the provider registry, metrics, token counting, PID management, and
//! errors.

#![deny(missing_docs)]

/// Provider model catalog merge, filter, and cache-file types.
mod catalog;
/// Shared `${ENV_VAR}` interpolation for config files.
pub mod env_interpolate;
/// Crate-level error type.
mod error;
/// Runtime metrics (counters, latency ring-buffer, per-provider-model counts).
mod metrics;
/// TOML provider configuration types, parsing, and validation.
mod provider_config;
/// Provider registry: load provider TOML files and resolve route targets.
mod provider_registry;
/// Self-loop prevention (egress hop header, config-time upstream checks).
mod self_loop;
/// Token counting utilities.
mod token;

/// Shared test utilities (env-var guards, crate-level test mutex).
#[cfg(test)]
pub mod test_support;

pub use catalog::{
    CatalogFile, CatalogFileMetadata, glob_match, merge_catalog, model_allowed, parse_catalog_file,
};
pub use error::CoreError;
pub use metrics::{Metrics, Snapshot};
pub use provider_config::{
    ANONYMOUS_CALLER, AdminAuthConfig, AdminMountPosture, AffinityConfig, AffinityConflictPolicy,
    AppConfig, AuthConfig, AuthMode, AuthStyle, BareV1Config, BudgetWindow, ClientKeySpec,
    ConfigValidationError, DEFAULT_MAX_BODY_BYTES, DEFAULT_MAX_RESPONSE_BODY_BYTES,
    EndpointFamilyConfig, GuardAction, GuardFailPolicy, GuardRuleConfig, GuardrailsConfig,
    IdempotencyConfig, KeyBudgetConfig, KeyWindowLimits, LogFormat, MAX_PROVIDER_NAME_LEN,
    McpGatewayConfig, McpUpstreamConfig, MetricsConfig, ModelId, ModelPricing,
    NEVER_FORWARDED_HEADER_PREFIXES, NEVER_FORWARDED_HEADERS, OllamaServerConfig,
    OtlpMetricsConfig, PoolConfig, PoolFile, PoolHealthConfig, PoolStrategy, PreflightConfig,
    PreflightMode, PricingSyncConfig, PromptCacheConfig, ProviderAdapterConfig,
    ProviderCatalogConfig, ProviderCatalogMode, ProviderConcurrencyConfig, ProviderConfig,
    ProviderDiscoveryConfig, ProviderDiscoveryKind, ProviderEgressConfig, ProviderFile,
    ProviderRouteKind, ProviderRoutesConfig, ReplicaBackend, ReplicaConfig, ResponseCacheConfig,
    RetryConfig, SemanticCacheConfig, ServerConfig, StaticModelCatalogEntry, StorageConfig,
    TlsConfig, UnestimatableCostPolicy, UpstreamTimeoutsConfig, WindowMetric, WindowPeriod,
    bare_v1_target_problems, default_forwarded_inbound_headers, endpoint_for_display,
    endpoint_without_query, family_max_body_bytes, family_max_response_body_bytes,
    family_request_timeout, is_never_forwarded_header, is_valid_provider_name, load_app_config,
    load_provider_config, ollama_target_problems, restart_required_changes,
    validate_metrics_config, validate_passthrough_auth_combination, validate_pool_config,
    validate_provider_config, validate_upstream_timeouts,
};
pub use provider_registry::{
    ProviderAdapterTargetConfig, ProviderRegistry, ProviderRouteResolutionError,
};
pub use self_loop::{HOP_HEADER, HOP_HEADER_VALUE, self_loop_problems};
pub use token::counter::{Counter, MessageContent};
#[cfg(feature = "tiktoken")]
pub use token::tiktoken::{Encoding, TiktokenTokenizer, encoding_for_model};
pub use token::tokenizer::{HeuristicTokenizer, Tokenizer};
