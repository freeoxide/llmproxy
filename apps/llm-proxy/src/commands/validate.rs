use std::io::Write;
use std::path::Path;

use anyhow::{Context, Result};
use llm_proxy_adapters::ProviderAdapterRegistry;
use llm_proxy_core::{AppConfig, load_app_config};

use crate::config_validation::validate_toml_extension;
use crate::paths::{providers_dir_for, resolve_config};
use crate::state::{catalog_enforcement_warning, native_route_warning};

/// Run the `validate` command.
///
/// Loads main TOML, loads provider files, validates provider adapter protocols
/// against builtins, and prints provider route table.
pub fn cmd_validate(config_path: Option<&Path>) -> Result<()> {
    let path = resolve_config(config_path);

    validate_toml_extension(&path)?;

    println!("validating config: {}", path.display());

    let app_config: AppConfig = load_app_config(&path)
        .with_context(|| format!("loading TOML config from {}", path.display()))?;

    println!();
    println!("=== Server Configuration ===");
    println!("  bind:            {}", app_config.server.bind);
    println!(
        "  request_timeout: {}s",
        app_config.server.request_timeout.as_secs()
    );
    println!("  log_level:       {}", app_config.server.log_level);
    println!("  hot_reload:      {}", app_config.server.hot_reload);
    println!("  rate_limit_rpm:  {}", app_config.server.rate_limit_rpm);
    println!(
        "  trust_forwarded_headers: {}",
        app_config.server.trust_forwarded_headers
    );
    println!("  server_name:     {}", app_config.server.server_name);

    // Config provenance (backlog 34): every resolved setting with the layer
    // it came from, so "why is my flag ignored?" is answerable from output.
    // The raw file text (pre-interpolation) is what attributes the env
    // layer; the parsed config supplies the resolved values.
    let raw = std::fs::read_to_string(&path)
        .with_context(|| format!("re-reading config from {}", path.display()))?;
    let env = crate::provenance::RuntimeEnvOverrides {
        rust_log_format: std::env::var("RUST_LOG_FORMAT").ok(),
    };
    let report = crate::provenance::provenance_report(&raw, &app_config, &env)
        .with_context(|| format!("reporting the resolved settings of {}", path.display()))?;
    println!();
    println!(
        "=== Resolved settings ({}) ===",
        crate::provenance::PRECEDENCE
    );
    for row in &report {
        println!("  {} = {}  [{}]", row.setting, row.value, row.source);
    }

    let providers_dir = providers_dir_for(&path);
    // Every gate startup runs (protocols, self-loop, bare /v1 targets, the
    // root Ollama API's target, the auth/passthrough combination) runs here
    // too, on the same shared path.
    let adapter_registry = ProviderAdapterRegistry::builtin();
    let registry = crate::state::load_registry_with_checks(&app_config, &path, &adapter_registry)?;

    println!();
    println!("=== Providers ({} loaded) ===", registry.len());
    if registry.is_empty() {
        println!("  (none)");
    } else {
        for provider in registry.iter() {
            println!(
                "  {} ({} adapters, {} routes, {} aliases)",
                provider.name,
                provider.adapters.len(),
                configured_routes(provider).len(),
                provider.model_aliases.len()
            );
        }
    }

    println!();
    println!("=== Provider Routes ===");
    if registry.is_empty() {
        println!("  (no providers loaded)");
    } else {
        let mut out = std::io::stdout();
        for provider in registry.iter() {
            print_provider_routes(&mut out, provider)
                .context("printing the provider route table")?;
        }
    }

    let cache_dir = providers_dir.join(".catalog");
    let warnings = collect_warnings(&registry, &cache_dir);
    if !warnings.is_empty() {
        println!();
        println!("=== Warnings ===");
        for warning in warnings {
            println!("  WARNING: {warning}");
        }
    }

    println!();
    println!("Config is valid!");
    Ok(())
}

/// Every operator warning `validate` prints: empty enforced catalogs and
/// providers mapping the `native` passthrough route.
fn collect_warnings(registry: &llm_proxy_core::ProviderRegistry, cache_dir: &Path) -> Vec<String> {
    let mut warnings = Vec::new();
    for provider in registry.iter() {
        if let Some(warning) = catalog_enforcement_warning(provider, cache_dir) {
            warnings.push(warning);
        }
        if let Some(warning) = native_route_warning(provider) {
            warnings.push(warning);
        }
    }
    warnings
}

/// Every route `provider` configures, as (`[provider.routes]` key, adapter
/// name), in declaration order.
fn configured_routes(provider: &llm_proxy_core::ProviderConfig) -> Vec<(&'static str, &str)> {
    llm_proxy_core::ProviderRouteKind::ALL
        .iter()
        .filter_map(|kind| {
            provider
                .routes
                .get(*kind)
                .map(|adapter| (kind.config_key(), adapter))
        })
        .collect()
}

/// Write every route `provider` configures as `route_key -> adapter/protocol`
/// into `out`.
///
/// Takes a writer so tests can capture the route table without seizing the
/// process stdout. Display only: `validate_provider_config` already refused
/// dangling or empty route adapter names when the file was loaded, so this
/// never runs as the route-existence guard.
///
/// # Errors
///
/// Returns the underlying I/O error when a write fails.
fn print_provider_routes(
    out: &mut dyn Write,
    provider: &llm_proxy_core::ProviderConfig,
) -> std::io::Result<()> {
    writeln!(out, "{}:", provider.name)?;

    let route_entries = configured_routes(provider);

    if route_entries.is_empty() {
        writeln!(out, "  (no routes configured)")?;
        return Ok(());
    }

    for (route_kind, adapter_name) in route_entries {
        match provider.adapters.get(adapter_name) {
            Some(adapter) => {
                writeln!(out, "  {route_kind} -> {adapter_name}/{}", adapter.protocol)?
            }
            None => writeln!(out, "  {route_kind} -> {adapter_name}")?,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::defaults::DEFAULT_CONFIG_TOML;

    fn provider_from_toml(raw: &str) -> llm_proxy_core::ProviderConfig {
        toml::from_str::<toml::Table>(raw)
            .ok()
            .and_then(|table| table.get("provider").cloned())
            .and_then(|provider| provider.try_into().ok())
            .expect("provider parses")
    }

    #[test]
    fn validate_prints_route_table_line_per_route() {
        let provider = provider_from_toml(
            r#"[provider]
name = "tabled"
api_key = "k"
auth_style = "bearer"
[provider.adapters.openai]
protocol = "openai_chat_completions"
endpoint = "http://127.0.0.1:9/v1/chat/completions"
[provider.adapters.anthropic]
protocol = "anthropic_messages"
endpoint = "http://127.0.0.1:9/v1/messages"
[provider.routes]
chat_completions = "openai"
messages = "anthropic"
"#,
        );

        let mut buffer = Vec::new();
        print_provider_routes(&mut buffer, &provider).expect("writing to a Vec buffer cannot fail");
        let printed = String::from_utf8(buffer).expect("the route table is UTF-8");

        let route_lines: Vec<&str> = printed.lines().filter(|line| line.contains("->")).collect();
        assert_eq!(
            route_lines,
            vec![
                "  chat_completions -> openai/openai_chat_completions",
                "  messages -> anthropic/anthropic_messages",
            ],
            "one route-table line per configured route, got: {printed:?}"
        );
    }

    #[test]
    fn validate_reports_dangling_route_adapter() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("providers")).unwrap();
        std::fs::write(
            dir.path().join("providers/dangling.toml"),
            r#"[provider]
name = "dangling"
api_key = "k"
auth_style = "bearer"

[provider.adapters.files]
protocol = "openai_chat_completions"
endpoint = "http://127.0.0.1:9/v1/files"

[provider.routes]
files = "ghost"
"#,
        )
        .unwrap();
        let config = dir.path().join("config.toml");
        std::fs::write(
            &config,
            r#"[server]
bind = "127.0.0.1:3456"
request_timeout = "300s"
log_level = "info"
hot_reload = false
server_name = "t"
"#,
        )
        .unwrap();

        let error = cmd_validate(Some(&config))
            .expect_err("a route naming an adapter that does not exist must fail validation");
        let message = format!("{error:#}");
        assert!(
            message.contains("ghost"),
            "the error names the dangling adapter: {message}"
        );
        assert!(
            message.contains("files"),
            "the error names the route kind that dangles: {message}"
        );
    }

    #[test]
    fn validate_lists_every_configured_route_kind() {
        // A provider routing a dialect route, two endpoint families and the
        // native route: all four are listed (and counted), not only chat
        // and messages.
        let provider: llm_proxy_core::ProviderConfig = toml::from_str::<toml::Table>(
            r#"[provider]
name = "mixed"
api_key = "k"
auth_style = "bearer"
[provider.adapters.resp]
protocol = "openai_responses"
endpoint = "http://127.0.0.1:9/v1/responses"
[provider.adapters.embed]
protocol = "openai_chat_completions"
endpoint = "http://127.0.0.1:9/v1/embeddings"
[provider.routes]
responses = "resp"
embeddings = "embed"
batches = "embed"
native = "embed"
"#,
        )
        .ok()
        .and_then(|table| table.get("provider").cloned())
        .and_then(|provider| provider.try_into().ok())
        .expect("provider parses");
        assert_eq!(
            configured_routes(&provider),
            vec![
                ("responses", "resp"),
                ("embeddings", "embed"),
                ("batches", "embed"),
                ("native", "embed")
            ]
        );
    }

    #[test]
    fn cmd_validate_valid_config_file() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("config.toml");
        std::fs::write(&config, DEFAULT_CONFIG_TOML).unwrap();

        let result = cmd_validate(Some(&config));
        result.unwrap();
    }

    #[test]
    fn cmd_validate_invalid_config_file() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("config.toml");
        std::fs::write(&config, "not valid toml {{{{").unwrap();

        let result = cmd_validate(Some(&config));
        assert!(result.is_err());
    }

    #[test]
    fn cmd_validate_accepts_the_shipped_example_config() {
        let example =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config.toml.example");
        let raw = std::fs::read_to_string(&example)
            .unwrap()
            // The example references env vars only inside commented-out
            // lines, but config loading scans the raw text for them.
            .replace("${HOME}", "/tmp")
            .replace("${ADMIN_TOKEN}", "test-admin-token");
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("config.toml");
        std::fs::write(&config, raw).unwrap();

        cmd_validate(Some(&config))
            .unwrap_or_else(|e| panic!("config.toml.example must validate as shipped: {e:#}"));
    }

    #[test]
    fn cmd_validate_rejects_an_upstream_that_resolves_to_the_own_listener() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("providers")).unwrap();
        std::fs::write(
            dir.path().join("providers/loopy.toml"),
            r#"[provider]
name = "loopy"
api_key = "k"
auth_style = "bearer"

[provider.adapters.chat]
protocol = "openai_chat_completions"
endpoint = "http://localhost:3456/v1/chat/completions"

[provider.routes]
chat_completions = "chat"
"#,
        )
        .unwrap();
        let config = dir.path().join("config.toml");
        std::fs::write(
            &config,
            r#"[server]
bind = "127.0.0.1:3456"
request_timeout = "300s"
log_level = "info"
hot_reload = false
server_name = "t"
"#,
        )
        .unwrap();

        let err = cmd_validate(Some(&config))
            .expect_err("an upstream naming this proxy's own listener is invalid");
        let message = format!("{err:#}");
        assert!(
            message.contains("loopy") && message.contains("3456"),
            "the error names the provider and the listener: {message}"
        );
        assert!(
            message.contains("forever"),
            "the error says what would happen: {message}"
        );
    }

    #[test]
    fn cmd_validate_rejects_cleartext_credentials_to_a_remote_host() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("providers")).unwrap();
        std::fs::write(
            dir.path().join("providers/leaky.toml"),
            r#"[provider]
name = "leaky"
api_key = "k"
auth_style = "bearer"

[provider.adapters.chat]
protocol = "openai_chat_completions"
endpoint = "http://api.example.com/v1/chat/completions"

[provider.routes]
chat_completions = "chat"
"#,
        )
        .unwrap();
        let config = dir.path().join("config.toml");
        std::fs::write(
            &config,
            r#"[server]
bind = "127.0.0.1:3456"
request_timeout = "300s"
log_level = "info"
hot_reload = false
server_name = "t"
"#,
        )
        .unwrap();

        let result = cmd_validate(Some(&config));
        let err = result.expect_err("cleartext credentials to a remote host are invalid");
        let message = format!("{err:#}");
        assert!(
            message.contains("leaky") && message.contains("api.example.com"),
            "the validate error names the provider and the host: {message}"
        );
        assert!(
            message.contains("cleartext"),
            "the validate error says what is wrong: {message}"
        );
    }

    #[test]
    fn cmd_validate_rejects_a_bare_v1_target_naming_no_provider_or_pool() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("config.toml");
        std::fs::write(
            &config,
            r#"[server]
bind = "127.0.0.1:3456"
request_timeout = "300s"
log_level = "info"
hot_reload = false
server_name = "t"

[server.bare_v1]
enabled = true
[server.bare_v1.models]
"claude-sonnet-4-6" = "ghost-pool"
"#,
        )
        .unwrap();

        let result = cmd_validate(Some(&config));
        let err = result.expect_err("a bare /v1 model mapping to an unknown target is invalid");
        let message = format!("{err:#}");
        assert!(
            message.contains("bare_v1") && message.contains("ghost-pool"),
            "the validate error names the section and the unknown target: {message}"
        );
    }

    #[test]
    fn cmd_validate_rejects_an_ollama_target_naming_no_provider_or_pool() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("config.toml");
        std::fs::write(
            &config,
            r#"[server]
bind = "127.0.0.1:3456"
request_timeout = "300s"
log_level = "info"
hot_reload = false
server_name = "t"

[server.ollama]
enabled = true
target = "ghost-pool"
"#,
        )
        .unwrap();

        let result = cmd_validate(Some(&config));
        let err = result.expect_err("an Ollama target naming no provider or pool is invalid");
        let message = format!("{err:#}");
        assert!(
            message.contains("server.ollama") && message.contains("ghost-pool"),
            "the validate error names the section and the unknown target: {message}"
        );

        std::fs::create_dir(dir.path().join("providers")).unwrap();
        std::fs::write(
            dir.path().join("providers/real.toml"),
            r#"[provider]
name = "real"
api_key = "k"
auth_style = "bearer"

[provider.adapters.chat]
protocol = "openai_chat_completions"
endpoint = "https://api.example.com/v1/chat/completions"

[provider.routes]
chat_completions = "chat"
"#,
        )
        .unwrap();
        std::fs::write(
            &config,
            r#"[server]
bind = "127.0.0.1:3456"
request_timeout = "300s"
log_level = "info"
hot_reload = false
server_name = "t"

[server.ollama]
enabled = true
target = "real"
"#,
        )
        .unwrap();
        cmd_validate(Some(&config)).expect("an Ollama target naming a loaded provider validates");
    }

    #[test]
    fn cmd_validate_rejects_a_pool_strategy_outside_the_allowed_names() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("providers")).unwrap();
        std::fs::write(
            dir.path().join("providers/alpha.toml"),
            r#"[provider]
name = "alpha"
api_key = "k"
auth_style = "bearer"

[provider.adapters.chat]
protocol = "openai_chat_completions"
endpoint = "https://api.example.com/v1/chat/completions"

[provider.routes]
chat_completions = "chat"
"#,
        )
        .unwrap();
        let pool = dir.path().join("providers/both.toml");
        let config = dir.path().join("config.toml");
        std::fs::write(
            &config,
            r#"[server]
bind = "127.0.0.1:3456"
request_timeout = "300s"
log_level = "info"
hot_reload = false
server_name = "t"
"#,
        )
        .unwrap();

        std::fs::write(
            &pool,
            r#"[pool]
name = "both"
members = ["alpha"]
strategy = "shuffled"
"#,
        )
        .unwrap();
        let err = cmd_validate(Some(&config))
            .expect_err("a strategy outside the allowed names is a configuration error");
        let message = format!("{err:#}");
        assert!(
            message.contains("shuffled")
                && ["ordered", "rotate", "weighted", "cheapest", "fastest"]
                    .iter()
                    .all(|name| message.contains(name)),
            "the validate error names what was written and what is allowed: {message}"
        );

        std::fs::write(
            &pool,
            r#"[pool]
name = "both"
members = ["alpha"]
strategy = "weighted"

[pool.weights]
alpha = 3
"#,
        )
        .unwrap();
        cmd_validate(Some(&config)).expect("a named strategy with member weights validates");
    }
}
