# llm-proxy

A provider-scoped LLM proxy with OpenAI Chat Completions and Anthropic
Messages client endpoints, normalized protocol translation, streaming, model
catalogs, and optional live model discovery.

## Layout

~~~
apps/llm-proxy                 daemon and CLI (binary: llm-proxy)
crates/llm-proxy-core          config, routing, registry, metrics
crates/llm-proxy-protocol      OpenAI / Claude / Gemini wire types
crates/llm-proxy-adapters      provider codecs (no I/O)
crates/llm-proxy-transport     HTTP egress, credentials, discovery
crates/llm-proxy-engine        request lifecycle (no HTTP) + traits
crates/llm-proxy-bridge        JSON surface the Python/Node bindings wrap
crates/llm-proxy-storage       usage ledger
crates/llm-proxy-api           admin /usage API: queries; the reported-usage ingest, on the admin listener only
crates/llm-proxy-server        axum routes and error mapping
crates/llm-proxy-sdk           facade crate (published as llm-proxy-sdk)

# Optional crates (plan 09) — not in the default build; enable one with the
# daemon feature named under it (cargo build -p llm-proxy-app --features <feature>):
crates/llm-proxy-store-redis       [replica] shared limits/budgets in Redis
                                   daemon feature: store-redis
crates/llm-proxy-store-postgres    [replica] shared limits/budgets in Postgres
                                   daemon feature: store-postgres
crates/llm-proxy-admin             admin surface: keys, usage, config, UI, MCP tools
                                   daemon feature: admin-ui
crates/llm-proxy-semantic-cache    [server.semantic_cache]
                                   daemon feature: semantic-cache
crates/llm-proxy-guardrails        [server.guardrails]; embedders wire
                                   guards through EngineBuilder::guard
                                   daemon feature: guardrails
crates/llm-proxy-mcp               MCP gateway ([mcp], own tokens)
                                   daemon feature: mcp-gateway

# Language bindings (plan 10) — standalone workspaces packaged for PyPI/npm:
bindings/python                 llm-proxy wheel (pyo3 + maturin)
bindings/node                   @freeoxide/llm-proxy (napi-rs)
bindings/shared                 binding contract cases and snapshots
~~~

A bare `cargo build` compiles none of them (they sit outside
`default-members`); `cargo build --workspace` builds everything.

The non-chat endpoint families (embeddings, rerank, audio, images, files
and batches) are a daemon feature too: build with
`--features endpoint-families` and map them in `[provider.routes]`
(`embeddings`, `rerank`, `audio_transcriptions`, `audio_speech`,
`images_generations`, `files`, `batches`). A provider that routes a
family in a build without the feature refuses to start.

The same feature carries the `native` route: a provider whose
`[provider.routes]` maps `native` to an adapter has every request under
`/providers/{provider}/native/` forwarded to that adapter's `endpoint`, a
base URL, with the provider's credential. The whole answer is read before
any of it is sent, so a streamed answer arrives in one piece.

The pattern guardrails are a daemon feature as well: build with
`--features guardrails` and write `[server.guardrails]`, whose rules deny,
warn or mask text in a chat request. Configured rules refuse to start in a
build without the feature. A mask rule refuses streamed requests, since a
match can straddle two chunks. `config.toml.example` has the section.

Live integration suites for the replica stores, the MCP gateway and the
endpoint families ship `#[ignore]`d so the default test run needs no
servers; set `LLM_PROXY_TEST_REDIS`, `LLM_PROXY_TEST_POSTGRES`,
`LLM_PROXY_TEST_MCP_UPSTREAM` (plus `LLM_PROXY_TEST_MCP_CLIENT` to also
drive the gateway from the official MCP Inspector CLI) or the
`LLM_PROXY_TEST_*_URL` variables listed in
`crates/llm-proxy-server/tests/live_families.rs`, and run the matching
crate's tests with `-- --ignored`.

## Build

~~~
cargo build --release
~~~

Listener TLS is not in that build: `cargo build --release --features tls`
serves `[server.tls]` on every socket the daemon binds.

## Run

~~~
./target/release/llm-proxy validate --config ./config.toml
./target/release/llm-proxy serve --config ./config.toml
~~~

Every API request names its provider in the path:

~~~text
POST /providers/{provider}/v1/chat/completions
POST /providers/{provider}/v1/messages
POST /providers/{provider}/v1/messages/count_tokens
GET  /providers/{provider}/v1/models
~~~

See `config.toml.example` and the files under `providers/` for configuration
examples.

See the [documentation index](docs/README.md) for the project goal, plans,
protocol design and research.

## Admin surface

Keys, config view, UI and MCP tools are served only on the dedicated admin
listener; `admin_on_main_listener = true` exposes the read-only usage API only.

## References

These shaped the layout and scope:

- LeenHawk/gproxy
- modpotatodotdev/LLMG
- x5iu/openproxy
- habibi-dev/rust-llm-proxy
