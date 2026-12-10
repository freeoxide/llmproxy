# 13. Ollama server API

- **Status:** Completed (2026-11-28)
- **Depends on:** 04, 08
- **Audit rows:** None
- **Code-audit bugs:** None
- **Backlog:** 36
- **Conflicts:** None

Serve the Ollama server API at the root for a client that can be pointed only at
an Ollama server. The proxy already speaks Ollama under `/providers/{provider}/api`;
this plan adds the root routes behind one opt-in section.

## To do

1. **`[server.ollama]`.** One flag and one target (a provider or pool), off by default.
2. **Root routes.** `/api/version`, `/api/tags`, `/api/show`, `/api/chat` and
   `/api/generate`, through the same engine, admission and accounting as every other
   route.
3. **Codec.** The shapes a real Ollama client reads: full `/api/tags` entries,
   `/api/show`, tool-call ids, wrapped tools, streaming unless `stream` is `false`.

## Done

- `[server.ollama]` has `enabled` (default `false`) and `target`. With no section
  the five paths 404 and nothing reaches an upstream
  (`ollama_root_routes_404_while_the_section_is_off` in
  `crates/llm-proxy-server/tests/ollama_server.rs`). Enabled with no target the
  config does not load, and an unknown key under the section is refused
  (`an_enabled_ollama_section_needs_a_target`,
  `an_unknown_key_under_the_ollama_section_is_rejected` in
  `crates/llm-proxy-core/src/provider_config.rs`). A target naming no loaded provider
  or pool stops startup and fails `llm-proxy validate`, both naming `server.ollama`
  and the target (`load_toml_state_rejects_an_ollama_target_naming_nothing_loadable`,
  `cmd_validate_rejects_an_ollama_target_naming_no_provider_or_pool`). A changed
  section is restart-required (`a_changed_ollama_section_needs_a_restart`).
- The routes sit behind the client auth every other route asks for
  (`ollama_root_routes_ask_for_the_client_key_like_every_route`). `/api/version` and
  `/api/tags` use the `models` endpoint family; `/api/show`, `/api/chat` and
  `/api/generate` use `ollama`. A pool target lists every member's models
  (`ollama_root_routes_answer_from_a_pool_target`). They write the ledger rows every
  route writes: a completed chat under the target, a failed row for a refused
  request (`ollama_root_routes_write_the_ledger_rows_every_route_writes`). A reload
  that edits the section is refused as restart-required and leaves the engine in
  place (`an_ollama_section_edit_is_refused_as_restart_required` in
  `apps/llm-proxy/src/reload.rs`).
- `/api/version` answers `OLLAMA_API_VERSION` (`0.12.6`) as its one field
  (`ollama_root_version_answers_the_one_field_a_client_compares`). `/api/tags` lists
  `name` and `model` as the catalog id, a `digest` that is the same for the same id
  on every call, `size` 0, one constant `modified_at`, and `details` with empty
  format, parameter size and quantization
  (`ollama_root_tags_carry_what_a_client_requires`). `/api/show` reports
  `completion` and `tools`, and `model_info` carries the catalog's context window
  only when the catalog has one; an unlisted model is a 404 naming it as asked, a
  missing model or bad JSON a 400
  (`ollama_root_show_describes_a_listed_model_and_refuses_the_rest`). A model only a
  member's model alias reaches is shown without a window, as the chat routes take
  it (`ollama_root_show_and_chat_agree_on_what_an_alias_serves`).
- A model asked for as `name:latest` is served under its bare id when only that one
  is known (`ollama_root_chat_serves_an_untagged_model_asked_as_latest`). The
  rewrite reads the catalog; when that cannot be read the chat goes on and the
  name goes upstream as asked, with a logged warning
  (`ollama_root_chat_goes_on_when_the_catalog_cannot_be_read`).
- The codec emits each tool call's id, decodes the wrapped
  `{type: "function", function: {...}}` tool shape beside the flat one, and streams
  unless `stream` is `false` on both generation routes; another `stream` value is
  refused (`a_tool_call_keeps_its_core_id_on_both_paths`,
  `wrapped_and_flat_tools_decode_to_the_same_definition`,
  `a_request_streams_until_it_says_not_to` in
  `crates/llm-proxy-protocol/src/client/ollama.rs`, and
  `ollama_root_chat_serves_a_zed_request_and_keeps_tool_call_ids`,
  `ollama_chat_streams_unless_told_not_to_on_both_routes`). Over the bridge the
  caller picks the framing with the method it calls, so an Ollama body that does not
  say `stream` follows it
  (`an_ollama_request_that_does_not_say_stream_follows_the_method_called` in
  `crates/llm-proxy-bridge/tests/surface.rs`).
- A client field with no equivalent on the upstream is refused by name, as on every
  cross-format route. Zed always sends `keep_alive` and `options.num_ctx`, so it
  needs `lossy = true` on the target's chat adapter, which drops both, each with one
  logged warning naming the field and the route and no value
  (`ollama_root_chat_serves_a_zed_request_and_keeps_tool_call_ids`,
  `ollama_root_chat_names_zeds_unmappable_fields_on_a_strict_route`,
  `a_lossy_route_logs_what_it_dropped_by_name_and_route_only`). An `options` key the
  codec does not map (`OLLAMA_MAPPED_OPTION_KEYS`) is settled as `options.<key>`
  like a leftover top-level field. It used to be refused in the decode whatever the
  route, so a lossy route under `/providers/{provider}/api/chat` or `/api/generate`
  now answers 200 where it answered 400, and a strict route refuses as before
  (`unmapped_ollama_options_are_settled_like_leftover_fields` and
  `a_mapped_ollama_option_is_no_leftover_field` in
  `crates/llm-proxy-adapters/src/client_wire.rs`,
  `ollama_provider_routes_settle_an_unmapped_option_the_same_way`). The root route
  takes its strictness from the target's adapter.
- Not built: the warm-up answer for an empty request (`done_reason: load`), a
  `keep_alive` mapping, the `vision` and `thinking` capabilities (the catalog records
  no per-model ability), per-client `allow_models` on listings, and listing a model
  that only a model alias reaches (it is served and shown).

## Done when

- With the section absent, the five paths 404 and no upstream is called.
- With it on, the routes answer from the target's catalog and engine, behind the
  client auth.
- The codec's unit tests and `tests/ollama_server.rs` pass.
