# 14. Native passthrough

- **Status:** Completed (2026-11-28)
- **Depends on:** 09
- **Audit rows:** None
- **Code-audit bugs:** None
- **Backlog:** None
- **Conflicts:** None

Reach a provider's own API through the proxy, for a feature no modelled route
carries. A provider opts in by mapping the `native` route kind to an adapter whose
`endpoint` is a base URL.

## To do

1. **`[provider.routes] native`.** Opt-in per provider; a provider that does not map
   it answers 404.
2. **`/providers/{provider}/native/{path}`.** On the endpoint families' spine: client
   auth, admission, the ledger, `[provider.egress]` and the one status policy.
3. **The slot.** Status codes, ledger, cache keys and prompt bytes, declared under
   Done.

## Done

Tests are in `crates/llm-proxy-server/tests/endpoint_family_handlers.rs` unless
named otherwise.

- `[provider.routes] native` names an adapter, and that adapter's `endpoint` is the
  base URL. `GET`, `POST`, `PUT`, `PATCH` and `DELETE` under
  `/providers/{provider}/native/` go to the base with the path after `native/`, the
  client's query and the body byte for byte, signed with the provider's key (the
  client's own on a `passthrough_auth` provider). No alias applies and no `model`
  field is rewritten (`native_forwards_the_path_query_and_body_to_the_base_with_the_providers_key`).
- The upstream receives the adapter's static headers, the `forward_inbound_headers`
  names and the client's `Content-Type`. A client's credential, cookie, `Origin` and
  request id never go upstream, including when a registry built in code lists one of
  them in `forward_inbound_headers`
  (`native_forwards_only_the_allowlisted_inbound_headers`).
- A path is one or more segments of `[A-Za-z0-9._~-]` with no `.` or `..` segment and
  no empty one. Anything else is a 400 in the OpenAI error shape, leaves no upstream
  call and writes a request row and a failure row
  (`native_paths_that_could_leave_the_base_are_refused`). A path is read after
  percent-decoding, so `%2F` is a separator like `/`.
- A provider that does not map `native`, and a name that is no provider, answer 404
  on each of the five methods with no upstream call
  (`a_provider_that_does_not_map_native_answers_404_on_every_method`).
- Status codes. A success keeps the upstream's status, `Content-Type` and
  `Content-Disposition`; a bodiless answer with no `Content-Type` carries none. A
  failure follows the one status policy: `400`, `413` and `429` pass through without
  the upstream's text, the rest collapse to `502`, and an upstream `404` is a `404`
  (`native_upstream_failures_follow_the_one_client_status_policy`,
  `a_native_answer_keeps_the_upstreams_status_and_content_type`).
- Ledger. `RequestReceived`, then `ResponseCompleted` or `ResponseFailed`, with
  `route_kind` and `client_protocol` set to `native` and the body's top-level
  `model` as the requested model
  (`a_native_call_writes_the_ledger_rows_with_the_bodys_model`). Usage is read only
  from a top-level `usage` object in a JSON answer; any other answer settles synthetic
  zero and uncharged (`a_native_answer_reports_only_a_top_level_usage_object` in
  `crates/llm-proxy-server/src/routes/families.rs`).
- Admission. The body's `model` is the request's model, so a key with
  `allow_models` is held to it and a request naming none is refused (403)
  (`native_admission_holds_a_key_to_the_model_the_body_names`). A budget estimates
  and settles at that name's price, not the alias target's, and a budgeted key's call
  that names no priced model cannot be estimated and is refused (402)
  (`a_budgeted_key_pays_the_native_answers_usage_at_the_requested_names_price`).
- Cache keys. Never cached: the route does not enter the chat pipeline.
- Prompt bytes. Verbatim. No aliasing, guards, response masking or prompt-cache
  hygiene.
- Limits. `[server.endpoint_families.native]` sets the body limit and timeout;
  the defaults are the server's. The limit layer and the method fallback answer in
  the OpenAI error shape (`native_layer_refusals_use_the_openai_error_shape`).
- The route is mounted by the `endpoint-families` feature. A provider that maps
  `native` refuses to start in a build without it, naming the feature
  (`native_routes_need_the_endpoint_families_feature` in `apps/llm-proxy/src/state.rs`).
- Startup, reload, `validate` and `doctor` warn once per provider that maps `native`,
  naming the provider and the base without its query
  (`a_native_route_is_warned_about_by_provider_and_base_without_its_query`).
- The provider key appears in no response, event or log line of an exchange whose
  vendor masks the key in its refusal text
  (`a_native_exchange_leaks_neither_key_nor_body` in
  `crates/llm-proxy-server/tests/secret_abuse.rs`). A vendor that echoes the key
  verbatim in an error body is a different case, listed under Not built.
- `llm-proxy validate` lists `native` among a provider's routes
  (`validate_lists_every_configured_route_kind` in
  `apps/llm-proxy/src/commands/validate.rs`).

## Not built

- A method or path allowlist. The provider's key reaches every path under the base,
  account management included where the vendor serves it there; that is what the
  startup warning names.
- Paths with a colon, so Gemini-style `:generateContent` paths are not reachable.
- Streaming. The whole answer is read before any of it is sent, and its size is
  bounded by the family timeout alone.
- A refusal of model-restricted keys as a class. `allow_models` is checked against
  the body's `model`, which holds nothing on an endpoint that ignores that field.
- A check at load that `native` names an existing adapter. As for the other families,
  a dangling name answers 500 per request.
- A redirect that stays on the provider's origin is followed, so the path can leave
  the base on that host.
- A check that a top-level `usage` is this call's and not a lifecycle aggregate. On a
  path that returns one, retrieving a batch for instance, it is charged to the caller.
- Masking the provider's key where a vendor echoes it verbatim in an error body. The
  sanitizer masks key-shaped tokens only, so such a key reaches the `upstream error
  mapped for the client` warning on every route, this one included.

## Done when

- With `native` unmapped, the route answers 404 on every method and calls no upstream.
- With it mapped, a request reaches the base with the provider's key, behind client
  auth and admission, and leaves its ledger rows.
- The tests named above pass.
