# 15. Bare model listing and Responses

- **Status:** Completed (2026-11-29)
- **Depends on:** 04, 08
- **Audit rows:** None
- **Code-audit bugs:** None
- **Backlog:** None
- **Conflicts:** None

Finish the bare `/v1/*` opt-in of plan 04 step 11 with two more routes: `GET /v1/models`
and `POST /v1/responses`. A client pointed at the proxy's root, with no provider segment in
its URLs, can list models and speak Responses beside the Messages and Chat Completions
requests the opt-in already serves. Nothing in `[server.bare_v1]` changes: both routes read
the `models` map and `default_target` as they are.

## To do

1. **`GET /v1/models`.** The models the map and the default target reach, each card naming
   the target a request for it goes to.
2. **`POST /v1/responses`.** The Responses dialect, resolved like the two older bare routes.

## Done

Tests are in `crates/llm-proxy-server/tests/routing_pools.rs`.

- With `[server.bare_v1]` off, `GET /v1/models` and `POST /v1/responses` answer 404 with the
  two older routes (`bare_v1_routes_return_404_when_left_off`). On, each goes through the
  client auth, limits and ledger of its provider-scoped route, with the limits of its own
  family: `models` (`bare_v1_models_takes_its_timeout_from_the_models_family`) and
  `responses` (`bare_v1_responses_takes_its_limits_from_the_responses_family`).
- `GET /v1/models` lists one card per `models` entry, by model name, `owned_by` the provider
  or pool the entry names. The card carries that target's catalog entry when the catalog
  lists the model; otherwise it carries only the id and the owner. The default target's
  catalog follows, without the mapped names
  (`bare_v1_models_lists_each_mapped_model_under_its_target`,
  `bare_v1_models_lists_mapped_models_by_name`,
  `bare_v1_models_lets_a_mapped_name_win_over_the_default_targets_same_id`).
- Every listed id, sent to `POST /v1/messages`, reaches the target its card names (the same
  tests). A mapped model whose target is no longer configured is left out with a warning, and
  so is the same id in the default target's catalog, because a request for it answers 404
  (`bare_v1_models_leaves_out_a_mapped_model_whose_target_is_gone`).
- A pool target lists each member's catalog in turn, an id two members list once, as
  `/providers/{pool}/v1/models` does
  (`bare_v1_models_lists_a_pool_targets_catalog_once_under_the_pool`). `?refresh=live`
  refreshes a target's discovery as on that route
  (`bare_v1_models_refresh_live_reads_a_targets_discovery`).
- `POST /v1/responses` resolves the body's model like the older bare routes, then runs the
  provider-scoped Responses handler: a mapped model reaches its target translated, a pool
  target fails over inside the pool, and an unmapped model with no default target is a 404
  in the Responses error shape, with no upstream call
  (`bare_v1_responses_runs_a_mapped_model_through_its_target`,
  `bare_v1_responses_fails_over_inside_a_pool_target`).
- Errors. A wrong method on `/v1/responses`, and any error the `/v1/models` handler raises,
  answer in the OpenAI shape, with no Anthropic `type` field
  (`bare_v1_responses_refuses_other_methods_in_the_responses_error_shape`,
  `bare_v1_models_handler_errors_are_openai_shaped`). A `/v1/models` refusal raised outside
  the handler (client auth, a limit, a wrong method) keeps the Anthropic shape every
  `/v1/models` path has; fix-brief item R-2 is to decide it.
- Ledger. A target whose catalog cannot be read fails the listing with a 500, and the
  `ResponseFailed` row names that target
  (`bare_v1_models_fails_when_a_targets_catalog_cannot_be_read`). `/v1/responses` writes
  what the provider-scoped route writes and uses the response cache the same way. A listing
  is never cached.
