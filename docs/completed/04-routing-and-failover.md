# 04. Routing and failover

- **Status:** Completed (2026-11-05)
- **Depends on:** 03
- **Audit rows:** None
- **Code-audit bugs:** BUG-14
- **Backlog:** 1, 2, 8, 14, 17, 20, 31, 38
- **Conflicts:** 1, 3, 6, 8

Add pools, retries and failover on top of the routing decision in the
[project goal](../goal.md#routing).

## To do

1. **Attempt-level usage rows (conflict 8).** Add one row per upstream attempt,
   linked to its request. Failed attempts can still cost money.
2. **Error classification (backlog 1).** Sort transient from terminal errors in one
   place and honour `Retry-After`. Retries wrap the send itself, because 429s, 5xx
   responses and connect errors return before any stream exists.
3. **Retry ladder (backlog 1).** Add per-provider cooldowns and one deadline across
   all attempts.
4. **Pools (conflict 1).** Add config for named pools and serve them at
   `/providers/{pool}/v1/...`. Refuse a pool name that matches a provider name at
   config validation. Update the source-guard tests in
   `crates/llm-proxy-server/src/routes/messages.rs` to allow this path only.
5. **Credential pools (backlog 31).** Support several keys per provider, with
   selection and failure feedback in the attempt loop and a ledger column for the
   key used.
6. **Pre-output failover (backlog 2, conflict 3).** Each route gets a hold budget:
   buffer for up to N seconds, then commit and send heartbeats. Failover and status
   codes are possible only before the commit, and errors are in-band after it.
7. **Heartbeats and terminal usage (backlog 14).** Cover silence before the commit,
   and guarantee a terminal usage event on every stream. Heartbeats after the first
   event already exist.
8. **Timeouts (backlog 8, BUG-14).** Make connect, first-byte, idle and total
   timeouts configurable and validate them at config load. This replaces the fixed
   `DEFAULT_UPSTREAM_HEADERS_TIMEOUT`, and the total deadline is new.
9. **Health and quota (backlog 20).** Turn 429 and rate-limit headers into cooldowns
   based on real reset times, with an optional synthetic probe.
10. **Session affinity (backlog 17, conflict 6).** Record session ids on usage rows,
    and let routing take an affinity input. Failover strips state tied to one account
    or provider, such as signed thinking and file ids, or refuses the switch.
11. **Bare `/v1/*`.** Off by default. When enabled, it resolves a model name to a
    provider or pool and runs through the same engine.
12. **Retry signals (backlog 38).** After retries run out, send
    `x-should-retry: false` and a computed `Retry-After`.

## Done when

- `/providers/{provider}/v1/...` behaves exactly as before and never fails over.
- A pool request survives a 429, a 5xx and a connect error from its first member,
  and the ledger shows every attempt.
- A stream that fails before commit fails over, and one that fails after commit ends
  with an in-band error and a failed ledger row.
- With bare `/v1/*` left off, those routes return 404.

## Done

- `llm_proxy_engine::classify` is the one transient/terminal sort,
  with `Retry-After` parsing for both header spellings, Go-style durations
  and RFC 3339 reset timestamps — scoped by header name (`retry-after`, or
  names containing both `ratelimit` and `reset`), longest advertised reset
  wins; the ladder consumes it through `next_wait` for backoff
  decisions; cooldowns use the advised reset directly (`apply_cooldowns`).
- Pools are `[pool]` tables in per-file TOML under the providers directory
  (one `[pool]` per file, with `[pool.retry]`, `[pool.affinity]`,
  `[pool.health]` and `[pool.weights]` sub-tables, `PoolFile` in
  `provider_config.rs`) and serve `/providers/{pool}/v1/...`: config
  validation rejects a duplicate member, an empty member list, a pool
  name that is not a canonical provider name (1 to 64 bytes of
  `[a-z0-9_-]`, the same rule as provider names) and a weight that names
  a non-member, weighs 0 or is set without `strategy = "weighted"`
  (`validate_pool_config_against`), and a pool name colliding with a
  provider (`ProviderRegistry::validate_pools`), and every attempt of a
  pool's ladder writes its own `AttemptCompleted` row —
  `pool_survives_a_429…`,
  `pool_survives_a_5xx_from_its_first_member…`,
  `pool_survives_a_connect_error_from_its_first_member…` and
  `a_direct_provider_route_never_fails_over…`
  (`crates/llm-proxy-engine/tests/pools_and_failover.rs`) pin the done-when
  lines, over HTTP in `crates/llm-proxy-server/tests/routing_pools.rs`.
- One ladder deadline spans all attempts (`ladder_deadline`, the tighter of
  the route's `total_timeout` and `server.upstream_timeouts.total`;
  `the_ladder_deadline_spans_all_attempts`), with per-member attempts,
  backoff, and passive cooldowns on the `Cooldowns` trait — a 429 with a
  reset time cools the member until it
  (`a_429_cools_the_member_until_the_advertised_reset`,
  `an_anthropic_rfc3339_reset_header_sets_the_cooldown`)
  and the optional synthetic probe clears it on recovery
  (`the_health_probe_clears_a_members_cooldown_when_it_recovers`).
- A 429 whose body names a reset (`quota_reset`) cools the key, and the
  member while it has no other key, until that reset, capped at an hour; when
  a header's advice and the body's reset are both present, the longer wins.
  The ladder does not wait for that reset: the next member is tried at once
  (`a_body_named_reset_fails_over_at_once_and_cools_the_member_until_it`),
  the next key after the configured backoff
  (`a_body_named_reset_moves_to_the_next_key_without_waiting`,
  `a_stream_429_with_a_body_named_reset_moves_to_the_next_key`). A spent
  quota that refused the ladder's only call is not answered as a retried
  request: the client gets the upstream's 429 and the reset as
  `Retry-After`
  (`a_direct_route_with_a_body_named_reset_makes_one_call_and_advises_the_client`).
  A pool is answered as an exhausted ladder, `x-should-retry: false` with the
  reset as `Retry-After`
  (`a_pool_whose_members_are_all_spent_answers_as_an_exhausted_ladder`).
  Spent words with no time stay a plain transient 429
  (`spent_words_with_no_time_stay_a_plain_transient_429`).
- Credential pools rotate `api_keys` with failure feedback: a rejected key
  stays out of rotation while it cools and the used key id lands on the
  attempt and usage rows (`a_rejected_key_stays_out_of_rotation…`,
  `a_rejected_key_cools_the_key_not_the_member`).
- Pre-output failover is the hold budget: the buffer phase holds the
  response for the configured window (committing an empty head when it
  expires in silence; heartbeats start at the commit — with `hold = 0`
  (default) there is no response, hence no heartbeat, until the first
  event), fails over before the first byte, and after commit every
  failure is in-band with a terminal event and a failed row
  (`a_stream_that_fails_before_commit_fails_over`,
  `a_stream_that_fails_after_commit_ends_with_an_in_band_error…`,
  `the_hold_budget_commits_a_silent_stream_and_covers_the_gap`; the
  heartbeat wire frame and the no-hold-no-response rule are pinned over
  HTTP in `a_committed_silent_stream_emits_keepalive_comments` and
  `a_stream_with_no_hold_budget_sends_nothing_before_the_first_event`).
- Connect/first-byte/idle/total timeouts come from
  `server.upstream_timeouts`, validated at config load
  (`validate_upstream_timeouts`);
  `server.endpoint_families.<name>.request_timeout` bounds the whole
  request per family.
- Sticky pools pin a session (the `x-claude-code-session-id` header) to the
  member that served it, reordering the next ladder; the pin never applies
  to a direct route or a non-sticky pool, and the refuse policy holds the
  session on its pinned member even mid-cooldown
  (`sticky_affinity_pins_a_session_to_the_member_that_served_it`,
  `a_direct_route_does_not_pin_the_session`,
  `refuse_policy_holds_when_the_pinned_member_is_already_cooling`). A
  provider switch strips provider-bound state (`strip_provider_bound_state`):
  provider hints outside the kept allowlist, tool-call signatures, and
  thinking blocks from earlier assistant turns, and re-encodes from the
  stripped core instead of passing the raw body through. It refuses the
  switch when the request carries state no other provider can honour — a
  media block referencing a provider file, or signed thinking in an open
  tool loop (`failover_drops_earlier_turn_thinking_and_tool_signatures`,
  `failover_refuses_signed_thinking_in_an_open_tool_loop`,
  `failover_refuses_to_move_a_file_reference_between_members`,
  `a_request_with_nothing_to_strip_keeps_same_format_passthrough`).
- `sticky = true` alone pins on the first response, for as long as the
  table keeps the pin. `[pool.affinity]` has two settings that change
  when a pin starts and when it ends: `pin_after_cache_tokens` pins a
  session only once its response reports that many prompt cache tokens,
  read or written (plain input tokens never count), and `cold_after`
  lapses a pin that long after its member last served the session
  (`a_session_is_pinned_only_once_its_cache_is_worth_it`,
  `a_cache_write_counts_towards_the_threshold`,
  `a_pin_lapses_when_the_session_goes_cold`). A request records its pin
  from its response's usage; a stream records at commit from its head's
  usage and again at its end from its final usage, on a clean end and on a
  failed one that reported usage, and each record replaces the last, so a
  session that fails over follows the member that now holds its cache
  (`a_stream_pins_with_the_usage_its_head_reported`,
  `a_stream_pins_with_the_usage_its_final_frame_reported`,
  `a_stream_that_fails_after_reporting_usage_still_pins_with_it`), all in
  `crates/llm-proxy-engine/tests/pools_and_failover.rs`. A pool with
  `on_conflict = "refuse"` cannot carry either setting, and zero is
  refused for both
  (`refuse_with_a_threshold_or_a_cold_window_is_a_config_error`,
  `a_zero_threshold_or_a_zero_cold_window_is_rejected`). Pins sit behind
  the `Affinity` trait: the server's state holds the table, so an engine
  rebuilt at a hot reload keeps them
  (`an_engine_rebuilt_by_the_state_keeps_the_sessions_pinned`), and the
  replica stores keep them across a restart
  (`a_pin_recorded_by_one_replica_holds_on_another_and_is_kept_for_a_day`
  in `crates/llm-proxy-store-redis/tests/replica_state.rs`). Without a
  replica store the table lives in memory, so on the default single node
  a restart drops every pin; after one, each session is pinned again by
  the same rule once a response is worth a new pin.
- A pool's `strategy` picks the member a request starts on: `ordered` (the
  default: the failover order), `rotate` (each request starts one healthy
  member further along), `weighted` (smooth weighted round robin by each
  member's `weights` entry; a member without one weighs 1), `cheapest` (the
  member whose price makes the request cost least) or `fastest` (the member
  that reached its first event soonest lately). A pool file without the
  setting parses as ordered
  (`a_pool_file_without_strategy_parses_as_ordered`), and a name outside
  those five is a configuration error
  (`an_unknown_strategy_is_rejected_with_the_allowed_names`,
  `cmd_validate_rejects_a_pool_strategy_outside_the_allowed_names`), in
  `crates/llm-proxy-core/src/provider_config.rs` and
  `apps/llm-proxy/src/commands/validate.rs`.
- `cheapest` prices each healthy member at its `[provider.pricing]` for the
  model the request encodes for on it: the input price times the engine's
  estimated input tokens, plus the output price times the request's
  `max_tokens`, or 1024 when it sets none. Cache prices are left out. The
  cheapest starts, ties keep the configured order, and members with no price
  for the model follow the priced ones. With none priced the configured
  order stands (`cheapest_sends_the_request_to_the_lowest_priced_member`
  in `crates/llm-proxy-engine/tests/pools_and_failover.rs`, and
  `cheapest_starts_on_the_member_the_request_costs_least`,
  `the_input_and_the_output_price_both_count`,
  `a_request_without_max_tokens_is_priced_at_a_short_answer` and
  `costs_that_are_equal_on_paper_tie_and_keep_the_configured_order` on the
  ordering itself in `crates/llm-proxy-engine/src/ordering.rs`). The token
  estimate is counted once per request, before the order, and admission
  reserves against the same count.
- `fastest` ranks the healthy members by a decayed mean of how long their
  streams took from the attempt's start to the first event. A sample's
  weight halves every 20 minutes, and the history weighs at most sixteen
  samples. Only a stream measures a member: a request that is not a stream
  measures nothing, and so does a stream committed on an empty head, after
  the hold budget ran out in silence. A member with no sample in the last
  hour is unmeasured and follows the measured ones in configured order, and
  with nothing measured the configured order stands, so a pool that sees no
  streaming traffic behaves as `ordered`
  (`fastest_without_streamed_requests_keeps_the_configured_order` and
  `a_stream_committed_in_silence_measures_nothing` in
  `crates/llm-proxy-engine/tests/pools_and_failover.rs`). One request in
  five that finds some members measured and others not starts on the member
  gone longest without a sample, so a faster member is found and a slow one
  is asked again once its sample is stale
  (`fastest_prefers_the_member_that_answers_first` in the same file, and
  `fastest_starts_on_the_member_that_answered_soonest_lately`,
  `a_member_silent_for_an_hour_is_unmeasured` and
  `fastest_measures_an_unmeasured_member_one_request_in_five` on the ordering
  itself in `crates/llm-proxy-engine/src/ordering.rs`). The samples live in
  the engine and start afresh at a reload or a restart.
- A pinned session stays on its member under `cheapest` and `fastest`, and a
  pinned request is never one of `fastest`'s probes
  (`a_pinned_session_stays_on_its_member_under_cheapest_and_fastest` in
  `crates/llm-proxy-engine/tests/pools_and_failover.rs`, and
  `a_pinned_member_goes_first_under_cheapest_and_fastest` and
  `a_pinned_request_is_no_probe` in `ordering.rs`).
- Members still cooling down are left out under every strategy while
  another can serve, and failover walks the rest
  (`a_cooling_member_is_skipped_under_every_strategy`,
  `failover_works_under_every_strategy`). Under `weighted` the members left
  share the requests by their own weights, and the one that cooled takes its
  share when it is back (`weighted_keeps_to_the_weights_while_a_member_cools`).
  Under `rotate` a sticky pool's pinned session stays on its member, in a
  request and in a stream, under strip and under refuse, and its requests
  take no turn (`a_pinned_session_stays_on_its_member_under_rotate`,
  `a_pinned_session_stays_on_its_member_in_a_stream_under_rotate`). Under
  `weighted` a pinned request pays the round, and its order is the pinned
  member, then the round's pick, then the rest as configured, so a failover
  under strip from the pinned member goes to the pick
  (`a_pinned_session_on_a_weighted_pool_fails_over_to_the_rounds_pick`, and
  `a_pinned_member_pays_the_round_under_weighted` and
  `a_pinned_member_goes_first_and_the_weighted_pick_follows_it` on the
  ordering itself in `crates/llm-proxy-engine/src/ordering.rs`). A pin does
  not reach a pool that is not sticky
  (`a_pin_does_not_reach_a_rotate_pool_that_is_not_sticky`). The turn and
  the running weights live in the engine and start afresh at a reload. One
  request sweeps health once (`a_request_sweeps_health_once_per_member`), a
  stream takes one turn like a request
  (`a_stream_takes_the_pools_turn_like_any_other_request`), a request or a
  stream answered without an upstream call of its own (a cache hit, an
  idempotent replay or a single-flight join) takes no turn
  (`a_served_copy_takes_no_turn_from_the_pool`), and the reservation is
  made against the member that serves
  (`a_pools_reservation_is_made_on_the_member_its_strategy_picks` and
  `a_pools_stream_reservation_is_made…` in
  `crates/llm-proxy-engine/tests/admission_budgets.rs`). The spread is
  `rotate_spreads_requests_evenly_over_healthy_members` (30 of 90 per member
  of three) and `weighted_follows_the_member_weights` (30 and 10 at 3:1),
  all in `crates/llm-proxy-engine/tests/pools_and_failover.rs`, and
  `a_rotate_pool_takes_its_turns_over_http` in `routing_pools.rs`.
- Bare `/v1/*` is off by default and 404s while off
  (`bare_v1_routes_return_404_when_left_off`); enabled it resolves a model
  to a provider or pool and runs the same failover
  (`bare_v1_resolves_a_model_to_a_provider_when_enabled`, `…_to_a_pool…`).
- Retry exhaustion answers with the status policy's `x-should-retry: false`
  plus a computed `Retry-After` (`llm_proxy_engine::STATUS_POLICY`, asserted
  on the HTTP surface in `routing_pools.rs`).
