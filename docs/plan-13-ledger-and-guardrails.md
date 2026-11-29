# 13. Ledger and guardrails

- **Status:** Open
- **Depends on:** 04, 05, 07
- **Audit rows:** None
- **Code-audit bugs:** None
- **Backlog:** None
- **Conflicts:** None

Each section below is one bundle of work under this plan.

## L4

Time to first token on usage rows, and the 1-hour share of cache writes.

### Scope

- `ResponseCompleted.ttft_ms` is the time in milliseconds from the request's
  start to its first core event that is not an error. A non-streaming answer
  records its whole latency, and so does a non-streaming served copy. A
  stream that was joined or replayed records when its first event was handed
  out. Token counting, the non-chat families and MCP tool calls record none,
  and a failed row has none.
- `Usage.cache_creation_1h_input_tokens` is the 1-hour part of
  `cache_creation_input_tokens`, read from the `cache_creation` object of an
  Anthropic response. It is set only for a positive count. The total is
  unchanged.
- `cache_creation_1h` under `[provider.pricing.<model>]` is the price of a
  1-hour cache write. Without it every cache write costs `cache_creation`.
  The models.dev sync writes none, because models.dev has no such price.
- The SQLite ledger gains two columns, `ttft_ms` and
  `cache_creation_1h_tokens`. A file written by an earlier build is upgraded
  by the next writer that opens it. Rows written before keep `NULL` in both.
- `/usage/requests` rows carry `ttft_ms` and `tokens.cache_creation_1h`.
  `/usage/summary` groups carry `tokens.cache_creation_1h`: the sum over the
  rows that reported it, and `null` for a group where none did. Served copies
  are left out of the sum. There is no summary figure for the ttft.
- An Anthropic client gets the `cache_creation` breakdown back, in a response
  and in the last `message_delta` of a stream.

### Done when

- A ledger written with the earlier schema opens. Its old row is readable
  with no ttft and no 1-hour count, and new rows record both
  (`opening_a_ledger_from_before_ttft_and_the_cache_split_keeps_its_rows_readable`,
  `reopening_a_current_ledger_leaves_its_schema_alone`). The summary sums the
  share over the rows that reported it, leaves a served copy's out, and
  answers `null` where none did
  (`the_summary_sums_the_1h_share_over_the_rows_that_reported_one`).
- A stream records when its first event arrived, also when the hold ran out
  before it, and a non-streaming answer, served copy or not, records its
  latency. A replayed stream records when its first event was handed out
  (`a_stream_records_when_its_first_event_arrived`,
  `a_stream_committed_in_silence_still_records_its_first_event`,
  `a_non_streaming_answer_records_its_latency_as_its_ttft`,
  `a_non_streaming_served_copy_shows_its_own_latency_as_its_ttft`,
  `a_replayed_stream_records_when_its_first_event_was_handed_out`).
- A report of 4 five-minute and 6 one-hour cache writes costs
  `4 x P5 + 6 x P1` with a 1-hour price and `10 x P5` without one. A report
  with no split costs `10 x P5` either way
  (`the_1h_share_of_cache_writes_costs_the_1h_price_and_the_rest_the_5m_one`,
  `cache_writes_cost_the_1h_price_only_where_it_is_quoted_and_reported`).
- The split reaches core usage from a response and from a stream, and from
  there an Anthropic client and the read API
  (`anthropic_cache_creation_split_maps_to_total`,
  `documented_message_delta_usage_and_stop_reason_survive`,
  `a_reported_cache_split_reaches_the_client_breakdown`,
  `an_anthropic_client_sees_the_cache_split_a_stream_reported`,
  `rows_carry_the_ttft_and_the_1h_cache_share_and_groups_sum_the_share`).
- A pricing table loads without the 1-hour price, and a negative or
  over-bound one is refused
  (`the_1h_cache_price_stays_unset_until_configured_and_is_checked_when_it_is`).

### Not verified

- Nothing ran against a live Anthropic endpoint. The split comes from
  fixtures shaped like the documented `cache_creation` object.
- No test opens a ledger with the new columns from a build that predates
  them.
- The full workspace test suite was not run as part of this section; the
  crates it changed were run on their own.

## L5

A read view for cooldowns: `GET /usage/cooldowns` lists every provider and
credential the cooldown store is resting, why, and when it recovers.

### Scope

- `CooldownReason` is `rate_limited`, `upstream_error` or `auth_rejected`,
  decided by the status of the failure that cooled the member: a 429 is
  rate-limited, a 401 or 403 is a rejected credential, anything else is an
  upstream error. There is no "spent" reason: a 429 that names a quota reset
  is rate-limited until that reset. The upstream's error text is not read.
- `Cooldowns::resting(now)` answers the store's resting entries in the order
  `until`, provider, credential. `reason` is `null` for a record a build that
  kept no reasons wrote, or one whose reason this build does not know. The
  method has no default, so a replica store cannot fall back to an empty
  list.
- `GET /usage/cooldowns` sits inside the `/usage` router, behind the admin
  token with the same `no-store` headers, and exists only when a store is
  attached. It answers `{"now_ms", "resting": [{"provider", "credential_id",
  "until_ms", "remaining_ms", "reason"}]}` in unix milliseconds, like the
  ledger routes. A provider's own cooldown carries `credential_id: null`.
  Both surfaces serve it: the read-only `/usage` API and the `admin-ui`
  surface's router.
- `AppState` holds the cooldown store and passes it to every engine it
  builds. A single node's cooldowns now survive a hot reload; before this
  section the rebuilt engine started with an empty store.
- The replica stores keep the reason: Redis in a sibling key with the same
  TTL as the reset, the two written in one transaction and the reset key
  keeping its bare unix-ms value; Postgres in a `reason` column the
  connect-time schema batch adds. A later reset replaces both, an equal or
  earlier one leaves the record as it is.

### Done when

- The store lists a cooling provider and a cooling credential with their
  reasons and instants, leaves out what never cooled and what has passed,
  and orders a tie by provider then credential
  (`resting_lists_what_is_cooling_and_leaves_out_what_never_cooled_or_has_passed`,
  `resting_breaks_a_tie_by_provider_then_credential`). A later reset takes
  its reason along; an earlier or equal one leaves the record
  (`a_later_reset_takes_its_reason_along_and_an_earlier_or_equal_one_leaves_the_record`).
- A 429 rests its member as rate-limited, a 500 as an upstream error, a 401
  rests the rejected key as auth-rejected while its member keeps serving,
  and a client's 400 rests nothing
  (`a_throttled_member_rests_as_rate_limited_and_a_faulty_one_as_an_upstream_error`,
  `a_rejected_key_rests_as_auth_rejected_while_its_member_keeps_serving`,
  `a_client_fault_rests_nothing`).
- The route answers a 30-second provider cooldown and a 10-second credential
  cooldown with their reasons and a `remaining_ms` inside (0, the cooldown's
  length), leaves out a provider that never cooled, answers 401 without the
  token and 404 with no store attached
  (`cooldowns_list_what_is_resting_with_its_reason_and_recovery`,
  `without_a_cooldown_store_attached_the_route_does_not_exist`), and leaves
  out a reset that has passed
  (`cooldowns_leave_out_a_reset_that_has_passed`). The `admin-ui` surface
  answers the same JSON
  (`usage_cooldowns_lists_what_the_store_is_resting`). Both mounts of the
  server read the state's store
  (`cooldowns_on_both_mounts_come_from_the_states_store`).
- A cooldown written before a reload is still honoured by the rebuilt engine
  (`a_rebuilt_engine_keeps_the_cooldowns_the_last_one_wrote`).
- One replica's cooldown is listed by another with its reason and reset; an
  earlier reset replaces neither the later one nor its reason, and a passed
  reset is not listed (`resting_cooldowns_cross_replicas_with_their_reason`).
  A record that kept no reason, or keeps one this build does not know, is
  listed without one, and clearing a member drops its reason with its reset
  (`a_cooldown_without_a_usable_reason_is_listed_without_one`). A connection
  dropped inside a write leaves neither the reset nor its reason behind
  (`a_cooldown_write_is_whole_or_nothing`). All three run against the
  in-repo Redis server.

### Not verified

- The Postgres statements (the `reason` column, the upsert and the `resting`
  query) were not run: the crate's tests need a live Postgres. The sibling
  test `resting_cooldowns_cross_replicas_with_their_reason` is `#[ignore]`d
  beside the existing one.
- In Redis, a provider whose cooldown was written by a build before this
  section is enforced but not listed, because its name is in no set the
  store can enumerate; it is listed again at its next cooldown.
- No test runs a mixed fleet. A replica of the previous build that extends
  a cooldown does not touch the reason key, so the reason listed stays the
  earlier one until that key expires.
- A store that fails while it is read answers an empty or partial list and
  logs a warning. `Cooldowns::resting` returns a plain list, so the route
  cannot tell an outage from a store with nothing resting.
- The full workspace test suite was not run as part of this section; the
  crates it changed were run on their own.
