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
  Both surfaces serve it: the `/usage` API and the `admin-ui`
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

## L6

Reported usage: `POST /usage/requests` puts calls an app made straight to
a vendor into the ledger, beside the proxy's own rows and marked reported.

### Scope

- `POST /usage/requests` sits on the dedicated admin listener behind the
  admin token, in every build: the api crate's router there without
  `admin-ui`, the admin surface's with it. The main listener serves the
  `/usage` queries only, under `admin_on_main_listener`; so that posture
  with no `admin_bind`, which has no dedicated socket, has no ingest. The
  route takes one
  JSON object, `{"records": [...]}`, of 1 to 500 records in a body of at
  most 1 MiB, and answers 200 with `{"results": [...]}`: one entry per
  record, in order. A new id answers `{"request_id", "status": "stored"}`.
  An id the ledger holds answers `"duplicate"` (a reported row) or
  `"conflict"` (a row the proxy wrote), with that row as `existing`.
- A record carries `request_id` (1 to 128 printable ASCII characters,
  without spaces), `provider` and `model` (1 to 256 characters, without
  control characters), optional `model_upstream` and `caller` (up to 128),
  `streaming`, `received_at` and `completed_at` (RFC 3339, not before 1970,
  at most five minutes ahead of the proxy's clock, the completion not
  before the receipt), `tokens` (`input_tokens` and `output_tokens`
  required; `reasoning_tokens`, `cache_read_tokens`,
  `cache_creation_tokens` and `cache_creation_1h_tokens` optional; each an
  integer up to 2147483647) and an optional `cost`, whose parts are decimal
  strings and whose `total` is required and must equal their sum at six
  decimal places. A cost part is at most 41 bytes and below a trillion:
  `Decimal`'s parser recurses once per byte, so an unbounded cost would
  take the stack down with it, and a trillion keeps a summary's sum of rows
  far from what a `Decimal` overflows at. A key that the post, a record,
  `tokens` or `cost` does not take refuses the post, and so does a value of
  the wrong type. A name is
  taken as sent within its bound. What keeps content out is that every other
  field is a number, a time or a bounded label, and that anything else is
  refused.
- One bad record refuses the whole post with 400. The message names the
  record's position and its field and is built from fixed phrases: no byte
  of the body reaches the answer, a log line or the ledger file. 415 for a
  Content-Type that is not JSON, 413 over 1 MiB, 401 without the token.
- The write is one immediate transaction with an `INSERT ... ON
  CONFLICT(request_id) DO NOTHING` per record, so two posts of one new id
  store it once and the later answers `duplicate`. A row that already holds
  an id is never overwritten, and a reported row is never changed.
- The proxy owns its request ids, and its own row wins on one, whole. Before
  the proxy writes a receipt, a completion or a failure for an id, a
  reported row holding it is removed, the event is written as before, and
  once the write has committed the writer logs one warning that names the
  id and says a report was displaced, and nothing else from the row. A
  reported caller label or time of receipt never ends up on a row the
  default views and the budget windows count. `upsert_response_completed`
  also stamps `source = 'observed'`, for a row a build before the column
  wrote.
- The mirror case, at the ingest: a record whose id belongs to a row the
  proxy wrote answers `conflict`, the per-row status the batch already has,
  with that row as `existing`; it is not a replay, nothing is written to
  the row, and the other records of the batch are stored. The insert keeps
  `ON CONFLICT DO NOTHING`, so a report never displaces an observed row.
- Under `[storage] max_rows`, reported rows are pruned first, the oldest of
  them, and the proxy's own only once they are gone. The cap still holds at
  `max_rows`, and a volume of reported usage cannot evict the rows a budget
  window is rebuilt from. Age pruning takes rows of either source.
- The `requests` table gains `source` (`reported` or `observed`; NULL on a
  row from before the column, or one the proxy has only received or failed,
  which reads as observed). A reported row has `route_kind` `reported`, no
  digest, protocol, provenance or credential, `cache_hit` 0, and a latency
  taken from its timestamps.
- Reported rows reach the ledger and nothing else: no admission, budget
  window, cooldown, response cache, single-flight or replica stream.
  `/usage/requests` and `/usage/summary` list observed rows unless asked
  for `?source=reported` or `?source=all`, and every `/usage/requests` row
  carries `source`. `/usage/keys` takes no parameter and lists the proxy's
  callers: a reported caller is a label an app chose, not a key. The
  `admin-ui` surface's `/usage/requests` and `/usage/summary` take the same
  `source`, and `/usage/requests` on both surfaces takes the same
  `cursor`/`since`/`until` paging with the same validation. The MCP tool
  `usage_summary` has no argument for it and stays observed-only.
- The two routers are two constructors at each level, each reachable once:
  `UsageApi::read_only_router` and `UsageApi::router_with_ingest` in the api
  crate, and `read_only_admin_router` and `admin_router_with_ingest` in the
  server crate, which replace `UsageApi::router` and `admin_router`. The
  main listener takes the read-only pair, the dedicated admin listener the
  other. One ingest handler serves both surfaces' routes.
- A ledger is opened read-write by more than the event bus now. Switching a
  file into WAL mode starts with a RESERVED lock, which SQLite takes
  without the busy timeout, so `open_connection` reads the mode first and
  retries the switch for up to the timeout. Before this, writers that
  opened one new file together failed with `database is locked`: 41 runs
  in 150.
- No MCP tool posts reported usage.

### Done when

- Two new records are stored as reported rows with every field they sent
  and nothing else; a replay answers `duplicate` with the stored row and
  adds no row; the same id twice in one batch answers `stored` then
  `duplicate`; an id the proxy wrote, or has only received, answers
  `conflict` and its row is unchanged
  (`a_batch_is_stored_as_reported_rows_that_carry_nothing_but_their_fields`,
  `a_replay_answers_duplicate_with_the_stored_row_and_adds_no_row`,
  `the_same_id_twice_in_one_batch_is_stored_then_a_duplicate`,
  `an_id_the_proxy_wrote_answers_conflict_and_leaves_its_row_alone`).
- Eight posts of the same two new ids at once store each once
  (`posts_of_one_new_id_at_the_same_time_store_it_once`), and a writer
  opening a new ledger while another holds a write transaction on it waits
  instead of failing
  (`a_writer_waits_for_the_reserved_lock_a_new_ledger_is_held_with`).
- The proxy's own request takes a reported row back whole, on every one of
  the three paths: each test writes the same proxy events over a report and
  onto a ledger that never held one, and the two rows served are equal
  column for column, so no caller, route, streaming flag, time or usage of
  the report is left (`a_reported_row_gives_way_as_soon_as_the_proxy_receives_the_id`
  for the receipt, `the_proxys_own_request_takes_its_row_back_from_a_report_all_of_it`
  for the completion, `a_terminal_event_written_before_any_receipt_takes_its_row_back_too`
  for a failure and for a completion written with no receipt). The
  displacement is logged once, by the id, with nothing else from the report
  (`a_displaced_report_is_logged_once_by_its_id_and_nothing_else`), and
  the writer is told which id gave way only when a report did
  (`claiming_an_id_names_it_only_when_a_report_gave_way`).
- A post for an id the proxy wrote answers `conflict` with the observed
  row, the observed rows are served afterwards exactly as before, and the
  new record beside it in the batch is stored
  (`an_id_the_proxy_wrote_answers_conflict_and_leaves_its_row_alone`).
  A ledger from before `source` is upgraded by the first post, and its old
  rows read as observed
  (`the_first_reported_post_upgrades_a_ledger_from_before_the_source_column`).
- Reported rows are left out of the default listing, the default summary,
  `/usage/keys` and the budget-window rebuild, and listed by
  `source=reported` and `source=all`
  (`reported_rows_stay_out_of_the_default_views_and_the_budget_rebuild`,
  `a_reported_call_is_stored_and_the_default_views_answer_as_they_did`,
  `the_summary_takes_a_source_and_a_replay_answers_duplicate`, which posts
  rows inside the default window before it reads the default summary).
- Every refusal names the record and its field and repeats nothing from the
  body: an unknown key at each of the four levels, a missing field, a count
  that is not a whole number or is too large, a cost that is not a decimal
  string or does not add up, a cost 200,000 zeros long, a cost part of a
  trillion or more, a timestamp before 1970, ahead of the clock or before
  its receipt, and the body itself
  (`a_bad_record_is_refused_by_its_position_and_field_and_takes_the_post_with_it`,
  `counts_and_costs_are_refused_by_their_field`,
  `the_body_itself_is_refused_by_a_fixed_message`). A cost part just under
  a trillion is stored and sums
  (`a_cost_part_is_taken_up_to_a_trillion_and_no_digit_further`). The other
  bounds are inclusive and a field left out is stored empty
  (`the_bounds_are_inclusive_and_what_an_app_leaves_out_is_stored_empty`).
- Under the row cap, twenty reported rows newer than five of the proxy's go
  and the five stay, with every token a window is rebuilt from
  (`the_row_cap_takes_reported_rows_before_the_proxys_own`). The cap still
  holds when the reported rows alone exceed it, and the proxy's oldest go
  only once the reported rows are gone
  (`the_row_cap_still_holds_when_reported_rows_alone_exceed_it`,
  `the_row_cap_falls_back_to_the_proxys_oldest_only_after_the_reported_rows`).
- Over HTTP: 401 without and with a wrong token; 415, 413 and 400 before
  anything is parsed or written; one bad record, a 200,000-zero cost among
  them, stores nothing from its post; two posts of one id answer one
  `stored` and one `duplicate`
  (`a_post_that_is_not_json_or_too_big_is_refused_before_it_is_read`,
  `one_bad_record_refuses_the_whole_post_and_nothing_is_stored`,
  `two_posts_of_one_new_id_at_the_same_time_store_it_once`,
  `drive_all_outcomes` in `tests/secret_abuse.rs`). A post with a prompt,
  `messages`, a key of its own, or content where a count or a timestamp
  belongs is refused, and the content is in neither the ledger file nor the
  tracing output
  (`a_post_leaves_nothing_a_record_may_not_hold_in_the_ledger_the_answer_or_the_log`).
- The `admin-ui` surface answers the same JSON, its summary takes `source`
  as the `/usage` API's does, and its MCP tool lists the proxy's rows only
  (`usage_ingest_stores_a_reported_call_and_lists_it_only_when_asked`,
  `usage_ingest_refuses_what_the_usage_api_refuses`,
  `usage_summary_takes_a_source_and_by_default_leaves_reported_rows_out`).
  A post on the admin listener reaches the ledger both mounts read; the
  main-listener mount answers the post with 405 and writes nothing
  (`a_reported_call_posted_on_the_admin_listener_reaches_the_ledger_both_mounts_read`,
  `the_main_listener_serves_the_usage_queries_and_refuses_the_post`,
  `the_read_only_router_serves_the_queries_and_refuses_the_post`), the admin
  listener stores a post once, refuses one without the token, and rejects an
  invalid or an oversized one
  (`the_dedicated_admin_listener_takes_the_post`); with the flag off,
  `/usage` is not served on the main listener, the post included
  (`main_listener_has_no_usage_surface_by_default`); and in the `admin-ui`
  build the daemon's own admin-listener router does the same
  (`commands::serve::tests::admin_listener::the_admin_listener_takes_the_post_and_the_main_listener_does_not`
  in `apps/llm-proxy`).

### Not verified

- `deny_unknown_fields` is not what refuses an unknown key. serde's own
  error text quotes the key and the value it failed on, so the record is
  read field by field from parsed JSON instead, and every message is one of
  a fixed set. The guarantee is the same; the mechanism is not the one the
  bundle named.
- The bundle asked that `insert_request_received` be left as it is, with
  the completion upsert turning a reported row observed. That left the
  report's caller label, time of receipt, route and streaming flag on a row
  the default views then counted. The proxy's ids are
  `req-{unix seconds}-{counter}`, so an app can report one the proxy will
  use later; a report is removed, not merged, when the proxy's own request
  takes its id. The run owner ratified that on review. The takeover tests
  go through the event bus and the log test through the real writer; none
  drives it through a running server.
- The ingest takes the one `[auth.admin]` token. On the `admin-ui` surface
  and over MCP, the same token lists, creates and revokes client keys, so
  every app that reports usage holds that credential. A token scoped to
  reporting would close that; none is built.
- The cost bound of a trillion is a judgement: no call costs it, and
  nothing in the ledger or the vendors' price tables asks for more.
- The busy timeout is set before the journal mode is read. That changes
  nothing today, because SQLite invokes the busy timeout for a shared lock
  and rusqlite sets one of five seconds on every open. The lock that needed
  the retry is the RESERVED one, which the remaining test pins.
- The api crate gained no dependency: the record is read in the storage
  crate, which had `serde_json` as a dev-dependency and now takes it
  through its `sqlite` feature. The `admin` crate gained `tempfile` as a
  dev-dependency for its test. `Cargo.lock` changed by that one line.
- `UsageApi::router` and `admin_router` no longer exist: an embedder names
  the router it mounts, read-only or with the ingest.
- Run for this section: `cargo fmt --all -- --check`,
  `cargo clippy --workspace --all-targets --all-features -- -D warnings`,
  `cargo shear`, and the tests of the storage, api, admin, server, app, sdk
  and bridge crates. The full workspace suite was not run as part of this
  section; the run's own checks run it.

## L12

Guardrails wired into the daemon: `[server.guardrails]` builds pattern
rules that deny, warn or mask, and a mask can leave a digest placeholder
that keeps provider prompt caches hitting.

### Scope

- The section sits under `[server]`, off by default: no rules, fail policy
  `closed`. `[[server.guardrails.rules]]` carries `pattern`, `action`
  (`deny`, `warn` or `mask`), `reason` and `placeholder`. At most 64 rules.
- `deny` refuses the request with its `reason`, which it requires. `warn`
  logs its label (the `reason`, or else the rule's position) and the
  number of matches, never the matched text, and changes nothing. Streams
  pass under both.
- `mask` replaces each match. `placeholder` is taken literally. Without it
  the match becomes `[REDACTED:<16 lowercase hex digits>]`, the first 8
  bytes of HMAC-SHA256 under the key in `key_file`. No rule name goes into
  the hash, so one value has one placeholder under every rule, and no
  value is kept anywhere, so nothing can turn a placeholder back.
- `key_file` holds 32 bytes and is created with mode 0600 (a missing parent
  with 0700) when the file is missing. A new key is written beside the
  file and linked into place, so the file only ever exists whole and a key
  already there is never replaced, whoever else is creating it at the same
  time. A file of any other length is an error and is left as it is,
  because a new key would change every placeholder. One that group or
  others can read is used, with a warning naming it. In the daemon a
  relative path is taken from the config file's directory. A server state
  keeps the key it first read from a path for the life of the process.
- `fail_policy` is `closed` or `open`, for a guard whose own machinery
  fails.
- Config load refuses a pattern that is empty, that matches the empty
  text or that does not compile, a deny rule without a reason, a digest
  mask rule without `key_file`, an empty `key_file`, a `placeholder` on a
  rule that is not `mask`, more than 64 rules, and a placeholder that any
  pattern of the section matches, since each pass would mask the
  placeholder again.
- The server crate's `guardrails` feature builds the guards, one per rule
  in the order listed; the daemon and the SDK forward it. A mask rule is a
  masking guard on both sides. Deny and warn rules are deny-only guards on
  the request side. The engine runs the guards in order, each inspecting
  the request as the guards before it left it and then rewriting it,
  before any replay, cache lookup, single-flight join or reservation. A
  rule therefore judges what the earlier rules left, and a cache hit never
  answers what a rule refuses. A refused request still goes through
  admission, so it counts toward the caller's windows: it reserves once and
  settles as failed, charging nothing. When admission refuses it as well
  (the allowlist, the context-window preflight, a rate limit or a budget),
  that refusal is the answer instead of the rule's.
  With the feature off, configured rules refuse to start.
  With rules configured the daemon builds its engine at startup, so a key
  file that cannot serve stops startup naming the file.
- A rule reads text blocks, the text inside tool results included, and
  nothing else: thinking blocks, tool-call input, images, documents and
  opaque blocks pass unread. The engine now compares the whole request,
  not only its top-level text blocks, to tell whether a guard rewrote it.
  A match inside a tool result therefore forces the core re-encode, and
  the same-format passthrough cannot carry it upstream. The comparison
  runs only when some guard can rewrite (`Guard::may_transform_request`);
  a deny-only guardrail says it cannot.
- Guards run in the chat lifecycle only. The non-chat endpoint families,
  the native route and `count_tokens` are not guarded.
- Streaming is unchanged: any mask rule refuses every streamed request
  with the existing message. No cross-chunk masking is built and no
  response is ever unmasked.
- An edit of the section needs a restart, like any other `[server]` field.

### Done

- Dependencies, checked on crates.io on 2026-11-30: `hmac` 0.12.1
  (released 2022-02-17, RustCrypto, not yanked), `sha2` 0.10.9
  (2025-04-30, not yanked; the line the server crate already uses) and
  `getrandom` 0.4 (the lockfile holds 0.4.2; 0.4.3 is the newest). The
  first cut used `hmac` 0.13.0 with `sha2` 0.11.1. Review found that
  `sha2` 0.11.1 declares `rust-version` 1.88, above the workspace's 1.85,
  so the crate took the 0.10 line, which declares none. `Cargo.lock`
  gained the `hmac` 0.12.1 entry and edges. `secrecy` moved from a
  dev-dependency of the guardrails crate to a dependency. The default
  build graph gained nothing.
- Plan 09's line that the guardrails crate never becomes a daemon
  dependency no longer holds. The crate sits behind a feature, and the
  default build still compiles none of it. The plan 09 record in
  `docs/completed/09-optional-crates.md` is left as it was written.

### Done when

- The same value gives the same placeholder across requests and rules,
  another value and another key file give other placeholders, and the text
  around a match stands
  (`a_value_keeps_one_digest_placeholder_across_rules_and_takes_another_under_another_key`).
- A missing key file is created with mode 0600 (its parent with 0700),
  holds 32 bytes and reads back as the same key. A file of 0, 5 or 33 bytes
  is an error naming the file and its length, and is left as it was
  (`a_missing_key_file_is_created_private_and_reads_back_as_the_same_key`,
  `a_key_file_of_the_wrong_length_is_an_error_and_is_left_as_it_is`).
  `Debug` of a key prints none of it
  (`digest::tests::debug_names_the_key_without_printing_it`). Four starters
  racing on one missing key file all end with the same whole key and leave
  no staged file behind, over 200 rounds
  (`starts_that_race_on_a_missing_key_file_all_end_with_one_whole_key`); a
  creator that finds a key already in place reads that one back
  (`digest::tests::a_creator_that_finds_a_key_already_there_reads_it_back`).
  An existing key file open to group or others is used with a warning
  naming it (`a_key_file_open_to_others_is_used_with_a_warning_naming_it`).
  A relative `key_file` is taken from the config file's directory
  (`a_relative_key_file_is_taken_from_the_config_directory`; the daemon
  tests name their key by a relative path).
- A fixed placeholder is taken literally: pattern `(sk-)([a-z]+)` with `$1`
  leaves `$1` (`a_fixed_placeholder_is_taken_literally`).
- A warn rule changes nothing, lets a stream pass, and logs one warning
  per matching text block that names the rule and the number of matches
  and never the matched text. A clean request logs nothing
  (`a_warn_rule_passes_the_text_and_the_stream_and_logs_the_rule_not_the_match`).
- Rules read the text inside a tool result, and masking changes text
  blocks and nothing else
  (`a_rule_reads_the_text_inside_a_tool_result`,
  `masking_changes_text_blocks_and_leaves_every_other_block_alone`). A
  request whose only match sits inside a tool result reaches a same-format
  upstream masked
  (`a_match_inside_a_tool_result_reaches_a_same_format_upstream_masked`).
- Guards run in the order they were given, each over what the earlier
  ones left: a deny guard before a masking guard refuses the text, and
  behind it the text is already a placeholder
  (`guards_run_in_order_over_what_the_earlier_ones_left`, and through
  configuration `rules_run_in_the_order_the_file_lists_them`).
- A cache never answers what a guard refuses. With the semantic cache on, a
  near-duplicate of a cached prompt that a deny guard refuses is refused,
  counts as no hit, and the upstream count stands
  (`a_request_a_pre_call_guard_refuses_is_never_answered_from_the_cache`).
  With a cache that answers every lookup, a refused request is never
  looked up and records a failed row
  (`a_cache_hit_never_answers_what_a_pre_call_guard_refuses`). A refused
  request reserves once, settles as failed with nothing charged and records
  its failed row (`the_engine_drives_admission_reserve_then_settle`,
  `a_guard_refused_stream_reserves_then_refunds`). One that is over budget
  as well gets the budget's 402 on both paths
  (`a_forbidden_request_over_budget_is_refused_by_admission_not_by_the_guard`).
- The section is off and closed by default, and parses every action
  (`guardrails_are_off_by_default_closed_and_parse_a_section`). Each
  refusal names its field
  (`a_rule_that_cannot_serve_is_refused_naming_its_field`,
  `an_unknown_guardrails_value_is_refused_naming_it`,
  `a_placeholder_that_a_pattern_matches_again_is_refused_naming_both_rules`,
  `sixty_four_guard_rules_load_and_sixty_five_are_refused`).
- The server builds no guard from an absent section, keeps the key it read
  first, and fails a build on a wrong-length key file or a digest rule
  with no key file, or a deny rule with no reason
  (`an_empty_section_builds_no_guard`,
  `a_key_file_replaced_or_removed_after_the_first_build_changes_no_placeholder`,
  `a_key_file_of_the_wrong_length_fails_the_build_naming_it`,
  `a_digest_rule_with_no_key_file_fails_the_build`,
  `a_deny_rule_with_no_reason_fails_the_build`, under
  `state::tests::guard_rules`).
- In the daemon, rules refuse to start without the feature, in the build
  that lacks it (`guard_rules_need_the_guardrails_feature`). With the
  feature, and under `state::guardrails_daemon_tests`: with no section a
  stream is served and a matching prompt reaches the upstream as it was
  (`with_no_section_nothing_is_guarded`); a mask rule masks the request and
  the answer and refuses a stream with the chunk message, which never
  reaches the upstream
  (`a_mask_rule_masks_a_plain_request_and_refuses_a_stream`); a deny rule
  refuses with its reason and lets a clean request, a clean stream and the
  answer through (`a_deny_rule_refuses_the_request_with_its_reason`); a
  warn rule passes both directions unchanged
  (`a_warn_rule_lets_the_request_through_unchanged`); a digest rule creates
  its key at startup and two identical requests leave as identical bytes
  (`a_digest_mask_rule_creates_its_key_at_startup_and_masks_stably`); and a
  key file of the wrong length stops startup naming it
  (`a_key_file_that_cannot_serve_stops_startup_naming_it`).
- A reload that edits the section is refused as restart-required and names
  `server.guardrails`, and one that leaves it alone keeps the placeholders
  (`a_guardrails_section_edit_is_refused_as_restart_required`,
  `a_reload_that_leaves_the_guardrails_section_alone_keeps_its_placeholders`).
- The crate's two stream-refusal tests are unchanged and pass
  (`a_masking_guard_rejects_streaming_requests_instead_of_masking_unsafely`,
  `the_engine_refuses_a_streaming_request_under_a_masking_guard`).
- 36 mutation probes, each restored and compared with its backup: 35 were
  killed by a test that ran and failed. One survived as an equivalent
  mutant: the scope given to a deny rule cannot be observed, because its
  guard never judges responses. The six added after review put the
  inspection back behind the cache lookup, run every rewrite before any
  inspection, write the key in place, drop the mode warning, ignore the
  config directory, and let a masking guard say it cannot rewrite. The
  skip of the before-and-after rendering has no test: it changes no
  behaviour, only cost.

### Not verified

- The two fail policies cannot be told apart through the daemon. A pattern
  rule never fails at request time, so neither policy is ever exercised;
  the crate's own test covers the wrapper.
- The placeholder check at config load tries a digest placeholder's shape
  (sixteen `0`s, then sixteen `f`s, inside the brackets), since the key
  may not exist yet. A pattern that matches only particular hex values
  escapes it.
- A secret inside a thinking block, a tool call's input, an image, a
  document or an opaque block is neither seen nor masked.
- A masked request is re-encoded from the core, so provider-specific
  unknown fields on it do not pass through. That is plan 09's trade-off.
- When some guard can rewrite, the engine renders the request twice to
  detect it. The cost was not measured.
- Through configuration a warn rule is always deny-only, so it logs once
  per matching block. An embedder that puts a warn rule in a masking guard
  gets the warning in both passes.
- The `hmac` 0.12 and `sha2` 0.10 lines get patch releases only; 0.13 and
  0.11 are the current ones. On rustc 1.85.0, in a scratch crate, `sha2`
  0.11 with `hmac` 0.13 is refused (`sha2` 0.11 requires rustc 1.88,
  `ctutils` 1.87) and `sha2` 0.10 with `hmac` 0.12 builds. Inside the
  workspace cargo still refuses this crate's locked graph on 1.85.0, for
  eight packages this section did not add (`icu_*` 2.2.0 and
  `idna_adapter` 1.2.2 need 1.86), and none of `sha2`, `hmac`, `digest`
  or `ctutils` is among them. The crate checks on 1.88.0. The code base
  already needs 1.88 (let chains, for instance
  `crates/llm-proxy-adapters/src/anthropic.rs` line 231), so the declared
  1.85 floor holds for this crate's own dependencies and for nothing else.
  That was found and not changed.
- Mode 0600 for the key file and 0700 for its parent are unix only. On
  another platform the file gets the system's default permissions. Only
  Linux ran here.
- An existing parent directory keeps its mode, and a key file open to
  group or others is warned about, not refused. A key file under a
  directory others can write to can be swapped by them.
- An embedder that gives the state no config directory gets a relative
  `key_file` from the working directory, and may create a new key there.
- Installing the key needs a file system with hard links. On one without
  them, creating a key fails with that error naming the file; a key file
  created by other means is read. A creator that dies leaves only its
  staged file, `<key file>.<16 hex digits>.tmp`, which nothing cleans up.
- A streaming joiner is refused by the guard itself before it joins its
  leader, and records its own failed row; it used to receive the leader's
  refusal through the shared lead.
- The order the guards run in is this section's, not master's fix brief
  03-3 (`6fa53c3`): there every guard inspected the client's own request
  before any rewrite, and a cache hit or a joined flight neither ran the
  rewrites nor keyed on their result. Here a rule listed after a masking
  rule reads the placeholder, the cache and the single-flight key the
  request as the guards left it, and a cache hit runs the guards. The
  merge kept this order without recording a decision between the two.
- `llm-proxy validate` and `doctor` do not check the section's feature gate
  or its key file, as they do not for `[server.tls]`.
- The placeholder design follows `tag` and `loadKey` in magpie's
  `internal/redact/redact.go`: a keyed, truncated, stateless HMAC under an
  install key that is loaded once. The Rust is original and differs in
  form (hex, not base32), in hashing the value alone rather than a kind
  and the value, in insisting on exactly 32 bytes, and in keeping no
  value, so nothing can unmask.
- Run on the final bytes: `cargo fmt --all -- --check` exit 0;
  `cargo clippy --workspace --all-targets --all-features --locked -- -D
  warnings` exit 0; `cargo build --locked` exit 0; `cargo shear` no
  issues; the default build's graph lists no optional crate and no `hmac`.
  Per-crate tests with `--locked`: core 265, engine 266, guardrails 23,
  semantic cache 13, sdk and bridge 25 (all features) and 6 (sdk without
  default features), app 172 (default features) and 202 (all features),
  server 458 with the 7 live-suite ignores that predate this section. In a
  row: the guardrails crate 25 runs, the semantic cache suite 25, the
  engine's cache tests 15, and the daemon's guard and reload tests 25 with
  the feature and 10 without. `llm-proxy validate` accepts the example's
  section. Every probe ran on these bytes, with the tree's checksum
  compared after each. The full workspace suite was not run as part of
  this section; the run's own checks run it.
