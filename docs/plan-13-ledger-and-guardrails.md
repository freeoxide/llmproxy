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
