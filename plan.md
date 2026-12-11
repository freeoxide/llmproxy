# Remaining work

Open items left by the work merged in #10 and #9. Each statement was checked
against master at `d6b11e0` on 2026-12-11. The numbered plans are indexed in
`docs/README.md`, and the "Not verified" sections of
`docs/plan-13-ledger-and-guardrails.md` are not repeated here. `L1` to `L13`
are the labels the description of #9 uses for its bundles of work.

Each item names where the work is, what is missing, and what done looks like.

## 1. The CI run on the merge commit failed

`ci.yml` on `d6b11e0`,
[run 48609938079](https://github.com/freeoxide/llmproxy/actions/runs/48609938079),
failed in the job `features-off`, step `Test (workspace, default features)`:

    test hot_reload_signal::sighup_swaps_a_changed_providers_upstream ... FAILED
    panicked at apps/llm-proxy/tests/cli_serve.rs:596:17:
    server exited early: ExitStatus(unix_wait_status(256))

The other 11 jobs passed. The same tree passed the same job as a pull request
(run 48603434664), in the fork's run on the merge commit (48616286223) and
locally with all features, so the test fails from time to time.

- The test binds a port to find a free one, closes it, writes it into the
  config and starts the daemon on it. The daemon exits with status 1 when it
  cannot bind.
- The test sends the daemon's output to `/dev/null`, so the log does not say
  why it exited.
- `tls_listener::start` in the same file already handles this case. It keeps
  the daemon's output in a file, treats `Address already in use` as a taken
  port and starts again on a new one, up to five times.
- Two consecutive binds in one process were handed the same port once in
  20,000 tries here. A collision with another test's bind is rare, which fits
  a failure seen once. It is the likely cause, not a proven one.

Done when:

- `sighup_swaps_a_changed_providers_upstream` starts its daemon the way
  `tls_listener::start` does, with the output kept and a taken port retried.
- A start that fails reports the daemon's output.
- The failed job is re-run on upstream, which needs write access, or the next
  push to master makes the branch green.

## 2. Tests still to be written

### 2.1 Fix-brief items closed in code

The fix brief named a test for each item, and those tests are on master. What
is missing is a test for the change each closing commit made. The brief was
removed in `74e6476`; `git show 74e6476^:docs/fix-brief/` reads it.

- **10-1** (`26aba53`), a stream dropped at its terminal event. The upstream of
  `a_fully_consumed_stream_that_is_dropped_stays_completed`
  (`crates/llm-proxy-bridge/tests/surface.rs:1337`) sends nothing after
  `message_stop`. Missing: a stream dropped at `MessageStop` while a usage-only
  chunk still trails it. The test asserts that it settles as
  `response_completed` with that usage and no `ClientCancelled` row. Serve the
  canned `openai_chat_sse` body with the 250 ms gap that
  `crates/llm-proxy-bridge/tests/contract.rs` already uses, beside
  `spawn_canned`. Also missing:
  `a_stream_dropped_before_the_first_read_is_cancelled` reshaped with an empty
  head at commit, as `26aba53` describes.
- **02-11** (`72eb501`), `seed` read only where it maps for the client dialect.
  The tests in `crates/llm-proxy-adapters/src/gemini.rs` cover the Chat dialect.
  Missing: a Responses-dialect and an Anthropic-dialect request with `seed: 7`
  through `GeminiAdapter::encode_request`. A strict route rejects naming
  `seed`; a lossy route sends no seed.
- **02-14** (`b8b0c2c`), `thoughtSignature` on a streamed tool call. The decoder
  test, the non-streaming encode and the Anthropic stream encoder are tested.
  Missing in `crates/llm-proxy-protocol/src/client/gemini.rs`: a signed
  `ToolCallStart`, `ToolCallDelta`, `ToolCallStop` yields a `functionCall` part
  whose `thoughtSignature` is that signature, and an unsigned one leaves the
  key absent. `stream_text_and_tool_call_order` sends no tool call.
- **02-20** (`e2cc847`), a tool result sent to a Chat upstream.
  `encode_tool_result` sends a `ToolResult` inside a user turn on a strict
  route. No test in `crates/llm-proxy-adapters/src/openai_chat.rs` sends a
  `CoreRole::Tool` turn through `encode_request`, and that is the arm the
  commit changed. Missing: such a turn with a text-only `ToolResult`, on a
  strict and on a lossy route; a `tool` turn that mixes results with other
  blocks is rejected by name on a strict route and dropped with a warning on a
  lossy one; a turn with several results sends one `tool` message per result.
- **05-4** (`db622ce`), the spend of failed requests rebuilt after a restart.
  The seed from completed rows is tested by
  `load_toml_state_seeds_day_budgets_from_the_ledger_when_storage_is_set`.
  Missing: a ledger holding a failed row that carries usage and cost
  (`ResponseFailed::with_billed`); after a restart, admission answers 402 once
  that spend reaches the day budget.
- **05-7** (`f47eddc`), re-pricing a reservation on failover.
  `a_rekey_to_a_pricier_member_moves_the_shared_day_reservation` and
  `a_rekey_that_would_exceed_the_shared_budget_is_refused` exist. Missing in
  `crates/llm-proxy-store-redis/tests/replica_state.rs`: two concurrent rekeys
  of one caller to the pricier member, where exactly one is admitted and the
  counter's final value is not above the budget. Assert the final value, not
  that no trace exceeds the budget: a refused rekey's growth is visible until
  its `DECRBY`.
- **09-6** (`b5fc3bc`), what the semantic-cache key covers. The brief's four
  tests build `CoreRequest` values directly. Missing: one decoder-to-cache miss
  test per path, for an OpenAI Chat `input_audio` or `file` part, a Responses
  server tool, a Gemini server tool and a Gemini `thinkingBudget` of 0. Also
  missing: unit tests for `record_unmodeled_input`, `record_unconsumed_keys`,
  `record_unmodeled_tool_input`, `extras_digest` and the walk over
  `core.system`. No test references any of them.
- **R-21** (`064637f`), pool names held to 64 characters. Provider names are
  tested at 64 and 65 characters. Missing: a pool name of 65 characters is
  rejected by `validate_pool_config` and by `load_from_dir`, and one of 64 is
  accepted by the pool validator and by the engine's path validator.

### 2.2 Behaviour changed without a test

- `MessageRequest::system_text`
  (`crates/llm-proxy-protocol/src/anthropic.rs:62`) returns the raw JSON for
  an array holding a block that does not parse. Its three tests cover an
  absent system, a plain string and a parseable array.
- `env_interpolate` (`crates/llm-proxy-core/src/env_interpolate.rs`) skips a
  failed `${` candidate and resumes at the next `${`, as in `${${X}` and
  `a} ${X}`. None of its 17 tests covers that.
- `SqliteEventBus::close` recovers from a poisoned lock
  (`crates/llm-proxy-storage/src/sqlite.rs:863`). The path has no test.
- Postgres `soonest_reset`
  (`crates/llm-proxy-store-postgres/src/cooldowns.rs:237`) skips a member that
  has no cooldown row. Missing: an `#[ignore]`d case in
  `crates/llm-proxy-store-postgres/tests/replica_state.rs` where
  `soonest_reset(&[never_cooled, cooling], now)` returns the cooling member's
  remaining time.
- The admin `/usage/requests` route answers 400 to a non-integer `limit`.
  `crates/llm-proxy-admin/tests/admin_surface.rs` pins `limit=0` and
  `limit=1001` only.
- `source_guards_forbid_global_model_routing`
  (`crates/llm-proxy-server/src/routes/mod.rs:783`) covers all twelve route
  modules. No test shows that the guard fails on a module that breaks the rule.
- `EngineBuilder::build` returns a config source's error
  (`crates/llm-proxy-engine/src/traits.rs`). Both implementors in the tree,
  `StaticConfigSource` and `SwappingConfigSource`, are infallible, so nothing
  shows that a fallible source fails closed.
- The redaction scanner (`crates/llm-proxy-adapters/src/error.rs`) replaced
  fourteen regular expressions. Its matching was compared on a Python model,
  not by a Rust test that fails on a mismatch.

### 2.3 Tests that break a rule in AGENTS.md

AGENTS.md: "Tests must assert observable behaviour."

- `crates/llm-proxy-core/src/token/tiktoken.rs:255`,
  `catch_unwind_returns_fallback_on_panic_shape`, calls
  `std::panic::catch_unwind` on a closure of its own. It never calls the
  tokenizer or its fallback. Replace it with a test that makes the tokenizer
  fail and asserts the heuristic count.
- `crates/llm-proxy-adapters/src/sse.rs:629`,
  `sse_framer_default_cap_is_one_mebibyte`, asserts that a constant equals its
  literal.
- `crates/llm-proxy-core/src/token/counter.rs:460`,
  `counter_is_not_zero_sized`, asserts `size_of::<Counter>() > 0`.
- `apps/llm-proxy/tests/cli_init.rs:86`, `init_writes_files_to_tempdir`, writes
  the files itself and asserts that they exist. It never runs `init`. Replace
  it with a test that runs the binary and asserts what `init` wrote.

## 3. Checks that have not run

- **Two macOS Node jobs on the final tree.** `node --test (darwin-arm64)` and
  `clean install, no Rust toolchain (darwin-arm64)` were cancelled by GitHub
  for lack of a hosted runner at `fd10bb7`, whose tree is that of `d6b11e0`
  (upstream run 48601734645; the fork's dry run 48606703479, four times). They
  last passed at `716a1e6` (run 47468489801). To prove them, re-run them or
  dispatch `bindings-release.yml` with `dry_run=true` on the fork when macOS
  runners are free.
- **The npm dry-run publish** has not passed since `b56871e` on 5 December (run
  47465667273). It waits on the macOS Node jobs.
- **`release.yml`'s `host` and `announce` jobs** create the GitHub release and
  upload to it. They run only on a version tag, and the repository has no tag.
  `plan`, `build-local-artifacts` and `build-global-artifacts` ran once in a
  copy that could not publish (run 47816049001).
- **The real publish jobs** of `bindings-release.yml` to PyPI and npm have never
  run. Every run so far was a dry run.
- **The installer script** was parsed and never run. **The aarch64 musl daemon
  binary** was built and never run; only the x86_64 one was.
- **Nothing ran against a real vendor.** `live-external.yml` runs against
  reference implementations. It passed at `d6b11e0` (run 48634009209).
- **Tests without default features.** CI builds `llm-proxy-core` and
  `llm-proxy-server` without default features, and tests only `llm-proxy-sdk`
  that way. This command fails on master with 11 errors:

      cargo check -p llm-proxy-core --tests --no-default-features --locked

  The test module of `crates/llm-proxy-core/src/token/counter.rs` uses
  `tiktoken_rs` and `counter.cache` with no `tiktoken` gate. Done when that
  command passes and CI runs the tests of the core and the engine without
  default features.

## 4. Accepted, not implemented

- **Session pins do not survive a restart** (L8). Without a replica store the
  table lives in memory (the "Session pins" row of
  `docs/data-class-policy.md`). On the default single node a restart drops
  every pin, and each session is pinned again by the next response worth a
  pin. A persistent store would be new work.
- **A budget-window check costs six or seven Redis round trips** (L7): read the
  holds, check their leases, increment, expire, list the hold, and for a cost
  window read the spend. A pipeline or a server-side script would cut that.
  The in-repo test server runs only the cooldown script
  (`crates/llm-proxy-store-redis/src/test_server.rs`), so a new script needs
  that server extended first.
- **The input estimate has no public seam** (L3).
  `the_input_estimate_is_counted_once_per_request_however_many_members_are_candidates`
  proves one reservation per request. A recount on a later candidate whose
  value is thrown away would not be caught, because `Counter` is a concrete
  struct and `EngineBuilder::counter` takes no spy.
- **Redis increments before it expires.** The rpm, rpd and tpm counters in
  `admit_rate_windows` (`crates/llm-proxy-store-redis/src/lib.rs:1161`) and the
  day reservation in `admit_budget` (`lib.rs:1240`) run `INCR` and then
  `EXPIRE`, and return on a failed `EXPIRE` without undoing the increment. A
  new key then keeps its count with no TTL. The budget windows are sound here:
  `take_hold` (`lib.rs:1308`) undoes the increment.
- **A rekey's slot has no TTL.** `acquire_rekey_slots` (`lib.rs:925`) increments
  the member and model slot keys without `EXPIRE`, while `admit_caps`
  (`lib.rs:1439`) sets one hour on the same keys. A slot key first created by a
  rekey keeps a leaked remainder until an admission refreshes it.
- **A corrupt lease record stops the reaper.** `reap_expired` (`lib.rs:678`)
  returns the decode error and leaves the record in place, so every later pass
  that reaches it fails. Its doc comment says so. No test covers it.
- **A non-streaming response that a guard rejects is not charged.**
  `crates/llm-proxy-engine/src/lifecycle.rs:1891` returns the
  `transform_response` error without the usage and cost. The comment above it
  says it follows the `inspect_response` rule, and that rule returns them.
- **Losses at a crash** (`db622ce`). In-flight requests and rows not yet
  flushed are lost from the ledger, so the seed after a restart under-counts.
- **Warn-only drops on strict routes** (`e2cc847`). `redacted_thinking` and
  other non-text blocks in assistant, user and system turns are dropped with a
  warning (`warn_dropped`, `crates/llm-proxy-adapters/src/openai_chat.rs:1001`).
  This is outside the brief's four classes and needs a decision: reject by
  name, or exempt.
- **The SDK's `tiktoken` feature cannot switch the tokenizer off.**
  `llm-proxy-sdk` depends on `llm-proxy-engine` and `llm-proxy-server` with
  their default features, and both default to `tiktoken`.
  This command lists it:

      cargo tree -p llm-proxy-sdk --no-default-features -e normal --locked -i tiktoken-rs
- **Unknown keys inside typed wire structs** are invisible to the semantic-cache
  key (`b5fc3bc`): keys nested in OpenAI Chat message objects, Anthropic
  content blocks, and Responses and Gemini items are dropped before a decoder
  records them.

## 5. Decisions a maintainer should confirm

- **01-5, usage totals.** Responses and Gemini clients now see cache-creation
  tokens added to the prompt total, as Chat clients do. The brief's 08-5
  recommended leaving creation tokens out. Three pinned expectations changed:
  29 to 33 in two tests, 35 to 39 in the third.
- **Guard keys.** With guards configured, the cache, idempotency and
  single-flight keys are computed on the request as the guards left it. An
  entry stored under older rules is not replayed.
- **06-12.** `docs/completed/remodel-proxy.md` states that `dedup_window` was
  retired. The brief's grep check is void: the tree also matches in the name of
  an engine test (`crates/llm-proxy-engine/tests/cache_and_dedup.rs`) and in
  that sentence of `remodel-proxy.md`.
- **An empty test was deleted** (`716a1e6`) rather than kept. Section 2.3 lists
  four more of the same kind.
- **The README on guardrails.** The merge of #9 kept master's wording, that
  guardrails is a daemon feature.

## 6. First release

One-time setup, by someone with access:

- PyPI: a trusted publisher for the workflow `bindings-release.yml` and its
  `pypi` environment.
- npm: the `npm` environment with the repository secret `NPM_TOKEN`, and the
  `@freeoxide` scope.

Then:

- A `bindings-v*` tag publishes both bindings. A manual run is a dry run unless
  `dry_run` is false.
- After a publish, regenerate `bindings/node/package-lock.json` with
  `npm install --package-lock-only` and commit it. `npm ci` fails until then.
- A version tag runs `release.yml` to the end, including `host` and `announce`.
- The "not on its registry yet" sentences in the bindings READMEs become false
  at the first publish. They were true on 2026-12-11, when both package URLs
  answered 404.
- Release notes are needed and do not exist. They should name the public API
  change (module paths are private; code uses the crate root or the SDK's crate
  aliases, and `llm_proxy_sdk::prelude` is gone), the 64-character limit on
  pool names, and the usage totals of 01-5.

## 7. Continuous delivery

- Bump the actions still on Node.js 20: `actions/checkout@v4` (17 uses),
  `actions/setup-node@v4`, `actions/setup-python@v5`,
  `actions/upload-artifact@v4`, `actions/download-artifact@v4` and
  `mlugg/setup-zig@v2`. GitHub runs them on Node.js 24 today and warns on
  every run. `release.yml` is already on `checkout@v6`,
  `upload-artifact@v7` and `download-artifact@v8`.
- GitHub cancels a macOS job that no hosted runner picks up. A real release can
  be stopped the same way. The remedy is to re-run the failed jobs.

## 8. Housekeeping

- The fork's `feat/magpie-gap` branch is merged and can be deleted.
