# Remaining work

Open items left by the work merged in #10 and #9 and still open after
`4de073c`, `9aabe9a` and `b03fba3` on `fix/plan-remaining-work`. The numbered
plans are indexed in `docs/README.md`, and the "Not verified" sections of
`docs/plan-13-ledger-and-guardrails.md` are not repeated here. `L1` to `L13`
are the labels the description of #9 uses for its bundles of work.

Each item names where the work is, what is missing, and what done looks like.

## 1. Checks that have not run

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

## 2. Accepted, not implemented

- **Session pins do not survive a restart** (L8). Without a replica store the
  table lives in memory (the "Session pins" row of
  `docs/data-class-policy.md`). On the default single node a restart drops
  every pin, and each session is pinned again by the next response worth a
  pin. A persistent store would be new work.
- **The input estimate has no public seam** (L3).
  `the_input_estimate_is_counted_once_per_request_however_many_members_are_candidates`
  proves one reservation per request. A recount on a later candidate whose
  value is thrown away would not be caught, because `Counter` is a concrete
  struct and `EngineBuilder::counter` takes no spy.
- **Losses at a crash** (`db622ce`). In-flight requests and rows not yet
  flushed are lost from the ledger, so the seed after a restart under-counts.
- **Warn-only drops on strict routes** (`e2cc847`). `redacted_thinking` and
  other non-text blocks in assistant, user and system turns are dropped with a
  warning (`warn_dropped`, `crates/llm-proxy-adapters/src/openai_chat.rs:1001`).
  This is outside the brief's four classes and needs a decision: reject by
  name, or exempt.
- **Unknown keys inside typed wire structs** are invisible to the semantic-cache
  key (`b5fc3bc`): keys nested in OpenAI Chat message objects, Anthropic
  content blocks, and Responses and Gemini items are dropped before a decoder
  records them.

## 3. Decisions a maintainer should confirm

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
- **An empty test was deleted** (`716a1e6`) rather than kept.
- **The README on guardrails.** The merge of #9 kept master's wording, that
  guardrails is a daemon feature.

## 4. First release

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

## 5. Continuous delivery

- `mlugg/setup-zig@v2` is still on Node.js 20. It has no upstream Node 24
  release as of v2.2.1. GitHub runs it on Node.js 24 today and warns on
  every run.
- GitHub cancels a macOS job that no hosted runner picks up. A real release can
  be stopped the same way. The remedy is to re-run the failed jobs.

## 6. Housekeeping

- The fork's `feat/magpie-gap` branch is merged and can be deleted.
