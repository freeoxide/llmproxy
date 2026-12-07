# @freeoxide/llm-proxy (Node)

Node bindings for the llm-proxy engine: translation between wire dialects,
request execution through the full pipeline, streaming events with
cancellation, and configuration from code. The native module wraps the
shared bridge crate (`crates/llm-proxy-bridge`) and adds no logic of its own.

The package name is scoped because the unscoped `llm-proxy` name on npm
belongs to an unrelated package.

## Install

No version of `@freeoxide/llm-proxy` is on npm yet:
`.github/workflows/bindings-release.yml` publishes it when a `bindings-v*`
tag is pushed (a manual run publishes only with `dry_run` turned off), so
`npm install @freeoxide/llm-proxy` cannot resolve until then.

The `versions` job of `.github/workflows/bindings-release.yml` runs before
anything is built and requires the `optionalDependencies` pins in
`package.json` to equal the release version and the pinned names to be
exactly the platform packages under `npm/`. After each publish, `npm install
--package-lock-only` is run in this directory and the regenerated
`package-lock.json` is committed. The reason: once the
`@freeoxide/llm-proxy-<platform>` packages are on npm, `npm ci` here exits 1
until the lockfile lists them at their published versions (`Missing: ... from
lock file` while they are absent from it), and passes while they are still
unpublished. The `npm ci` steps that depend on it are the "Install pinned
dependencies" steps in the build and test jobs of
`.github/workflows/node-binaries.yml` and in the `publish-npm` job of
`.github/workflows/bindings-release.yml`.

Once it is published, the install needs no Rust toolchain, because the
package ships a prebuilt binary per platform:

```
npm install @freeoxide/llm-proxy
```

Until then, build the package from a checkout, which needs the Rust
toolchain:

```
cd bindings/node
npm install
npm run build
```

`npm run build` leaves `llm-proxy.<platform>.node` and the generated
`binding.js`/`binding.d.ts` next to `index.js`, so requiring the
`bindings/node` directory works in place of requiring the package. Every
`node-binaries` run also attaches the loader and each platform binary as
its `node-loader` and `node-binary-*` artifacts; copied into
`bindings/node`, they work the same way without a build. To install into
another project, pack the main package and the platform package holding
the binary into tarballs and install both, as the clean-install job of
`.github/workflows/node-binaries.yml` does.

The main package ships the loader (`binding.js`/`binding.d.ts`) and declares
one optional dependency per supported platform
(`@freeoxide/llm-proxy-<platform>`, listed in `package.json`); npm installs
only the one matching the running platform, and the loader requires from it
when no binary sits next to the package. Every platform binary is built in
CI by `.github/workflows/node-binaries.yml` (darwin x64/arm64, Linux
x64/arm64-gnu, Linux x64-musl, Windows x64/arm64-msvc), after a
`cargo metadata --locked` check that fails the build when the binding's
`Cargo.lock` is out of date with its `Cargo.toml`; the native Linux,
Windows and macOS legs run the contract suite against the built binaries,
and a final clean-install job removes every Rust toolchain from the runner,
packs the main package and its platform package and installs both from
local tarballs with no compiler on PATH.

The package requires Node >= 18 (`engines` in `package.json`; the suite
runs on `node --test`, which needs 18).

## Use

```js
const { Proxy, ProxyError } = require('@freeoxide/llm-proxy');

const proxy = new Proxy({
  providers: [
    {
      name: 'acme',
      api_key: 'sk-...',
      auth_style: 'bearer',
      adapters: {
        messages: {
          protocol: 'anthropic_messages',
          endpoint: 'https://api.example.com/v1/messages',
        },
      },
      routes: { messages: 'messages' },
      model_aliases: { 'claude-sonnet-4-5': 'claude-sonnet-4-5-20250929' },
    },
  ],
  record_usage: true,
});

const reply = await proxy.execute('acme', 'anthropic_messages', requestBody);

const stream = await proxy.executeStream('acme', 'anthropic_messages', streamBody);
for await (const event of stream) {
  // event objects; break or cancel to stop upstream
}
await stream.cancel();

const translated = proxy.translateRequest(body, 'anthropic_messages', 'openai_chat_completions');
```

Dialect names: `anthropic_messages`, `openai_chat_completions`,
`openai_responses`, `gemini_generate_content`, `ollama_chat`,
`ollama_generate`. Provider protocols: `anthropic_messages`,
`openai_chat_completions`, `openai_responses`, `gemini_generate_content`.

Failures throw `ProxyError` with `kind`, `status`, `message`,
`retryAfterSeconds` and `shouldRetry`.

recorded usage rows are kept in memory for the life of the process; drain
with `usageEvents()` periodically, or leave `record_usage` off in
long-running services.

## Build and test

```
npm install
npm run build
npm test
```

The test suite replays the plan-02 contract fixtures from
`bindings/shared/cases.json` and compares against the snapshots the Rust
bridge test generates: the same fixtures must give the same results in Rust
and Node.
