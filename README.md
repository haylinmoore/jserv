## ttoef2

A lightweight JavaScript HTTP runtime powered by V8 (via deno_core). Runs `serve()` handlers with support for multi-host routing, KV storage, WebSockets, and multi-isolate worker pools.

### Quick Start

Requires [Nix](https://nixos.org/) (provides Rust toolchain via `shell.nix`).

```bash
nix-shell --run "cargo build"
```

#### Single script

```bash
cargo run -p ttoef-http -- js/examples/hello.js
```

```js
// hello.js
export function serve(request) {
  const url = new URL(request.url);
  return new Response("Hello from " + url.pathname);
}
```

#### Config-based routing

```bash
cargo run -p ttoef-http -- js/examples/config.toml
```

A TOML config maps hosts/paths to scripts and declares KV namespaces:

```toml
listen = "127.0.0.1:3000"

[namespaces]
count = "./data/count.redb"

[[routes]]
host = "hello.localhost"
script = "hello.js"

[[routes]]
script = "hello.js"  # fallback
```

Config and scripts are hot-reloaded automatically (polled every 15s).

#### Multi-worker mode

Spin up N V8 isolates with round-robin request dispatch:

```bash
cargo run -p ttoef-http -- --workers 4 js/examples/config.toml
```

KV databases and broadcast watchers are shared across all isolates, so a write in one isolate notifies watchers in another.

### Features

- **`fetch()`** &mdash; outbound HTTP via deno_fetch
- **`crypto`** &mdash; Web Crypto API via deno_crypto
- **WebSockets** &mdash; bidirectional streaming over upgrade
- **KV storage** &mdash; `kv(namespace)` returns `{ get, set, delete, list }` backed by redb, with real-time `kv(ns).watch(prefix)` for live updates
- **Image** &mdash; image processing ops via deno_image

### Project Structure

```
bin/http/     HTTP server binary
bin/cli/      CLI runner (single-request)
pkg/runtime/  V8 isolate lifecycle, RuntimePool
pkg/ops/      Custom ops (KV, streaming, bootstrap, image)
pkg/types/    Shared request/response types
js/           Runner JS + examples
```

### Tests

```bash
nix-shell --run "cargo test"
```
