## jserv

A lightweight JavaScript HTTP runtime powered by V8 (via deno_core). Runs `serve()` handlers with support for multi-host routing, KV storage, WebSockets, and multi-isolate worker pools.

### Quick Start

Requires [Nix](https://nixos.org/) (provides Rust toolchain via `shell.nix`).

```bash
nix-shell --run "cargo build"
```

#### Single script

```bash
cargo run -p jserv -- js/examples/hello.js
```

```js
// hello.js
export function serve(request) {
  const url = new URL(request.url);
  return new Response("Hello from " + url.pathname);
}
```

#### Dynamic mode (database-backed)

```bash
cargo run -p jserv -- --db ./data --admin-token secret --listen 127.0.0.1:3000 --workers 4
```

Scripts and routes are stored in a redb database. Manage them via the admin API or the built-in admin UI on the admin host (default `admin.localhost`).

```bash
# Upload a script
curl -X PUT -H "Authorization: Bearer secret" --data-binary @hello.js \
  http://admin.localhost:3000/api/scripts/hello

# Set routes
curl -X PUT -H "Authorization: Bearer secret" -H "Content-Type: application/json" \
  -d '[{"host":"hello.localhost","script":"hello"},{"script":"hello"}]' \
  http://admin.localhost:3000/api/routes
```

Updated scripts are picked up on the next request automatically (no reload needed).

#### Development

```bash
./dev.sh
```

Starts the server in dynamic mode, uploads all example scripts, and configures routes.

### Features

- **`fetch()`** - outbound HTTP via deno_fetch
- **`crypto`** - Web Crypto API via deno_crypto
- **WebSockets** - bidirectional streaming over upgrade
- **KV storage** - `kv(namespace)` returns `{ get, set, delete, list }` backed by redb, with real-time `kv(ns).watch(prefix)` for live updates. Namespaces auto-create on first use.
- **Admin API** - REST API at `/api/` on the admin host for managing scripts, routes, and KV data
- **Admin UI** - built-in web UI on the admin host (default `admin.localhost`) with script editor, route table, and KV browser

### Project Structure

```
bin/http/     HTTP server binary
bin/cli/      CLI runner (single-request)
pkg/runtime/  V8 isolate lifecycle, RuntimePool
pkg/ops/      Custom ops (KV, streaming, bootstrap, image, system_db)
pkg/types/    Shared request/response types
js/           Runner JS + examples
```

### Tests

```bash
nix-shell --run "cargo test"
```
