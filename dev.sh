#!/usr/bin/env bash
set -euo pipefail

DATA_DIR="./dev-data"
TOKEN="dev"
PORT=3000
ADMIN_HOST="admin.localhost"
API="http://$ADMIN_HOST:$PORT/api"
H="Authorization: Bearer $TOKEN"

kill_existing() {
  local pids
  pids=$(lsof -ti :"$PORT" 2>/dev/null || true)
  pids="$pids $(pgrep -f 'jserv.*--db' 2>/dev/null || true)"
  pids=$(echo "$pids" | xargs)
  if [ -n "$pids" ]; then
    echo $pids | xargs kill -9 2>/dev/null || true
    sleep 0.3
  fi
}

import_scripts() {
  for f in js/examples/*.js; do
    name=$(basename "$f" .js)
    echo "  $name"
    curl -s -X PUT -H "$H" --data-binary "@$f" "$API/scripts/$name" > /dev/null
  done

  echo "Setting routes..."
  curl -s -X PUT -H "$H" -H "Content-Type: application/json" -d '[{"host":"hello.localhost"},{}]' "$API/scripts/hello/routes" > /dev/null
  curl -s -X PUT -H "$H" -H "Content-Type: application/json" -d '[{"host":"count.localhost"}]' "$API/scripts/count/routes" > /dev/null
  curl -s -X PUT -H "$H" -H "Content-Type: application/json" -d '[{"host":"badge.localhost"}]' "$API/scripts/badge/routes" > /dev/null
  curl -s -X PUT -H "$H" -H "Content-Type: application/json" -d '[{"host":"proxy.localhost"}]' "$API/scripts/proxy/routes" > /dev/null
  curl -s -X PUT -H "$H" -H "Content-Type: application/json" -d '[{"host":"sleep.localhost"}]' "$API/scripts/sleep/routes" > /dev/null
}

start_server() {
  kill_existing
  nix-shell --run "cargo run -p jserv -- --db '$DATA_DIR' --listen '127.0.0.1:$PORT' --admin-token '$TOKEN' --admin-host '$ADMIN_HOST'" &
  PID=$!
  trap "kill $PID 2>/dev/null; wait $PID 2>/dev/null; exit" INT TERM

  # Wait for server to be ready
  for i in $(seq 1 30); do
    if curl -s -o /dev/null "http://$ADMIN_HOST:$PORT/" 2>/dev/null; then
      break
    fi
    sleep 0.2
  done

  echo ""
  echo "Admin: http://$ADMIN_HOST:$PORT/"
  echo "Hello: http://hello.localhost:$PORT/"
  echo ""
}

case "${1:-}" in
  stop)
    kill_existing
    ;;
  clean)
    echo "Cleaning $DATA_DIR..."
    rm -rf "$DATA_DIR"
    start_server
    echo "Importing scripts..."
    import_scripts
    echo "Done."
    wait $PID
    ;;
  import)
    if ! curl -s -o /dev/null "http://$ADMIN_HOST:$PORT/" 2>/dev/null; then
      echo "Server not running, starting..."
      start_server
    fi
    echo "Importing scripts (keeping databases)..."
    import_scripts
    echo "Done."
    if [ -n "${PID:-}" ]; then
      wait $PID
    fi
    ;;
  *)
    FIRST_RUN=false
    if [ ! -d "$DATA_DIR" ]; then
      FIRST_RUN=true
    fi

    start_server

    if [ "$FIRST_RUN" = true ]; then
      echo "First run — importing scripts..."
      import_scripts
      echo "Done."
    fi

    wait $PID
    ;;
esac
