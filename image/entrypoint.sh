#!/usr/bin/env bash
set -euo pipefail

IMAGE_HOME="/home/paseo"

: "${HOME:=$IMAGE_HOME}"
: "${PASEO_HOME:=${HOME}/.paseo}"
: "${PASEO_LISTEN:=127.0.0.1:6767}"
: "${GATEWAY_PORT:=6768}"
: "${PASEO_WEB_UI_ENABLED:=true}"
: "${PASEO_LOG_LEVEL:=info}"
: "${PASEO_LOG_FORMAT:=json}"
: "${CLAUDE_CONFIG_DIR:=${HOME}/.claude}"
: "${CODEX_HOME:=${HOME}/.codex}"
: "${XDG_CONFIG_HOME:=${HOME}/.config}"
: "${XDG_DATA_HOME:=${HOME}/.local/share}"
: "${XDG_STATE_HOME:=${HOME}/.local/state}"
: "${XDG_CACHE_HOME:=${HOME}/.cache}"

export HOME
export PASEO_HOME
export PASEO_LISTEN
export GATEWAY_PORT
export PASEO_WEB_UI_ENABLED
export PASEO_LOG_LEVEL
export PASEO_LOG_FORMAT
export CLAUDE_CONFIG_DIR
export CODEX_HOME
export XDG_CONFIG_HOME
export XDG_DATA_HOME
export XDG_STATE_HOME
export XDG_CACHE_HOME

ensure_dir() {
  local dir="$1"
  mkdir -p "$dir"
  if [[ "$(id -u)" == "0" ]]; then
    local owner
    owner="$(stat -c "%u" "$dir")"
    if [[ "$owner" == "0" ]]; then
      chown paseo:paseo "$dir"
    fi
  fi
}

ensure_dir "$HOME"
ensure_dir "$PASEO_HOME"
ensure_dir "$CLAUDE_CONFIG_DIR"
ensure_dir "$CODEX_HOME"
ensure_dir "$XDG_CONFIG_HOME"
ensure_dir "$XDG_DATA_HOME"
ensure_dir "$XDG_STATE_HOME"
ensure_dir "$XDG_CACHE_HOME"
ensure_dir "/workspace"

# Seed default config.json ONLY on first boot so users can freely edit/disable
# custom relay settings later in Paseo's Settings UI or CLI.
CONFIG_FILE="${PASEO_HOME}/config.json"
if [[ ! -f "$CONFIG_FILE" ]]; then
  echo "[paseo-lazycat] Seeding initial ${CONFIG_FILE} with built-in relay enabled"
  node -e '
    const fs = require("node:fs");
    const path = process.argv[1];
    const domain = (process.env.PASEO_PUBLIC_DOMAIN || "").trim();
    const listen = process.env.PASEO_LISTEN || "127.0.0.1:6767";
    const gatewayPort = process.env.GATEWAY_PORT || "6768";
    const origins = ["https://app.paseo.sh"];
    if (domain) origins.unshift(`https://${domain}`);
    const cfg = {
      version: 1,
      daemon: {
        listen,
        cors: { allowedOrigins: origins },
        relay: {
          enabled: true,
          endpoint: `127.0.0.1:${gatewayPort}`,
          useTls: false,
          ...(domain ? { publicEndpoint: `${domain}:443`, publicUseTls: true } : {}),
        },
      },
      app: {
        baseUrl: domain ? `https://${domain}` : "https://app.paseo.sh",
      },
    };
    fs.writeFileSync(path, JSON.stringify(cfg, null, 2) + "\n", { mode: 0o600 });
  ' "$CONFIG_FILE"
  if [[ "$(id -u)" == "0" ]]; then
    chown paseo:paseo "$CONFIG_FILE"
  fi
fi

if [[ ! -f /etc/paseo-server-entry ]]; then
  echo "[paseo-lazycat] FATAL: /etc/paseo-server-entry is missing." >&2
  exit 1
fi

server_entry="$(cat /etc/paseo-server-entry)"

run_as_paseo() {
  if [[ "$(id -u)" == "0" ]]; then
    exec gosu paseo "$@"
  fi
  exec "$@"
}

cleanup() {
  trap - TERM INT EXIT
  kill "${GATEWAY_PID:-}" "${DAEMON_PID:-}" 2>/dev/null || true
  wait "${GATEWAY_PID:-}" "${DAEMON_PID:-}" 2>/dev/null || true
}
trap cleanup TERM INT EXIT

echo "[paseo-lazycat] Starting gateway + relay on 0.0.0.0:${GATEWAY_PORT}"
run_as_paseo env DAEMON_HOST=127.0.0.1 DAEMON_PORT="${PASEO_LISTEN##*:}" node /opt/paseo-lazycat/gateway.mjs &
GATEWAY_PID=$!

echo "[paseo-lazycat] Starting Paseo daemon on ${PASEO_LISTEN} (web UI: ${PASEO_WEB_UI_ENABLED})"
run_as_paseo node "$server_entry" &
DAEMON_PID=$!

set +e
wait -n "$GATEWAY_PID" "$DAEMON_PID"
STATUS=$?
echo "[paseo-lazycat] Child process exited with status ${STATUS}, shutting down..." >&2
exit "$STATUS"
