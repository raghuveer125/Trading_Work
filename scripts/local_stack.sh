#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_FILE="$ROOT_DIR/docker-compose.local.yml"
BDTS_ENV_FILE="${BDTS_ENV_FILE:-.env}"
usage() {
  cat <<'EOF'
Usage: scripts/local_stack.sh <command>

Commands:
  up         Start local infra (Kafka/Redis/Postgres)
  down       Stop local infra
  status     Show infra status
  preflight  Check required ports and API health endpoint
  stop-api   Stop the BDTS API process on port 8000
  run        Start infra, run preflight, then run BDTS app (foreground)

Examples:
  scripts/local_stack.sh up
  scripts/local_stack.sh run
EOF
}

compose() {
  docker compose -f "$COMPOSE_FILE" "$@"
}

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "ERROR: '$1' is not installed."
    exit 1
  fi
}

port_open() {
  local port="$1"
  nc -z 127.0.0.1 "$port" >/dev/null 2>&1
}

find_api_pids() {
  if ! command -v lsof >/dev/null 2>&1; then
    return 0
  fi
  local pid cmd
  for pid in $(lsof -tiTCP:8000 -sTCP:LISTEN 2>/dev/null || true); do
    cmd="$(ps -p "$pid" -o command= 2>/dev/null || true)"
    if [[ "$cmd" == *"bdts.main"* ]] || [[ "$cmd" == *"uvicorn bdts.api.app:create_app"* ]]; then
      echo "$pid"
    fi
  done
}

wait_for_port() {
  local port="$1"
  local name="$2"
  local tries=30
  local i
  for i in $(seq 1 "$tries"); do
    if port_open "$port"; then
      echo "OK: $name is up on port $port"
      return 0
    fi
    sleep 1
  done
  echo "ERROR: $name did not open port $port in time."
  return 1
}

cmd_up() {
  require_cmd docker
  compose up -d
  wait_for_port 9092 "Kafka (Redpanda)"
  wait_for_port 6379 "Redis"
  wait_for_port 5432 "Postgres"
}

cmd_down() {
  cmd_stop_api || true
  require_cmd docker
  compose down
}

cmd_status() {
  require_cmd docker
  compose ps
}

cmd_preflight() {
  local ok=0

  if port_open 9092; then
    echo "PASS: Kafka port 9092"
  else
    echo "FAIL: Kafka port 9092"
    ok=1
  fi

  if port_open 6379; then
    echo "PASS: Redis port 6379"
  else
    echo "FAIL: Redis port 6379"
    ok=1
  fi

  if port_open 5432; then
    echo "PASS: Postgres port 5432"
  else
    echo "FAIL: Postgres port 5432"
    ok=1
  fi

  if port_open 8000; then
    local health
    health="$(curl -s http://127.0.0.1:8000/health || true)"
    if [[ "$health" == *'"status":"ok"'* ]]; then
      echo "PASS: API health /health"
    else
      echo "WARN: API on 8000 but /health is not OK"
      ok=1
    fi
  else
    echo "INFO: API port 8000 is not up yet."
  fi

  return "$ok"
}

cmd_stop_api() {
  local pids
  pids="$(find_api_pids)"
  if [[ -z "$pids" ]]; then
    echo "No running BDTS API process found on port 8000."
    return 0
  fi

  local pid
  for pid in $pids; do
    kill "$pid" >/dev/null 2>&1 || true
  done

  local tries=15
  local i
  for i in $(seq 1 "$tries"); do
    if ! port_open 8000; then
      echo "Stopped BDTS API on port 8000."
      return 0
    fi
    sleep 1
  done

  echo "ERROR: BDTS API did not stop cleanly."
  return 1
}

cmd_run() {
  if [[ ! -d "$ROOT_DIR/.venv" ]]; then
    echo "ERROR: .venv not found. Create virtualenv first."
    exit 1
  fi
  if [[ ! -f "$ROOT_DIR/$BDTS_ENV_FILE" ]] && [[ ! -f "$BDTS_ENV_FILE" ]]; then
    echo "ERROR: $BDTS_ENV_FILE not found. Create it from .env.example."
    exit 1
  fi

  cmd_up
  cmd_preflight || true

  if port_open 8000; then
    local health
    health="$(curl -s http://127.0.0.1:8000/health || true)"
    if [[ "$health" == *'"status":"ok"'* ]]; then
      echo "API already running on 127.0.0.1:8000. Skipping second start."
      return 0
    fi
  fi

  cd "$ROOT_DIR"
  source .venv/bin/activate
  set -a
  source "$BDTS_ENV_FILE"
  set +a
  python -m bdts.main
}

main() {
  local cmd="${1:-}"
  case "$cmd" in
    up) cmd_up ;;
    down) cmd_down ;;
    status) cmd_status ;;
    preflight) cmd_preflight ;;
    stop-api) cmd_stop_api ;;
    run) cmd_run ;;
    *) usage; exit 1 ;;
  esac
}

main "$@"
