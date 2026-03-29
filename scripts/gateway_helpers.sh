#!/usr/bin/env bash
# BDTS helper commands for non-programmer day-to-day usage.
# Usage:
#   source scripts/gateway_helpers.sh
#   bdts_bootstrap
#   bdts_start          # starts API server
#   bdts_local_up       # starts Kafka/Redis/Postgres
#   bdts_local_down     # stops Kafka/Redis/Postgres
#   bdts_local_status   # shows infra status
#   bdts_local_run      # one-command infra + app (foreground)
#   bdts_start_all      # one-command clean start in background + token + status
#   bdts_stop_all       # stop API + infra
#   bdts_preflight      # infra/app readiness checks
#   bdts_auth_begin     # open FYERS login page in browser
#   bdts_ingest_smoke   # fetch one live quote -> Kafka -> consume back
#   bdts_ingest_watchlist  # fetch watchlist quotes -> Kafka -> consume back
#   bdts_watchlist_init    # create watchlist table
#   bdts_watchlist_add ... # add symbols to DB-backed watchlist
#   bdts_watchlist_list    # list DB-backed watchlist symbols
#   bdts_watchlist_load_index NIFTY50 [--replace]
#   bdts_index_init        # create index constituent table
#   bdts_index_seed_all    # seed Nifty50, Sensex, BankNifty into DB
#   bdts_index_list ...    # list one index from DB
#   bdts_index_names       # list all stored indices
#   bdts_ingest_watchlist_run  # continuous market-hours runner
#   bdts_stop_api       # stop running BDTS API on port 8000
#   bdts_bootstrap_report # runtime bootstrap summary
#   bdts_validation_report # runtime replay/simulation validation report
#   bdts_set_fyers_token [token]   # auto-update FYERS_ACCESS_TOKEN in .env
#   bdts_auth_sync                 # read token from clipboard -> .env -> auth check
#   bdts_token          # sets BDTS_TOKEN variable
#   bdts_status
#   bdts_pause "manual test"
#   bdts_resume "resume"

BDTS_ROOT="/Users/raghuveersingh.choudhari/Documents/Bhoomi_Daksh_Trading"
BDTS_ENV_FILE="${BDTS_ENV_FILE:-.env}"
BDTS_RUN_DIR="$BDTS_ROOT/.bdts"
BDTS_API_PID_FILE="$BDTS_RUN_DIR/api.pid"
BDTS_API_LOG_FILE="$BDTS_RUN_DIR/api.log"

bdts_bootstrap() {
  (
    set -euo pipefail
    cd "$BDTS_ROOT"
    source .venv/bin/activate
    set -a
    source "$BDTS_ENV_FILE"
    set +a
    echo "BDTS bootstrap complete."
  )
}

bdts_start() {
  (
    set -euo pipefail
    cd "$BDTS_ROOT"
    source .venv/bin/activate
    set -a
    source "$BDTS_ENV_FILE"
    set +a
    uvicorn bdts.api.app:create_app --factory --host 127.0.0.1 --port 8000
  )
}

bdts_token() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  set -a
  source "$BDTS_ENV_FILE"
  set +a
  export BDTS_TOKEN
  BDTS_TOKEN="$(
    python -c "from bdts.security import JWTService; print(JWTService().issue('operator1', role='OPERATOR'))"
  )"
  echo "Token generated and saved to BDTS_TOKEN."
}

bdts_health() {
  curl -s http://127.0.0.1:8000/health
  echo
}

bdts_auth_health() {
  curl -s http://127.0.0.1:8000/health/auth
  echo
}

bdts_status() {
  if [[ -z "${BDTS_TOKEN:-}" ]]; then
    echo "BDTS_TOKEN is empty. Run: bdts_token"
    return 1
  fi
  curl -s -H "Authorization: Bearer ${BDTS_TOKEN}" http://127.0.0.1:8000/api/v1/system/status
  echo
}

bdts_pause() {
  if [[ -z "${BDTS_TOKEN:-}" ]]; then
    echo "BDTS_TOKEN is empty. Run: bdts_token"
    return 1
  fi
  local reason="${1:-manual pause}"
  curl -s -X POST \
    -H "Authorization: Bearer ${BDTS_TOKEN}" \
    -H "Content-Type: application/json" \
    -d "{\"reason\":\"${reason}\"}" \
    http://127.0.0.1:8000/api/v1/system/control/pause
  echo
}

bdts_resume() {
  if [[ -z "${BDTS_TOKEN:-}" ]]; then
    echo "BDTS_TOKEN is empty. Run: bdts_token"
    return 1
  fi
  local reason="${1:-manual resume}"
  curl -s -X POST \
    -H "Authorization: Bearer ${BDTS_TOKEN}" \
    -H "Content-Type: application/json" \
    -d "{\"reason\":\"${reason}\"}" \
    http://127.0.0.1:8000/api/v1/system/control/resume
  echo
}

bdts_local_up() {
  cd "$BDTS_ROOT"
  bash scripts/local_stack.sh up
}

bdts_local_down() {
  cd "$BDTS_ROOT"
  bash scripts/local_stack.sh down
}

bdts_local_status() {
  cd "$BDTS_ROOT"
  bash scripts/local_stack.sh status
}

bdts_preflight() {
  cd "$BDTS_ROOT"
  bash scripts/local_stack.sh preflight
}

bdts_stop_api() {
  cd "$BDTS_ROOT"
  bash scripts/local_stack.sh stop-api
}

bdts_local_run() {
  cd "$BDTS_ROOT"
  bash scripts/local_stack.sh run
}

bdts_start_all() {
  cd "$BDTS_ROOT"
  mkdir -p "$BDTS_RUN_DIR"

  source .venv/bin/activate
  bash scripts/local_stack.sh stop-api >/dev/null 2>&1 || true
  bash scripts/local_stack.sh up

  set -a
  source "$BDTS_ENV_FILE"
  set +a

  python3 scripts/system_bootstrap.py --env-file "$BDTS_ENV_FILE" ensure-topics >/dev/null || {
    echo "ERROR: Kafka topic bootstrap failed."
    return 1
  }

  nohup python -m bdts.main >>"$BDTS_API_LOG_FILE" 2>&1 &
  local api_pid=$!
  disown "$api_pid" 2>/dev/null || true
  echo "$api_pid" >"$BDTS_API_PID_FILE"

  local tries=30
  local i
  for i in $(seq 1 "$tries"); do
    if curl -s http://127.0.0.1:8000/health | grep -q '"status":"ok"'; then
      break
    fi
    sleep 1
  done

  if ! curl -s http://127.0.0.1:8000/health | grep -q '"status":"ok"'; then
    echo "ERROR: API did not become healthy."
    echo "Check log: $BDTS_API_LOG_FILE"
    return 1
  fi

  bdts_token
  python3 scripts/system_bootstrap.py --env-file "$BDTS_ENV_FILE" --token "$BDTS_TOKEN" report
}

bdts_stop_all() {
  cd "$BDTS_ROOT"
  bash scripts/local_stack.sh stop-api || true
  bash scripts/local_stack.sh down || true
  rm -f "$BDTS_API_PID_FILE"
}

bdts_bootstrap_report() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  set -a
  source "$BDTS_ENV_FILE"
  set +a
  python3 scripts/system_bootstrap.py --env-file "$BDTS_ENV_FILE" --token "${BDTS_TOKEN:-}" report
}

bdts_validation_report() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  set -a
  source "$BDTS_ENV_FILE"
  set +a
  python3 scripts/system_bootstrap.py --env-file "$BDTS_ENV_FILE" --token "${BDTS_TOKEN:-}" --format both validation-report
}

bdts_ingest_smoke() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  set -a
  source "$BDTS_ENV_FILE"
  set +a
  python3 scripts/live_ingestion_smoke.py "$@"
}

bdts_ingest_watchlist() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  set -a
  source "$BDTS_ENV_FILE"
  set +a
  python3 scripts/live_watchlist_ingestion.py "$@"
}

bdts_ingest_watchlist_run() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  set -a
  source "$BDTS_ENV_FILE"
  set +a
  python3 scripts/continuous_watchlist_ingestion.py "$@"
}

bdts_watchlist_init() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  python3 scripts/watchlist_db_tool.py --env-file "$BDTS_ENV_FILE" init
}

bdts_watchlist_add() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  python3 scripts/watchlist_db_tool.py --env-file "$BDTS_ENV_FILE" add "$@"
}

bdts_watchlist_list() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  python3 scripts/watchlist_db_tool.py --env-file "$BDTS_ENV_FILE" list
}

bdts_watchlist_load_index() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  python3 scripts/watchlist_db_tool.py --env-file "$BDTS_ENV_FILE" load-index "$@"
}

bdts_index_init() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  python3 scripts/index_db_tool.py --env-file "$BDTS_ENV_FILE" init
}

bdts_index_seed_all() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  python3 scripts/index_db_tool.py --env-file "$BDTS_ENV_FILE" seed ALL
}

bdts_index_list() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  python3 scripts/index_db_tool.py --env-file "$BDTS_ENV_FILE" list "$@"
}

bdts_index_names() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  python3 scripts/index_db_tool.py --env-file "$BDTS_ENV_FILE" list-indices
}

_bdts_read_clipboard() {
  if command -v pbpaste >/dev/null 2>&1; then
    pbpaste
    return 0
  fi
  return 1
}

bdts_auth_begin() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  local url
  url="$(python3 scripts/fyers_token_tool.py --env-file "$BDTS_ENV_FILE" login-url)"
  echo "$url"
  if command -v open >/dev/null 2>&1; then
    open -a "Firefox" "$url"
  fi
}

bdts_set_fyers_token() {
  cd "$BDTS_ROOT"
  source .venv/bin/activate

  local new_token="${1:-}"
  if [[ -z "$new_token" ]]; then
    if _bdts_read_clipboard >/dev/null 2>&1; then
      new_token="$(_bdts_read_clipboard)"
    fi
  fi

  if [[ -z "$new_token" ]]; then
    echo "No clipboard/input found."
    echo "Use one of these:"
    echo "  bdts_auth_begin"
    echo "  bdts_auth_sync '<redirect-url-or-token>'"
    return 1
  fi
  python3 scripts/fyers_token_tool.py --env-file "$BDTS_ENV_FILE" exchange --raw "$new_token" --write-env
}

bdts_auth_sync() {
  bdts_set_fyers_token "${1:-}" || return 1
  echo "Token synced."
  echo "If BDTS API is already running, stop that terminal with Ctrl+C first."
  echo "Then run: bdts_local_run"
  echo "Then verify with: bdts_auth_health"
}
