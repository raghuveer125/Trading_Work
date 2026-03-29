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
#   bdts_preflight      # infra/app readiness checks
#   bdts_stop_api       # stop running BDTS API on port 8000
#   bdts_set_fyers_token [token]   # auto-update FYERS_ACCESS_TOKEN in .env
#   bdts_auth_sync                 # read token from clipboard -> .env -> auth check
#   bdts_token          # sets BDTS_TOKEN variable
#   bdts_status
#   bdts_pause "manual test"
#   bdts_resume "resume"

BDTS_ROOT="/Users/raghuveersingh.choudhari/Documents/Bhoomi_Daksh_Trading"
BDTS_ENV_FILE="${BDTS_ENV_FILE:-.env}"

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

_bdts_read_clipboard() {
  if command -v pbpaste >/dev/null 2>&1; then
    pbpaste
    return 0
  fi
  return 1
}

_bdts_validate_jwt_like() {
  local token="${1:-}"
  [[ "$token" =~ ^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$ ]]
}

_bdts_extract_token() {
  local raw="${1:-}"
  raw="$(printf '%s' "$raw" | tr -d '\r\n')"
  raw="${raw#\"}"
  raw="${raw%\"}"
  raw="${raw#\'}"
  raw="${raw%\'}"

  if _bdts_validate_jwt_like "$raw"; then
    printf '%s' "$raw"
    return 0
  fi

  local extracted
  extracted="$(printf '%s' "$raw" | grep -Eo '[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+' | head -n 1 || true)"
  if [[ -n "$extracted" ]]; then
    printf '%s' "$extracted"
    return 0
  fi

  return 1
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

  new_token="$(_bdts_extract_token "$new_token" || true)"

  if [[ -z "$new_token" ]]; then
    echo "No valid Fyers token found in clipboard/input."
    echo "Copy only the token string, or pass it directly:"
    echo "  bdts_auth_sync '<token>'"
    return 1
  fi
  if ! _bdts_validate_jwt_like "$new_token"; then
    echo "Provided token format is invalid."
    return 1
  fi

  python3 scripts/set_env_value.py --file "$BDTS_ENV_FILE" --key FYERS_ACCESS_TOKEN --value "$new_token" >/dev/null
  export FYERS_ACCESS_TOKEN="$new_token"
  echo "FYERS_ACCESS_TOKEN updated in .env"
}

bdts_auth_sync() {
  bdts_set_fyers_token "${1:-}" || return 1
  echo "Token synced."
  echo "If BDTS API is already running, stop that terminal with Ctrl+C first."
  echo "Then run: bdts_local_run"
  echo "Then verify with: bdts_auth_health"
}
