#!/usr/bin/env bash
# BDTS helper commands for non-programmer day-to-day usage.
# Usage:
#   source scripts/gateway_helpers.sh
#   bdts_bootstrap
#   bdts_start          # starts API server
#   bdts_token          # sets BDTS_TOKEN variable
#   bdts_status
#   bdts_pause "manual test"
#   bdts_resume "resume"

BDTS_ROOT="/Users/raghuveersingh.choudhari/Documents/Bhoomi_Daksh_Trading"

bdts_bootstrap() {
  (
    set -euo pipefail
    cd "$BDTS_ROOT"
    source .venv/bin/activate
    set -a
    source .env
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
    source .env
    set +a
    uvicorn bdts.api.app:create_app --factory --host 127.0.0.1 --port 8000
  )
}

bdts_token() {
  set -euo pipefail
  cd "$BDTS_ROOT"
  source .venv/bin/activate
  set -a
  source .env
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
