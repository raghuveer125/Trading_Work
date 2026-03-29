# ─────────────────────────────────────────────────────────────────────────────
# Bhoomi Daksh Trading System — Makefile
# ─────────────────────────────────────────────────────────────────────────────

.PHONY: install test paper live lint check-env clean infra-up infra-down infra-status preflight run-local

PYTHON := python3
PIP    := pip3

# ── Setup ─────────────────────────────────────────────────────────────────────

install:
	$(PIP) install -r requirements.txt
	@echo "✓ Dependencies installed"

# ── Testing ───────────────────────────────────────────────────────────────────

test:
	BDTS_MODE=paper \
	FYERS_APP_ID=test_app_id \
	FYERS_SECRET_KEY=test_secret_key \
	FYERS_REDIRECT_URI=http://localhost \
	BDTS_JWT_SECRET=test_jwt_secret_that_is_long_enough_32c \
	REDIS_PASSWORD= \
	$(PYTHON) -m pytest tests/ -v

# ── Run Modes ─────────────────────────────────────────────────────────────────

paper: check-env
	@echo "Starting BDTS in PAPER mode (simulated orders only)"
	BDTS_MODE=paper $(PYTHON) -m bdts.main

live: check-env
	@echo ""
	@echo "WARNING: You are about to start BDTS in LIVE mode."
	@echo "         Real orders will be placed with real money."
	@echo ""
	@read -p "Type 'yes I understand' to continue: " confirm && \
	[ "$$confirm" = "yes I understand" ] || (echo "Aborted."; exit 1)
	BDTS_MODE=live $(PYTHON) -m bdts.main

start: paper

infra-up:
	bash scripts/local_stack.sh up

infra-down:
	bash scripts/local_stack.sh down

infra-status:
	bash scripts/local_stack.sh status

preflight:
	bash scripts/local_stack.sh preflight

run-local:
	bash scripts/local_stack.sh run

# ── Quality ───────────────────────────────────────────────────────────────────

lint:
	$(PYTHON) -m py_compile bdts/core/config_service.py
	$(PYTHON) -m py_compile bdts/core/exceptions.py
	@echo "✓ Syntax check passed"

# ── Guards ────────────────────────────────────────────────────────────────────

check-env:
	@test -f .env || (echo "ERROR: .env file not found. Run: cp .env.example .env" && exit 1)
	@export $$(grep -v '^#' .env | xargs) && \
	$(PYTHON) -c "from bdts.core.config_service import ConfigService; ConfigService.load()" 2>&1 | \
	grep -q "InvalidModeError\|ConfigKeyMissingError\|SecretNotFoundError" && \
	(echo "ERROR: Config/secrets check failed. Check your .env file." && exit 1) || true
	@echo "✓ .env check passed"

clean:
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null; true
	find . -name "*.pyc" -delete 2>/dev/null; true
	@echo "✓ Cleaned"
