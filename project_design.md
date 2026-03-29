# Bhoomi Daksh Trading System — Production Design Document

---

## Project Metadata

| Field         | Value                                      |
|---------------|--------------------------------------------|
| Project Name  | Bhoomi Daksh Trading System                |
| Start Date    | 2026-03-28                                 |
| Approach      | Build from scratch. Migrate good parts in. |
| Trading Mode  | Paper first. Live only after graduation.   |
| Broker        | Fyers                                      |
| Exchange      | NSE / BSE (Index Options)                  |
| Document Ver  | v1.1                                       |

---

## Version History

| Version | Date       | Change                          |
|---------|------------|---------------------------------|
| v1.0    | 2026-03-28 | Initial design document created |
| v1.1    | 2026-03-28 | Canonical layer numbering and implementation milestone standard added |

---

## The Core Rule

> **Never move to the next layer until the current layer passes ALL its tests.**

---

## Layer Governance Standard

This document uses two different tracking systems. They must never be mixed.

### 1. Canonical Architecture Layers

- `Layer 1` through `Layer 20` are fixed by the architecture overview in this document.
- These numbers are permanent. They do not change based on implementation order.
- All future docs, tests, packages, tickets, PRs, and AI updates must use these canonical layer numbers.

### 2. Implementation Milestones

- Foundation work such as repo setup, config loading, exceptions, shared utilities, and early security primitives may be built before their downstream architectural layers are complete.
- These are implementation milestones, not renamed architecture layers.
- If something is built early but belongs architecturally elsewhere, label it as:
  - `Foundation`
  - `Shared`
  - `Prerequisite for Layer X`
  - `Canonical Layer X component implemented early`

### Mandatory Naming Rule

- Never rename a utility milestone to `Layer 1`, `Layer 2`, etc. unless it is the actual canonical layer from the architecture overview.
- Example:
  - `ConfigService` is a Support Services / Foundation concern, not canonical Layer 1.
  - `JWTService`, `IPWhitelist`, and `RateLimiter` belong to canonical Layer 15 Security, even if implemented early.
  - Canonical Layer 1 remains Data Ingestion.
  - Canonical Layer 2 remains Data Validation.

### AI Handoff Rule

When another AI or developer continues this repo, they must do all four checks before naming a layer task:

1. Check the Architecture Overview.
2. Check the Layer Responsibilities table.
3. Check the Build Tracker note on canonical vs milestone naming.
4. Use canonical layer numbers in all new tests, files, and status updates.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                        EXTERNAL WORLD                               │
│     Fyers Broker API       NSE/BSE Exchange      News / Eco APIs    │
└───────────────────────────────┬─────────────────────────────────────┘
                                │
╔═══════════════════════════════▼═════════════════════════════════════╗
║  LAYER 1  │  Data Ingestion Service                                 ║
║           │  FyersConnector · OptionChainFetcher · VIXFetcher       ║
║           │  HistoryFetcher · FuturesFetcher · Normalizer           ║
╚═══════════════════════════════╤═════════════════════════════════════╝
                                │
╔═══════════════════════════════▼═════════════════════════════════════╗
║  LAYER 2  │  Data Validation Service                                ║
║           │  Schema check · Zero-price reject · Stale-ts reject     ║
╚═══════════════════════════════╤═════════════════════════════════════╝
                                │
╔═══════════════════════════════▼═════════════════════════════════════╗
║  LAYER 3  │  Message Bus (Kafka)                                    ║
║           │  market.* · signals.* · orders.* · audit.* · system.*  ║
╚══════╤════════════════════════╤════════════════════════╤════════════╝
       │                        │                        │
╔══════▼══════════╗   ╔═════════▼═══════════╗   ╔═══════▼════════════╗
║  LAYER 4a       ║   ║  LAYER 4b           ║   ║  LAYER 4c          ║
║  Candle         ║   ║  OI Processor       ║   ║  DB Writer         ║
║  Processor      ║   ║  PCR · MaxPain      ║   ║  TimescaleDB       ║
║  EMA·RSI·ATR    ║   ║  OI change %        ║   ║  PostgreSQL        ║
║  VWAP · HH/LL   ║   ║  Inst. flow         ║   ║  Redis             ║
╚══════╤══════════╝   ╚═════════╤═══════════╝   ╚════════════════════╝
       └────────────────────────┘
                      │ enriched market snapshot
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 5  │  Strategy Engine                                        ║
║           │  HybridRegime · Ensemble · ICTSniper · MomentumScalper  ║
║           │  Each strategy: analyze(snapshot) → Signal | None       ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 6  │  Strategy Lifecycle Manager                             ║
║           │  Enable/disable per strategy · per index · versioning   ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 7  │  Capital Allocation Layer                               ║
║           │  Per-strategy budget · Auto-reduce on loss streak       ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │ signal + allocated size
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 8  │  Risk Engine                                            ║
║           │  11 pre-trade checks · PASS → signals.validated         ║
║           │  FAIL → risk.breach · Circuit breaker                   ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 9  │  Paper → Live Graduation Gate                           ║
║           │  30 trades · 10 days · win rate · Sharpe · drawdown     ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │ validated signal
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 10 │  Order Management System (OMS)                          ║
║           │  LotteryStrikeSelector · OrderStateMachine              ║
║           │  PositionManager · Real-time P&L · Single state store   ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 11 │  Reconciliation Service                                 ║
║           │  Every 15 min · Compare internal vs Fyers positions     ║
║           │  Ghost/missing position detection · Auto-correct        ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │ order
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 12 │  Execution Service                                      ║
║           │  Paper Gateway (fills at LTP, instant)                  ║
║           │  Live Gateway  (Fyers place_order, retry, confirm)      ║
║           │  Identical interface — switched by FYERS_DRY_RUN flag   ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │ fills → Kafka: orders.filled / orders.rejected
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 13 │  Support Services                                       ║
║           │  Notification (Telegram/SMS) · Scheduler/Clock          ║
║           │  Config Service (YAML) · Audit Service (append-only)    ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 14 │  Disaster Recovery                                      ║
║           │  Auto-restart · Reconcile on boot · Kafka replay        ║
║           │  DB backup · Emergency stop API                         ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 15 │  Security Layer                                         ║
║           │  JWT auth · IP whitelist · Secrets Manager              ║
║           │  API key rotation · Service-to-service auth             ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 16 │  Compliance / Risk Reporting                            ║
║           │  Daily trade report · SEBI audit trail                  ║
║           │  Monthly loss halt · Regulatory export                  ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 17 │  Observability                                          ║
║           │  Structured JSON logs · Prometheus metrics              ║
║           │  Grafana dashboards · Alert rules · Health watchdog     ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 18 │  Model / Strategy Performance Tracker                   ║
║           │  Daily scoring · Sharpe · Win rate · Drawdown           ║
║           │  Degradation alerts · Feeds Capital Allocation          ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 19 │  Auth Layer (Fyers)                                     ║
║           │  Token lifecycle · Auto-refresh · Redis storage         ║
║           │  Pre-market auto-login · Trading halt on invalid token  ║
╚══════════════════════╤══════════════════════════════════════════════╝
                       │
╔══════════════════════▼══════════════════════════════════════════════╗
║  LAYER 20 │  API Gateway + Frontend                                 ║
║           │  FastAPI · JWT · Rate limit · WebSocket live streaming  ║
║           │  React dashboard · Strategy control · Risk monitor      ║
╚═════════════════════════════════════════════════════════════════════╝
```

---

## Layer Responsibilities (One Line Each)

| Layer | Name | Responsibility |
|-------|------|----------------|
| 1  | Data Ingestion          | Fetch and clean raw market data from Fyers |
| 2  | Data Validation         | Reject bad data before it enters the system |
| 3  | Message Bus (Kafka)     | Post office — decouples every service from every other |
| 4a | Candle Processor        | Build OHLCV candles and compute all indicators |
| 4b | OI Processor            | Compute PCR, max pain, OI change, institutional flow |
| 4c | DB Writer               | Persist everything to database, async, non-blocking |
| 5  | Strategy Engine         | Analyse market and produce trade signals |
| 6  | Strategy Lifecycle Mgr  | Enable/disable strategies without restarting system |
| 7  | Capital Allocation      | Decide how much capital each strategy gets |
| 8  | Risk Engine             | Approve or reject every signal with 11 checks |
| 9  | Graduation Gate         | Enforce paper → live promotion criteria |
| 10 | OMS                     | Single source of truth for all orders and positions |
| 11 | Reconciliation          | Ensure internal state always matches Fyers reality |
| 12 | Execution Service       | Place orders with broker (paper or live) |
| 13 | Support Services        | Notify, schedule, configure, audit |
| 14 | Disaster Recovery       | Survive any crash without losing trade state |
| 15 | Security                | Protect every entry point and every credential |
| 16 | Compliance / Reporting  | Daily reports, audit trail, regulatory compliance |
| 17 | Observability           | Know exactly what happened, within 60 seconds |
| 18 | Performance Tracker     | Score every strategy daily, flag degradation |
| 19 | Auth (Fyers)            | Keep Fyers token alive at all times |
| 20 | API Gateway + Frontend  | One screen to see and control everything |

---

## Kafka Topics (Complete List)

```
MARKET DATA
  market.quotes              LTP, bid, ask for all indices + futures
  market.candles.1min        Completed 1-minute OHLCV candles
  market.candles.5min        Completed 5-minute OHLCV candles
  market.optionchain         Full option chain snapshot per index
  market.vix                 India VIX every 60 seconds
  market.futures             Futures OHLC for S&R accuracy
  market.validated.*         Re-published after passing validation

SIGNALS
  signals.raw                Raw signal from any strategy
  signals.validated          Signal that passed all risk checks

ORDERS
  orders.new                 New order from OMS
  orders.filled              Broker confirmed fill
  orders.rejected            Broker rejected with reason

POSITIONS
  positions.updated          Any position state change (feeds dashboard)

SYSTEM
  risk.breach                Signal blocked by risk engine + reason
  audit.log                  Every system event, immutable
  system.heartbeat           Each service pings every 30s
```

---

## Database Schema (High Level)

```
TimescaleDB (time-series)
  candles          (time, index, resolution, open, high, low, close, volume)
  option_chain     (time, index, strike, side, ltp, oi, oich, volume, iv)

PostgreSQL (relational)
  trades           (id, strategy, index, symbol, side, entry_price, exit_price,
                    lots, pnl, exit_reason, regime, confidence, mode, timestamps)
  positions        (id, strategy, index, symbol, status, entry_price, lots,
                    stop_loss, target, created_at, updated_at)
  orders           (id, position_id, broker_order_id, status, sent_at,
                    filled_at, fill_price, rejection_reason)
  signals          (id, strategy, index, action, confidence, regime,
                    timestamp, risk_passed, risk_fail_reason)
  audit_log        (id, event_type, service, payload, timestamp) -- append only
  strategy_perf    (date, strategy, trades, wins, losses, pnl,
                    win_rate, sharpe, max_drawdown)
  graduation       (strategy, status, trades_done, days_done, win_rate,
                    sharpe, approved_by, approved_at)

Redis (live state)
  positions:live              All open positions (hash)
  pnl:daily:{date}            Running daily P&L
  auth:fyers_token            Current access token
  market:quote:{index}        Latest quote (TTL 10s)
  market:optionchain:{index}  Latest chain (TTL 30s)
  cooldown:{index}            Last exit timestamp (TTL 10 min)
  circuit_breaker:status      ACTIVE or PAUSED
```

---

## Risk Engine — 11 Pre-Trade Checks

| # | Check | Rule |
|---|-------|------|
| 1 | Market hours | 09:30 – 14:45 IST only |
| 2 | VIX gate | VIX > 20 → reduce size · VIX > 25 → no trade |
| 3 | Daily loss limit | Stop if −₹5,000 hit today |
| 4 | Daily profit target | Stop if +₹8,000 hit today |
| 5 | Position count | Max 4 total open · max 1 per index |
| 6 | Duplicate guard | No same index + side within 2 minutes |
| 7 | Cooldown | 10 min per index after last exit |
| 8 | Confidence gate | Min 55% confidence |
| 9 | Circuit breaker | Pause 30 min after 3 consecutive losses |
| 10 | Capital check | Sufficient allocation for this strategy |
| 11 | Expiry proximity | No new entry within 30 min of expiry |

---

## Graduation Gate — Criteria (Paper → Live)

| Criterion | Minimum Required |
|-----------|-----------------|
| Trades completed | 30 |
| Trading days | 10 |
| Win rate | ≥ 50% |
| Max drawdown | ≤ 25% of allocation |
| Avg slippage | ≤ 0.5% |
| Fill rate | ≥ 95% |
| Sharpe ratio | ≥ 1.0 |
| Operator approval | Required (manual) |

---

## Technology Stack

| Layer | Technology |
|-------|-----------|
| Data Ingestion | Python (port from shared_project_engine/market/adapter.py) |
| Message Bus | Apache Kafka (or Redpanda for lighter footprint) |
| Candle Processor | Python + pandas / numpy |
| OI Processor | Python |
| DB Writer | Python async (asyncpg + redis-py) |
| Time-series DB | TimescaleDB (PostgreSQL extension) |
| Relational DB | PostgreSQL |
| Cache / Live State | Redis |
| Strategy Engine | Python (port existing bots as plug-ins) |
| Risk Engine | Python (synchronous, < 50ms per check) |
| OMS | Python |
| Execution Service | Python (port trading/fyers_client.py) |
| API Gateway | FastAPI |
| Frontend | React (port existing) |
| Observability | Prometheus + Grafana |
| Notifications | python-telegram-bot |
| Scheduler | APScheduler |
| Containerisation | Docker Compose (local) → Kubernetes (production) |
| Secrets | Environment variables (local) → Vault (production) |

---

## What to Keep from Existing Project

| Existing File | Becomes |
|---------------|---------|
| `shared_project_engine/auth/` | Auth Layer (Layer 19) — reuse directly |
| `shared_project_engine/market/adapter.py` | Ingestion Layer (Layer 1) core |
| `shared_project_engine/indices/config.py` | Index config — reuse directly |
| `ClawWork/livebench/bots/` (all 25 bots) | Strategy plug-ins in Layer 5 |
| `ClawWork/livebench/trading/fyers_client.py` | Execution Service (Layer 12) core |
| `bots/regime_modules/lottery_strike_selector.py` | OMS strike selection (Layer 10) |
| Frontend (React) | API Gateway frontend (Layer 20) — reconnect to new API |

---

## Simple Analogy

| Restaurant Role | System Layer |
|-----------------|-------------|
| Vegetable market | Fyers API (raw data source) |
| Delivery truck | Data Ingestion (fetches from market) |
| Quality inspector at door | Data Validation (rejects bad produce) |
| Pantry with label system | Kafka (organised storage, everyone takes what they need) |
| Prep kitchen | Processors (chops, measures, organises ingredients) |
| Head chef team | Strategy Engine (decides what dish to make) |
| Kitchen manager | Strategy Lifecycle (decides which chefs are on duty) |
| Budget controller | Capital Allocation (decides how much each chef can spend) |
| Food safety officer | Risk Engine (approves every dish before it leaves kitchen) |
| Certification board | Graduation Gate (chef must prove skill before serving guests) |
| Order management system | OMS (tracks every order from table to delivery) |
| Stock audit | Reconciliation (checks kitchen stock matches supplier records) |
| Waiter | Execution Service (delivers order to the table) |
| Restaurant manager | Support Services (schedules, notifies, audits) |
| Fire safety system | Disaster Recovery (handles emergencies, keeps restaurant running) |
| Security guard | Security Layer (controls who enters) |
| FSSAI compliance | Compliance / Reporting |
| CCTV + daily reports | Observability |
| Chef performance reviews | Performance Tracker |
| Reception | API Gateway + Frontend |

---

---

# BUILD TRACKER

> Updated after each layer is completed and tested.
> Important: this tracker must preserve canonical architecture numbering. Early implementation work that does not equal a canonical layer must be recorded as `Foundation` or `Prerequisite`, not renumbered as Layer 1/2/etc.

---

## Build Phases

```
PHASE 0 — FOUNDATION PREREQS  Shared work   (Repo setup, config, exceptions, test harness)
PHASE 1 — DATA ENTRY          Layers 1–4    (Ingestion, Validation, Kafka, Processors + DB writer)
PHASE 2 — DECISIONING         Layers 5–9    (Strategy, Lifecycle, Capital, Risk, Graduation)
PHASE 3 — EXECUTION CORE      Layers 10–12  (OMS, Reconciliation, Execution)
PHASE 4 — PLATFORM SERVICES   Layers 13–15  (Support, Disaster Recovery, Security)
PHASE 5 — OPERATIONS          Layers 16–19  (Compliance, Observability, Performance, Fyers Auth)
PHASE 6 — INTERFACE           Layer 20      (API Gateway + Frontend)
```

---

## Layer Status

| # | Layer | Phase | Status | Started | Completed | Notes |
|---|-------|-------|--------|---------|-----------|-------|
| F1 | Foundation: Project Structure + Config Service | 0 | ✅ DONE | 2026-03-27 | 2026-03-27 | 42/42 tests pass. Supports canonical Layer 13 and general startup safety. |
| F2 | Foundation: Early Security Primitives | 0 | ✅ DONE | 2026-03-28 | 2026-03-28 | 83/83 tests pass. Canonically belongs to Layer 15 Security. |
| 1 | Data Ingestion Service | 1 | ✅ DONE | 2026-03-28 | 2026-03-29 | Layer 1 completed with concrete live Fyers connector, self-healing tick ingestion engine, history fetcher batch path, and retry/backoff + provider error mapping (225/225 tests passing). |
| 2 | Data Validation Service | 1 | ✅ DONE | 2026-03-28 | 2026-03-29 | Layer 2 completed with strict schema contracts (tick/candle/option_chain), deterministic error codes, and structured per-type validated/rejected topic routing (229/229 tests passing). |
| 3 | Message Bus (Kafka) | 1 | ✅ DONE | 2026-03-28 | 2026-03-28 | Producer contract + key strategy + retry/idempotency + consumer contract tests completed (120/120 tests passing). |
| 4a | Candle Processor | 1 | ✅ DONE | 2026-03-28 | 2026-03-28 | Candle/indicator engine, auto-heal, 5m rollup, warmup-safe features, and publisher contract completed (136/136 tests passing). |
| 4b | OI Processor | 1 | ✅ DONE | 2026-03-28 | 2026-03-28 | PCR/MaxPain/OI metrics + internal Greeks + 1m dedupe/state + quality flags + publisher contract implemented (142/142 tests passing). |
| 4c | DB Writer | 1 | ✅ DONE | 2026-03-28 | 2026-03-28 | Non-blocking buffered DB writer + topic router + dedupe/idempotency + sink contract tests completed (148/148 tests passing). |
| 5 | Strategy Engine | 2 | ✅ DONE | 2026-03-28 | 2026-03-28 | Hardened Layer 5 completed: runtime config reload, dynamic registry, deterministic A/B variants, explainability trace, config-driven confidence + dedupe/cooldown, and signals.raw publisher (156/156 tests passing). |
| 6 | Strategy Lifecycle Manager | 2 | ✅ DONE | 2026-03-28 | 2026-03-28 | Stateful lifecycle governance completed: strict topic split, strategy states, cooldown/rate-limit/max-active guards, dynamic risk gating, conflict suppression, and audit-first publisher contracts (164/164 tests passing). |
| 7 | Capital Allocation Layer | 2 | ✅ DONE | 2026-03-29 | 2026-03-29 | Config-driven capital sizing completed: per-strategy/index/total caps, performance + risk-state multipliers, sized signal output to Layer 8, and audit-first publisher contract (172/172 tests passing). |
| 8 | Risk Engine | 2 | ✅ DONE | 2026-03-29 | 2026-03-29 | Multi-level pre-trade risk validation completed: signal/strategy/portfolio checks, overlap guards, volatility gating, kill switch, and strict pass/fail topic contracts (179/179 tests passing). |
| 9 | Paper → Live Graduation Gate | 2 | ✅ DONE | 2026-03-29 | 2026-03-29 | Per-strategy/variant graduation state machine completed with PAPER/CANDIDATE/LIVE/SUSPENDED states, stability windows, shadow-pass requirement, regression rollback/suspend logic, and lifecycle/audit publishers (184/184 tests passing). |
| 10 | Order Management System (OMS) | 3 | ✅ DONE | 2026-03-29 | 2026-03-29 | Deterministic OMS implemented with intent translation, strict order state machine, idempotency/replay safety, position netting, and order/position event publishers (190/190 tests passing). |
| 11 | Reconciliation Service | 3 | ✅ DONE | 2026-03-29 | 2026-03-29 | Continuous reconciliation completed with truth hierarchy, grace-window checks, idempotent auto-corrections, drift thresholds, and reconciliation audit/breach publishers (195/195 tests passing). |
| 12 | Execution Service | 3 | ✅ DONE | 2026-03-29 | 2026-03-29 | Unified paper/live execution service completed with retry-safe adapter dispatch, callback handling, and deterministic execution/broker event publishing back to OMS and reconciliation streams (202/202 tests passing). |
| 13 | Support Services | 4 | ✅ DONE | 2026-03-29 | 2026-03-29 | Event-driven support services completed: severity-aware notifications, IST scheduler, safe runtime config reload, immutable append-only audit, and system.* topic publishers (207/207 tests passing). |
| 14 | Disaster Recovery | 4 | ✅ DONE | 2026-03-29 | 2026-03-29 | Deterministic recovery service completed with checkpoint persistence, replay dedupe, emergency stop/resume controls, startup recovery summaries, and recovery event/audit publishers (212/212 tests passing). |
| 15 | Security Layer | 4 | ✅ DONE | 2026-03-28 | 2026-03-29 | Layer 15 integration completed: trust-boundary auth gates, RBAC/action authorization, service auth checks, security audit publisher, and config-reloadable policy enforcement (217/217 tests passing). |
| 16 | Compliance / Reporting | 5 | ✅ DONE | 2026-03-29 | 2026-03-29 | Deterministic compliance/reporting implemented: daily reports, immutable audit exports, config-driven breach detection, and compliance publisher contracts (235/235 tests passing). |
| 17 | Observability | 5 | ✅ DONE | 2026-03-29 | 2026-03-29 | Observability stack completed: metrics aggregation, health-state model, severity alerts with dedupe/throttle, and observability publisher contracts (240/240 tests passing). |
| 18 | Model / Strategy Performance Tracker | 5 | ✅ DONE | 2026-03-29 | 2026-03-29 | Performance tracker completed: per-strategy/variant daily summaries, config-driven degradation detection, and performance summary/degradation publishers (244/244 tests passing). |
| 19 | Auth Layer (Fyers) | 5 | ✅ DONE | 2026-03-29 | 2026-03-29 | Fyers auth lifecycle completed: token refresh/login flow, `/health/auth` contract, trading-halt alert path, Redis token-store contract, and pre-market 08:50 IST login trigger (251/251 tests passing). |
| 20 | API Gateway + Frontend | 6 | ✅ DONE | 2026-03-29 | 2026-03-29 | Layer 20 gateway completed with JWT/RBAC-protected control APIs, auth-health endpoint, and live WebSocket snapshot stream contract (256/256 tests passing). |

**Status Legend:**
- ⬜ NOT STARTED
- 🔵 IN PROGRESS
- 🟡 TESTING
- ✅ DONE
- ❌ BLOCKED (reason in Notes)

---

## Foundation Detail — Project Structure + Config Service ✅

**Tasks**
- [x] Create monorepo folder structure (`bdts/` with 20 layer packages)
- [x] Define all config values in `config/base.yaml`
- [x] Mode overrides in `config/paper.yaml` and `config/live.yaml`
- [x] Build `ConfigService` class (deep-merge, typed dot-path access, validation)
- [x] Build `SecretsManager` class (env-only, masking, required-key guard)
- [x] Build `bdts/core/exceptions.py` (ConfigError, SecretNotFoundError, InvalidModeError)
- [x] Write `.env.example`
- [x] Setup `Makefile` with `make start`, `make test`, `make paper`, `make live`
- [x] Write `requirements.txt`

**Tests** — 42/42 passed
- [x] Config loads correctly for paper mode (10 tests)
- [x] Config loads correctly for live mode (7 tests)
- [x] Missing required key raises clear error on startup (7 tests)
- [x] Secret read from env, never from file (9 tests)
- [x] Deep merge correctness — override does not wipe sibling keys (4 tests)
- [x] Type coercion helpers (5 tests)

**DONE Criteria** ✅
> Any developer can clone repo, copy `.env.example` to `.env`, fill credentials, run `make paper` and system starts cleanly.

**Notes:** Foundation milestone complete. 42/42 tests pass.
Architectural ownership: primarily Layer 13 Support Services, with general bootstrap support for the whole system.

---

## Foundation Detail — Early Security Primitives for Canonical Layer 15 ✅

**Tasks**
- [x] JWT authentication primitives (`JWTService` — issue + verify HS256 tokens)
- [x] IP whitelisting (`IPWhitelist` — exact IPs + CIDR ranges, empty = disabled)
- [x] Rate limiter (`RateLimiter` — per-IP fixed-window, thread-safe)
- [x] Credential log filter (`CredentialFilter` — masks secrets in all log records)
- [x] Service-to-service internal auth tokens (`ServiceAuthToken` — HMAC-SHA256)
- [x] Security exceptions hierarchy (`SecurityError`, `AuthenticationError`, `TokenExpiredError`, `IPBlockedError`, `RateLimitError`)
- [x] `api.ip_whitelist` and `security.service_token_expiry_seconds` added to `base.yaml`

**Tests** — 83/83 passed (41 new security tests + 42 foundation regression)
- [x] Valid JWT issued and verified correctly
- [x] Expired token raises `TokenExpiredError`
- [x] Invalid/tampered token raises `AuthenticationError`
- [x] Wrong signing secret raises `AuthenticationError`
- [x] Allowed IP passes whitelist check
- [x] Blocked IP raises `IPBlockedError` with correct IP in error
- [x] Empty whitelist allows all (disabled mode)
- [x] CIDR range matching works
- [x] Requests under rate limit pass
- [x] Exceeding rate limit raises `RateLimitError`
- [x] Credentials masked in log message string
- [x] Credentials masked in log args (tuple and dict)
- [x] Service token issued, verified, name preserved
- [x] Expired service token raises `TokenExpiredError`
- [x] Tampered service token raises `AuthenticationError`

**DONE Criteria** ✅
> Security primitives were implemented early, then fully integrated into canonical Layer 15 service/API boundaries on 2026-03-29.

**Notes:** This is not canonical Layer 2.
These components belong to canonical Layer 15 Security, but were implemented early as a foundation milestone.
SSL/TLS enforced at infrastructure level (nginx/load balancer) — not application code.
Security audit events are now emitted via canonical Layer 15 publisher contract (`system.security.audit`).

---

## Layer 19 Detail — Auth Layer (Fyers)

**Tasks**
- [x] Ported Layer 19 auth capability into canonical package structure (`bdts/auth`)
- [x] Added `FyersAuthService` to manage access token lifecycle
- [x] Added auto token refresh buffer logic (30 minutes before expiry)
- [x] Added auth health contract compatible with `GET /health/auth`
- [x] Added trading halt + critical alert output on invalid token path
- [x] Added token store abstraction with Redis-backed contract (`RedisTokenStore`)
- [x] Added daily pre-market auto-login trigger check at `08:50 IST`
- [x] Added Layer 19 auth publisher contract (`FyersAuthPublisher`)

**Tests**
- [x] Valid token → market data fetch succeeds
- [x] Expired token → auto-refreshes and retries
- [x] Invalid token → system halts trading, sends alert
- [x] Token stored via store contract (Redis-compatible), not on filesystem
- [x] Pre-market auto-login triggers at 08:50 IST and dedupes per day
- [x] Auth publisher emits expected topics (`system.auth.events`, `system.auth.health`)

**DONE Criteria**
> System handles token validate/refresh/login/halt states automatically with health visibility and no manual login required during market hours.

**Notes:** 7/7 Layer 19 tests passing (`tests/test_layer19_fyers_auth.py`).

---

*Remaining layer detail checklists (Layers 4–21) will be added here as each phase begins.*

---

## Layer 1 Detail — Data Ingestion Service ✅

**Completed in this slice**
- [x] Created typed ingestion snapshots (`QuoteSnapshot`, `OptionContractSnapshot`, `OptionChainSnapshot`, `VIXSnapshot`, `FuturesSnapshot`)
- [x] Implemented `DataNormalizer` for quote, option chain, VIX, and futures payloads
- [x] Added timestamp normalization support (epoch seconds, epoch milliseconds, ISO-8601)
- [x] Added invalid-data rejection guards (non-positive prices, invalid option side, negative numeric fields)
- [x] Added ingestion fetchers (`QuoteFetcher`, `OptionChainFetcher`, `VIXFetcher`, `FuturesFetcher`) with a broker connector protocol
- [x] Exported canonical Layer 1 API in `bdts.ingestion`
- [x] Added canonical Layer 1 test suite (`tests/test_canonical_layer1_ingestion.py`)
- [x] Added `IngestionPipeline` with publish-ready bundle contract (`ValidatedMarketBundle`, `ValidatedPayload`)
- [x] Wired Layer 2 validation at collection time for quote, option chain, VIX, and futures streams
- [x] Added scalping-focused raw fields in ingestion snapshots (change, LTQ, bid/ask on options, Greeks: delta/gamma/theta/vega)
- [x] Added configurable option-chain ATM depth filtering at ingestion stage (`atm_depth`, inferred/explicit ATM strike, underlying LTP)
- [x] Added intraday volume delta capture (`volume_delta`) at option-contract level
- [x] Added event flags in option-chain snapshot (`is_expiry_day`, `session_state`)
- [x] Added futures basis fields (`underlying_ltp`, `basis`, `basis_pct`) for fast scalping context
- [x] Added concrete live `LiveFyersConnector` with REST snapshot methods for quote, option-chain, VIX, futures, and history
- [x] Added Layer 1 auth manager (`AuthManager`) with validate → refresh → login fallback flow
- [x] Added retry/backoff policy manager (`RetryManager`) for transient ingestion failures
- [x] Added provider error-to-action mapping contract (`retry`, `refresh_token`, `skip`, `fail`)
- [x] Added batch `HistoryFetcher` normalized quote path for historical ingestion/gap-fill inputs
- [x] Added self-healing tick stream components:
  - [x] `TickNormalizer`
  - [x] `TickPublisher` to `market.nifty50.ticks`
  - [x] `HeartbeatPublisher` to `system.heartbeat`
  - [x] `SelfHealingFyersIngestionEngine` (auth-before-connect, subscribe, stream, autonomous recovery loop)

**Tests**
- [x] Canonical Layer 1 ingestion tests: 11/11 passing
- [x] Layer 1->2 integration tests: 3/3 passing (`tests/test_layer1_layer2_pipeline.py`)
- [x] Layer 1 live connector tests: 8/8 passing (`tests/test_layer1_fyers_connector.py`)
- [x] Full regression suite: 225/225 passing after Layer 1 live connector completion

**DONE Criteria** ✅
- [x] Concrete provider adapter exists for live snapshot ingestion
- [x] Historical normalization path exists for batch/gap scenarios
- [x] Retry/backoff + provider error mapping strategy is implemented and tested

---

## Layer 2 Detail — Data Validation Service ✅

**Completed in this slice**
- [x] Added `ValidationService` for canonical Layer 2 validation pipeline
- [x] Added typed validation result models (`ValidationIssue`, `ValidationReport`)
- [x] Implemented schema guard (`schema.invalid_type`, `schema.missing_field`, `schema.blank_field`)
- [x] Implemented zero-price rejection (`price.zero_or_negative`) for quote, option contract/chain, VIX, futures
- [x] Implemented stale timestamp rejection (`timestamp.stale`) with configurable freshness window
- [x] Added market sanity checks (crossed/wide spread, IV range, OI change outlier detection)
- [x] Added Greek sanity checks (`delta`, `gamma`, `theta`, `vega`) with configurable thresholds
- [x] Added validation package exports in `bdts.validation`
- [x] Added canonical Layer 2 test suite (`tests/test_canonical_layer2_validation.py`)
- [x] Added strict schema contracts for ingestion payload variants:
  - [x] tick schema
  - [x] candle schema
  - [x] option-chain schema
- [x] Added deterministic standardized validation error codes:
  - [x] `MISSING_FIELD`
  - [x] `INVALID_TYPE`
  - [x] `INVALID_VALUE`
  - [x] `STALE_DATA`
- [x] Added structured reject-event builder contract:
  - [x] `timestamp`
  - [x] `payload_type`
  - [x] `original_payload`
  - [x] `error_code`
  - [x] `error_message`
  - [x] `source`
- [x] Added Layer 2 schema router (`SchemaValidationRouter`) for topic routing:
  - [x] `market.validated.ticks`
  - [x] `market.validated.candles`
  - [x] `market.validated.options`
  - [x] `market.rejected.ticks`
  - [x] `market.rejected.candles`
  - [x] `market.rejected.options`

**Tests**
- [x] Canonical Layer 2 validation tests: 15/15 passing
- [x] Layer 2 strict schema + reject-flow tests: 4/4 passing (`tests/test_layer2_schema_reject_flow.py`)
- [x] Full regression suite: 229/229 passing after Layer 2 completion

**DONE Criteria** ✅
- [x] Exact schema contracts enforced for supported ingestion payload types
- [x] Structured reject/dead-letter flow implemented with deterministic reasons
- [x] Validation behavior is deterministic (same input -> same output)

---

## Layer 3 Detail — Message Bus (Kafka) ✅

**Completed in this slice**
- [x] Added producer contract (`MessageProducer`) and test implementation (`InMemoryProducer`)
- [x] Added concrete Kafka adapter wrapper (`ConfluentKafkaProducer`) behind producer contract
- [x] Added topic mapper (`KafkaTopicMapper`) with config-driven topic keys
- [x] Added deterministic partition key strategy (`KafkaKeyBuilder`)
- [x] Added publisher service (`ValidatedMarketPublisher`) to publish:
  - accepted payloads to raw market topics (`market.quotes`, `market.optionchain`, `market.vix`, `market.futures`)
  - accepted payloads to validated topics (`market.validated.<stream>`)
  - rejected payloads to dead-letter topic (`market.rejected`)
- [x] Added publish summary contract for tracking publish counts
- [x] Added retry/backoff logic and publish metrics (`retries`, `failures`)
- [x] Added idempotent publish guard (event-id dedupe cache)
- [x] Added canonical Layer 3 test suite (`tests/test_canonical_layer3_kafka.py`)
- [x] Added consumer-side contract validator and tests for downstream processors

**Tests**
- [x] Canonical Layer 3 tests: 5/5 passing
- [x] Layer 3 consumer contract tests: 3/3 passing
- [x] Full regression suite: 120/120 passing after Layer 3 completion

**DONE Criteria** ✅
- [x] Kafka publish path is contract-first, testable, and resilient (retry/idempotency)
- [x] Downstream processor contract checks exist and are validated in tests

---

## Layer 4a Detail — Candle Processor ✅

**Completed in this slice**
- [x] Added `Tick` and `Candle` models for processor contract
- [x] Added 1-minute candle aggregation (`CandleBuilder`)
- [x] Added baseline indicator functions:
  - [x] `ema`
  - [x] `rsi`
  - [x] `atr`
  - [x] `hh_ll`
- [x] Added VWAP calculation in candle build path
- [x] Exported Layer 4a processor API in `bdts.processors`
- [x] Added canonical Layer 4a test suite (`tests/test_layer4a_candle_processor.py`)
- [x] Added auto-healing stream processor (`AutoHealingCandleProcessor`) for missing-minute recovery
- [x] Added backfill provider contract and synthetic fill fallback for partial backfill gaps
- [x] Added Layer 4a auto-heal tests (`tests/test_layer4a_auto_heal.py`)
- [x] Added config-driven rolling feature engine (`RollingFeatureEngine`) with indicator registry pattern
- [x] Added warmup-safe indicator contract (`null` output + `warmup_flags`) to avoid invalid startup values
- [x] Added 5-minute candle rollup from 1-minute stream with consistency-preserving aggregation
- [x] Added Kafka-event stream processor (`FeatureStreamProcessor`) for rolling multi-candle processing from market events
- [x] Added feature publisher contract (`FeaturePublisher`) to publish downstream feature topics (`market.<index>.features.<resolution>`)
- [x] Added Layer 4a feature-engine and stream/publisher test suites

**Tests**
- [x] Layer 4a tests: 16/16 passing (candle + auto-heal + feature engine + stream + publisher)
- [x] Full regression suite: 136/136 passing after Layer 4a completion

**DONE Criteria** ✅
- [x] Continuous 1m candle generation with auto-heal gap recovery
- [x] Config-driven indicator computation with warmup-safe output
- [x] 5m rollup aggregation from 1m candles
- [x] Downstream feature publishing contract for strategy/AI consumption

---

## Layer 4a Standard — Market Feature Engine

Objective:
Transform raw tick streams into continuous event-time candles and config-driven technical features for downstream strategy/AI layers.

### Input / Partition Contract

- Input topics may include:
  - `market.<index>.ticks` (underlying)
  - `market.<index>.options.ticks` (option contracts)
- Partition key must preserve per-instrument ordering:
  - preferred: `index:expiry:strike:option_type`
  - fallback: canonical `symbol`

### Candle Generation Contract

- Candle generation is event-time based (never processing-time based).
- 1-minute candles are mandatory baseline output.
- Candle identity key (idempotency): `symbol + resolution + start_ts`.
- Late or duplicate ticks must update/overwrite the same candle identity, not create a new one.

### Gap Recovery Contract (Auto-Heal)

- Missing minute detection is mandatory.
- Recovery priority:
  1. historical backfill source (preferred)
  2. synthetic carry-forward candle (fallback)
- Every recovered candle must carry a source marker:
  - `source = live | backfill | synthetic_backfill`
- If synthetic streak exceeds configured threshold, signal generation must be paused for that instrument.

### Indicator Engine Contract

- Indicators are config-driven via registry/plugin pattern.
- Indicator definitions are not hardcoded in the orchestration path.
- Multiple instances must be supported (e.g. `EMA(9)`, `EMA(21)`).
- Warmup handling is mandatory:
  - insufficient history => `null` value + `warmup=true`
  - never emit misleading default numeric values for unwarmed indicators.

### VWAP / Session Contract

- VWAP must reset at IST trading session boundaries.
- Half-day and special session calendars must be configurable.

### Output Contract

- Features topic must remain separate from tick/candle topics.
- Recommended naming: `market.<index>.features.1m` (or canonical equivalent).
- Feature payload must include:
  - candle fields
  - indicator block
  - `source`
  - `warmup_flags`
  - config version

### Config Reload / Replay Contract

- Indicator config changes must be versioned and activation-time bounded.
- Hot reload must not corrupt in-flight state.
- Replay/backtest mode must be deterministic and produce stable outputs for identical input streams.

---

## Layer 4b Detail — OI & Derivatives Feature Engine ✅

**Completed in this slice**
- [x] Added stateful OI feature engine (`OIFeatureEngine`) with fixed 1-minute processing
- [x] Added interval dedupe contract (same interval + same snapshot signature => skip)
- [x] Added PCR metrics:
  - [x] `pcr_oi`
  - [x] `pcr_volume`
- [x] Added max-pain computation (`max_pain_strike`)
- [x] Added OI aggregates:
  - [x] `total_ce_oi`, `total_pe_oi`, `total_oi`
  - [x] `oi_change`, `oi_change_percent`
- [x] Added strike-level buildup signals:
  - [x] `LONG_BUILDUP`
  - [x] `SHORT_BUILDUP`
  - [x] `SHORT_COVERING`
  - [x] `LONG_UNWINDING`
- [x] Added internal Black-Scholes Greeks computation (no external API):
  - [x] `delta`, `gamma`, `theta`, `vega`
- [x] Added aggregate derivatives metrics:
  - [x] `gamma_exposure`
  - [x] `theta_pressure`
- [x] Added advanced derivative signals:
  - [x] `GAMMA_WALL`
  - [x] `GAMMA_FLIP`
  - [x] `NEGATIVE_GEX`
- [x] Added quality flags:
  - [x] `is_partial_chain`
  - [x] `missing_strikes`
  - [x] `warmup`
- [x] Added 4b stream processor (`OIStreamProcessor`) with optional underlying sync from quote stream
- [x] Added 4b publisher contract (`OIFeaturePublisher`) to `market.<index>.oi_features`
- [x] Added canonical 4b tests (`tests/test_layer4b_oi_engine.py`)

**Tests**
- [x] Layer 4b tests: 6/6 passing
- [x] Full regression suite: 142/142 passing after Layer 4b completion

**DONE Criteria** ✅
- [x] OI/derivatives features are reproducible, stateful, and time-aligned
- [x] Greeks are internally computed with deterministic model assumptions
- [x] Feature outputs are isolated from candle/tick topics and strategy decision logic

---

## Layer 4c Detail — DB Writer ✅

**Completed in this slice**
- [x] Added canonical Layer 4c non-blocking DB writer (`NonBlockingDBWriter`)
- [x] Added topic-routing contract (`DBTopicRouter`) with explicit separation:
  - [x] market feature/candle/OI topics -> Timescale sink
  - [x] signals/orders/audit/risk topics -> PostgreSQL sink
  - [x] positions/heartbeat topics -> Redis sink
- [x] Added deterministic idempotency key hashing per event
- [x] Added enqueue contract:
  - [x] non-blocking buffering only on ingress
  - [x] duplicate skip
  - [x] unsupported-topic reject
  - [x] buffer-full reject
- [x] Added batched drain contract:
  - [x] grouped writes by `(target, table)`
  - [x] partial-failure safe summary (`written`, `batches`, `failures`)
- [x] Added in-memory sink implementation for deterministic contract testing
- [x] Exported Layer 4c API in `bdts.db`
- [x] Added canonical Layer 4c test suite (`tests/test_layer4c_db_writer.py`)

**Tests**
- [x] Layer 4c tests: 6/6 passing
- [x] Full regression suite: 148/148 passing after Layer 4c completion

**DONE Criteria** ✅
- [x] Persistence ingress path is non-blocking and replay-safe
- [x] Routing is deterministic and topic/domain separated
- [x] Layer 4c remains computation-free (no strategy logic)

---

## Layer 5 Detail — Strategy Engine ✅

**Completed in this slice**
- [x] Added canonical Layer 5 strategy models (`StrategySnapshot`, `StrategySignal`)
- [x] Added strategy plugin contract:
  - [x] `analyze(snapshot) -> signal | None`
- [x] Added derivatives-aware default strategy (`DerivativesAwareStrategy`)
- [x] Added mandatory merged input contract support:
  - [x] Layer 4a 1m price features (`stream=feature`)
  - [x] Layer 4b OI/Greeks features (`stream=oi_feature`)
  - [x] strict 1-minute time-aligned merge
- [x] Added mandatory derived fields:
  - [x] `distance_to_max_pain`
  - [x] `gamma_wall`
  - [x] `distance_to_gamma_wall`
- [x] Added efficient max-pain fallback implementation (`compute_max_pain_efficient`) using cumulative sums
- [x] Added weighted confidence scoring (config-driven):
  - [x] momentum (EMA/RSI)
  - [x] OI signal strength
  - [x] gamma alignment
  - [x] mean reversion vs max pain
  - [x] PCR bias
- [x] Added Layer 5 dedupe + cooldown rules:
  - [x] per-interval duplicate suppression
  - [x] cooldown block for repeat direction/state
- [x] Added Layer 5 hardening contract:
  - [x] runtime config reload without restart (`StrategyEngine.reload_config`)
  - [x] centralized config validation + versioning (`StrategyConfigManager`)
  - [x] dynamic strategy registry with enable/disable support
  - [x] deterministic A/B routing via hash(symbol+strike+timestamp)
  - [x] variant-aware output (`variant_id`, `config_version`)
  - [x] complete explainability trace:
    - [x] `trace.inputs`
    - [x] `trace.rules_triggered`
    - [x] `trace.scores`
    - [x] `trace.final_confidence`
  - [x] config-driven confidence engine (normalized 0..1 weighted sum)
  - [x] config-driven dedupe/cooldown with price-move override for repeat signal
- [x] Added signal publisher contract (`StrategySignalPublisher`) to:
  - [x] `market.<index>.signals.raw`
- [x] Added canonical Layer 5 tests (`tests/test_layer5_strategy_engine.py`)

**Tests**
- [x] Layer 5 tests: 8/8 passing
- [x] Full regression suite: 156/156 passing after Layer 5 hardening

---

## Layer 6 Detail — Strategy Lifecycle Manager ✅

**Completed in this slice**
- [x] Added canonical Layer 6 lifecycle manager (`StrategyLifecycleManager`)
- [x] Added strict topic contract separation:
  - [x] input from Layer 5 raw stream (`signal_raw` / `market_signal_raw`)
  - [x] output validated stream: `market.<index>.signals.validated`
  - [x] output audit stream: `market.<index>.signals.audit`
- [x] Added strategy/variant lifecycle states:
  - [x] `ENABLED`
  - [x] `PAUSED`
  - [x] `DISABLED`
  - [x] `SHADOW`
  - [x] `COOLDOWN`
- [x] Added stateful governance controls:
  - [x] cooldown blocking
  - [x] rate limiting (signals per minute)
  - [x] max active signals (TTL-based)
- [x] Added dynamic risk gating (config-driven, Layer 4b context):
  - [x] PCR extremes
  - [x] gamma instability by absolute GEX
  - [x] optional OI spike block
- [x] Added conflict handling:
  - [x] conflict tagging and lower-confidence suppression
- [x] Added rollout scoping:
  - [x] index/symbol/time-window scope checks
- [x] Added runtime config reload + validation (`LifecycleConfigManager`)
- [x] Added canonical Layer 6 publisher (`LifecyclePublisher`) with audit-first behavior
- [x] Added canonical Layer 6 tests (`tests/test_layer6_lifecycle_manager.py`)

**Tests**
- [x] Layer 6 tests: 8/8 passing
- [x] Full regression suite: 164/164 passing after Layer 6 completion

**DONE Criteria** ✅
- [x] Layer 6 performs only allow/block/shadow lifecycle governance
- [x] No strategy generation logic and no execution logic in lifecycle layer
- [x] Every decision is traceable through audit output

---

## Layer 7 Detail — Capital Allocation Layer ✅

**Completed in this slice**
- [x] Added canonical Layer 7 capital allocator (`CapitalAllocator`)
- [x] Added runtime config manager + validation (`CapitalConfigManager`)
- [x] Added config-driven budget controls:
  - [x] total portfolio exposure cap
  - [x] per-strategy exposure cap
  - [x] per-index exposure cap
  - [x] min/max allocation guardrails
- [x] Added dynamic sizing multipliers:
  - [x] confidence-based scaling
  - [x] performance-state scaling (drawdown reduce / consistency boost)
  - [x] risk-state scaling (`NORMAL` / `REDUCED` / `HALTED`)
- [x] Added stateful exposure tracking with TTL and release events
- [x] Added strict Layer 7 output contract:
  - [x] sized signal stream for Layer 8: `market.<index>.signals.sized`
  - [x] capital audit stream: `market.<index>.capital.audit`
- [x] Added canonical publisher contract (`CapitalPublisher`)
- [x] Added canonical Layer 7 tests (`tests/test_layer7_capital_allocator.py`)

**Tests**
- [x] Layer 7 tests: 8/8 passing
- [x] Full regression suite: 172/172 passing after Layer 7 completion

**DONE Criteria** ✅
- [x] Layer 7 outputs sized signals only (no orders/execution)
- [x] Capital decisions are deterministic, bounded, and explainable
- [x] Over-allocation is blocked with explicit reason codes

---

## Layer 8 Detail — Risk Engine ✅

**Completed in this slice**
- [x] Added canonical Layer 8 risk engine (`RiskEngine`)
- [x] Added runtime config manager + validation (`RiskConfigManager`)
- [x] Added strict input/output contract:
  - [x] input stream: `market.<index>.signals.sized` (`signal_sized`)
  - [x] pass stream: `market.<index>.signals.risk_validated`
  - [x] fail stream: `market.<index>.risk.breach`
  - [x] audit stream: `market.<index>.signals.audit`
- [x] Added multi-level risk checks:
  - [x] signal-level (confidence, freshness, valid allocation)
  - [x] strategy-level (cooldown, max open trades, drawdown guard)
  - [x] portfolio-level (total/index exposure limits, max capital per trade)
  - [x] position-overlap guard (same strike/direction/expiry)
- [x] Added volatility guard with Layer 4b context:
  - [x] PCR extremes
  - [x] gamma instability (abs GEX)
  - [x] optional OI spike block
- [x] Added daily-loss kill switch:
  - [x] auto-activate from PnL threshold
  - [x] block all signals while active
- [x] Added deterministic decision payloads with explicit reason codes
- [x] Added canonical Layer 8 publisher (`RiskPublisher`)
- [x] Added canonical Layer 8 tests (`tests/test_layer8_risk_engine.py`)

**Tests**
- [x] Layer 8 tests: 7/7 passing
- [x] Full regression suite: 179/179 passing after Layer 8 completion

**DONE Criteria** ✅
- [x] Layer 8 performs risk validation only (no execution, no strategy logic)
- [x] Every blocked decision is explainable via reason list
- [x] Pass/fail routing is strict and replay-deterministic

---

## Layer 9 Detail — Paper → Live Graduation Gate ✅

**Completed in this slice**
- [x] Added canonical Layer 9 graduation gate (`GraduationGate`)
- [x] Added runtime config manager + validation (`GraduationConfigManager`)
- [x] Added mandatory per-(strategy_name, variant_id) state machine:
  - [x] `PAPER`
  - [x] `CANDIDATE`
  - [x] `LIVE`
  - [x] `SUSPENDED`
- [x] Added config-driven promotion criteria:
  - [x] min trades
  - [x] min active days
  - [x] min win rate
  - [x] max drawdown
  - [x] max slippage
  - [x] min fill rate
- [x] Added stability requirement:
  - [x] sustained passing windows before LIVE promotion
- [x] Added shadow-mode integration:
  - [x] optional shadow-pass requirement before promotion
- [x] Added LIVE regression detection:
  - [x] rollback to PAPER on moderate degradation
  - [x] suspend on severe degradation
- [x] Added strict output contract:
  - [x] `market.<index>.strategy.lifecycle`
  - [x] `market.<index>.strategy.audit`
- [x] Added canonical Layer 9 publisher (`GraduationPublisher`)
- [x] Added canonical Layer 9 tests (`tests/test_layer9_graduation_gate.py`)

**Tests**
- [x] Layer 9 tests: 5/5 passing
- [x] Full regression suite: 184/184 passing after Layer 9 completion

**DONE Criteria** ✅
- [x] Graduation logic is stateful, deterministic, and per strategy+variant
- [x] Promotion requires stability, not one-off spikes
- [x] Regression in LIVE auto-triggers rollback/suspend decisions

---

## Layer 10 Detail — Order Management System (OMS) ✅

**Completed in this slice**
- [x] Added canonical OMS core engine (`OrderManagementSystem`)
- [x] Added runtime config manager + validation (`OMSConfigManager`)
- [x] Added explicit signal -> order intent translation:
  - [x] quantity from `allocated_capital / price`
  - [x] config-driven order type (`MARKET` / `LIMIT`)
- [x] Added strict idempotency + replay safety:
  - [x] deterministic idempotency key (`strategy + variant + symbol + strike + timestamp`)
  - [x] duplicate key ignore on replays/retries
- [x] Added deterministic order state machine:
  - [x] `NEW -> VALIDATED -> SENT`
  - [x] `SENT/ACKNOWLEDGED -> PARTIAL_FILLED/FILLED/REJECTED`
  - [x] `FILLED -> CLOSED`
  - [x] invalid transitions rejected and audited
- [x] Added safe retry handling:
  - [x] retry only on configured states
  - [x] bounded retry count
  - [x] no duplicate order creation
- [x] Added position management:
  - [x] net quantity aggregation
  - [x] average price updates
  - [x] realized PnL updates on reduce/flip
- [x] Added canonical OMS publisher (`OMSPublisher`) with strict outputs:
  - [x] `market.<index>.orders.events`
  - [x] `market.<index>.positions.events`
  - [x] `market.<index>.orders.audit`
- [x] Added canonical Layer 10 tests (`tests/test_layer10_oms.py`)

**Tests**
- [x] Layer 10 tests: 6/6 passing
- [x] Full regression suite: 190/190 passing after Layer 10 completion

**DONE Criteria** ✅
- [x] OMS is the single source of truth for order + position state
- [x] Order creation is idempotent and replay-safe
- [x] OMS remains broker-agnostic (no execution adapter logic inside)

---

## Layer 11 Detail — Reconciliation Service ✅

**Completed in this slice**
- [x] Added canonical reconciliation engine (`ReconciliationService`)
- [x] Added runtime config manager + validation (`ReconciliationConfigManager`)
- [x] Added explicit source-of-truth hierarchy:
  - [x] order intent/creation -> OMS truth
  - [x] fills/executions -> broker truth
  - [x] positions -> broker preferred (OMS aligned)
- [x] Added reconciliation grace window to avoid in-flight false positives
- [x] Added reconciliation types:
  - [x] order reconciliation (ghost/unknown/status/fill mismatch)
  - [x] execution reconciliation (missing fill handling)
  - [x] position reconciliation (qty/avg-price/PnL drift)
- [x] Added idempotent auto-corrections for safe mismatches:
  - [x] status sync
  - [x] missing fill sync
  - [x] position sync to broker-preferred state
- [x] Added drift thresholds (warn vs breach severity)
- [x] Added canonical publisher (`ReconciliationPublisher`) with strict outputs:
  - [x] `market.<index>.reconciliation.audit`
  - [x] `market.<index>.reconciliation.breach`
- [x] Added canonical Layer 11 tests (`tests/test_layer11_reconciliation.py`)

**Tests**
- [x] Layer 11 tests: 5/5 passing
- [x] Full regression suite: 195/195 passing after Layer 11 completion

**DONE Criteria** ✅
- [x] Reconciliation is deterministic and replay-safe
- [x] Safe mismatches auto-correct exactly once (idempotent)
- [x] Unsafe mismatches escalate with explicit breach events

---

## Layer 12 Detail — Execution Service ✅

**Completed in this slice**
- [x] Added canonical execution service (`ExecutionService`)
- [x] Added runtime config manager + validation (`ExecutionConfigManager`)
- [x] Added unified execution adapter contract (`ExecutionAdapter`) with two implementations:
  - [x] `PaperExecutionAdapter` (deterministic instant-fill simulation)
  - [x] `LiveExecutionAdapter` (broker client wrapper, same interface)
- [x] Added strict execution flow:
  - [x] consume OMS `SENT` order events only
  - [x] dispatch via selected adapter (paper/live mode)
  - [x] emit normalized execution updates (`ACKNOWLEDGED` / `PARTIAL_FILLED` / `FILLED` / `REJECTED`)
- [x] Added retry handling:
  - [x] retry on temporary errors only
  - [x] bounded by config max retries
  - [x] hard-fail to `REJECTED` when exhausted
- [x] Added callback handling (`broker_callback`) for async ack/fill/reject updates
- [x] Added replay safety:
  - [x] duplicate send-key suppression
  - [x] terminal-order ignore guard
- [x] Added canonical publisher (`ExecutionPublisher`) with strict outputs:
  - [x] `market.<index>.execution.events`
  - [x] `market.<index>.broker.orders`
  - [x] `market.<index>.broker.executions`
  - [x] `market.<index>.execution.audit`
- [x] Added canonical Layer 12 tests (`tests/test_layer12_execution_service.py`)

**Tests**
- [x] Layer 12 tests: 7/7 passing
- [x] Full regression suite: 202/202 passing after Layer 12 completion

**DONE Criteria** ✅
- [x] Execution adapter boundary is isolated from strategy/risk/OMS logic
- [x] Retries are safe and idempotent
- [x] Execution outcomes are deterministically published for OMS/reconciliation consumption

---

## Layer 13 Detail — Support Services ✅

**Completed in this slice**
- [x] Added canonical support hub (`SupportServicesHub`) using event-bus listener pattern
- [x] Added notification service (`NotificationService`):
  - [x] severity levels (`INFO`, `WARNING`, `CRITICAL`)
  - [x] warning throttling + dedupe
  - [x] critical immediate channel fanout contract
- [x] Added scheduler service (`SchedulerService`):
  - [x] timezone-aware scheduling (IST)
  - [x] trading-calendar aware baseline (weekday market routines)
  - [x] configurable market open/close/reset/healthcheck triggers
- [x] Added runtime config integration (`RuntimeConfigController`):
  - [x] validate-before-apply
  - [x] safe fallback to last known good config
  - [x] config version propagation via events
- [x] Added immutable append-only audit service (`AuditService`):
  - [x] write-only append path
  - [x] schema-versioned records
  - [x] idempotent append dedupe
- [x] Added canonical publisher (`SupportPublisher`) with strict outputs:
  - [x] `system.notifications`
  - [x] `system.scheduler.events`
  - [x] `system.config.events`
  - [x] `system.audit.logs`
- [x] Added canonical Layer 13 tests (`tests/test_layer13_support_services.py`)

**Tests**
- [x] Layer 13 tests: 5/5 passing
- [x] Full regression suite: 207/207 passing after Layer 13 completion

**DONE Criteria** ✅
- [x] Support services are fully decoupled and event-driven
- [x] Runtime config reload is safe and reversible
- [x] Audit log behavior is immutable-style and append-only

---

## Layer 14 Detail — Disaster Recovery ✅

**Completed in this slice**
- [x] Added canonical disaster recovery service (`DisasterRecoveryService`)
- [x] Added runtime config manager + validation (`RecoveryConfigManager`)
- [x] Added checkpoint persistence contract:
  - [x] service/topic/partition/offset/state-hash checkpoints
  - [x] monotonic offset guard (reject regression)
- [x] Added deterministic replay flow:
  - [x] replay event application with idempotent dedupe (`event_id`)
  - [x] bounded processed-event cache
- [x] Added emergency controls:
  - [x] `EMERGENCY_STOP`
  - [x] `RESUME`
  - [x] `START_RECOVERY`
  - [x] `COMPLETE_RECOVERY`
- [x] Added startup recovery summary:
  - [x] deterministic checkpoint snapshot emission
- [x] Added canonical recovery publisher (`DisasterRecoveryPublisher`) with strict outputs:
  - [x] `system.recovery.events`
  - [x] `system.recovery.audit`
- [x] Added canonical Layer 14 tests (`tests/test_layer14_disaster_recovery.py`)

**Tests**
- [x] Layer 14 tests: 5/5 passing
- [x] Full regression suite: 212/212 passing after Layer 14 completion

**DONE Criteria** ✅
- [x] Crash/restart replay is deterministic and deduplicated
- [x] Recovery controls are explicit and auditable
- [x] Restart path avoids duplicate actions via replay guards

---

## Layer 15 Detail — Security Layer ✅

**Tasks**
- [x] Added canonical Layer 15 security orchestration (`SecurityLayer`)
  - [x] external boundary auth flow: JWT verify + IP whitelist + per-IP rate-limit + RBAC/action checks
  - [x] internal boundary auth flow: service-token verify + action authorization
  - [x] explicit trust-boundary toggles:
    - [x] `external_enforce_ip_whitelist`
    - [x] `internal_require_service_token`
- [x] Added config-reloadable Layer 15 policy manager:
  - [x] schema validation for role/action matrix
  - [x] runtime versioned reload (`config_version`) without process restart
- [x] Added canonical authorization exception (`AuthorizationError`) for role/action denials
- [x] Added canonical Layer 15 security publisher (`SecurityAuditPublisher`) with strict output:
  - [x] `system.security.audit`
- [x] Exported Layer 15 API in `bdts.security`
- [x] Added canonical Layer 15 tests (`tests/test_layer15_security_integration.py`)

**Tests**
- [x] Layer 15 tests: 5/5 passing
- [x] Full regression suite: 217/217 passing after Layer 15 completion

**DONE Criteria** ✅
- [x] External entry points enforce authentication + authorization + edge safety controls
- [x] Internal service boundaries enforce lightweight authenticated calls
- [x] Security decisions are auditable with correlation id and deterministic reason mapping

---

## Layer 16 Detail — Compliance / Reporting ✅

**Completed in this slice**
- [x] Added canonical Layer 16 compliance service (`ComplianceService`)
- [x] Added runtime config manager + validation (`ComplianceConfigManager`)
- [x] Added deterministic daily report generation:
  - [x] per-day totals (trades, wins/losses, realized/unrealized PnL)
  - [x] risk summary (kill-switch counts + breach reason counts)
  - [x] operations summary (manual interventions + reconciliation high unresolved count)
  - [x] fixed session metadata (`start/end`) + timezone (`Asia/Kolkata`)
- [x] Added immutable-style audit export behavior:
  - [x] idempotent event ingestion (event-id dedupe)
  - [x] append-only audit records per day
  - [x] deterministic day finalization (`finalize_day`) with stable report/export snapshot
- [x] Added config-driven breach detection rules:
  - [x] execution outside trading window
  - [x] execution without risk-approved correlation id
  - [x] reconciliation high unresolved
  - [x] missing mandatory audit fields
  - [x] risk/exposure override detection
- [x] Added canonical Layer 16 publisher (`CompliancePublisher`) with strict outputs:
  - [x] `system.compliance.daily_report`
  - [x] `system.compliance.breach`
  - [x] `system.compliance.audit_export`
- [x] Added canonical Layer 16 tests (`tests/test_layer16_compliance_reporting.py`)

**Tests**
- [x] Layer 16 tests: 6/6 passing
- [x] Full regression suite: 235/235 passing after Layer 16 completion

**DONE Criteria** ✅
- [x] Compliance outputs are deterministic and idempotent
- [x] Breach logic is config-driven and auditable
- [x] Reports/exports are read-process-report only (no strategy/risk/execution mutation)

---

## Layer 17 Detail — Observability ✅

**Completed in this slice**
- [x] Added canonical Layer 17 observability service (`ObservabilityService`)
- [x] Added runtime config manager + validation (`ObservabilityConfigManager`)
- [x] Added metrics aggregation contracts:
  - [x] latency avg (`latency_avg_ms`)
  - [x] throughput (`throughput_per_sec`)
  - [x] error rate (`error_rate`)
  - [x] queue lag (`queue_lag`, `queue_lag_max`)
  - [x] per-layer counters (`events_total`, `errors_total`)
- [x] Added health-state model:
  - [x] `HEALTHY`
  - [x] `DEGRADED`
  - [x] `DOWN`
  - [x] heartbeat staleness checks + dependency status integration
- [x] Added alert engine with severity + controls:
  - [x] `INFO`, `WARNING`, `CRITICAL`
  - [x] metric-threshold alerts (error-rate, queue-lag)
  - [x] health-status alerts (degraded/down)
  - [x] dedupe + throttle behavior
- [x] Added canonical Layer 17 publisher (`ObservabilityPublisher`) with strict outputs:
  - [x] `system.observability.metrics`
  - [x] `system.observability.health`
  - [x] `system.observability.alerts`
- [x] Added canonical Layer 17 tests (`tests/test_layer17_observability.py`)

**Tests**
- [x] Layer 17 tests: 5/5 passing
- [x] Full regression suite: 240/240 passing after Layer 17 completion

**DONE Criteria** ✅
- [x] Metrics, health, and alerts are deterministic and replay-safe
- [x] Alert noise is controlled using dedupe/throttle rules
- [x] Observability remains decoupled from strategy/risk/order logic

---

## Layer 18 Detail — Model / Strategy Performance Tracker ✅

**Completed in this slice**
- [x] Added canonical Layer 18 performance tracker service (`PerformanceTrackerService`)
- [x] Added runtime config manager + validation (`PerformanceConfigManager`)
- [x] Added per-strategy/per-variant daily tracking:
  - [x] realized PnL
  - [x] wins/losses + win rate
  - [x] max drawdown
  - [x] avg slippage
  - [x] fill rate
- [x] Added config-driven degradation detection:
  - [x] warning and critical thresholds for drawdown
  - [x] warning and critical thresholds for win rate
  - [x] warning and critical thresholds for slippage
  - [x] warning and critical thresholds for fill rate
  - [x] minimum trades guard before degradation evaluation
- [x] Added degradation alert emission contract (`STRATEGY_DEGRADATION`)
- [x] Added canonical Layer 18 publisher (`PerformancePublisher`) with strict outputs:
  - [x] `system.performance.summary`
  - [x] `system.performance.degradation`
- [x] Added canonical Layer 18 tests (`tests/test_layer18_performance_tracker.py`)

**Tests**
- [x] Layer 18 tests: 4/4 passing
- [x] Full regression suite: 244/244 passing after Layer 18 completion

**DONE Criteria** ✅
- [x] Daily performance summaries are deterministic and idempotent
- [x] Degradation detection is fully config-driven
- [x] Tracker remains read/process/report only (no strategy or execution mutation)

---

## Layer 20 Detail — API Gateway + Frontend Backend ✅

**Completed in this slice**
- [x] Added canonical Layer 20 FastAPI app factory (`create_app`) in `bdts.api`
- [x] Added canonical runtime entrypoint (`python -m bdts.main`) for `make paper` / `make live`
- [x] Added external API security enforcement:
  - [x] JWT bearer authentication
  - [x] Layer 15 RBAC action checks (`VIEW_DASHBOARD`, `VIEW_METRICS`, `LIFECYCLE_CONTROL`)
  - [x] API rate-limit behavior inherited through `SecurityLayer`
- [x] Added gateway health endpoints:
  - [x] `GET /health`
  - [x] `GET /health/auth` (Layer 19 auth health passthrough)
- [x] Added control endpoints for operator workflows:
  - [x] `POST /api/v1/system/control/pause`
  - [x] `POST /api/v1/system/control/resume`
  - [x] `GET /api/v1/system/status`
- [x] Added performance read endpoint:
  - [x] `GET /api/v1/performance/latest`
- [x] Added live WebSocket contract:
  - [x] `GET /ws/live?token=<jwt>`
  - [x] initial snapshot payload + ping/pong
- [x] Added canonical Layer 20 tests (`tests/test_layer20_api_gateway.py`)
- [x] Added runtime entrypoint tests (`tests/test_main_entrypoint.py`)

**Tests**
- [x] Layer 20 tests: 5/5 passing
- [x] Runtime entrypoint tests: 2/2 passing
- [x] Full regression suite: 258/258 passing after Layer 20 runtime completion

**DONE Criteria** ✅
- [x] One secure gateway surface exists for operator/dashboard access
- [x] Control actions are role-protected and auditable through security layer
- [x] Live read path is available over WebSocket for frontend/dashboard integration

---

## Layer Separation Rule (Mandatory)

To keep the system scalable and debuggable, Kafka and signal detection must remain separate:

- Kafka (Layer 3) is **data transport only**:
  - topic routing
  - partitioning
  - delivery/retry/idempotency
  - retention/replay
- Explosion detection logic is **processing only** (Layer 4/5):
  - sliding-window strike state
  - explosive move rules
  - confidence scoring
  - dedupe/cooldown and signal generation

Hard rule:
- Layer 3 MUST NOT contain strategy/detection business logic.
- Processing layers MUST NOT embed broker transport behavior.

This separation is a non-negotiable architecture rule for all future AI/developer contributions.

---

## Next Step Roadmap (Post Layer 3 Foundation)

1. Kafka Streams / Flink implementation for stateful explosion detection pipeline
2. Confidence scoring module (AI-assisted) with deterministic fallback
3. Auto-trading agent integration (signals -> risk -> OMS) with strict circuit-breaker controls

---

## Decision Log

> Record all major design decisions made during the build.

| Date | Decision | Reason |
|------|----------|--------|
| 2026-03-28 | Build from scratch | Existing codebase has 3 execution engines, scattered state, no Kafka/Redis/TimescaleDB. Redesigning would take longer than rebuilding clean. |
| 2026-03-28 | Canonical layers are fixed; early work is tracked as Foundation milestones | Prevents future AI/developers from mislabeling config as Layer 1 or security as Layer 2. Architecture numbering remains stable even when implementation order differs. |
| 2026-03-28 | Kafka as message bus | Decouples all layers. Any service restarts without affecting others. Natural replay for disaster recovery. |
| 2026-03-28 | Enforce Layer 3 transport-only and keep explosion detector in Layer 4/5 | Clear separation of concerns prevents tight coupling, improves debugging, and enables independent scaling of data-plane and decision-plane workloads. |
| 2026-03-28 | Layer 4b Greeks must be computed internally (Black-Scholes baseline) | Removes external API dependency, keeps replay deterministic, and preserves consistent feature generation across live and backtest modes. |
| 2026-03-28 | Layer 4c uses non-blocking buffered writes with deterministic topic-to-sink routing | Prevents ingest stalls during downstream DB latency while keeping replay/idempotency behavior testable and reproducible. |
| 2026-03-28 | Layer 5 consumes merged 4a + 4b snapshots with derivatives-aware scoring | Ensures signal decisions use both price and positioning context (Max Pain/Gamma/OI), improving explainability and reducing single-feature bias. |
| 2026-03-28 | Layer 5 hardened as config-first registry with deterministic A/B + explainability trace | Enables runtime tuning and controlled experimentation without redeploy while keeping every emitted signal reproducible and debuggable. |
| 2026-03-28 | Layer 6 enforces strict raw/validated/audit signal topic split with stateful lifecycle gates | Prevents policy ambiguity and gives deterministic governance (allow/block/shadow) with full traceability before downstream risk/execution layers. |
| 2026-03-29 | Layer 7 capital sizing uses config-driven caps plus performance/risk multipliers | Keeps position sizing adaptive but bounded, ensuring consistent capital discipline before Layer 8 risk checks. |
| 2026-03-29 | Layer 8 enforces multi-level pre-trade risk with kill switch and volatility guards | Separates “should trade at all” from sizing, preventing stale/high-risk/overlap trades from reaching execution path. |
| 2026-03-29 | Layer 9 implemented as per-strategy/variant graduation state machine | Prevents premature live promotion by requiring sustained stability and supports automatic live regression rollback/suspend governance. |
| 2026-03-29 | Layer 10 OMS enforces idempotent intent translation with strict state transitions | Keeps order/position state deterministic and replay-safe while separating OMS state logic from downstream broker execution adapters. |
| 2026-03-29 | Layer 11 reconciliation uses broker-preferred execution/position truth with idempotent sync | Detects and safely corrects state drift while escalating high-risk mismatches (unknown orders, major drifts) without creating correction loops. |
| 2026-03-29 | Layer 12 executes through a unified paper/live adapter with deterministic callbacks | Preserves a single execution contract across modes and ensures retry/callback behavior is auditable without polluting OMS with broker logic. |
| 2026-03-29 | Layer 13 support services enforce event-driven ops with immutable audit and safe config reload | Improves live operability by making notifications/scheduling/config/audit decoupled, controllable, and failure-resilient. |
| 2026-03-29 | Layer 14 recovery enforces checkpoint monotonicity and replay dedupe with emergency controls | Ensures restart safety by preventing duplicate actions while preserving deterministic recovery state reconstruction. |
| 2026-03-29 | Layer 15 integrated as trust-boundary security orchestration with RBAC and audit events | Enforces consistent authN/authZ across external/internal boundaries while keeping checks deterministic, reloadable, and traceable via `system.security.audit`. |
| 2026-03-29 | Layer 1 completed with self-healing Fyers ingestion (auth refresh, retry/backoff, normalized tick + heartbeat publish) | Closes live-connectivity gaps while keeping ingestion autonomous and resilient to transient network/auth failures before Layer 2 validation and Layer 3 transport. |
| 2026-03-29 | Layer 2 completed with strict schema contracts and per-type dead-letter routing | Prevents silent data-shape drift by enforcing deterministic validation and standardized reject events before downstream feature/signal layers consume data. |
| 2026-03-29 | Layer 16 implemented as deterministic compliance/reporting with immutable daily finalization | Ensures regulator/review-ready auditability by separating read/process/report controls from trading logic and enforcing repeatable breach/report outcomes. |
| 2026-03-29 | Layer 17 implemented with metric aggregation + health-state + alert dedupe/throttle controls | Improves production operability by surfacing latency/throughput/error/lag and reducing alert fatigue while keeping observability deterministic and decoupled. |
| 2026-03-29 | Layer 18 implemented with per-strategy daily scoring + config-driven degradation alerts | Enables continuous strategy quality governance by detecting performance drift early without coupling tracker logic to execution/risk decisions. |
| 2026-03-29 | Layer 19 implemented with auth lifecycle + Redis token-store contract + 08:50 IST pre-market trigger | Ensures broker token continuity and explicit halt-on-invalid behavior so market connectivity failures become deterministic, observable, and recoverable. |
| 2026-03-29 | Layer 20 implemented as JWT/RBAC-protected FastAPI gateway with live WebSocket contract | Provides a single secure operator interface surface while preserving strict separation from core strategy/risk/execution business logic. |
| 2026-03-29 | Added canonical runtime entrypoint (`python -m bdts.main`) for make-based startup | Closes operational gap so non-programmer usage can start paper/live mode with one command while preserving env/config/secrets startup guards. |
| 2026-03-29 | Added one-command local runtime (`scripts/local_stack.sh`) with Docker infra + preflight checks | Simplifies non-programmer operation by starting Kafka/Redis/Postgres and app startup flow deterministically with explicit readiness validation. |
| 2026-03-28 | TimescaleDB for candles | Purpose-built for time-series. 100× faster than flat files for backtesting queries. |
| 2026-03-28 | Redis for live state | Sub-millisecond read/write. Replaces scattered JSON state files across old system. |
| 2026-03-28 | Lottery options strategy | Deep OTM options (₹10–100 premium) in strong breakout regimes. Target 10× premium. Stop at −70%. |

---

## Local Runtime (One Command)

Use this for full local bring-up:

1. `source scripts/gateway_helpers.sh`
2. `bdts_local_run`

This will start:
- Kafka (Redpanda-compatible broker) on `127.0.0.1:9092`
- Redis on `127.0.0.1:6379`
- Postgres on `127.0.0.1:5432`
- BDTS API on `127.0.0.1:8000`

Additional helper commands:
- `bdts_local_up`
- `bdts_local_status`
- `bdts_preflight`
- `bdts_local_down`

Equivalent Make targets:
- `make infra-up`
- `make infra-status`
- `make preflight`
- `make run-local`

*End of document.*
Index master data support:
- DB-backed index constituent store added for `NIFTY50`, `SENSEX`, and `BANKNIFTY`
- Official-source seeding flow added for NSE index CSVs and BSE Sensex constituent reference
- Terminal helpers added to seed and inspect index memberships before building strategy universes
- Continuous DB-backed watchlist ingestion runner added with IST market-hours awareness for live runtime use
