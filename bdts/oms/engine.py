"""
Canonical Layer 10: Order Management System (OMS).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import math
from typing import Any


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _to_iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat()


_VALID_STATES = {
    "NEW",
    "VALIDATED",
    "SENT",
    "ACKNOWLEDGED",
    "PARTIAL_FILLED",
    "FILLED",
    "REJECTED",
    "CLOSED",
}

_TRANSITIONS: dict[str, set[str]] = {
    "NEW": {"VALIDATED"},
    "VALIDATED": {"SENT"},
    "SENT": {"ACKNOWLEDGED", "PARTIAL_FILLED", "FILLED", "REJECTED"},
    "ACKNOWLEDGED": {"PARTIAL_FILLED", "FILLED", "REJECTED"},
    "PARTIAL_FILLED": {"PARTIAL_FILLED", "FILLED", "REJECTED"},
    "FILLED": {"CLOSED"},
    "REJECTED": set(),
    "CLOSED": set(),
}


@dataclass(frozen=True)
class OMSConfig:
    config_version: str
    order_type: str
    quantity_rounding: str
    max_retries: int
    retry_on_states: tuple[str, ...]
    default_price_source: str


def default_layer10_config() -> dict[str, Any]:
    return {
        "config_version": "layer10.v1",
        "order_intent": {
            "order_type": "MARKET",
            "quantity_rounding": "floor",
            "default_price_source": "ltp",
        },
        "retry": {
            "max_retries": 2,
            "retry_on_states": ["SENT"],
        },
    }


class OMSConfigManager:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._raw = default_layer10_config()
        if config is not None:
            self.reload(config)

    def reload(self, config: dict[str, Any]) -> None:
        merged = _deep_merge(default_layer10_config(), config)
        self._validate(merged)
        self._raw = merged

    @property
    def parsed(self) -> OMSConfig:
        oi = self._raw["order_intent"]
        rt = self._raw["retry"]
        return OMSConfig(
            config_version=str(self._raw.get("config_version", "layer10.unknown")),
            order_type=str(oi["order_type"]).upper(),
            quantity_rounding=str(oi["quantity_rounding"]).lower(),
            max_retries=int(rt["max_retries"]),
            retry_on_states=tuple(str(x).upper() for x in rt.get("retry_on_states", ["SENT"])),
            default_price_source=str(oi.get("default_price_source", "ltp")),
        )

    def _validate(self, cfg: dict[str, Any]) -> None:
        if not isinstance(cfg, dict):
            raise ValueError("layer10 config must be object")
        order_type = str(cfg["order_intent"]["order_type"]).upper()
        if order_type not in {"MARKET", "LIMIT"}:
            raise ValueError("order_intent.order_type must be MARKET/LIMIT")
        rounding = str(cfg["order_intent"]["quantity_rounding"]).lower()
        if rounding not in {"floor", "round", "ceil"}:
            raise ValueError("order_intent.quantity_rounding must be floor/round/ceil")
        if int(cfg["retry"]["max_retries"]) < 0:
            raise ValueError("retry.max_retries must be >= 0")


@dataclass
class _Order:
    order_id: str
    idempotency_key: str
    index: str
    strategy_name: str
    variant_id: str
    symbol: str
    strike: float
    option_type: str
    signal_type: str
    quantity: int
    price: float
    order_type: str
    state: str
    retry_count: int
    filled_qty: int = 0
    avg_fill_price: float = 0.0
    transition_log: list[tuple[str, str]] | None = None

    def __post_init__(self) -> None:
        if self.transition_log is None:
            self.transition_log = []


@dataclass
class _Position:
    symbol: str
    strike: float
    option_type: str
    net_quantity: int
    avg_price: float
    realized_pnl: float
    unrealized_pnl: float
    updated_at: datetime


@dataclass(frozen=True)
class OMSResult:
    order_events: tuple[dict[str, Any], ...]
    position_events: tuple[dict[str, Any], ...]
    audit_events: tuple[dict[str, Any], ...]


class OrderManagementSystem:
    """
    OMS responsibilities:
    - translate risk-validated signal -> order intent
    - enforce idempotency / replay safety
    - manage deterministic order state transitions
    - maintain net position state
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._cfg_mgr = OMSConfigManager(config)
        self._orders_by_id: dict[str, _Order] = {}
        self._order_id_by_idem_key: dict[str, str] = {}
        self._positions: dict[tuple[str, float, str], _Position] = {}

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)

    def process_event(self, event: dict[str, Any]) -> OMSResult:
        stream = str(event.get("stream", "")).strip()
        payload = dict(event.get("payload", {}) or {})

        if stream == "signal_risk_validated":
            return self._on_signal(payload, event.get("index", payload.get("index", "")))
        if stream == "execution_update":
            return self._on_execution_update(payload)
        if stream == "retry_order":
            return self._on_retry(payload)
        return OMSResult(order_events=(), position_events=(), audit_events=())

    def _on_signal(self, signal: dict[str, Any], index_raw: Any) -> OMSResult:
        cfg = self._cfg_mgr.parsed
        index = str(index_raw).strip() or str(signal.get("index", "")).strip()
        strategy = str(signal.get("strategy_name", "")).strip()
        variant = str(signal.get("variant_id", "v1")).strip() or "v1"
        symbol = str(signal.get("symbol", "")).strip()
        strike = float(signal.get("strike", 0.0) or 0.0)
        option_type = str(signal.get("option_type", "")).upper()
        signal_type = str(signal.get("signal_type", "")).upper()
        timestamp = _parse_ts(signal.get("timestamp"))
        idem = _idempotency_key(strategy, variant, symbol, strike, timestamp)

        if idem in self._order_id_by_idem_key:
            return OMSResult(
                order_events=(),
                position_events=(),
                audit_events=(
                    {
                        "timestamp": _to_iso(timestamp),
                        "decision": "IGNORE",
                        "reason": "DUPLICATE_IDEMPOTENCY_KEY",
                        "idempotency_key": idem,
                    },
                ),
            )

        allocated = float(((signal.get("capital") or {}).get("allocated_inr")) or signal.get("allocated_capital", 0.0) or 0.0)
        price = _extract_price(signal, cfg.default_price_source)
        if allocated <= 0 or price <= 0 or not strategy or not symbol or strike <= 0 or option_type not in {"CE", "PE"}:
            return OMSResult(
                order_events=(),
                position_events=(),
                audit_events=(
                    {
                        "timestamp": _to_iso(timestamp),
                        "decision": "REJECT",
                        "reason": "INVALID_ORDER_INTENT_INPUT",
                        "idempotency_key": idem,
                    },
                ),
            )

        quantity = _quantity_from_capital(allocated, price, cfg.quantity_rounding)
        if quantity < 1:
            return OMSResult(
                order_events=(),
                position_events=(),
                audit_events=(
                    {
                        "timestamp": _to_iso(timestamp),
                        "decision": "REJECT",
                        "reason": "ZERO_QUANTITY",
                        "idempotency_key": idem,
                    },
                ),
            )

        order_id = _order_id_from_key(idem)
        order = _Order(
            order_id=order_id,
            idempotency_key=idem,
            index=index,
            strategy_name=strategy,
            variant_id=variant,
            symbol=symbol,
            strike=strike,
            option_type=option_type,
            signal_type=signal_type,
            quantity=quantity,
            price=price,
            order_type=cfg.order_type,
            state="NEW",
            retry_count=0,
        )
        self._orders_by_id[order_id] = order
        self._order_id_by_idem_key[idem] = order_id

        events: list[dict[str, Any]] = []
        events.append(self._transition(order, "VALIDATED", timestamp))
        events.append(self._transition(order, "SENT", timestamp))
        audit = {
            "timestamp": _to_iso(timestamp),
            "decision": "CREATE_ORDER",
            "order_id": order_id,
            "idempotency_key": idem,
            "state": order.state,
        }
        return OMSResult(order_events=tuple(events), position_events=(), audit_events=(audit,))

    def _on_execution_update(self, payload: dict[str, Any]) -> OMSResult:
        order_id = str(payload.get("order_id", "")).strip()
        state = str(payload.get("state", "")).upper()
        ts = _parse_ts(payload.get("timestamp"))
        if order_id not in self._orders_by_id or state not in _VALID_STATES:
            return OMSResult(order_events=(), position_events=(), audit_events=())
        order = self._orders_by_id[order_id]

        if state not in _TRANSITIONS.get(order.state, set()):
            audit = {
                "timestamp": _to_iso(ts),
                "decision": "REJECT_TRANSITION",
                "order_id": order_id,
                "from_state": order.state,
                "to_state": state,
            }
            return OMSResult(order_events=(), position_events=(), audit_events=(audit,))

        order_event = self._transition(order, state, ts)
        position_events: list[dict[str, Any]] = []
        if state in {"PARTIAL_FILLED", "FILLED"}:
            fill_qty = int(payload.get("fill_qty", 0) or 0)
            fill_price = float(payload.get("fill_price", order.price) or order.price)
            if fill_qty > 0:
                order.filled_qty = min(order.quantity, order.filled_qty + fill_qty)
                order.avg_fill_price = _weighted_avg(order.avg_fill_price, order.filled_qty - fill_qty, fill_price, fill_qty)
                position_events.append(self._apply_fill(order=order, fill_qty=fill_qty, fill_price=fill_price, ts=ts))
        if state == "CLOSED":
            position_events.append(self._close_if_zero(order, ts))

        return OMSResult(order_events=(order_event,), position_events=tuple(x for x in position_events if x), audit_events=())

    def _on_retry(self, payload: dict[str, Any]) -> OMSResult:
        cfg = self._cfg_mgr.parsed
        order_id = str(payload.get("order_id", "")).strip()
        ts = _parse_ts(payload.get("timestamp"))
        if order_id not in self._orders_by_id:
            return OMSResult(order_events=(), position_events=(), audit_events=())
        order = self._orders_by_id[order_id]
        if order.state not in cfg.retry_on_states:
            audit = {
                "timestamp": _to_iso(ts),
                "decision": "RETRY_SKIPPED",
                "reason": "STATE_NOT_RETRYABLE",
                "order_id": order_id,
                "state": order.state,
            }
            return OMSResult(order_events=(), position_events=(), audit_events=(audit,))
        if order.retry_count >= cfg.max_retries:
            audit = {
                "timestamp": _to_iso(ts),
                "decision": "RETRY_SKIPPED",
                "reason": "MAX_RETRIES_REACHED",
                "order_id": order_id,
                "retry_count": order.retry_count,
            }
            return OMSResult(order_events=(), position_events=(), audit_events=(audit,))

        order.retry_count += 1
        # Replay-safe: resend existing order intent without new order creation.
        event = self._serialize_order_event(order, ts, "SENT", note="RETRY")
        audit = {
            "timestamp": _to_iso(ts),
            "decision": "RETRY_SENT",
            "order_id": order_id,
            "retry_count": order.retry_count,
        }
        return OMSResult(order_events=(event,), position_events=(), audit_events=(audit,))

    def _transition(self, order: _Order, to_state: str, ts: datetime) -> dict[str, Any]:
        from_state = order.state
        order.state = to_state
        order.transition_log.append((from_state, to_state))
        return self._serialize_order_event(order, ts, to_state, from_state=from_state)

    def _serialize_order_event(
        self,
        order: _Order,
        ts: datetime,
        state: str,
        from_state: str | None = None,
        note: str | None = None,
    ) -> dict[str, Any]:
        out = {
            "order_id": order.order_id,
            "idempotency_key": order.idempotency_key,
            "strategy_name": order.strategy_name,
            "variant_id": order.variant_id,
            "index": order.index,
            "symbol": order.symbol,
            "strike": order.strike,
            "option_type": order.option_type,
            "signal_type": order.signal_type,
            "quantity": order.quantity,
            "price": order.price,
            "order_type": order.order_type,
            "state": state,
            "retry_count": order.retry_count,
            "timestamp": _to_iso(ts),
        }
        if from_state is not None:
            out["from_state"] = from_state
        if note:
            out["note"] = note
        return out

    def _apply_fill(self, order: _Order, fill_qty: int, fill_price: float, ts: datetime) -> dict[str, Any]:
        key = (order.symbol, order.strike, order.option_type)
        pos = self._positions.get(key)
        signed_qty = fill_qty if order.signal_type == "BUY" else -fill_qty
        if pos is None:
            pos = _Position(
                symbol=order.symbol,
                strike=order.strike,
                option_type=order.option_type,
                net_quantity=signed_qty,
                avg_price=fill_price,
                realized_pnl=0.0,
                unrealized_pnl=0.0,
                updated_at=ts,
            )
            self._positions[key] = pos
        else:
            prev_qty = pos.net_quantity
            new_qty = prev_qty + signed_qty
            if prev_qty == 0 or (prev_qty > 0 and signed_qty > 0) or (prev_qty < 0 and signed_qty < 0):
                abs_prev = abs(prev_qty)
                abs_add = abs(signed_qty)
                total = abs_prev + abs_add
                pos.avg_price = _weighted_avg(pos.avg_price, abs_prev, fill_price, abs_add) if total > 0 else fill_price
                pos.net_quantity = new_qty
            else:
                # Reducing or flipping position.
                close_qty = min(abs(prev_qty), abs(signed_qty))
                if prev_qty > 0:  # closing long with sell
                    pos.realized_pnl += (fill_price - pos.avg_price) * close_qty
                else:  # closing short with buy
                    pos.realized_pnl += (pos.avg_price - fill_price) * close_qty
                pos.net_quantity = new_qty
                if pos.net_quantity == 0:
                    pos.avg_price = 0.0
                elif abs(signed_qty) > abs(prev_qty):
                    pos.avg_price = fill_price
            pos.updated_at = ts

        return {
            "symbol": pos.symbol,
            "strike": pos.strike,
            "option_type": pos.option_type,
            "net_quantity": pos.net_quantity,
            "avg_price": round(pos.avg_price, 4),
            "unrealized_pnl": round(pos.unrealized_pnl, 4),
            "realized_pnl": round(pos.realized_pnl, 4),
            "timestamp": _to_iso(ts),
        }

    def _close_if_zero(self, order: _Order, ts: datetime) -> dict[str, Any] | None:
        key = (order.symbol, order.strike, order.option_type)
        pos = self._positions.get(key)
        if pos is None:
            return None
        if pos.net_quantity == 0:
            return {
                "symbol": pos.symbol,
                "strike": pos.strike,
                "option_type": pos.option_type,
                "net_quantity": pos.net_quantity,
                "avg_price": round(pos.avg_price, 4),
                "unrealized_pnl": round(pos.unrealized_pnl, 4),
                "realized_pnl": round(pos.realized_pnl, 4),
                "timestamp": _to_iso(ts),
            }
        return None


def _extract_price(signal: dict[str, Any], default_source: str) -> float:
    if default_source in {"ltp", "price"}:
        val = signal.get(default_source)
        if val is not None:
            return float(val)
    context = signal.get("context", {})
    if isinstance(context, dict):
        for key in ("ltp", "price", "close"):
            if context.get(key) is not None:
                return float(context[key])
    if signal.get("price") is not None:
        return float(signal["price"])
    if signal.get("ltp") is not None:
        return float(signal["ltp"])
    return 0.0


def _quantity_from_capital(allocated: float, price: float, rounding: str) -> int:
    raw = allocated / price
    if rounding == "ceil":
        return int(math.ceil(raw))
    if rounding == "round":
        return int(round(raw))
    return int(math.floor(raw))


def _weighted_avg(p1: float, q1: int, p2: float, q2: int) -> float:
    total = q1 + q2
    if total <= 0:
        return 0.0
    return ((p1 * q1) + (p2 * q2)) / total


def _idempotency_key(strategy: str, variant: str, symbol: str, strike: float, ts: datetime) -> str:
    return f"{strategy}:{variant}:{symbol}:{strike}:{_to_iso(ts)}"


def _order_id_from_key(idem_key: str) -> str:
    digest = hashlib.sha256(idem_key.encode("utf-8")).hexdigest()
    return f"ord_{digest[:16]}"


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out

