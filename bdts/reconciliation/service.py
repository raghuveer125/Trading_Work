"""
Canonical Layer 11: Reconciliation Service.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


@dataclass(frozen=True)
class ReconciliationConfig:
    config_version: str
    grace_seconds: int
    qty_warn_threshold: int
    qty_breach_threshold: int
    avg_price_drift_warn_pct: float
    avg_price_drift_breach_pct: float
    pnl_drift_warn_inr: float
    pnl_drift_breach_inr: float


def default_layer11_config() -> dict[str, Any]:
    return {
        "config_version": "layer11.v1",
        "window": {"grace_seconds": 5},
        "drift": {
            "qty_warn_threshold": 1,
            "qty_breach_threshold": 5,
            "avg_price_drift_warn_pct": 0.003,
            "avg_price_drift_breach_pct": 0.01,
            "pnl_drift_warn_inr": 200.0,
            "pnl_drift_breach_inr": 1000.0,
        },
    }


class ReconciliationConfigManager:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._raw = default_layer11_config()
        if config is not None:
            self.reload(config)

    def reload(self, config: dict[str, Any]) -> None:
        merged = _deep_merge(default_layer11_config(), config)
        self._validate(merged)
        self._raw = merged

    @property
    def parsed(self) -> ReconciliationConfig:
        w = self._raw["window"]
        d = self._raw["drift"]
        return ReconciliationConfig(
            config_version=str(self._raw.get("config_version", "layer11.unknown")),
            grace_seconds=int(w["grace_seconds"]),
            qty_warn_threshold=int(d["qty_warn_threshold"]),
            qty_breach_threshold=int(d["qty_breach_threshold"]),
            avg_price_drift_warn_pct=float(d["avg_price_drift_warn_pct"]),
            avg_price_drift_breach_pct=float(d["avg_price_drift_breach_pct"]),
            pnl_drift_warn_inr=float(d["pnl_drift_warn_inr"]),
            pnl_drift_breach_inr=float(d["pnl_drift_breach_inr"]),
        )

    def _validate(self, cfg: dict[str, Any]) -> None:
        if int(cfg["window"]["grace_seconds"]) < 0:
            raise ValueError("window.grace_seconds must be >= 0")


@dataclass(frozen=True)
class ReconciliationResult:
    audits: tuple[dict[str, Any], ...]
    breaches: tuple[dict[str, Any], ...]


@dataclass
class _OrderView:
    order_id: str
    state: str
    qty: int
    filled_qty: int
    avg_price: float
    updated_at: datetime


@dataclass
class _PositionView:
    symbol: str
    strike: float
    option_type: str
    net_qty: int
    avg_price: float
    realized_pnl: float
    updated_at: datetime


class ReconciliationService:
    """
    Truth hierarchy:
    - Intent/order creation: OMS truth
    - Executions/fills: Broker truth
    - Position: Broker preferred
    """

    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._cfg_mgr = ReconciliationConfigManager(config)
        self._oms_orders: dict[str, _OrderView] = {}
        self._broker_orders: dict[str, _OrderView] = {}
        self._oms_positions: dict[tuple[str, float, str], _PositionView] = {}
        self._broker_positions: dict[tuple[str, float, str], _PositionView] = {}
        self._seen_broker_exec_ids: set[str] = set()
        self._applied_corrections: set[str] = set()

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)

    def process_event(self, event: dict[str, Any]) -> ReconciliationResult:
        stream = str(event.get("stream", "")).strip()
        payload = dict(event.get("payload", {}) or {})
        index = str(event.get("index", payload.get("index", ""))).strip() or "NIFTY50"
        ts = _parse_ts(payload.get("timestamp", datetime.now(timezone.utc)))

        if stream == "oms_order_event":
            self._upsert_oms_order(payload, ts)
        elif stream == "broker_order":
            self._upsert_broker_order(payload, ts)
        elif stream == "broker_execution":
            self._apply_broker_execution(payload, ts)
        elif stream == "oms_position_event":
            self._upsert_oms_position(payload, ts)
        elif stream == "broker_position":
            self._upsert_broker_position(payload, ts)
        else:
            return ReconciliationResult(audits=(), breaches=())

        return self._reconcile(index=index, now=ts)

    def _upsert_oms_order(self, p: dict[str, Any], ts: datetime) -> None:
        order_id = str(p.get("order_id", "")).strip()
        if not order_id:
            return
        self._oms_orders[order_id] = _OrderView(
            order_id=order_id,
            state=str(p.get("state", "")).upper(),
            qty=int(p.get("quantity", 0) or 0),
            filled_qty=int(p.get("filled_qty", 0) or 0),
            avg_price=float(p.get("avg_fill_price", p.get("price", 0.0)) or 0.0),
            updated_at=ts,
        )

    def _upsert_broker_order(self, p: dict[str, Any], ts: datetime) -> None:
        order_id = str(p.get("order_id", "")).strip()
        if not order_id:
            return
        self._broker_orders[order_id] = _OrderView(
            order_id=order_id,
            state=str(p.get("state", "")).upper(),
            qty=int(p.get("quantity", 0) or 0),
            filled_qty=int(p.get("filled_qty", 0) or 0),
            avg_price=float(p.get("avg_fill_price", p.get("price", 0.0)) or 0.0),
            updated_at=ts,
        )

    def _apply_broker_execution(self, p: dict[str, Any], ts: datetime) -> None:
        exec_id = str(p.get("execution_id", "")).strip()
        if not exec_id or exec_id in self._seen_broker_exec_ids:
            return
        self._seen_broker_exec_ids.add(exec_id)
        order_id = str(p.get("order_id", "")).strip()
        if not order_id:
            return

        broker = self._broker_orders.get(order_id)
        if broker is not None:
            fill_qty = int(p.get("fill_qty", 0) or 0)
            fill_price = float(p.get("fill_price", 0.0) or 0.0)
            if fill_qty > 0:
                prev = broker.filled_qty
                broker.filled_qty += fill_qty
                broker.avg_price = _weighted_avg(broker.avg_price, prev, fill_price, fill_qty)
                broker.updated_at = ts

    def _upsert_oms_position(self, p: dict[str, Any], ts: datetime) -> None:
        key = _position_key(p)
        if key is None:
            return
        self._oms_positions[key] = _PositionView(
            symbol=key[0],
            strike=key[1],
            option_type=key[2],
            net_qty=int(p.get("net_quantity", 0) or 0),
            avg_price=float(p.get("avg_price", 0.0) or 0.0),
            realized_pnl=float(p.get("realized_pnl", 0.0) or 0.0),
            updated_at=ts,
        )

    def _upsert_broker_position(self, p: dict[str, Any], ts: datetime) -> None:
        key = _position_key(p)
        if key is None:
            return
        self._broker_positions[key] = _PositionView(
            symbol=key[0],
            strike=key[1],
            option_type=key[2],
            net_qty=int(p.get("net_quantity", 0) or 0),
            avg_price=float(p.get("avg_price", 0.0) or 0.0),
            realized_pnl=float(p.get("realized_pnl", 0.0) or 0.0),
            updated_at=ts,
        )

    def _reconcile(self, index: str, now: datetime) -> ReconciliationResult:
        cfg = self._cfg_mgr.parsed
        audits: list[dict[str, Any]] = []
        breaches: list[dict[str, Any]] = []

        # Order reconciliation
        for oid, oms in self._oms_orders.items():
            broker = self._broker_orders.get(oid)
            age_sec = (now - oms.updated_at).total_seconds()
            if broker is None:
                if age_sec < cfg.grace_seconds:
                    continue
                audits.append(
                    self._audit(index, now, "ORDER", oid, "GHOST_ORDER", "MEDIUM", "ESCALATED", {"state": oms.state})
                )
                breaches.append(self._breach(index, now, "ORDER", oid, "GHOST_ORDER"))
                continue

            if broker.state != oms.state:
                # Broker state is truth for execution lifecycle.
                corrected = self._apply_order_status_correction(oid, broker.state)
                action = "AUTO_CORRECTED" if corrected else "ESCALATED"
                sev = "LOW" if corrected else "HIGH"
                audits.append(
                    self._audit(
                        index,
                        now,
                        "ORDER",
                        oid,
                        "STATUS_MISMATCH",
                        sev,
                        action,
                        {"oms_state": oms.state, "broker_state": broker.state},
                    )
                )
                if not corrected:
                    breaches.append(self._breach(index, now, "ORDER", oid, "STATUS_MISMATCH"))

            if broker.filled_qty > oms.filled_qty:
                corrected = self._apply_missing_fill_correction(oid, broker.filled_qty, broker.avg_price)
                audits.append(
                    self._audit(
                        index,
                        now,
                        "ORDER",
                        oid,
                        "MISSING_FILL",
                        "MEDIUM",
                        "AUTO_CORRECTED" if corrected else "ESCALATED",
                        {"oms_filled_qty": oms.filled_qty, "broker_filled_qty": broker.filled_qty},
                    )
                )
                if not corrected:
                    breaches.append(self._breach(index, now, "ORDER", oid, "MISSING_FILL"))

        for oid in self._broker_orders:
            if oid not in self._oms_orders:
                audits.append(
                    self._audit(index, now, "ORDER", oid, "UNKNOWN_BROKER_ORDER", "HIGH", "ESCALATED", {})
                )
                breaches.append(self._breach(index, now, "ORDER", oid, "UNKNOWN_BROKER_ORDER"))

        # Position reconciliation (broker preferred)
        for key, broker_pos in self._broker_positions.items():
            oms_pos = self._oms_positions.get(key)
            if oms_pos is None:
                corrected = self._apply_position_correction(key, broker_pos)
                audits.append(
                    self._audit(
                        index,
                        now,
                        "POSITION",
                        f"{key[0]}:{key[1]}:{key[2]}",
                        "MISSING_OMS_POSITION",
                        "MEDIUM",
                        "AUTO_CORRECTED" if corrected else "ESCALATED",
                        {},
                    )
                )
                if not corrected:
                    breaches.append(self._breach(index, now, "POSITION", f"{key[0]}:{key[1]}:{key[2]}", "MISSING_OMS_POSITION"))
                continue

            qty_diff = abs(broker_pos.net_qty - oms_pos.net_qty)
            avg_drift_pct = _pct_drift(oms_pos.avg_price, broker_pos.avg_price)
            pnl_drift = abs(broker_pos.realized_pnl - oms_pos.realized_pnl)

            if qty_diff >= cfg.qty_breach_threshold:
                audits.append(
                    self._audit(
                        index,
                        now,
                        "POSITION",
                        f"{key[0]}:{key[1]}:{key[2]}",
                        "QTY_DRIFT",
                        "HIGH",
                        "ESCALATED",
                        {"oms_qty": oms_pos.net_qty, "broker_qty": broker_pos.net_qty},
                    )
                )
                breaches.append(self._breach(index, now, "POSITION", f"{key[0]}:{key[1]}:{key[2]}", "QTY_DRIFT"))
            elif qty_diff >= cfg.qty_warn_threshold:
                corrected = self._apply_position_correction(key, broker_pos)
                audits.append(
                    self._audit(
                        index,
                        now,
                        "POSITION",
                        f"{key[0]}:{key[1]}:{key[2]}",
                        "QTY_DRIFT",
                        "MEDIUM",
                        "AUTO_CORRECTED" if corrected else "ESCALATED",
                        {"oms_qty": oms_pos.net_qty, "broker_qty": broker_pos.net_qty},
                    )
                )

            if avg_drift_pct >= cfg.avg_price_drift_breach_pct:
                audits.append(
                    self._audit(
                        index,
                        now,
                        "POSITION",
                        f"{key[0]}:{key[1]}:{key[2]}",
                        "AVG_PRICE_DRIFT",
                        "HIGH",
                        "ESCALATED",
                        {"oms_avg": oms_pos.avg_price, "broker_avg": broker_pos.avg_price},
                    )
                )
                breaches.append(self._breach(index, now, "POSITION", f"{key[0]}:{key[1]}:{key[2]}", "AVG_PRICE_DRIFT"))
            elif avg_drift_pct >= cfg.avg_price_drift_warn_pct:
                corrected = self._apply_position_correction(key, broker_pos)
                audits.append(
                    self._audit(
                        index,
                        now,
                        "POSITION",
                        f"{key[0]}:{key[1]}:{key[2]}",
                        "AVG_PRICE_DRIFT",
                        "LOW",
                        "AUTO_CORRECTED" if corrected else "ESCALATED",
                        {"oms_avg": oms_pos.avg_price, "broker_avg": broker_pos.avg_price},
                    )
                )

            if pnl_drift >= cfg.pnl_drift_breach_inr:
                audits.append(
                    self._audit(
                        index,
                        now,
                        "POSITION",
                        f"{key[0]}:{key[1]}:{key[2]}",
                        "PNL_DRIFT",
                        "HIGH",
                        "ESCALATED",
                        {"oms_realized": oms_pos.realized_pnl, "broker_realized": broker_pos.realized_pnl},
                    )
                )
                breaches.append(self._breach(index, now, "POSITION", f"{key[0]}:{key[1]}:{key[2]}", "PNL_DRIFT"))
            elif pnl_drift >= cfg.pnl_drift_warn_inr:
                corrected = self._apply_position_correction(key, broker_pos)
                audits.append(
                    self._audit(
                        index,
                        now,
                        "POSITION",
                        f"{key[0]}:{key[1]}:{key[2]}",
                        "PNL_DRIFT",
                        "LOW",
                        "AUTO_CORRECTED" if corrected else "ESCALATED",
                        {"oms_realized": oms_pos.realized_pnl, "broker_realized": broker_pos.realized_pnl},
                    )
                )

        return ReconciliationResult(audits=tuple(audits), breaches=tuple(breaches))

    def _apply_order_status_correction(self, order_id: str, broker_state: str) -> bool:
        key = f"order_status:{order_id}:{broker_state}"
        if key in self._applied_corrections:
            return True
        oms = self._oms_orders.get(order_id)
        if oms is None:
            return False
        oms.state = broker_state
        self._applied_corrections.add(key)
        return True

    def _apply_missing_fill_correction(self, order_id: str, broker_filled_qty: int, broker_avg_price: float) -> bool:
        key = f"missing_fill:{order_id}:{broker_filled_qty}:{round(broker_avg_price, 8)}"
        if key in self._applied_corrections:
            return True
        oms = self._oms_orders.get(order_id)
        if oms is None:
            return False
        oms.filled_qty = broker_filled_qty
        oms.avg_price = broker_avg_price
        self._applied_corrections.add(key)
        return True

    def _apply_position_correction(self, key: tuple[str, float, str], broker_pos: _PositionView) -> bool:
        correction_key = (
            f"position:{key[0]}:{key[1]}:{key[2]}:"
            f"{broker_pos.net_qty}:{round(broker_pos.avg_price, 8)}:{round(broker_pos.realized_pnl, 8)}"
        )
        if correction_key in self._applied_corrections:
            return True
        self._oms_positions[key] = _PositionView(
            symbol=broker_pos.symbol,
            strike=broker_pos.strike,
            option_type=broker_pos.option_type,
            net_qty=broker_pos.net_qty,
            avg_price=broker_pos.avg_price,
            realized_pnl=broker_pos.realized_pnl,
            updated_at=broker_pos.updated_at,
        )
        self._applied_corrections.add(correction_key)
        return True

    def _audit(
        self,
        index: str,
        ts: datetime,
        entity_type: str,
        entity_id: str,
        issue_type: str,
        severity: str,
        action: str,
        details: dict[str, Any],
    ) -> dict[str, Any]:
        return {
            "timestamp": ts.astimezone(timezone.utc).isoformat(),
            "index": index,
            "entity_type": entity_type,
            "entity_id": entity_id,
            "issue_type": issue_type,
            "severity": severity,
            "action": action,
            "details": details,
            "config_version": self._cfg_mgr.parsed.config_version,
        }

    def _breach(self, index: str, ts: datetime, entity_type: str, entity_id: str, issue_type: str) -> dict[str, Any]:
        return {
            "timestamp": ts.astimezone(timezone.utc).isoformat(),
            "index": index,
            "entity_type": entity_type,
            "entity_id": entity_id,
            "issue_type": issue_type,
            "severity": "HIGH",
            "action": "ESCALATED",
            "config_version": self._cfg_mgr.parsed.config_version,
        }


def _position_key(payload: dict[str, Any]) -> tuple[str, float, str] | None:
    symbol = str(payload.get("symbol", "")).strip()
    strike = float(payload.get("strike", 0.0) or 0.0)
    option_type = str(payload.get("option_type", "")).upper()
    if not symbol or strike <= 0 or option_type not in {"CE", "PE"}:
        return None
    return (symbol, strike, option_type)


def _pct_drift(a: float, b: float) -> float:
    base = max(abs(a), abs(b), 1e-9)
    return abs(a - b) / base


def _weighted_avg(p1: float, q1: int, p2: float, q2: int) -> float:
    total = q1 + q2
    if total <= 0:
        return 0.0
    return ((p1 * q1) + (p2 * q2)) / total


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out
