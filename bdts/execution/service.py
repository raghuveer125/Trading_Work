"""
Canonical Layer 12: Execution Service.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
from typing import Any, Protocol


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _to_iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat()


class TemporaryExecutionError(Exception):
    """Retryable execution error."""


class NonRetryableExecutionError(Exception):
    """Permanent execution error."""


@dataclass(frozen=True)
class AdapterResponse:
    broker_order_id: str
    state: str  # ACKNOWLEDGED | PARTIAL_FILLED | FILLED | REJECTED
    filled_qty: int = 0
    fill_price: float = 0.0
    reject_reason: str = ""


class ExecutionAdapter(Protocol):
    def place_order(self, order_event: dict[str, Any]) -> AdapterResponse: ...


@dataclass(frozen=True)
class ExecutionConfig:
    config_version: str
    mode: str
    max_retries: int
    retry_backoff_ms: int


def default_layer12_config() -> dict[str, Any]:
    return {
        "config_version": "layer12.v1",
        "mode": "paper",
        "retry": {
            "max_retries": 2,
            "retry_backoff_ms": 0,
        },
    }


class ExecutionConfigManager:
    def __init__(self, config: dict[str, Any] | None = None) -> None:
        self._raw = default_layer12_config()
        if config is not None:
            self.reload(config)

    def reload(self, config: dict[str, Any]) -> None:
        merged = _deep_merge(default_layer12_config(), config)
        self._validate(merged)
        self._raw = merged

    @property
    def parsed(self) -> ExecutionConfig:
        rt = self._raw["retry"]
        return ExecutionConfig(
            config_version=str(self._raw.get("config_version", "layer12.unknown")),
            mode=str(self._raw.get("mode", "paper")).lower(),
            max_retries=int(rt.get("max_retries", 2)),
            retry_backoff_ms=int(rt.get("retry_backoff_ms", 0)),
        )

    def _validate(self, cfg: dict[str, Any]) -> None:
        mode = str(cfg.get("mode", "paper")).lower()
        if mode not in {"paper", "live"}:
            raise ValueError("mode must be paper/live")
        if int(cfg["retry"]["max_retries"]) < 0:
            raise ValueError("retry.max_retries must be >= 0")


class PaperExecutionAdapter:
    """
    Deterministic paper adapter: instant fill at ltp/price.
    """

    def place_order(self, order_event: dict[str, Any]) -> AdapterResponse:
        order_id = str(order_event.get("order_id"))
        price = float(order_event.get("price", 0.0) or 0.0)
        qty = int(order_event.get("quantity", 0) or 0)
        return AdapterResponse(
            broker_order_id=f"paper-{order_id}",
            state="FILLED",
            filled_qty=max(0, qty),
            fill_price=max(0.0, price),
            reject_reason="",
        )


class LiveExecutionAdapter:
    """
    Live adapter wrapper (broker client injected).
    Expected client API:
      place_order(order_event: dict) -> dict
    """

    def __init__(self, broker_client: Any) -> None:
        self._client = broker_client

    def place_order(self, order_event: dict[str, Any]) -> AdapterResponse:
        response = self._client.place_order(order_event)
        state = str(response.get("state", "ACKNOWLEDGED")).upper()
        return AdapterResponse(
            broker_order_id=str(response.get("broker_order_id", "")),
            state=state,
            filled_qty=int(response.get("filled_qty", 0) or 0),
            fill_price=float(response.get("fill_price", 0.0) or 0.0),
            reject_reason=str(response.get("reject_reason", "")),
        )


@dataclass(frozen=True)
class ExecutionResult:
    events: tuple[dict[str, Any], ...]
    audits: tuple[dict[str, Any], ...]


class ExecutionService:
    """
    Layer boundary:
    - consumes OMS order events
    - calls paper/live adapter
    - emits execution outcomes for OMS + reconciliation
    """

    def __init__(
        self,
        config: dict[str, Any] | None = None,
        paper_adapter: ExecutionAdapter | None = None,
        live_adapter: ExecutionAdapter | None = None,
    ) -> None:
        self._cfg_mgr = ExecutionConfigManager(config)
        self._paper_adapter = paper_adapter or PaperExecutionAdapter()
        self._live_adapter = live_adapter or PaperExecutionAdapter()
        self._processed_send_keys: set[str] = set()
        self._terminal_orders: set[str] = set()

    def reload_config(self, config: dict[str, Any]) -> None:
        self._cfg_mgr.reload(config)

    def process_event(self, event: dict[str, Any]) -> ExecutionResult:
        stream = str(event.get("stream", "")).strip()
        payload = dict(event.get("payload", {}) or {})
        if stream == "oms_order_event":
            return self._on_oms_order_event(payload)
        if stream == "broker_callback":
            return self._on_broker_callback(payload)
        return ExecutionResult(events=(), audits=())

    def _on_oms_order_event(self, order_event: dict[str, Any]) -> ExecutionResult:
        state = str(order_event.get("state", "")).upper()
        if state != "SENT":
            return ExecutionResult(events=(), audits=())

        ts = _parse_ts(order_event.get("timestamp"))
        order_id = str(order_event.get("order_id", "")).strip()
        if not order_id:
            return ExecutionResult(events=(), audits=())

        send_key = f"{order_id}:{state}:{_to_iso(ts)}"
        if send_key in self._processed_send_keys:
            return ExecutionResult(
                events=(),
                audits=(
                    {
                        "timestamp": _to_iso(ts),
                        "decision": "IGNORE",
                        "reason": "REPLAY_DUPLICATE_SEND",
                        "order_id": order_id,
                    },
                ),
            )
        self._processed_send_keys.add(send_key)
        if order_id in self._terminal_orders:
            return ExecutionResult(
                events=(),
                audits=(
                    {
                        "timestamp": _to_iso(ts),
                        "decision": "IGNORE",
                        "reason": "ORDER_ALREADY_TERMINAL",
                        "order_id": order_id,
                    },
                ),
            )

        cfg = self._cfg_mgr.parsed
        adapter = self._paper_adapter if cfg.mode == "paper" else self._live_adapter

        last_error = ""
        for attempt in range(cfg.max_retries + 1):
            try:
                raw_resp = adapter.place_order(order_event)
                resp = _normalize_adapter_response(raw_resp)
                return self._build_from_adapter_response(order_event, resp, attempt, ts)
            except TemporaryExecutionError as exc:
                last_error = str(exc)
                continue
            except NonRetryableExecutionError as exc:
                last_error = str(exc)
                break
            except Exception as exc:
                last_error = str(exc)
                break

        # Retry exhausted / hard failure.
        fail_event = self._execution_update(
            order_event=order_event,
            state="REJECTED",
            ts=ts,
            broker_order_id="",
            fill_qty=0,
            fill_price=0.0,
            reject_reason=last_error or "EXECUTION_FAILED",
            retry_count=cfg.max_retries,
        )
        self._terminal_orders.add(order_id)
        broker_order = self._broker_order_event(order_event, fail_event)
        audit = {
            "timestamp": _to_iso(ts),
            "decision": "EXECUTION_FAILED",
            "order_id": order_id,
            "reason": "EXECUTION_RETRY_EXHAUSTED",
            "error": last_error,
        }
        return ExecutionResult(events=(fail_event, broker_order), audits=(audit,))

    def _on_broker_callback(self, payload: dict[str, Any]) -> ExecutionResult:
        order_id = str(payload.get("order_id", "")).strip()
        if not order_id:
            return ExecutionResult(events=(), audits=())
        ts = _parse_ts(payload.get("timestamp"))
        state = str(payload.get("state", "")).upper()
        if state not in {"ACKNOWLEDGED", "PARTIAL_FILLED", "FILLED", "REJECTED"}:
            return ExecutionResult(events=(), audits=())

        base = {
            "order_id": order_id,
            "idempotency_key": str(payload.get("idempotency_key", "")),
            "strategy_name": str(payload.get("strategy_name", "")),
            "variant_id": str(payload.get("variant_id", "")),
            "index": str(payload.get("index", "")),
            "symbol": str(payload.get("symbol", "")),
            "strike": float(payload.get("strike", 0.0) or 0.0),
            "option_type": str(payload.get("option_type", "")),
            "signal_type": str(payload.get("signal_type", "")),
            "quantity": int(payload.get("quantity", 0) or 0),
            "price": float(payload.get("price", 0.0) or 0.0),
            "order_type": str(payload.get("order_type", "MARKET")).upper(),
        }
        evt = self._execution_update(
            order_event=base,
            state=state,
            ts=ts,
            broker_order_id=str(payload.get("broker_order_id", "")),
            fill_qty=int(payload.get("fill_qty", 0) or 0),
            fill_price=float(payload.get("fill_price", 0.0) or 0.0),
            reject_reason=str(payload.get("reject_reason", "")),
            retry_count=int(payload.get("retry_count", 0) or 0),
        )
        out = [evt, self._broker_order_event(base, evt)]
        if state in {"PARTIAL_FILLED", "FILLED"} and int(evt["payload"].get("fill_qty", 0) or 0) > 0:
            out.append(self._broker_execution_event(base, evt))
        if state in {"FILLED", "REJECTED"}:
            self._terminal_orders.add(order_id)
        return ExecutionResult(events=tuple(out), audits=())

    def _build_from_adapter_response(
        self,
        order_event: dict[str, Any],
        resp: AdapterResponse,
        retry_count: int,
        ts: datetime,
    ) -> ExecutionResult:
        state = resp.state.upper()
        evt = self._execution_update(
            order_event=order_event,
            state=state,
            ts=ts,
            broker_order_id=resp.broker_order_id,
            fill_qty=resp.filled_qty,
            fill_price=resp.fill_price,
            reject_reason=resp.reject_reason,
            retry_count=retry_count,
        )
        events = [evt, self._broker_order_event(order_event, evt)]
        if state in {"PARTIAL_FILLED", "FILLED"} and int(evt["payload"].get("fill_qty", 0) or 0) > 0:
            events.append(self._broker_execution_event(order_event, evt))
        if state in {"FILLED", "REJECTED"}:
            self._terminal_orders.add(str(order_event.get("order_id", "")))
        audit = {
            "timestamp": _to_iso(ts),
            "decision": "EXECUTION_DISPATCHED",
            "order_id": order_event.get("order_id"),
            "state": state,
            "retry_count": retry_count,
            "mode": self._cfg_mgr.parsed.mode,
        }
        return ExecutionResult(events=tuple(events), audits=(audit,))

    def _execution_update(
        self,
        order_event: dict[str, Any],
        state: str,
        ts: datetime,
        broker_order_id: str,
        fill_qty: int,
        fill_price: float,
        reject_reason: str,
        retry_count: int,
    ) -> dict[str, Any]:
        return {
            "stream": "execution_update",
            "payload": {
                "order_id": order_event.get("order_id"),
                "idempotency_key": order_event.get("idempotency_key"),
                "strategy_name": order_event.get("strategy_name"),
                "variant_id": order_event.get("variant_id"),
                "index": order_event.get("index"),
                "symbol": order_event.get("symbol"),
                "strike": order_event.get("strike"),
                "option_type": order_event.get("option_type"),
                "signal_type": order_event.get("signal_type"),
                "quantity": int(order_event.get("quantity", 0) or 0),
                "price": float(order_event.get("price", 0.0) or 0.0),
                "order_type": order_event.get("order_type"),
                "state": state,
                "broker_order_id": broker_order_id,
                "fill_qty": fill_qty,
                "fill_price": fill_price,
                "reject_reason": reject_reason,
                "retry_count": retry_count,
                "timestamp": _to_iso(ts),
            },
        }

    def _broker_order_event(self, order_event: dict[str, Any], execution_evt: dict[str, Any]) -> dict[str, Any]:
        p = execution_evt["payload"]
        avg_fill = float(p.get("fill_price", 0.0) or 0.0) if int(p.get("fill_qty", 0) or 0) > 0 else float(order_event.get("price", 0.0) or 0.0)
        return {
            "stream": "broker_order",
            "payload": {
                "order_id": p.get("order_id"),
                "broker_order_id": p.get("broker_order_id"),
                "state": p.get("state"),
                "quantity": p.get("quantity"),
                "filled_qty": p.get("fill_qty"),
                "avg_fill_price": avg_fill,
                "timestamp": p.get("timestamp"),
            },
        }

    def _broker_execution_event(self, order_event: dict[str, Any], execution_evt: dict[str, Any]) -> dict[str, Any]:
        p = execution_evt["payload"]
        exec_id = _execution_id(str(p.get("order_id", "")), str(p.get("timestamp", "")), int(p.get("fill_qty", 0) or 0))
        return {
            "stream": "broker_execution",
            "payload": {
                "execution_id": exec_id,
                "order_id": p.get("order_id"),
                "broker_order_id": p.get("broker_order_id"),
                "fill_qty": p.get("fill_qty"),
                "fill_price": p.get("fill_price"),
                "timestamp": p.get("timestamp"),
            },
        }


def _execution_id(order_id: str, ts: str, fill_qty: int) -> str:
    digest = hashlib.sha256(f"{order_id}|{ts}|{fill_qty}".encode("utf-8")).hexdigest()
    return f"exec_{digest[:16]}"


def _normalize_adapter_response(raw: Any) -> AdapterResponse:
    if isinstance(raw, AdapterResponse):
        return raw
    if isinstance(raw, dict):
        return AdapterResponse(
            broker_order_id=str(raw.get("broker_order_id", "")),
            state=str(raw.get("state", "ACKNOWLEDGED")).upper(),
            filled_qty=int(raw.get("filled_qty", 0) or 0),
            fill_price=float(raw.get("fill_price", 0.0) or 0.0),
            reject_reason=str(raw.get("reject_reason", "")),
        )
    raise NonRetryableExecutionError("invalid adapter response")


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out
