from __future__ import annotations

import os
import socket
from dataclasses import dataclass
from typing import Any

import requests
from confluent_kafka.admin import AdminClient, NewTopic

from bdts.core import ConfigService
from bdts.db import WatchlistConfig, sync_list_active_symbols
from bdts.runtime.mode import current_run_mode

BOOTSTRAP_TOPICS: tuple[str, ...] = (
    "market.nifty50.ticks",
    "market.validated.ticks",
    "market.validated.candles",
    "market.validated.options",
    "market.nifty50.signals.raw",
    "market.nifty50.signals.validated",
    "market.nifty50.signals.audit",
    "market.nifty50.orders.commands",
    "market.nifty50.orders.events",
    "market.nifty50.positions.events",
    "market.nifty50.execution.events",
    "market.nifty50.reconciliation.audit",
    "market.nifty50.reconciliation.breach",
    "system.metrics",
    "system.health",
    "system.alerts",
    "system.compliance.daily_report",
    "system.compliance.breach",
    "system.compliance.audit_export",
    "system.performance.summary",
    "system.performance.degradation",
    "system.recovery.events",
    "system.security.audit",
)


@dataclass(frozen=True)
class BootstrapConfig:
    env_file: str = ".env"
    api_url: str = "http://127.0.0.1:8000"


def required_env_status() -> dict[str, bool]:
    run_mode = current_run_mode()
    return {
        "FYERS_CLIENT_ID": run_mode != "LIVE" or bool(os.environ.get("FYERS_CLIENT_ID") or os.environ.get("FYERS_APP_ID")),
        "FYERS_SECRET_KEY": run_mode != "LIVE" or bool(os.environ.get("FYERS_SECRET_KEY")),
        "FYERS_ACCESS_TOKEN": run_mode != "LIVE" or bool(os.environ.get("FYERS_ACCESS_TOKEN")),
        "BDTS_JWT_SECRET": bool(os.environ.get("BDTS_JWT_SECRET")),
        "KAFKA_BOOTSTRAP": True,
    }


def infra_status() -> dict[str, bool]:
    return {
        "kafka": _port_open("127.0.0.1", 9092),
        "redis": _port_open("127.0.0.1", 6379),
        "postgres": _port_open("127.0.0.1", 5432),
        "api": _port_open("127.0.0.1", 8000),
    }


def ensure_bootstrap_topics(cfg: ConfigService, admin_factory=AdminClient) -> dict[str, Any]:
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")
    topics_from_config = tuple(
        str(v)
        for v in (cfg.get("kafka.topics", {}) or {}).values()
        if isinstance(v, str) and v.strip()
    )
    required = tuple(dict.fromkeys((*BOOTSTRAP_TOPICS, *topics_from_config)))
    admin = admin_factory({"bootstrap.servers": bootstrap_servers})
    metadata = admin.list_topics(timeout=10)
    existing = set(metadata.topics.keys())
    missing = [name for name in required if name not in existing]
    created: list[str] = []
    if missing:
        futures = admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1) for name in missing])
        for name, future in futures.items():
            try:
                future.result(10)
                created.append(name)
            except Exception as exc:  # pragma: no cover - broker-specific error path
                if "TOPIC_ALREADY_EXISTS" not in str(exc):
                    raise
    return {
        "bootstrap_servers": bootstrap_servers,
        "required_topic_count": len(required),
        "created_topics": created,
        "topics": list(required),
    }


def build_runtime_report(cfg: ConfigService, token: str | None = None, api_url: str = "http://127.0.0.1:8000") -> dict[str, Any]:
    run_mode = current_run_mode(cfg)
    health = _get_json(f"{api_url}/health")
    auth_health = _get_json(f"{api_url}/health/auth")
    status = _get_json(
        f"{api_url}/api/v1/system/status",
        headers={"Authorization": f"Bearer {token}"} if token else None,
    )

    watchlist_count = None
    try:
        watchlist_count = len(
            sync_list_active_symbols(
                WatchlistConfig(
                    host=os.environ.get("DB_HOST", "localhost"),
                    port=int(os.environ.get("DB_PORT", "5432")),
                    database=os.environ.get("DB_NAME", "bdts"),
                    user=os.environ.get("DB_USER", "bdts"),
                    password=os.environ.get("DB_PASSWORD", "bdts") or "bdts",
                )
            )
        )
    except Exception:
        watchlist_count = None

    background_runners = status.get("background_runners", {}) if isinstance(status, dict) else {}

    return {
        "ok": True,
        "runtime_mode": "SAFE_MODE",
        "run_mode": run_mode,
        "config": {
            "required_env": required_env_status(),
            "valid": all(required_env_status().values()),
            "mode": cfg.mode,
        },
        "infra": infra_status(),
        "api": {
            "health": health,
            "auth_health": auth_health,
            "status": status,
        },
        "data": {
            "watchlist_count": watchlist_count,
        },
        "layers": layer_status(background_runners=background_runners, run_mode=run_mode),
    }


def layer_status(background_runners: dict[str, Any], run_mode: str = "LIVE") -> dict[str, dict[str, str]]:
    watchlist_active = bool(background_runners.get("watchlist_ingestion"))
    replay_active = bool(background_runners.get("replay_ingestion"))
    simulation_active = bool(background_runners.get("simulation_ingestion"))
    status: dict[str, dict[str, str]] = {}
    for layer in range(1, 21):
        status[str(layer)] = {
            "state": "IMPLEMENTED_ONLY",
            "note": "code exists but not started as a dedicated runtime worker",
        }
    if run_mode == "REPLAY":
        status["1"] = {
            "state": "ACTIVE" if replay_active else "PARTIAL",
            "note": "deterministic historical replay runner" if replay_active else "replay startup path present but not confirmed active",
        }
    elif run_mode == "SIMULATION":
        status["1"] = {
            "state": "ACTIVE" if simulation_active else "PARTIAL",
            "note": "deterministic synthetic tick generator" if simulation_active else "simulation startup path present but not confirmed active",
        }
    else:
        status["1"] = {
            "state": "ACTIVE" if watchlist_active else "PARTIAL",
            "note": "FYERS live watchlist ingestion runner" if watchlist_active else "startup path present but not confirmed active",
        }
    status["19"] = {
        "state": "ACTIVE",
        "note": "local token-mode FYERS auth health available" if run_mode == "LIVE" else f"auth health bypass active for {run_mode.lower()} mode",
    }
    status["20"] = {
        "state": "ACTIVE",
        "note": "API gateway running",
    }
    return status


def _get_json(url: str, headers: dict[str, str] | None = None) -> dict[str, Any]:
    response = requests.get(url, headers=headers or {}, timeout=10)
    response.raise_for_status()
    return response.json()


def _port_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1):
            return True
    except OSError:
        return False
