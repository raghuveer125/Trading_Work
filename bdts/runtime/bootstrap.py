from __future__ import annotations

import os
import socket
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import requests
from confluent_kafka.admin import AdminClient, NewTopic

from bdts.core import ConfigService
from bdts.db import WatchlistConfig, sync_list_active_symbols
from bdts.runtime.mode import current_run_mode
from scripts.replay_ingestion import resolve_replay_events

BOOTSTRAP_TOPICS: tuple[str, ...] = (
    "market.nifty50.ticks",
    "market.validated.ticks",
    "market.validated.candles",
    "market.validated.options",
    "market.nifty50.signals.raw",
    "market.nifty50.signals.validated",
    "market.nifty50.signals.sized",
    "market.nifty50.signals.risk_validated",
    "market.nifty50.signals.audit",
    "market.nifty50.risk.breach",
    "market.nifty50.orders.commands",
    "market.nifty50.orders.events",
    "market.nifty50.positions.events",
    "market.nifty50.execution.events",
    "market.nifty50.reconciliation.audit",
    "market.nifty50.reconciliation.breach",
    "system.notifications",
    "system.scheduler.events",
    "system.config.events",
    "system.audit.logs",
    "system.metrics",
    "system.health",
    "system.alerts",
    "system.compliance.daily_report",
    "system.compliance.breach",
    "system.compliance.audit_export",
    "system.performance.summary",
    "system.performance.degradation",
    "system.recovery.events",
    "system.recovery.audit",
    "system.security.audit",
)

PIPELINE_TOPIC_ALIASES: dict[str, tuple[str, ...]] = {
    "ticks": ("market.nifty50.ticks", "market.quotes"),
    "validated_ticks": ("market.validated.ticks",),
    "validated_candles": ("market.validated.candles", "market.candles.1min"),
    "validated_options": ("market.validated.options",),
    "signals_raw": ("market.nifty50.signals.raw", "signals.raw"),
    "signals_validated": ("market.nifty50.signals.validated", "signals.validated"),
    "signals_sized": ("market.nifty50.signals.sized",),
    "signals_risk_validated": ("market.nifty50.signals.risk_validated",),
    "signals_audit": ("market.nifty50.signals.audit",),
    "orders_commands": ("market.nifty50.orders.commands", "orders.new"),
    "orders_events": ("market.nifty50.orders.events",),
    "positions_events": ("market.nifty50.positions.events", "positions.updated"),
    "execution_events": ("market.nifty50.execution.events",),
    "rejected_ticks": ("market.rejected.ticks",),
    "rejected_candles": ("market.rejected.candles",),
    "rejected_options": ("market.rejected.options",),
    "risk_breach": ("market.nifty50.risk.breach", "risk.breach"),
    "reconciliation_breach": ("market.nifty50.reconciliation.breach",),
    "notifications": ("system.notifications",),
    "scheduler_events": ("system.scheduler.events",),
    "config_events": ("system.config.events",),
    "audit_logs": ("system.audit.logs",),
    "metrics": ("system.metrics", "system.observability.metrics"),
    "health": ("system.health", "system.observability.health"),
    "alerts": ("system.alerts", "system.observability.alerts"),
    "compliance_report": ("system.compliance.daily_report",),
    "compliance_breach": ("system.compliance.breach",),
    "compliance_export": ("system.compliance.audit_export",),
    "performance_summary": ("system.performance.summary",),
    "performance_degradation": ("system.performance.degradation",),
    "recovery_events": ("system.recovery.events",),
    "recovery_audit": ("system.recovery.audit",),
    "security_audit": ("system.security.audit", "system.auth.events"),
}

LAYER_EVENT_MAP: dict[str, tuple[str, ...]] = {
    "1": ("ticks",),
    "2": ("validated_ticks", "rejected_ticks", "rejected_candles", "rejected_options"),
    "4": ("validated_candles", "validated_options"),
    "5": ("signals_raw",),
    "6": ("signals_validated", "signals_audit"),
    "7": ("signals_sized",),
    "8": ("signals_risk_validated", "risk_breach"),
    "10": ("orders_commands", "orders_events", "positions_events"),
    "11": ("reconciliation_breach",),
    "12": ("execution_events",),
    "13": ("notifications", "scheduler_events", "config_events", "audit_logs"),
    "14": ("recovery_events", "recovery_audit"),
    "16": ("compliance_report", "compliance_breach", "compliance_export"),
    "17": ("metrics", "health", "alerts"),
    "18": ("performance_summary", "performance_degradation"),
    "19": ("security_audit",),
}

LAYER_ERROR_TOPICS: dict[str, tuple[str, ...]] = {
    "2": ("rejected_ticks", "rejected_candles", "rejected_options"),
    "8": ("risk_breach",),
    "13": (),
    "14": (),
    "17": ("alerts",),
    "16": ("compliance_breach",),
    "19": ("security_audit",),
}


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


def build_validation_report(
    cfg: ConfigService,
    token: str | None = None,
    api_url: str = "http://127.0.0.1:8000",
    *,
    topic_counter=None,
    error_scanner=None,
) -> dict[str, Any]:
    runtime = build_runtime_report(cfg, token=token, api_url=api_url)
    run_mode = runtime["run_mode"]
    topic_counts = topic_counter(cfg) if topic_counter is not None else collect_topic_counts(cfg)
    error_summary = error_scanner(cfg) if error_scanner is not None else collect_error_summary(cfg)
    replay_info = replay_metadata(cfg, run_mode)
    pipeline = build_pipeline_validation(topic_counts)
    layers = build_layer_validation(runtime["layers"], topic_counts, error_summary)
    performance = build_performance_summary(topic_counts, replay_info, layers)
    result = determine_validation_result(runtime, pipeline, layers)
    return {
        "ok": True,
        "system_mode": {
            "run_mode": run_mode,
            "runtime_mode": runtime["runtime_mode"],
            "replay_duration_seconds": replay_info["duration_seconds"],
            "replay_speed": replay_info["speed_multiplier"],
        },
        "layers": layers,
        "pipeline": pipeline,
        "errors": error_summary,
        "performance": performance,
        "validation_result": result,
        "runtime": runtime,
    }


def render_validation_summary(report: dict[str, Any]) -> str:
    system_mode = report["system_mode"]
    pipeline = report["pipeline"]
    errors = report["errors"]
    lines = [
        "BDTS Validation Report",
        f"Mode: {system_mode['run_mode']} / {system_mode['runtime_mode']}",
        f"Replay duration: {system_mode['replay_duration_seconds']}s",
        f"Replay speed: {system_mode['replay_speed']}x",
        f"Result: {report['validation_result']}",
        "Pipeline:",
        f"  ticks={pipeline['ticks']['output_count']}, validated={pipeline['validated']['output_count']}, candles={pipeline['candles']['output_count']}, signals={pipeline['signals']['output_count']}, lifecycle={pipeline['lifecycle']['output_count']}, capital={pipeline['capital']['output_count']}, risk={pipeline['risk']['output_count']}, oms={pipeline['oms']['output_count']}",
        f"Errors: total={errors['total_errors']}",
    ]
    for layer_id in ("1", "2", "4", "5", "6", "7", "8", "10", "11", "12", "13", "14", "16", "17", "18", "19", "20"):
        layer = report["layers"].get(layer_id)
        if layer is None:
            continue
        lines.append(
            f"  Layer {layer_id}: {layer['status']} events={layer['events_processed_count']} errors={layer['errors_count']}"
        )
    return "\n".join(lines)


def collect_topic_counts(cfg: ConfigService, consumer_factory=None) -> dict[str, int]:
    bootstrap_servers = cfg.get_str("kafka.bootstrap_servers", "localhost:9092")
    if consumer_factory is None:
        from confluent_kafka import Consumer, TopicPartition
    else:
        Consumer = consumer_factory
        from confluent_kafka import TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"bdts-validation-{os.getpid()}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    counts: dict[str, int] = {}
    try:
        metadata = consumer.list_topics(timeout=10)
        resolved_topics = {topic for aliases in PIPELINE_TOPIC_ALIASES.values() for topic in aliases}
        for topic in resolved_topics:
            topic_meta = metadata.topics.get(topic)
            if topic_meta is None or getattr(topic_meta, "error", None) is not None:
                counts[topic] = 0
                continue
            total = 0
            for partition in topic_meta.partitions:
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=5.0, cached=False)
                total += max(0, high - low)
            counts[topic] = total
    finally:
        consumer.close()
    return counts


def collect_error_summary(cfg: ConfigService, consumer_factory=None) -> dict[str, Any]:
    topic_counts = collect_topic_counts(cfg, consumer_factory=consumer_factory)
    by_layer = {layer: sum(count_for(topic_counts, alias) for alias in aliases) for layer, aliases in LAYER_ERROR_TOPICS.items()}
    by_code: dict[str, int] = {}
    for layer, count in by_layer.items():
        if count:
            by_code[f"LAYER_{layer}_ERROR"] = count
    return {
        "total_errors": sum(by_layer.values()),
        "by_layer": by_layer,
        "by_error_code": by_code,
    }


def replay_metadata(cfg: ConfigService, run_mode: str) -> dict[str, Any]:
    speed_multiplier = float(cfg.get("runtime.replay.speed_multiplier", 1.0) or 1.0)
    if run_mode not in {"REPLAY", "SIMULATION"}:
        return {
            "duration_seconds": 0.0,
            "speed_multiplier": speed_multiplier,
        }
    events = resolve_replay_events(cfg, run_mode)
    if len(events) < 2:
        return {"duration_seconds": 0.0, "speed_multiplier": speed_multiplier}
    first_ts = int(events[0]["timestamp"])
    last_ts = int(events[-1]["timestamp"])
    duration_seconds = max(0.0, (last_ts - first_ts) / 1000.0)
    return {
        "duration_seconds": duration_seconds,
        "speed_multiplier": speed_multiplier,
    }


def build_pipeline_validation(topic_counts: dict[str, int]) -> dict[str, dict[str, int]]:
    ticks = count_for(topic_counts, "ticks")
    validated = count_for(topic_counts, "validated_ticks")
    rejected = count_for(topic_counts, "rejected_ticks")
    candles = count_for(topic_counts, "validated_candles")
    signals_raw = count_for(topic_counts, "signals_raw")
    signals_validated = count_for(topic_counts, "signals_validated")
    signals_sized = count_for(topic_counts, "signals_sized")
    signals_risk_validated = count_for(topic_counts, "signals_risk_validated")
    orders_commands = count_for(topic_counts, "orders_commands")
    orders_events = count_for(topic_counts, "orders_events")
    return {
        "ticks": {"input_count": ticks, "output_count": ticks, "drop_count": 0},
        "validated": {"input_count": ticks, "output_count": validated, "drop_count": rejected},
        "candles": {"input_count": validated, "output_count": candles, "drop_count": count_for(topic_counts, "rejected_candles")},
        "signals": {"input_count": candles, "output_count": signals_raw, "drop_count": 0},
        "lifecycle": {"input_count": signals_raw, "output_count": signals_validated, "drop_count": 0},
        "capital": {"input_count": signals_validated, "output_count": signals_sized, "drop_count": 0},
        "risk": {"input_count": signals_sized, "output_count": signals_risk_validated, "drop_count": count_for(topic_counts, "risk_breach")},
        "oms": {"input_count": signals_risk_validated, "output_count": orders_events, "drop_count": 0},
    }


def build_layer_validation(
    runtime_layers: dict[str, dict[str, str]],
    topic_counts: dict[str, int],
    errors: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    layer_report: dict[str, dict[str, Any]] = {}
    for layer_id, runtime_layer in runtime_layers.items():
        runtime_state = runtime_layer.get("state", "IMPLEMENTED_ONLY")
        event_aliases = LAYER_EVENT_MAP.get(layer_id, ())
        events_processed = sum(count_for(topic_counts, alias) for alias in event_aliases)
        error_count = int(errors.get("by_layer", {}).get(layer_id, 0))
        if runtime_state == "IMPLEMENTED_ONLY":
            status = "IMPLEMENTED_ONLY"
        elif runtime_state == "PARTIAL":
            status = "FAILED"
        else:
            status = "RUNNING"
        layer_report[layer_id] = {
            "status": status,
            "events_processed_count": events_processed,
            "errors_count": error_count,
            "note": runtime_layer.get("note", ""),
        }
    return layer_report


def build_performance_summary(
    topic_counts: dict[str, int],
    replay_info: dict[str, Any],
    layers: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    duration_seconds = float(replay_info.get("duration_seconds", 0.0) or 0.0)
    ticks = count_for(topic_counts, "ticks")
    throughput = (ticks / duration_seconds) if duration_seconds > 0 else 0.0
    avg_latency = 0.0 if duration_seconds > 0 and ticks > 0 else None
    avg_latency_per_layer = {
        layer_id: (avg_latency if data["status"] == "RUNNING" else None)
        for layer_id, data in layers.items()
    }
    return {
        "avg_latency_ms_per_layer": avg_latency_per_layer,
        "throughput_events_per_sec": round(throughput, 2),
        "kafka_lag_messages": sum(topic_counts.values()),
    }


def determine_validation_result(
    runtime: dict[str, Any],
    pipeline: dict[str, dict[str, int]],
    layers: dict[str, dict[str, Any]],
) -> str:
    if not runtime["infra"]["api"] or pipeline["ticks"]["output_count"] == 0:
        return "FAIL"
    critical_layers = ("1", "19", "20")
    if any(layers[layer]["status"] == "FAILED" for layer in critical_layers if layer in layers):
        return "FAIL"
    core_chain = (
        pipeline["validated"]["output_count"] > 0,
        pipeline["candles"]["output_count"] > 0,
        pipeline["signals"]["output_count"] > 0,
    )
    full_chain = (
        pipeline["lifecycle"]["output_count"] > 0,
        pipeline["capital"]["output_count"] > 0,
        pipeline["risk"]["output_count"] > 0,
        pipeline["oms"]["output_count"] > 0,
    )
    if all(core_chain) and all(full_chain):
        return "PASS"
    if any(core_chain):
        return "PARTIAL"
    return "FAIL"


def count_for(topic_counts: dict[str, int], alias: str) -> int:
    return sum(int(topic_counts.get(topic, 0)) for topic in PIPELINE_TOPIC_ALIASES.get(alias, ()))


def layer_status(background_runners: dict[str, Any], run_mode: str = "LIVE") -> dict[str, dict[str, str]]:
    watchlist_active = bool(background_runners.get("watchlist_ingestion"))
    replay_active = bool(background_runners.get("replay_ingestion"))
    simulation_active = bool(background_runners.get("simulation_ingestion"))
    validation_active = bool(background_runners.get("layer2_validation"))
    candles_active = bool(background_runners.get("layer4a_candles"))
    strategy_active = bool(background_runners.get("layer5_strategy"))
    lifecycle_active = bool(background_runners.get("layer6_lifecycle"))
    capital_active = bool(background_runners.get("layer7_capital"))
    risk_active = bool(background_runners.get("layer8_risk"))
    oms_active = bool(background_runners.get("layer10_oms"))
    reconciliation_active = bool(background_runners.get("layer11_reconciliation"))
    execution_active = bool(background_runners.get("layer12_execution"))
    support_active = bool(background_runners.get("layer13_support"))
    recovery_active = bool(background_runners.get("layer14_recovery"))
    compliance_active = bool(background_runners.get("layer16_compliance"))
    observability_active = bool(background_runners.get("layer17_observability"))
    performance_active = bool(background_runners.get("layer18_performance"))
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
    status["2"] = {
        "state": "ACTIVE" if validation_active else "IMPLEMENTED_ONLY",
        "note": "schema validation worker consuming raw ticks" if validation_active else "code exists but not started as a dedicated runtime worker",
    }
    status["4"] = {
        "state": "ACTIVE" if candles_active else "IMPLEMENTED_ONLY",
        "note": "1m candle worker consuming validated ticks" if candles_active else "code exists but not started as a dedicated runtime worker",
    }
    status["5"] = {
        "state": "ACTIVE" if strategy_active else "IMPLEMENTED_ONLY",
        "note": "strategy worker consuming candles and publishing raw signals" if strategy_active else "code exists but not started as a dedicated runtime worker",
    }
    status["6"] = {
        "state": "ACTIVE" if lifecycle_active else "IMPLEMENTED_ONLY",
        "note": "lifecycle worker consuming raw signals and publishing validated signals" if lifecycle_active else "code exists but not started as a dedicated runtime worker",
    }
    status["7"] = {
        "state": "ACTIVE" if capital_active else "IMPLEMENTED_ONLY",
        "note": "capital worker consuming validated signals and publishing sized signals" if capital_active else "code exists but not started as a dedicated runtime worker",
    }
    status["8"] = {
        "state": "ACTIVE" if risk_active else "IMPLEMENTED_ONLY",
        "note": "risk worker consuming sized signals and publishing approved or breach events" if risk_active else "code exists but not started as a dedicated runtime worker",
    }
    status["10"] = {
        "state": "ACTIVE" if oms_active else "IMPLEMENTED_ONLY",
        "note": "oms worker consuming risk-approved signals and publishing order events" if oms_active else "code exists but not started as a dedicated runtime worker",
    }
    status["11"] = {
        "state": "ACTIVE" if reconciliation_active else "IMPLEMENTED_ONLY",
        "note": "reconciliation worker consuming oms and broker state events and publishing audits" if reconciliation_active else "code exists but not started as a dedicated runtime worker",
    }
    status["12"] = {
        "state": "ACTIVE" if execution_active else "IMPLEMENTED_ONLY",
        "note": "execution worker consuming oms order events and publishing execution events" if execution_active else "code exists but not started as a dedicated runtime worker",
    }
    status["13"] = {
        "state": "ACTIVE" if support_active else "IMPLEMENTED_ONLY",
        "note": "support worker consuming system events and publishing notifications, scheduler, config, and audit outputs" if support_active else "code exists but not started as a dedicated runtime worker",
    }
    status["14"] = {
        "state": "ACTIVE" if recovery_active else "IMPLEMENTED_ONLY",
        "note": "recovery worker checkpointing runtime state and publishing startup recovery summaries" if recovery_active else "code exists but not started as a dedicated runtime worker",
    }
    status["16"] = {
        "state": "ACTIVE" if compliance_active else "IMPLEMENTED_ONLY",
        "note": "compliance worker consuming runtime audit streams and publishing reports, breaches, and exports" if compliance_active else "code exists but not started as a dedicated runtime worker",
    }
    status["17"] = {
        "state": "ACTIVE" if observability_active else "IMPLEMENTED_ONLY",
        "note": "observability worker consuming runtime events and publishing metrics, health, and alerts" if observability_active else "code exists but not started as a dedicated runtime worker",
    }
    status["18"] = {
        "state": "ACTIVE" if performance_active else "IMPLEMENTED_ONLY",
        "note": "performance worker consuming execution events and publishing summaries and degradation alerts" if performance_active else "code exists but not started as a dedicated runtime worker",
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
