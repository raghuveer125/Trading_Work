#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from dataclasses import asdict, is_dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from bdts.core import ConfigService
from bdts.ingestion import AuthManager, FyersConnectorSettings, LiveFyersConnector, QuoteFetcher
from bdts.kafka import ConfluentKafkaProducer, KafkaKeyBuilder, KafkaTopicMapper
from bdts.validation import ValidationService


class StaticAuthClient:
    def __init__(self, token: str) -> None:
        self._token = token.strip()

    def validate_access_token(self, token: str) -> bool:
        return bool(token) and token == self._token

    def refresh_access_token(self) -> str | None:
        return None

    def login(self) -> str | None:
        return None


def _payload_to_dict(payload: Any) -> dict[str, Any]:
    if is_dataclass(payload):
        data = asdict(payload)
    elif isinstance(payload, dict):
        data = dict(payload)
    else:
        raise TypeError(f"unsupported payload type: {type(payload)!r}")

    for key, value in list(data.items()):
        if isinstance(value, datetime):
            data[key] = value.isoformat()
    return data


def _default_symbol() -> str:
    raw = os.environ.get("FYERS_WATCHLIST", "").strip()
    items = [item.strip() for item in raw.split(",") if item.strip()]
    if items:
        return items[0]
    return "NSE:NIFTY50-INDEX"


def _acceptable_smoke_issues(payload: dict[str, Any], issues: list[str]) -> bool:
    allowed = {"bid:price.zero_or_negative", "ask:price.zero_or_negative", "timestamp:timestamp.stale"}
    if not issues:
        return True
    if not set(issues).issubset(allowed):
        return False
    symbol = str(payload.get("symbol", ""))
    return "-INDEX" in symbol or symbol.endswith("INDEX")


def run_smoke(symbol: str, index: str, timeout_seconds: float = 10.0) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")

    cfg = ConfigService.load()
    settings = FyersConnectorSettings.from_env(os.environ)
    connector = LiveFyersConnector(
        settings=settings,
        auth_manager=AuthManager(StaticAuthClient(settings.access_token), initial_access_token=settings.access_token),
    )
    snapshot = QuoteFetcher(connector).fetch(index=index, symbol=symbol)
    validator = ValidationService()
    report = validator.validate(snapshot)
    payload = _payload_to_dict(snapshot)
    issue_codes = [f"{issue.field}:{issue.code}" for issue in report.issues]
    if not report.passed:
        if not _acceptable_smoke_issues(payload, issue_codes):
            raise RuntimeError(f"quote validation failed: {issue_codes}")

    payload["_smoke_test"] = True
    payload["_smoke_id"] = uuid.uuid4().hex

    topics = cfg.get("kafka.topics", {})
    mapper = KafkaTopicMapper.from_topics_dict(topics if isinstance(topics, dict) else {})
    topic = mapper.raw_topic("quote")
    key = KafkaKeyBuilder().for_payload(index=index, stream="quote", payload=payload)

    producer = ConfluentKafkaProducer({"bootstrap.servers": cfg.get_str("kafka.bootstrap_servers", "localhost:9092")})
    producer.publish(topic=topic, key=key, value=payload)

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": cfg.get_str("kafka.bootstrap_servers", "localhost:9092"),
            "group.id": f"bdts-smoke-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe([topic])
    try:
        # Warm the subscription first, then publish a second copy that we expect to consume.
        end_time = time.time() + 1.0
        while time.time() < end_time:
            consumer.poll(0.1)

        producer.publish(topic=topic, key=key, value=payload)
        deadline = time.time() + timeout_seconds
        while time.time() < deadline:
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                continue
            try:
                value = json.loads(msg.value().decode("utf-8"))
            except Exception:
                continue
            if value.get("_smoke_id") == payload["_smoke_id"]:
                return {
                    "ok": True,
                    "topic": topic,
                    "symbol": symbol,
                    "index": index,
                    "key": key,
                    "ltp": payload.get("ltp"),
                    "timestamp": payload.get("timestamp"),
                    "validation_warnings": issue_codes,
                }
    finally:
        consumer.close()

    raise RuntimeError("published quote but did not consume it back from Kafka in time")


def main() -> int:
    parser = argparse.ArgumentParser(description="Smoke test live FYERS quote -> Kafka path")
    parser.add_argument("--symbol", default=_default_symbol(), help="FYERS symbol to fetch")
    parser.add_argument("--index", default="NIFTY50", help="Logical index label")
    parser.add_argument("--timeout", type=float, default=10.0, help="Kafka consume timeout seconds")
    args = parser.parse_args()

    try:
        result = run_smoke(symbol=args.symbol, index=args.index, timeout_seconds=args.timeout)
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)}))
        return 1

    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
