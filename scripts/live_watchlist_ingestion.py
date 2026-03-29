#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.live_ingestion_smoke import StaticAuthClient, _acceptable_smoke_issues, _payload_to_dict

from bdts.core import ConfigService
from bdts.ingestion import AuthManager, FyersConnectorSettings, LiveFyersConnector, QuoteFetcher
from bdts.kafka import ConfluentKafkaProducer, KafkaKeyBuilder, KafkaTopicMapper
from bdts.validation import ValidationService


def _watchlist() -> list[str]:
    raw = os.environ.get("FYERS_WATCHLIST", "").strip()
    items = [item.strip() for item in raw.split(",") if item.strip()]
    if items:
        return items
    return ["NSE:NIFTY50-INDEX"]


def run_watchlist_ingestion(limit: int | None = None, timeout_seconds: float = 10.0) -> dict[str, Any]:
    load_dotenv(override=False)
    os.environ.setdefault("BDTS_MODE", "paper")

    cfg = ConfigService.load()
    symbols = _watchlist()
    if limit is not None and limit > 0:
        symbols = symbols[:limit]

    settings = FyersConnectorSettings.from_env(os.environ)
    connector = LiveFyersConnector(
        settings=settings,
        auth_manager=AuthManager(StaticAuthClient(settings.access_token), initial_access_token=settings.access_token),
    )
    fetcher = QuoteFetcher(connector)
    validator = ValidationService()
    producer = ConfluentKafkaProducer({"bootstrap.servers": cfg.get_str("kafka.bootstrap_servers", "localhost:9092")})
    mapper = KafkaTopicMapper.from_topics_dict(cfg.get("kafka.topics", {}) or {})
    topic = mapper.raw_topic("quote")

    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": cfg.get_str("kafka.bootstrap_servers", "localhost:9092"),
            "group.id": f"bdts-watchlist-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe([topic])

    results: list[dict[str, Any]] = []
    batch_id = uuid.uuid4().hex
    try:
        end_time = time.time() + 1.0
        while time.time() < end_time:
            consumer.poll(0.1)

        expected = 0
        for symbol in symbols:
            snapshot = fetcher.fetch(index="NIFTY50", symbol=symbol)
            payload = _payload_to_dict(snapshot)
            issues = [f"{issue.field}:{issue.code}" for issue in validator.validate(snapshot).issues]
            if issues and not _acceptable_smoke_issues(payload, issues):
                raise RuntimeError(f"{symbol} validation failed: {issues}")

            payload["_smoke_test"] = True
            payload["_smoke_batch"] = batch_id
            key = KafkaKeyBuilder().for_payload(index="NIFTY50", stream="quote", payload=payload)
            producer.publish(topic=topic, key=key, value=payload)
            expected += 1
            results.append(
                {
                    "symbol": symbol,
                    "ltp": payload.get("ltp"),
                    "timestamp": payload.get("timestamp"),
                    "validation_warnings": issues,
                }
            )

        seen = 0
        deadline = time.time() + timeout_seconds
        while time.time() < deadline and seen < expected:
            msg = consumer.poll(0.5)
            if msg is None or msg.error():
                continue
            try:
                value = json.loads(msg.value().decode("utf-8"))
            except Exception:
                continue
            if value.get("_smoke_batch") == batch_id:
                seen += 1

        if seen != expected:
            raise RuntimeError(f"published {expected} quotes but consumed back {seen}")
    finally:
        consumer.close()

    return {
        "ok": True,
        "topic": topic,
        "count": len(results),
        "symbols": results,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Fetch FYERS watchlist quotes and publish to Kafka")
    parser.add_argument("--limit", type=int, default=0, help="Limit watchlist symbols")
    parser.add_argument("--timeout", type=float, default=10.0, help="Kafka consume timeout seconds")
    args = parser.parse_args()

    try:
        result = run_watchlist_ingestion(limit=args.limit or None, timeout_seconds=args.timeout)
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)}))
        return 1

    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
