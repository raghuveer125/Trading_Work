"""
Layer 4c tests — DB writer routing, buffering, and drain contracts.
"""
from __future__ import annotations

from bdts.db import (
    DBTopicRouter,
    InMemoryDBSink,
    NonBlockingDBWriter,
)


def _writer(max_buffer: int = 20, flush_batch_size: int = 5) -> tuple[NonBlockingDBWriter, InMemoryDBSink, InMemoryDBSink, InMemoryDBSink]:
    ts = InMemoryDBSink()
    pg = InMemoryDBSink()
    rd = InMemoryDBSink()
    writer = NonBlockingDBWriter(
        timescale_sink=ts,
        postgres_sink=pg,
        redis_sink=rd,
        max_buffer=max_buffer,
        flush_batch_size=flush_batch_size,
    )
    return writer, ts, pg, rd


class TestLayer4CRouter:
    def test_routes_market_features_to_timescale(self):
        route = DBTopicRouter().route("market.nifty50.features.1m", {})
        assert route is not None
        assert route.target == "timescale"
        assert route.table == "market_features_1m"

    def test_routes_oi_features_and_positions(self):
        router = DBTopicRouter()
        oi_route = router.route("market.nifty50.oi_features", {})
        pos_route = router.route("positions.updated", {})
        assert oi_route is not None
        assert pos_route is not None
        assert oi_route.target == "timescale"
        assert pos_route.target == "redis"


class TestLayer4CWriter:
    def test_enqueue_is_non_blocking_until_drain(self):
        writer, ts, pg, rd = _writer()
        result = writer.enqueue(
            topic="market.nifty50.features.1m",
            key="NIFTY50:NSE:NIFTY50-INDEX:1m:2026-03-28T09:30:00+00:00",
            payload={"timestamp": "2026-03-28T09:30:00+00:00", "close": 22500.0},
        )
        assert result.accepted is True
        assert writer.buffered_count == 1
        assert len(ts.writes) == 0
        assert len(pg.writes) == 0
        assert len(rd.writes) == 0

        summary = writer.drain_once()
        assert summary.written == 1
        assert summary.failures == 0
        assert writer.buffered_count == 0
        assert len(ts.writes) == 1

    def test_deduplicates_same_event_and_rejects_buffer_overflow(self):
        writer, _ts, _pg, _rd = _writer(max_buffer=1, flush_batch_size=1)
        first = writer.enqueue("market.nifty50.oi_features", "k1", {"a": 1})
        dupe = writer.enqueue("market.nifty50.oi_features", "k1", {"a": 1})
        overflow = writer.enqueue("orders.new", "k2", {"order_id": "O-1"})

        assert first.accepted is True
        assert dupe.accepted is False and dupe.reason == "duplicate"
        assert overflow.accepted is False and overflow.reason == "buffer_full"

    def test_drain_groups_batches_by_target_and_table(self):
        writer, ts, pg, rd = _writer(max_buffer=20, flush_batch_size=10)
        writer.enqueue("market.nifty50.features.1m", "k1", {"a": 1})
        writer.enqueue("market.nifty50.oi_features", "k2", {"b": 2})
        writer.enqueue("orders.new", "k3", {"c": 3})
        writer.enqueue("positions.updated", "k4", {"d": 4})
        writer.enqueue("positions.updated", "k5", {"e": 5})

        summary = writer.drain_all()
        assert summary.written == 5
        assert summary.failures == 0
        # timescale: feature + oi tables, postgres: orders, redis: positions
        assert len(ts.writes) == 2
        assert len(pg.writes) == 1
        assert len(rd.writes) == 1
        assert rd.writes[0][0] == "positions_latest"
        assert len(rd.writes[0][1]) == 2

    def test_unsupported_topic_is_skipped(self):
        writer, _ts, _pg, _rd = _writer()
        result = writer.enqueue("unknown.topic", "k", {"x": 1})
        assert result.accepted is False
        assert result.reason == "unsupported_topic"

