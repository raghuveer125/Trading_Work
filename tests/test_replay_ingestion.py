from __future__ import annotations

from bdts.kafka import InMemoryProducer
from scripts import replay_ingestion


class _FakeCfg:
    def get_str(self, key, default=""):
        if key == "kafka.bootstrap_servers":
            return "localhost:9092"
        if key == "runtime.replay.source_file":
            return ""
        return default

    def get(self, key, default=None):
        if key == "runtime.replay":
            return {
                "source_file": "",
                "speed_multiplier": 10.0,
                "step_mode": False,
                "synthetic": {
                    "seed": 7,
                    "symbol": "NSE:NIFTY50-INDEX",
                    "index": "NIFTY50",
                    "source": "SIMULATION",
                    "start_price": 100.0,
                    "start_volume": 10,
                    "tick_count": 4,
                    "interval_seconds": 1,
                },
            }
        if key == "runtime.replay.synthetic":
            return self.get("runtime.replay")["synthetic"]
        return default


def test_generate_synthetic_events_is_deterministic():
    first = replay_ingestion.generate_synthetic_events(
        seed=11,
        tick_count=5,
        interval_seconds=1,
        symbol="NSE:TEST-EQ",
        index="NIFTY50",
        source="SIMULATION",
        start_price=100.0,
        start_volume=10,
    )
    second = replay_ingestion.generate_synthetic_events(
        seed=11,
        tick_count=5,
        interval_seconds=1,
        symbol="NSE:TEST-EQ",
        index="NIFTY50",
        source="SIMULATION",
        start_price=100.0,
        start_volume=10,
    )
    assert first == second
    assert len(first) == 5


def test_publish_tick_stream_supports_accelerated_timing():
    producer = InMemoryProducer()
    sleeps: list[float] = []
    events = replay_ingestion.default_replay_events()[:3]
    result = replay_ingestion.publish_tick_stream(
        events,
        bootstrap_servers="localhost:9092",
        speed_multiplier=5.0,
        sleep_fn=lambda seconds: sleeps.append(seconds),
        producer_factory=lambda conf: producer,
    )
    assert result["published"] == 3
    assert len(producer.records) == 3
    assert sleeps == [0.2, 0.2]
    assert producer.records[0].topic == "market.nifty50.ticks"


def test_publish_tick_stream_step_mode_uses_trigger():
    producer = InMemoryProducer()
    stepped: list[str] = []
    result = replay_ingestion.publish_tick_stream(
        replay_ingestion.default_replay_events()[:2],
        bootstrap_servers="localhost:9092",
        step_mode=True,
        step_trigger=lambda event: stepped.append(event["symbol"]),
        producer_factory=lambda conf: producer,
    )
    assert result["published"] == 2
    assert stepped == ["NSE:NIFTY50-INDEX", "NSE:NIFTY50-INDEX"]


def test_run_replay_ingestion_uses_simulation_events(monkeypatch):
    producer = InMemoryProducer()
    monkeypatch.setenv("BDTS_MODE", "paper")
    monkeypatch.setenv("RUN_MODE", "SIMULATION")
    monkeypatch.setattr(replay_ingestion, "ConfigService", type("ConfigService", (), {"load": staticmethod(lambda: _FakeCfg())}))
    result = replay_ingestion.run_replay_ingestion(
        run_mode="SIMULATION",
        max_cycles=1,
        emit_output=False,
        producer_factory=lambda conf: producer,
    )
    assert result["ok"] is True
    assert result["run_mode"] == "SIMULATION"
    assert result["published"] == 4
    assert len(producer.records) == 4
