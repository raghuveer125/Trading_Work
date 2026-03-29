"""
Layer 17 tests — observability contract.
"""
from __future__ import annotations

from bdts.kafka import InMemoryProducer
from bdts.observability import ObservabilityPublisher, ObservabilityService


def _metric_event(ts: str, *, layer: str = "layer5", latency_ms: float = 10.0, error: bool = False, queue_lag: float = 0.0):
    return {
        "stream": "metric",
        "payload": {
            "timestamp": ts,
            "layer": layer,
            "latency_ms": latency_ms,
            "error": error,
            "queue_lag": queue_lag,
            "count": 1,
        },
    }


def _heartbeat_event(ts: str, service: str = "ingestion"):
    return {
        "stream": "heartbeat",
        "payload": {
            "timestamp": ts,
            "service": service,
            "status": "alive",
        },
    }


def _dependency_event(ts: str, dependency: str, status: str):
    return {
        "stream": "dependency",
        "payload": {
            "timestamp": ts,
            "dependency": dependency,
            "status": status,
        },
    }


class TestLayer17Observability:
    def test_metrics_aggregation_has_latency_throughput_error_queue(self):
        svc = ObservabilityService()
        out1 = svc.process_event(_metric_event("2026-03-29T10:00:00+00:00", latency_ms=10.0, error=False, queue_lag=12.0))
        out2 = svc.process_event(_metric_event("2026-03-29T10:00:10+00:00", latency_ms=20.0, error=True, queue_lag=50.0))
        metrics = out2.metrics_events[0]["metrics"]
        assert out1.metrics_events
        assert metrics["events_total"] == 2
        assert metrics["errors_total"] == 1
        assert metrics["latency_avg_ms"] > 0
        assert metrics["throughput_per_sec"] > 0
        assert metrics["queue_lag"] == 50.0

    def test_health_transitions_healthy_degraded_down_with_stale_heartbeat(self):
        svc = ObservabilityService(
            {
                "health": {
                    "degraded_stale_seconds": 10,
                    "down_stale_seconds": 20,
                }
            }
        )
        svc.process_event(_heartbeat_event("2026-03-29T10:00:00+00:00"))
        healthy = svc.process_event(_metric_event("2026-03-29T10:00:05+00:00"))
        degraded = svc.process_event(_metric_event("2026-03-29T10:00:15+00:00"))
        down = svc.process_event(_metric_event("2026-03-29T10:00:25+00:00"))
        assert healthy.health_events[0]["status"] == "HEALTHY"
        assert degraded.health_events[0]["status"] == "DEGRADED"
        assert down.health_events[0]["status"] == "DOWN"

    def test_dependency_down_marks_health_down(self):
        svc = ObservabilityService()
        svc.process_event(_dependency_event("2026-03-29T10:00:00+00:00", "kafka", "DOWN"))
        out = svc.process_event(_metric_event("2026-03-29T10:00:01+00:00"))
        assert out.health_events[0]["status"] == "DOWN"
        assert any("dependency:kafka:DOWN" in x for x in out.health_events[0]["reasons"])

    def test_alert_rules_info_warning_critical_with_dedupe_throttle(self):
        svc = ObservabilityService(
            {
                "alerts": {
                    "warn_error_rate": 0.1,
                    "critical_error_rate": 0.2,
                    "warn_queue_lag": 100.0,
                    "critical_queue_lag": 500.0,
                    "throttle_warning_seconds": 30,
                    "throttle_critical_seconds": 30,
                    "dedupe_ttl_seconds": 120,
                }
            }
        )
        first = svc.process_event(_metric_event("2026-03-29T10:00:00+00:00", error=True, queue_lag=600.0))
        second = svc.process_event(_metric_event("2026-03-29T10:00:01+00:00", error=True, queue_lag=600.0))
        assert any(a["severity"] == "CRITICAL" for a in first.alert_events)
        assert len(second.alert_events) == 0

    def test_observability_publisher_topics(self):
        svc = ObservabilityService()
        out = svc.process_event(_metric_event("2026-03-29T10:00:00+00:00", error=True, queue_lag=7000.0))
        producer = InMemoryProducer()
        pub = ObservabilityPublisher(producer)
        pub.publish(out)
        topics = [r.topic for r in producer.records]
        assert "system.observability.metrics" in topics
        assert "system.observability.health" in topics
        assert "system.observability.alerts" in topics
