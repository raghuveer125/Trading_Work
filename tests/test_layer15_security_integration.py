"""
Layer 15 tests — security integration layer.
"""
from __future__ import annotations

import time

from bdts.kafka import InMemoryProducer
from bdts.security import JWTService, SecurityAuditPublisher, SecurityLayer, ServiceAuthToken


_JWT_SECRET = "test_jwt_secret_at_least_32_chars_long!"


def _set_jwt_secret(monkeypatch):
    monkeypatch.setenv("BDTS_JWT_SECRET", _JWT_SECRET)


class TestLayer15Security:
    def test_external_auth_success_admin_action(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        layer = SecurityLayer(
            {
                "ip_whitelist": ["127.0.0.1"],
                "rbac": {"ADMIN": ["*"], "OPERATOR": ["VIEW_DASHBOARD"], "READ_ONLY": ["VIEW_DASHBOARD"]},
            }
        )
        token = JWTService().issue("admin1", role="ADMIN")
        decision = layer.authorize_external(
            jwt_token=token,
            client_ip="127.0.0.1",
            action="GLOBAL_KILL_SWITCH",
            resource="/api/admin/kill-switch",
            correlation_id="corr-a1",
        )
        assert decision.allowed is True
        assert decision.decision == "ALLOW"
        assert decision.audit_event["event_type"] == "AUTH_SUCCESS"

    def test_external_rbac_denied_for_read_only(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        layer = SecurityLayer({"ip_whitelist": ["127.0.0.1"]})
        token = JWTService().issue("viewer1", role="READ_ONLY")
        decision = layer.authorize_external(
            jwt_token=token,
            client_ip="127.0.0.1",
            action="RECOVERY_CONTROL",
            resource="/api/recovery/control",
            correlation_id="corr-r1",
        )
        assert decision.allowed is False
        assert decision.decision == "DENY"
        assert decision.audit_event["event_type"] == "ACCESS_DENIED"

    def test_external_ip_and_rate_limit_blocks(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        layer = SecurityLayer({"ip_whitelist": ["127.0.0.1"], "rate_limit_per_minute": 1})
        token = JWTService().issue("op1", role="OPERATOR")

        denied_ip = layer.authorize_external(
            jwt_token=token,
            client_ip="10.10.10.10",
            action="VIEW_DASHBOARD",
            resource="/api/dashboard",
            correlation_id="corr-ip",
        )
        assert denied_ip.allowed is False
        assert denied_ip.audit_event["event_type"] == "ACCESS_DENIED"

        allow_1 = layer.authorize_external(
            jwt_token=token,
            client_ip="127.0.0.1",
            action="VIEW_DASHBOARD",
            resource="/api/dashboard",
            correlation_id="corr-rate-1",
        )
        deny_2 = layer.authorize_external(
            jwt_token=token,
            client_ip="127.0.0.1",
            action="VIEW_DASHBOARD",
            resource="/api/dashboard",
            correlation_id="corr-rate-2",
        )
        assert allow_1.allowed is True
        assert deny_2.allowed is False
        assert deny_2.audit_event["event_type"] == "RATE_LIMIT_BLOCK"

    def test_internal_service_auth_fast_and_enforced(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        layer = SecurityLayer({"trust_boundaries": {"internal_require_service_token": True}})
        svc = ServiceAuthToken(expiry_seconds=60)
        good = svc.issue("oms")
        d1 = layer.authorize_internal(
            service_token=good,
            action="LIFECYCLE_CONTROL",
            resource="kafka://market.nifty50.signals.validated",
            correlation_id="corr-svc-1",
        )
        assert d1.allowed is True

        d2 = layer.authorize_internal(
            service_token="invalid.token",
            action="LIFECYCLE_CONTROL",
            resource="kafka://market.nifty50.signals.validated",
            correlation_id="corr-svc-2",
        )
        assert d2.allowed is False
        assert d2.audit_event["event_type"] in {"AUTH_FAILURE", "INVALID_TOKEN"}

    def test_security_audit_publisher(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        layer = SecurityLayer({"ip_whitelist": ["127.0.0.1"]})
        token = JWTService().issue("admin1", role="ADMIN")
        decision = layer.authorize_external(
            jwt_token=token,
            client_ip="127.0.0.1",
            action="VIEW_DASHBOARD",
            resource="/api/dashboard",
            correlation_id="corr-pub",
        )
        producer = InMemoryProducer()
        pub = SecurityAuditPublisher(producer)
        pub.publish(decision)
        assert len(producer.records) == 1
        rec = producer.records[0]
        assert rec.topic == "system.security.audit"
        assert rec.value["correlation_id"] == "corr-pub"

