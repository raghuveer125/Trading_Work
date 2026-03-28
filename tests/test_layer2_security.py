"""
Layer 2 Tests — Security Layer

Tests must all pass before Layer 2 is marked DONE.
Run with: make test
"""
import logging
import time

import pytest

from bdts.security import (
    AuthenticationError,
    CredentialFilter,
    IPBlockedError,
    IPWhitelist,
    JWTService,
    RateLimitError,
    RateLimiter,
    ServiceAuthToken,
    TokenExpiredError,
    mask_secrets,
)

# ── Helpers ───────────────────────────────────────────────────────────────────

_JWT_SECRET = "test_jwt_secret_at_least_32_chars_long!"


def _set_jwt_secret(monkeypatch):
    monkeypatch.setenv("BDTS_JWT_SECRET", _JWT_SECRET)


# ─────────────────────────────────────────────────────────────────────────────
# TEST 1 — JWT Service
# ─────────────────────────────────────────────────────────────────────────────

class TestJWTService:
    def test_issue_and_verify_returns_payload(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        svc = JWTService(expiry_minutes=60)
        token = svc.issue("user1", role="operator")
        payload = svc.verify(token)
        assert payload["sub"] == "user1"
        assert payload["role"] == "operator"

    def test_get_subject(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        svc = JWTService()
        token = svc.issue("operator42")
        assert svc.get_subject(token) == "operator42"

    def test_get_role(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        svc = JWTService()
        token = svc.issue("svc", role="service")
        assert svc.get_role(token) == "service"

    def test_expired_token_raises_token_expired_error(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        svc = JWTService()
        # Issue a token that expired 1 minute ago
        token = svc.issue("user1", expiry_minutes=-1)
        with pytest.raises(TokenExpiredError):
            svc.verify(token)

    def test_invalid_token_raises_authentication_error(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        svc = JWTService()
        with pytest.raises(AuthenticationError):
            svc.verify("this.is.not.a.valid.token")

    def test_tampered_token_raises_authentication_error(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        svc = JWTService()
        token = svc.issue("user1")
        # Flip one character in the signature portion
        tampered = token[:-3] + "xxx"
        with pytest.raises(AuthenticationError):
            svc.verify(tampered)

    def test_wrong_secret_raises_authentication_error(self, monkeypatch):
        monkeypatch.setenv("BDTS_JWT_SECRET", "secret_A_32chars_xxxxxxxxxxxxxxxxxxx")
        svc_a = JWTService()
        token = svc_a.issue("user1")

        monkeypatch.setenv("BDTS_JWT_SECRET", "secret_B_32chars_xxxxxxxxxxxxxxxxxxx")
        svc_b = JWTService()
        with pytest.raises(AuthenticationError):
            svc_b.verify(token)

    def test_missing_secret_raises_environment_error(self, monkeypatch):
        monkeypatch.delenv("BDTS_JWT_SECRET", raising=False)
        with pytest.raises(EnvironmentError):
            JWTService()

    def test_token_expired_error_is_subclass_of_authentication_error(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        svc = JWTService()
        token = svc.issue("u", expiry_minutes=-1)
        with pytest.raises(AuthenticationError):
            svc.verify(token)

    def test_custom_expiry_minutes_honoured(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        svc = JWTService(expiry_minutes=60)
        token = svc.issue("u", expiry_minutes=120)
        payload = svc.verify(token)
        # exp should be ~120 minutes from now, not 60
        remaining = payload["exp"] - time.time()
        assert 7000 < remaining < 7300   # ~119–120 min in seconds


# ─────────────────────────────────────────────────────────────────────────────
# TEST 2 — IP Whitelist
# ─────────────────────────────────────────────────────────────────────────────

class TestIPWhitelist:
    def test_empty_list_allows_all(self):
        wl = IPWhitelist([])
        assert wl.is_allowed("1.2.3.4") is True
        assert wl.is_disabled is True

    def test_exact_ip_allowed(self):
        wl = IPWhitelist(["127.0.0.1", "10.0.0.1"])
        assert wl.is_allowed("127.0.0.1") is True
        assert wl.is_allowed("10.0.0.1") is True

    def test_exact_ip_blocked(self):
        wl = IPWhitelist(["127.0.0.1"])
        assert wl.is_allowed("192.168.1.1") is False

    def test_cidr_range_allowed(self):
        wl = IPWhitelist(["192.168.1.0/24"])
        assert wl.is_allowed("192.168.1.1") is True
        assert wl.is_allowed("192.168.1.254") is True

    def test_cidr_range_blocked(self):
        wl = IPWhitelist(["192.168.1.0/24"])
        assert wl.is_allowed("192.168.2.1") is False

    def test_check_raises_ip_blocked_error(self):
        wl = IPWhitelist(["127.0.0.1"])
        with pytest.raises(IPBlockedError) as exc_info:
            wl.check("8.8.8.8")
        assert exc_info.value.ip == "8.8.8.8"

    def test_check_passes_for_allowed_ip(self):
        wl = IPWhitelist(["127.0.0.1"])
        wl.check("127.0.0.1")   # should not raise

    def test_ip_blocked_error_message_contains_ip(self):
        wl = IPWhitelist(["127.0.0.1"])
        with pytest.raises(IPBlockedError) as exc_info:
            wl.check("10.10.10.10")
        assert "10.10.10.10" in str(exc_info.value)

    def test_mixed_exact_and_cidr(self):
        wl = IPWhitelist(["127.0.0.1", "10.0.0.0/8"])
        assert wl.is_allowed("127.0.0.1") is True
        assert wl.is_allowed("10.50.0.1") is True
        assert wl.is_allowed("172.16.0.1") is False


# ─────────────────────────────────────────────────────────────────────────────
# TEST 3 — Rate Limiter
# ─────────────────────────────────────────────────────────────────────────────

class TestRateLimiter:
    def test_requests_under_limit_pass(self):
        limiter = RateLimiter(limit_per_minute=5)
        for _ in range(5):
            limiter.check("1.1.1.1")   # should not raise

    def test_exceeding_limit_raises_rate_limit_error(self):
        limiter = RateLimiter(limit_per_minute=3)
        for _ in range(3):
            limiter.check("1.1.1.1")
        with pytest.raises(RateLimitError) as exc_info:
            limiter.check("1.1.1.1")
        assert exc_info.value.ip == "1.1.1.1"
        assert exc_info.value.limit == 3

    def test_reset_clears_counter(self):
        limiter = RateLimiter(limit_per_minute=2)
        limiter.check("1.1.1.1")
        limiter.check("1.1.1.1")
        limiter.reset("1.1.1.1")
        limiter.check("1.1.1.1")   # should pass after reset

    def test_different_ips_tracked_independently(self):
        limiter = RateLimiter(limit_per_minute=2)
        limiter.check("1.1.1.1")
        limiter.check("1.1.1.1")
        # IP 2.2.2.2 should still have its own fresh window
        limiter.check("2.2.2.2")
        limiter.check("2.2.2.2")

    def test_rate_limit_error_message(self):
        limiter = RateLimiter(limit_per_minute=1)
        limiter.check("5.5.5.5")
        with pytest.raises(RateLimitError) as exc_info:
            limiter.check("5.5.5.5")
        assert "5.5.5.5" in str(exc_info.value)

    def test_get_count_after_requests(self):
        limiter = RateLimiter(limit_per_minute=10)
        limiter.check("3.3.3.3")
        limiter.check("3.3.3.3")
        assert limiter.get_count("3.3.3.3") == 2

    def test_invalid_limit_raises_value_error(self):
        with pytest.raises(ValueError):
            RateLimiter(limit_per_minute=0)


# ─────────────────────────────────────────────────────────────────────────────
# TEST 4 — Credential Filter (secrets never appear in logs)
# ─────────────────────────────────────────────────────────────────────────────

class TestCredentialFilter:
    def _make_logger(self, name: str):
        logger = logging.getLogger(name)
        logger.setLevel(logging.DEBUG)
        logger.addFilter(CredentialFilter())
        return logger

    def test_mask_secrets_function_masks_token(self):
        result = mask_secrets("access_token=supersecret123456")
        assert "supersecret123456" not in result
        assert "****" in result

    def test_mask_secrets_function_masks_password(self):
        result = mask_secrets("password=mypassword123")
        assert "mypassword123" not in result
        assert "****" in result

    def test_mask_secrets_function_masks_fyers_key(self):
        result = mask_secrets("FYERS_SECRET_KEY=abcdefghijklmnop")
        assert "abcdefghijklmnop" not in result
        assert "****" in result

    def test_mask_secrets_leaves_normal_text_unchanged(self):
        text = "Connected to Kafka on localhost:9092"
        assert mask_secrets(text) == text

    def test_credential_filter_masks_log_message(self):
        record = logging.LogRecord(
            name="test", level=logging.INFO, pathname="", lineno=0,
            msg="BDTS_JWT_SECRET=my_real_secret_value_xyz",
            args=(), exc_info=None,
        )
        f = CredentialFilter()
        f.filter(record)
        assert "my_real_secret_value_xyz" not in record.msg
        assert "****" in record.msg

    def test_credential_filter_masks_args_tuple(self):
        # Args contain the full key=value string — filter must mask it
        record = logging.LogRecord(
            name="test", level=logging.INFO, pathname="", lineno=0,
            msg="connecting with %s",
            args=("token=secret_token_value_xyz",),
            exc_info=None,
        )
        f = CredentialFilter()
        f.filter(record)
        assert "secret_token_value_xyz" not in str(record.args)

    def test_credential_filter_masks_args_dict(self):
        # Apply the filter directly to a record whose args is a dict
        f = CredentialFilter()
        record = logging.LogRecord(
            name="test", level=logging.INFO, pathname="", lineno=0,
            msg="connecting", args=None, exc_info=None,
        )
        # Assign the dict after construction to avoid Python 3.14 LogRecord issue
        record.args = {"password": "db_password_xyz123"}
        f.filter(record)
        assert "db_password_xyz123" not in str(record.args)

    def test_credential_filter_returns_true(self):
        record = logging.LogRecord(
            name="test", level=logging.INFO, pathname="", lineno=0,
            msg="hello", args=(), exc_info=None,
        )
        f = CredentialFilter()
        result = f.filter(record)
        assert result is True


# ─────────────────────────────────────────────────────────────────────────────
# TEST 5 — Service Auth Token
# ─────────────────────────────────────────────────────────────────────────────

class TestServiceAuthToken:
    def test_issue_and_verify_returns_service_name(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        svc = ServiceAuthToken(expiry_seconds=60)
        token = svc.issue("candle-processor")
        assert svc.verify(token) == "candle-processor"

    def test_different_service_names_preserved(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        svc = ServiceAuthToken()
        for name in ["risk-engine", "oms", "kafka-writer"]:
            assert svc.verify(svc.issue(name)) == name

    def test_expired_token_raises_token_expired_error(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        svc = ServiceAuthToken(expiry_seconds=0)
        token = svc.issue("risk-engine")
        time.sleep(1)
        with pytest.raises(TokenExpiredError):
            svc.verify(token)

    def test_tampered_token_raises_authentication_error(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        svc = ServiceAuthToken()
        token = svc.issue("oms")
        # Tamper with the signature
        parts = token.rsplit(":", 1)
        tampered = parts[0] + ":badhash000"
        with pytest.raises(AuthenticationError):
            svc.verify(tampered)

    def test_malformed_token_raises_authentication_error(self, monkeypatch):
        _set_jwt_secret(monkeypatch)
        svc = ServiceAuthToken()
        with pytest.raises(AuthenticationError):
            svc.verify("not-a-valid-token")

    def test_missing_secret_raises_environment_error(self, monkeypatch):
        monkeypatch.delenv("BDTS_JWT_SECRET", raising=False)
        with pytest.raises(EnvironmentError):
            ServiceAuthToken()

    def test_token_from_different_secret_fails(self, monkeypatch):
        monkeypatch.setenv("BDTS_JWT_SECRET", "secret_one_32chars_xxxxxxxxxxxxxxxxx")
        svc_a = ServiceAuthToken()
        token = svc_a.issue("oms")

        monkeypatch.setenv("BDTS_JWT_SECRET", "secret_two_32chars_xxxxxxxxxxxxxxxxx")
        svc_b = ServiceAuthToken()
        with pytest.raises(AuthenticationError):
            svc_b.verify(token)
