"""
Layer 1 Tests — Project Structure + Config Service

Tests must all pass before Layer 1 is marked DONE.
Run with: make test
"""
import os
import pytest

from bdts.core.config_service import ConfigService, SecretsManager
from bdts.core.exceptions import (
    ConfigKeyMissingError,
    InvalidModeError,
    SecretNotFoundError,
)

# ── Helpers ───────────────────────────────────────────────────────────────────

def _set_required_secrets(monkeypatch):
    """Inject the minimum set of required secrets into the environment."""
    monkeypatch.setenv("FYERS_APP_ID", "test_app_id")
    monkeypatch.setenv("FYERS_SECRET_KEY", "test_secret_key_abc123")
    monkeypatch.setenv("FYERS_REDIRECT_URI", "http://localhost/callback")
    monkeypatch.setenv("BDTS_JWT_SECRET", "test_jwt_secret_at_least_32_chars_long!")
    monkeypatch.setenv("REDIS_PASSWORD", "")


# ─────────────────────────────────────────────────────────────────────────────
# TEST 1 — Config loads correctly for paper mode
# ─────────────────────────────────────────────────────────────────────────────

class TestPaperMode:
    def test_loads_with_explicit_mode(self):
        cfg = ConfigService.load("paper")
        assert cfg.mode == "paper"

    def test_loads_with_env_var(self, monkeypatch):
        monkeypatch.setenv("BDTS_MODE", "paper")
        cfg = ConfigService.load()
        assert cfg.mode == "paper"

    def test_is_paper_true(self):
        cfg = ConfigService.load("paper")
        assert cfg.is_paper is True
        assert cfg.is_live is False

    def test_dry_run_is_true_in_paper_mode(self):
        cfg = ConfigService.load("paper")
        assert cfg.dry_run is True

    def test_trading_mode_is_paper(self):
        cfg = ConfigService.load("paper")
        assert cfg.get("trading.mode") == "paper"

    def test_base_values_present(self):
        cfg = ConfigService.load("paper")
        assert cfg.get_int("risk.max_positions_total") == 4
        assert cfg.get_int("risk.max_positions_per_index") == 1
        assert cfg.get_float("risk.daily_loss_limit_inr") == 5000.0
        assert cfg.get("system.timezone") == "Asia/Kolkata"

    def test_indices_list_populated(self):
        cfg = ConfigService.load("paper")
        indices = cfg.get_list("trading.indices")
        assert "NIFTY50" in indices
        assert "BANKNIFTY" in indices

    def test_kafka_topics_present(self):
        cfg = ConfigService.load("paper")
        assert cfg.get("kafka.topics.orders_new") == "orders.new"
        assert cfg.get("kafka.topics.signals_validated") == "signals.validated"

    def test_log_level_is_debug_in_paper(self):
        cfg = ConfigService.load("paper")
        assert cfg.get("observability.log_level") == "DEBUG"

    def test_timezone_property(self):
        cfg = ConfigService.load("paper")
        assert cfg.timezone == "Asia/Kolkata"


# ─────────────────────────────────────────────────────────────────────────────
# TEST 2 — Config loads correctly for live mode
# ─────────────────────────────────────────────────────────────────────────────

class TestLiveMode:
    def test_loads_with_explicit_mode(self):
        cfg = ConfigService.load("live")
        assert cfg.mode == "live"

    def test_is_live_true(self):
        cfg = ConfigService.load("live")
        assert cfg.is_live is True
        assert cfg.is_paper is False

    def test_dry_run_is_false_in_live_mode(self):
        cfg = ConfigService.load("live")
        assert cfg.dry_run is False

    def test_trading_mode_is_live(self):
        cfg = ConfigService.load("live")
        assert cfg.get("trading.mode") == "live"

    def test_log_level_is_info_in_live(self):
        cfg = ConfigService.load("live")
        assert cfg.get("observability.log_level") == "INFO"

    def test_telegram_enabled_in_live(self):
        cfg = ConfigService.load("live")
        assert cfg.get_bool("notifications.telegram.enabled") is True

    def test_base_values_inherited_in_live(self):
        cfg = ConfigService.load("live")
        assert cfg.get_int("risk.max_positions_total") == 4
        assert cfg.get("system.timezone") == "Asia/Kolkata"


# ─────────────────────────────────────────────────────────────────────────────
# TEST 3 — Missing required key raises clear error on startup
# ─────────────────────────────────────────────────────────────────────────────

class TestRequiredKeyValidation:
    def test_invalid_mode_raises_error(self):
        with pytest.raises(InvalidModeError) as exc_info:
            ConfigService.load("staging")
        assert "staging" in str(exc_info.value)

    def test_empty_mode_raises_error(self):
        with pytest.raises(InvalidModeError):
            ConfigService.load("")

    def test_invalid_mode_env_var_raises_error(self, monkeypatch):
        monkeypatch.setenv("BDTS_MODE", "production")
        with pytest.raises(InvalidModeError):
            ConfigService.load()

    def test_require_raises_for_missing_key(self):
        cfg = ConfigService.load("paper")
        with pytest.raises(ConfigKeyMissingError) as exc_info:
            cfg.require("nonexistent.key.path")
        assert "nonexistent.key.path" in str(exc_info.value)

    def test_get_returns_default_for_missing_key(self):
        cfg = ConfigService.load("paper")
        assert cfg.get("nonexistent.key", "fallback") == "fallback"

    def test_error_message_is_human_readable(self):
        cfg = ConfigService.load("paper")
        try:
            cfg.require("some.missing.key")
        except ConfigKeyMissingError as e:
            assert "some.missing.key" in str(e)
            assert "null or missing" in str(e).lower() or "required" in str(e).lower()

    def test_config_key_missing_error_has_key_path_attr(self):
        cfg = ConfigService.load("paper")
        try:
            cfg.require("foo.bar")
        except ConfigKeyMissingError as e:
            assert e.key_path == "foo.bar"


# ─────────────────────────────────────────────────────────────────────────────
# TEST 4 — Secret read from env, never from file
# ─────────────────────────────────────────────────────────────────────────────

class TestSecretsManager:
    def test_loads_secrets_from_env(self, monkeypatch):
        _set_required_secrets(monkeypatch)
        secrets = SecretsManager()
        assert secrets.require("FYERS_APP_ID") == "test_app_id"

    def test_raises_if_required_secret_missing(self, monkeypatch):
        monkeypatch.delenv("RUN_MODE", raising=False)
        _set_required_secrets(monkeypatch)
        monkeypatch.delenv("FYERS_APP_ID", raising=False)
        with pytest.raises(SecretNotFoundError) as exc_info:
            SecretsManager()
        assert "FYERS_APP_ID" in str(exc_info.value)

    def test_raises_if_secret_is_blank_string(self, monkeypatch):
        _set_required_secrets(monkeypatch)
        monkeypatch.setenv("FYERS_APP_ID", "   ")  # blank/whitespace
        with pytest.raises(SecretNotFoundError):
            SecretsManager()

    def test_secret_not_found_error_has_key_attr(self, monkeypatch):
        _set_required_secrets(monkeypatch)
        monkeypatch.delenv("BDTS_JWT_SECRET", raising=False)
        try:
            SecretsManager()
        except SecretNotFoundError as e:
            assert e.key == "BDTS_JWT_SECRET"

    def test_optional_secret_returns_default(self, monkeypatch):
        _set_required_secrets(monkeypatch)
        monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
        secrets = SecretsManager()
        assert secrets.get("TELEGRAM_BOT_TOKEN", "not_set") == "not_set"

    def test_mask_hides_secret_value(self, monkeypatch):
        _set_required_secrets(monkeypatch)
        secrets = SecretsManager()
        masked = SecretsManager.mask("supersecretvalue")
        assert "supersecretvalue" not in masked
        assert masked.startswith("supe")
        assert "****" in masked

    def test_mask_short_secret(self):
        assert SecretsManager.mask("ab") == "****"
        assert SecretsManager.mask("") == "<empty>"

    def test_masked_method_safe_for_logging(self, monkeypatch):
        _set_required_secrets(monkeypatch)
        secrets = SecretsManager()
        log_safe = secrets.masked("FYERS_APP_ID")
        assert "test_app_id" not in log_safe
        assert log_safe.startswith("test")

    def test_repr_shows_status_not_values(self, monkeypatch):
        _set_required_secrets(monkeypatch)
        secrets = SecretsManager()
        r = repr(secrets)
        assert "test_app_id" not in r
        assert "set" in r

    def test_replay_mode_only_requires_jwt_secret(self, monkeypatch):
        monkeypatch.setenv("RUN_MODE", "REPLAY")
        monkeypatch.setenv("BDTS_JWT_SECRET", "test_jwt_secret_at_least_32_chars_long!")
        monkeypatch.delenv("FYERS_APP_ID", raising=False)
        monkeypatch.delenv("FYERS_SECRET_KEY", raising=False)
        monkeypatch.delenv("FYERS_REDIRECT_URI", raising=False)
        secrets = SecretsManager()
        assert secrets.require("BDTS_JWT_SECRET").startswith("test_")


# ─────────────────────────────────────────────────────────────────────────────
# TEST 5 — Deep merge correctness (paper overrides base without destroying base)
# ─────────────────────────────────────────────────────────────────────────────

class TestDeepMerge:
    def test_override_does_not_wipe_sibling_keys(self):
        cfg = ConfigService.load("paper")
        # paper.yaml only overrides log_level — prometheus_port should still be there
        assert cfg.get_int("observability.prometheus_port") == 8001
        assert cfg.get("observability.log_level") == "DEBUG"

    def test_base_risk_values_present_in_both_modes(self):
        paper = ConfigService.load("paper")
        live = ConfigService.load("live")
        for mode_cfg in [paper, live]:
            assert mode_cfg.get_int("risk.circuit_breaker_consecutive_losses") == 3
            assert mode_cfg.get_int("risk.expiry_buffer_minutes") == 30

    def test_as_dict_returns_copy(self):
        cfg = ConfigService.load("paper")
        d1 = cfg.as_dict()
        d2 = cfg.as_dict()
        d1["system"]["name"] = "mutated"
        assert cfg.get("system.name") != "mutated"  # original not affected
        assert d2["system"]["name"] != "mutated"     # other copy not affected

    def test_live_overrides_dry_run_flag(self):
        paper = ConfigService.load("paper")
        live = ConfigService.load("live")
        assert paper.dry_run is True
        assert live.dry_run is False


# ─────────────────────────────────────────────────────────────────────────────
# TEST 6 — Type coercion helpers
# ─────────────────────────────────────────────────────────────────────────────

class TestTypeHelpers:
    def test_get_int(self):
        cfg = ConfigService.load("paper")
        assert isinstance(cfg.get_int("risk.max_positions_total"), int)

    def test_get_float(self):
        cfg = ConfigService.load("paper")
        assert isinstance(cfg.get_float("risk.daily_loss_limit_inr"), float)

    def test_get_bool_true(self):
        cfg = ConfigService.load("paper")
        assert cfg.get_bool("broker.dry_run") is True

    def test_get_bool_false(self):
        cfg = ConfigService.load("live")
        assert cfg.get_bool("broker.dry_run") is False

    def test_get_list(self):
        cfg = ConfigService.load("paper")
        indices = cfg.get_list("trading.indices")
        assert isinstance(indices, list)
        assert len(indices) >= 4
