"""
Canonical Layer 2 Tests — Data Validation Service.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from bdts.ingestion.models import (
    FuturesSnapshot,
    OptionChainSnapshot,
    OptionContractSnapshot,
    QuoteSnapshot,
    VIXSnapshot,
)
from bdts.validation import ValidationService


def _now() -> datetime:
    return datetime(2026, 3, 28, 10, 0, tzinfo=timezone.utc)


class TestValidationService:
    def test_quote_passes_when_valid_and_fresh(self):
        svc = ValidationService(max_staleness_seconds=30)
        quote = QuoteSnapshot(
            symbol="NSE:NIFTY50-INDEX",
            index="NIFTY50",
            ltp=22500.5,
            bid=22500.2,
            ask=22500.8,
            timestamp=_now() - timedelta(seconds=2),
        )
        report = svc.validate(quote, now=_now())
        assert report.passed is True
        assert report.issues == ()

    def test_quote_rejects_zero_price(self):
        svc = ValidationService(max_staleness_seconds=30)
        quote = QuoteSnapshot(
            symbol="NSE:NIFTY50-INDEX",
            index="NIFTY50",
            ltp=0.0,
            bid=1.0,
            ask=1.2,
            timestamp=_now(),
        )
        report = svc.validate(quote, now=_now())
        assert report.passed is False
        assert any(i.code == "price.zero_or_negative" for i in report.issues)

    def test_quote_rejects_crossed_market(self):
        svc = ValidationService(max_staleness_seconds=30)
        quote = QuoteSnapshot(
            symbol="NSE:NIFTY50-INDEX",
            index="NIFTY50",
            ltp=22500.5,
            bid=22501.0,
            ask=22500.0,
            timestamp=_now(),
        )
        report = svc.validate(quote, now=_now())
        assert report.passed is False
        assert any(i.code == "sanity.crossed_market" for i in report.issues)

    def test_quote_rejects_wide_spread(self):
        svc = ValidationService(max_staleness_seconds=30, max_spread_pct=1.0)
        quote = QuoteSnapshot(
            symbol="NSE:NIFTY50-INDEX",
            index="NIFTY50",
            ltp=100.0,
            bid=95.0,
            ask=105.0,  # 10% spread
            timestamp=_now(),
        )
        report = svc.validate(quote, now=_now())
        assert report.passed is False
        assert any(i.code == "sanity.wide_spread" for i in report.issues)

    def test_rejects_stale_timestamp(self):
        svc = ValidationService(max_staleness_seconds=30)
        quote = QuoteSnapshot(
            symbol="NSE:NIFTY50-INDEX",
            index="NIFTY50",
            ltp=22500.5,
            bid=22500.2,
            ask=22500.8,
            timestamp=_now() - timedelta(seconds=120),
        )
        report = svc.validate(quote, now=_now())
        assert report.passed is False
        assert report.primary_reason == "timestamp.stale"

    def test_option_chain_rejects_empty_contracts(self):
        svc = ValidationService(max_staleness_seconds=30)
        chain = OptionChainSnapshot(
            index="NIFTY50",
            timestamp=_now(),
            contracts=[],
        )
        report = svc.validate(chain, now=_now())
        assert report.passed is False
        assert any(i.code == "schema.empty_contracts" for i in report.issues)

    def test_option_chain_rejects_zero_contract_ltp(self):
        svc = ValidationService(max_staleness_seconds=30)
        chain = OptionChainSnapshot(
            index="NIFTY50",
            timestamp=_now(),
            contracts=[
                OptionContractSnapshot(
                    index="NIFTY50",
                    symbol="NIFTY24500CE",
                    strike=24500,
                    side="CE",
                    ltp=0.0,
                    oi=1200,
                    oi_change=20,
                    volume=400,
                    volume_delta=10,
                    iv=16.3,
                    expiry="2026-04-02",
                    timestamp=_now(),
                )
            ],
        )
        report = svc.validate(chain, now=_now())
        assert report.passed is False
        assert any(i.field == "contracts[0].ltp" for i in report.issues)

    def test_option_chain_rejects_iv_out_of_range(self):
        svc = ValidationService(max_staleness_seconds=30, min_iv=1.0, max_iv=150.0)
        chain = OptionChainSnapshot(
            index="NIFTY50",
            timestamp=_now(),
            contracts=[
                OptionContractSnapshot(
                    index="NIFTY50",
                    symbol="NIFTY24500CE",
                    strike=24500,
                    side="CE",
                    ltp=102.0,
                    oi=1200,
                    oi_change=20,
                    volume=400,
                    volume_delta=10,
                    iv=400.0,
                    expiry="2026-04-02",
                    timestamp=_now(),
                )
            ],
        )
        report = svc.validate(chain, now=_now())
        assert report.passed is False
        assert any(i.code == "sanity.iv_out_of_range" for i in report.issues)

    def test_option_chain_rejects_oi_change_outlier(self):
        svc = ValidationService(max_staleness_seconds=30, max_oi_change_ratio=2.0)
        chain = OptionChainSnapshot(
            index="NIFTY50",
            timestamp=_now(),
            contracts=[
                OptionContractSnapshot(
                    index="NIFTY50",
                    symbol="NIFTY24500PE",
                    strike=24500,
                    side="PE",
                    ltp=98.0,
                    oi=1000,
                    oi_change=5000,  # > max(oi*2, 1000)
                    volume=450,
                    volume_delta=30,
                    iv=18.0,
                    expiry="2026-04-02",
                    timestamp=_now(),
                )
            ],
        )
        report = svc.validate(chain, now=_now())
        assert report.passed is False
        assert any(i.code == "sanity.oi_change_outlier" for i in report.issues)

    def test_option_chain_rejects_delta_out_of_range(self):
        svc = ValidationService(max_staleness_seconds=30, max_delta_abs=1.0)
        chain = OptionChainSnapshot(
            index="NIFTY50",
            timestamp=_now(),
            contracts=[
                OptionContractSnapshot(
                    index="NIFTY50",
                    symbol="NIFTY24500CE",
                    strike=24500,
                    side="CE",
                    ltp=110.0,
                    oi=1000,
                    oi_change=10,
                    volume=300,
                    volume_delta=20,
                    iv=15.0,
                    delta=1.5,
                    gamma=0.02,
                    theta=-2.0,
                    vega=7.0,
                    expiry="2026-04-02",
                    timestamp=_now(),
                )
            ],
        )
        report = svc.validate(chain, now=_now())
        assert report.passed is False
        assert any(i.code == "sanity.delta_out_of_range" for i in report.issues)

    def test_vix_rejects_non_positive(self):
        svc = ValidationService(max_staleness_seconds=30)
        snap = VIXSnapshot(value=-1.0, timestamp=_now())
        report = svc.validate(snap, now=_now())
        assert report.passed is False
        assert any(i.field == "value" for i in report.issues)

    def test_futures_rejects_stale_even_if_price_valid(self):
        svc = ValidationService(max_staleness_seconds=15)
        snap = FuturesSnapshot(
            symbol="NIFTY50-FUT",
            index="NIFTY50",
            ltp=22555.0,
            timestamp=_now() - timedelta(seconds=16),
        )
        report = svc.validate(snap, now=_now())
        assert report.passed is False
        assert report.primary_reason == "timestamp.stale"

    def test_non_dataclass_payload_fails_schema(self):
        svc = ValidationService(max_staleness_seconds=30)
        report = svc.validate({"foo": "bar"}, now=_now())
        assert report.passed is False
        assert report.primary_reason == "schema.invalid_type"

    def test_invalid_service_staleness_config_raises(self):
        with pytest.raises(ValueError):
            ValidationService(max_staleness_seconds=0)

    def test_invalid_service_sanity_config_raises(self):
        with pytest.raises(ValueError):
            ValidationService(max_staleness_seconds=30, max_spread_pct=0)
        with pytest.raises(ValueError):
            ValidationService(max_staleness_seconds=30, max_delta_abs=0)
