"""
Canonical Layer 4b: OI & derivatives feature engine.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import math
from typing import Any


def _parse_ts(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _minute_bucket(ts: datetime) -> datetime:
    return _parse_ts(ts).replace(second=0, microsecond=0)


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


@dataclass(frozen=True)
class OIContract:
    strike: float
    option_type: str
    ltp: float
    volume: int
    oi: int
    oi_change: int
    iv: float
    delta: float
    gamma: float
    theta: float
    vega: float


@dataclass(frozen=True)
class OIQualityFlags:
    is_partial_chain: bool
    missing_strikes: bool
    warmup: bool


@dataclass(frozen=True)
class OIFeatureFrame:
    timestamp: datetime
    index: str
    expiry: str
    pcr_oi: float | None
    pcr_volume: float | None
    max_pain_strike: float | None
    total_ce_oi: int
    total_pe_oi: int
    total_oi: int
    oi_change: int
    oi_change_percent: float | None
    gamma_exposure: float
    theta_pressure: float
    signals: tuple[str, ...]
    quality_flags: OIQualityFlags
    config_version: str = "v1"


@dataclass
class OIEngineConfig:
    min_strikes_for_compute: int = 8
    default_iv: float = 0.20
    risk_free_rate: float = 0.06
    gamma_wall_threshold: float = 0.20
    warmup_intervals: int = 2
    max_iv: float = 5.0


class OIFeatureEngine:
    """
    Stateful 1-minute OI processor with dedupe and deterministic output.
    """

    def __init__(self, config: OIEngineConfig | None = None) -> None:
        self._cfg = config or OIEngineConfig()
        self._last_signature: dict[tuple[str, str, datetime], str] = {}
        self._prev_strike_state: dict[tuple[str, str, float, str], tuple[float, int]] = {}
        self._interval_count: dict[tuple[str, str], int] = {}

    def process_option_chain_snapshot(self, snapshot: dict[str, Any]) -> OIFeatureFrame | None:
        index = str(snapshot.get("index", "")).strip()
        expiry = str(snapshot.get("expiry", "")).strip()
        if not index:
            return None

        ts = _parse_ts(snapshot.get("timestamp"))
        bucket = _minute_bucket(ts)
        contracts_raw = snapshot.get("contracts", [])
        if not isinstance(contracts_raw, list) or len(contracts_raw) == 0:
            return None

        signature = self._signature(index, expiry, bucket, contracts_raw)
        dedupe_key = (index, expiry, bucket)
        if self._last_signature.get(dedupe_key) == signature:
            return None
        self._last_signature[dedupe_key] = signature

        underlying = float(snapshot.get("underlying_ltp", 0.0))
        contracts = self._normalize_contracts(contracts_raw, underlying, expiry, ts)
        if len(contracts) == 0:
            return None

        frame = self._build_frame(index=index, expiry=expiry, bucket=bucket, contracts=contracts, underlying=underlying)
        return frame

    def _build_frame(
        self,
        index: str,
        expiry: str,
        bucket: datetime,
        contracts: list[OIContract],
        underlying: float,
    ) -> OIFeatureFrame:
        ce = [c for c in contracts if c.option_type == "CE"]
        pe = [c for c in contracts if c.option_type == "PE"]

        total_ce_oi = sum(c.oi for c in ce)
        total_pe_oi = sum(c.oi for c in pe)
        total_oi = total_ce_oi + total_pe_oi
        total_ce_vol = sum(c.volume for c in ce)
        total_pe_vol = sum(c.volume for c in pe)
        oi_change_total = sum(c.oi_change for c in contracts)

        pcr_oi = (total_pe_oi / total_ce_oi) if total_ce_oi > 0 else None
        pcr_volume = (total_pe_vol / total_ce_vol) if total_ce_vol > 0 else None
        oi_change_pct = (oi_change_total / total_oi) * 100.0 if total_oi > 0 else None

        max_pain = self._max_pain_strike(contracts)

        # Exposure model: net gamma by OI imbalance, and theta pressure by absolute decay.
        gamma_exposure = sum(c.gamma * (c.oi if c.option_type == "CE" else -c.oi) for c in contracts)
        theta_pressure = sum(abs(c.theta) * c.oi for c in contracts)

        signals = set()
        signals.update(self._buildup_signals(index, expiry, contracts))
        signals.update(self._advanced_signals(contracts, gamma_exposure))

        unique_strikes = sorted({c.strike for c in contracts})
        missing_strikes = self._has_missing_strikes(unique_strikes)
        is_partial = len(unique_strikes) < self._cfg.min_strikes_for_compute

        interval_key = (index, expiry)
        count = self._interval_count.get(interval_key, 0) + 1
        self._interval_count[interval_key] = count
        warmup = (count < self._cfg.warmup_intervals) or is_partial

        return OIFeatureFrame(
            timestamp=bucket,
            index=index,
            expiry=expiry,
            pcr_oi=pcr_oi,
            pcr_volume=pcr_volume,
            max_pain_strike=max_pain,
            total_ce_oi=total_ce_oi,
            total_pe_oi=total_pe_oi,
            total_oi=total_oi,
            oi_change=oi_change_total,
            oi_change_percent=oi_change_pct,
            gamma_exposure=gamma_exposure,
            theta_pressure=theta_pressure,
            signals=tuple(sorted(signals)),
            quality_flags=OIQualityFlags(
                is_partial_chain=is_partial,
                missing_strikes=missing_strikes,
                warmup=warmup,
            ),
        )

    def _normalize_contracts(
        self,
        rows: list[dict[str, Any]],
        underlying: float,
        expiry: str,
        ts: datetime,
    ) -> list[OIContract]:
        out: list[OIContract] = []
        for row in rows:
            strike = float(row.get("strike", 0.0))
            option_type = str(row.get("side", row.get("option_type", ""))).upper()
            if strike <= 0 or option_type not in {"CE", "PE"}:
                continue

            ltp = float(row.get("ltp", row.get("last_price", 0.0)))
            volume = int(row.get("volume", row.get("vol", 0)))
            oi = int(row.get("oi", row.get("open_interest", 0)))
            oi_change = int(row.get("oi_change", row.get("oich", 0)))

            iv_raw = float(row.get("iv", row.get("implied_volatility", 0.0)))
            iv = iv_raw if 0 < iv_raw <= self._cfg.max_iv else self._cfg.default_iv

            delta, gamma, theta, vega = self._calc_greeks(
                option_type=option_type,
                strike=strike,
                underlying=max(underlying, 1e-9),
                iv=iv,
                expiry=expiry,
                ts=ts,
            )
            out.append(
                OIContract(
                    strike=strike,
                    option_type=option_type,
                    ltp=ltp,
                    volume=volume,
                    oi=oi,
                    oi_change=oi_change,
                    iv=iv,
                    delta=delta,
                    gamma=gamma,
                    theta=theta,
                    vega=vega,
                )
            )
        return out

    def _calc_greeks(
        self,
        option_type: str,
        strike: float,
        underlying: float,
        iv: float,
        expiry: str,
        ts: datetime,
    ) -> tuple[float, float, float, float]:
        # Time to expiry in years (minimum epsilon).
        t = self._time_to_expiry_years(expiry, ts)
        sigma = max(iv, 1e-6)
        r = self._cfg.risk_free_rate

        d1 = (math.log(underlying / strike) + (r + 0.5 * sigma * sigma) * t) / (sigma * math.sqrt(t))
        d2 = d1 - sigma * math.sqrt(t)

        nd1 = math.exp(-0.5 * d1 * d1) / math.sqrt(2.0 * math.pi)
        if option_type == "CE":
            delta = _norm_cdf(d1)
            theta = (-(underlying * nd1 * sigma) / (2 * math.sqrt(t)) - r * strike * math.exp(-r * t) * _norm_cdf(d2))
        else:
            delta = _norm_cdf(d1) - 1.0
            theta = (-(underlying * nd1 * sigma) / (2 * math.sqrt(t)) + r * strike * math.exp(-r * t) * _norm_cdf(-d2))

        gamma = nd1 / (underlying * sigma * math.sqrt(t))
        vega = underlying * nd1 * math.sqrt(t)
        return delta, gamma, theta, vega

    def _time_to_expiry_years(self, expiry: str, ts: datetime) -> float:
        try:
            expiry_dt = datetime.fromisoformat(expiry).replace(hour=15, minute=30, second=0, microsecond=0, tzinfo=timezone.utc)
        except Exception:
            expiry_dt = ts.replace(hour=15, minute=30, second=0, microsecond=0)
            if expiry_dt <= ts:
                expiry_dt = ts.replace(hour=15, minute=30, second=0, microsecond=0)
        delta = (expiry_dt - ts).total_seconds()
        # Minimum 1 hour to avoid divide-by-zero near expiry.
        seconds = max(delta, 3600.0)
        return seconds / (365.0 * 24.0 * 3600.0)

    def _max_pain_strike(self, contracts: list[OIContract]) -> float | None:
        strikes = sorted({c.strike for c in contracts})
        if not strikes:
            return None
        min_loss = None
        min_strike = None
        for s in strikes:
            loss = 0.0
            for c in contracts:
                if c.option_type == "CE":
                    loss += max(0.0, s - c.strike) * c.oi
                else:
                    loss += max(0.0, c.strike - s) * c.oi
            if min_loss is None or loss < min_loss:
                min_loss = loss
                min_strike = s
        return min_strike

    def _buildup_signals(self, index: str, expiry: str, contracts: list[OIContract]) -> set[str]:
        signals: set[str] = set()
        for c in contracts:
            k = (index, expiry, c.strike, c.option_type)
            prev = self._prev_strike_state.get(k)
            if prev is None:
                self._prev_strike_state[k] = (c.ltp, c.oi)
                continue
            prev_ltp, prev_oi = prev
            price_up = c.ltp > prev_ltp
            oi_up = c.oi > prev_oi
            if price_up and oi_up:
                signals.add("LONG_BUILDUP")
            elif (not price_up) and oi_up:
                signals.add("SHORT_BUILDUP")
            elif price_up and (c.oi < prev_oi):
                signals.add("SHORT_COVERING")
            elif (not price_up) and (c.oi < prev_oi):
                signals.add("LONG_UNWINDING")
            self._prev_strike_state[k] = (c.ltp, c.oi)
        return signals

    def _advanced_signals(self, contracts: list[OIContract], gamma_exposure: float) -> set[str]:
        signals: set[str] = set()
        weighted = [abs(c.gamma * c.oi) for c in contracts]
        total_abs_gamma = sum(weighted)
        if total_abs_gamma > 0 and max(weighted) / total_abs_gamma >= self._cfg.gamma_wall_threshold:
            signals.add("GAMMA_WALL")

        net_by_strike: dict[float, float] = {}
        for c in contracts:
            sign = 1.0 if c.option_type == "CE" else -1.0
            net_by_strike[c.strike] = net_by_strike.get(c.strike, 0.0) + (c.gamma * c.oi * sign)
        if net_by_strike:
            vals = list(net_by_strike.values())
            if any(v > 0 for v in vals) and any(v < 0 for v in vals):
                signals.add("GAMMA_FLIP")

        if gamma_exposure < 0:
            signals.add("NEGATIVE_GEX")
        return signals

    def _has_missing_strikes(self, strikes: list[float]) -> bool:
        if len(strikes) < 3:
            return False
        diffs = sorted({round(strikes[i + 1] - strikes[i], 6) for i in range(len(strikes) - 1) if strikes[i + 1] > strikes[i]})
        if not diffs:
            return False
        step = min(diffs)
        for i in range(len(strikes) - 1):
            if strikes[i + 1] - strikes[i] > (step * 1.5):
                return True
        return False

    def _signature(self, index: str, expiry: str, bucket: datetime, rows: list[dict[str, Any]]) -> str:
        normalized = []
        for r in rows:
            normalized.append(
                {
                    "strike": r.get("strike"),
                    "side": r.get("side", r.get("option_type")),
                    "ltp": r.get("ltp", r.get("last_price")),
                    "oi": r.get("oi", r.get("open_interest")),
                    "oich": r.get("oi_change", r.get("oich")),
                    "volume": r.get("volume", r.get("vol")),
                }
            )
        normalized = sorted(normalized, key=lambda x: (x.get("strike", 0), str(x.get("side", ""))))
        payload = {
            "index": index,
            "expiry": expiry,
            "bucket": bucket.isoformat(),
            "rows": normalized,
        }
        text = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(text.encode("utf-8")).hexdigest()
