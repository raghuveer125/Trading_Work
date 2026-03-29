"""
PostgreSQL-backed watchlist storage for live symbol management.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Iterable, Sequence

import asyncpg


@dataclass(frozen=True)
class WatchlistConfig:
    host: str = "localhost"
    port: int = 5432
    database: str = "bdts"
    user: str = "bdts"
    password: str = "bdts"
    table: str = "watchlist_symbols"


class PostgresWatchlistRepository:
    def __init__(self, config: WatchlistConfig) -> None:
        self._cfg = config

    async def ensure_schema(self) -> None:
        conn = await self._connect()
        try:
            await conn.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {self._cfg.table} (
                    symbol TEXT PRIMARY KEY,
                    is_active BOOLEAN NOT NULL DEFAULT TRUE,
                    added_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
        finally:
            await conn.close()

    async def list_active_symbols(self) -> tuple[str, ...]:
        conn = await self._connect()
        try:
            rows = await conn.fetch(
                f"""
                SELECT symbol
                FROM {self._cfg.table}
                WHERE is_active = TRUE
                ORDER BY symbol
                """
            )
        finally:
            await conn.close()
        return tuple(str(row["symbol"]) for row in rows)

    async def add_symbols(self, symbols: Sequence[str]) -> int:
        cleaned = tuple(_clean_symbols(symbols))
        if not cleaned:
            return 0
        conn = await self._connect()
        try:
            inserted = 0
            for symbol in cleaned:
                result = await conn.execute(
                    f"""
                    INSERT INTO {self._cfg.table} (symbol, is_active)
                    VALUES ($1, TRUE)
                    ON CONFLICT (symbol)
                    DO UPDATE SET is_active = TRUE
                    """,
                    symbol,
                )
                if result.startswith("INSERT"):
                    inserted += 1
            return inserted
        finally:
            await conn.close()

    async def deactivate_symbol(self, symbol: str) -> bool:
        cleaned = _clean_symbol(symbol)
        if not cleaned:
            return False
        conn = await self._connect()
        try:
            result = await conn.execute(
                f"""
                UPDATE {self._cfg.table}
                SET is_active = FALSE
                WHERE symbol = $1
                """,
                cleaned,
            )
            return result.endswith("1")
        finally:
            await conn.close()

    async def _connect(self) -> asyncpg.Connection:
        return await asyncpg.connect(
            host=self._cfg.host,
            port=self._cfg.port,
            database=self._cfg.database,
            user=self._cfg.user,
            password=self._cfg.password,
        )


def watchlist_from_sources(
    env_watchlist: str,
    db_symbols: Sequence[str] | None = None,
) -> tuple[str, ...]:
    cleaned_db = tuple(_clean_symbols(db_symbols or ()))
    if cleaned_db:
        return cleaned_db
    env_items = tuple(_clean_symbols(env_watchlist.split(",")))
    if env_items:
        return env_items
    return ("NSE:NIFTY50-INDEX",)


def sync_list_active_symbols(config: WatchlistConfig) -> tuple[str, ...]:
    return asyncio.run(PostgresWatchlistRepository(config).list_active_symbols())


def sync_ensure_schema(config: WatchlistConfig) -> None:
    asyncio.run(PostgresWatchlistRepository(config).ensure_schema())


def sync_add_symbols(config: WatchlistConfig, symbols: Sequence[str]) -> int:
    return asyncio.run(PostgresWatchlistRepository(config).add_symbols(symbols))


def sync_deactivate_symbol(config: WatchlistConfig, symbol: str) -> bool:
    return asyncio.run(PostgresWatchlistRepository(config).deactivate_symbol(symbol))


def _clean_symbol(symbol: str) -> str:
    return str(symbol or "").strip()


def _clean_symbols(symbols: Iterable[str]) -> tuple[str, ...]:
    result: list[str] = []
    seen: set[str] = set()
    for raw in symbols:
        cleaned = _clean_symbol(raw)
        if not cleaned or cleaned in seen:
            continue
        result.append(cleaned)
        seen.add(cleaned)
    return tuple(result)
