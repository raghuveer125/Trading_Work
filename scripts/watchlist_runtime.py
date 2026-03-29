from __future__ import annotations

import os

from bdts.db import WatchlistConfig, sync_list_active_symbols, watchlist_from_sources


def runtime_watchlist() -> tuple[str, ...]:
    env_raw = os.environ.get("FYERS_WATCHLIST", "").strip()
    cfg = WatchlistConfig(
        host=os.environ.get("DB_HOST", "localhost"),
        port=int(os.environ.get("DB_PORT", "5432")),
        database=os.environ.get("DB_NAME", "bdts"),
        user=os.environ.get("DB_USER", "bdts"),
        password=os.environ.get("DB_PASSWORD", "bdts") or "bdts",
    )
    db_symbols: tuple[str, ...] = ()
    try:
        db_symbols = sync_list_active_symbols(cfg)
    except Exception:
        db_symbols = ()
    return watchlist_from_sources(env_raw, db_symbols=db_symbols)
