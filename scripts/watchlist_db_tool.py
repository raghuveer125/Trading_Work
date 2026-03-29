#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from bdts.db import (
    IndexMembershipConfig,
    WatchlistConfig,
    sync_add_symbols,
    sync_deactivate_symbol,
    sync_ensure_schema,
    sync_ensure_index_schema,
    sync_list_members,
    sync_list_active_symbols,
)


def _config(env_file: str) -> WatchlistConfig:
    values = dotenv_values(env_file)
    return WatchlistConfig(
        host=str(values.get("DB_HOST") or "localhost"),
        port=int(values.get("DB_PORT") or 5432),
        database=str(values.get("DB_NAME") or "bdts"),
        user=str(values.get("DB_USER") or "bdts"),
        password=str(values.get("DB_PASSWORD") or "bdts"),
    )


def _index_config(env_file: str) -> IndexMembershipConfig:
    values = dotenv_values(env_file)
    return IndexMembershipConfig(
        host=str(values.get("DB_HOST") or "localhost"),
        port=int(values.get("DB_PORT") or 5432),
        database=str(values.get("DB_NAME") or "bdts"),
        user=str(values.get("DB_USER") or "bdts"),
        password=str(values.get("DB_PASSWORD") or "bdts"),
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Manage BDTS DB-backed watchlist")
    parser.add_argument("--env-file", default=".env", help="Env file path")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="Create watchlist table if needed")

    add = sub.add_parser("add", help="Add symbols")
    add.add_argument("symbols", nargs="+", help="Symbols like NSE:RELIANCE-EQ")

    sub.add_parser("list", help="List active symbols")

    load_index = sub.add_parser("load-index", help="Load one stored index into the watchlist")
    load_index.add_argument("index_name", choices=["NIFTY50", "SENSEX", "BANKNIFTY"])
    load_index.add_argument(
        "--replace",
        action="store_true",
        help="Deactivate current watchlist symbols before loading the index",
    )

    deactivate = sub.add_parser("deactivate", help="Deactivate one symbol")
    deactivate.add_argument("symbol", help="Symbol to deactivate")

    args = parser.parse_args()
    cfg = _config(args.env_file)
    index_cfg = _index_config(args.env_file)

    try:
        if args.command == "init":
            sync_ensure_schema(cfg)
            print(json.dumps({"ok": True, "action": "init"}))
            return 0
        if args.command == "add":
            sync_ensure_schema(cfg)
            count = sync_add_symbols(cfg, args.symbols)
            print(json.dumps({"ok": True, "action": "add", "count": count, "symbols": args.symbols}))
            return 0
        if args.command == "list":
            sync_ensure_schema(cfg)
            symbols = list(sync_list_active_symbols(cfg))
            print(json.dumps({"ok": True, "symbols": symbols}))
            return 0
        if args.command == "load-index":
            sync_ensure_schema(cfg)
            sync_ensure_index_schema(index_cfg)
            members = sync_list_members(index_cfg, args.index_name)
            symbols = [member.fyers_symbol for member in members]
            if not symbols:
                raise ValueError(f"No active members stored for index {args.index_name}")
            previous_symbols = tuple(sync_list_active_symbols(cfg))
            deactivated = 0
            if args.replace:
                for symbol in previous_symbols:
                    if sync_deactivate_symbol(cfg, symbol):
                        deactivated += 1
            added = sync_add_symbols(cfg, symbols)
            print(
                json.dumps(
                    {
                        "ok": True,
                        "action": "load-index",
                        "index_name": args.index_name,
                        "count": len(symbols),
                        "added": added,
                        "replaced": bool(args.replace),
                        "deactivated": deactivated,
                    }
                )
            )
            return 0
        if args.command == "deactivate":
            sync_ensure_schema(cfg)
            changed = sync_deactivate_symbol(cfg, args.symbol)
            print(json.dumps({"ok": True, "action": "deactivate", "symbol": args.symbol, "changed": changed}))
            return 0
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)}))
        return 1

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
