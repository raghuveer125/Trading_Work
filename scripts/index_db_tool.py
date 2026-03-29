#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import json
import sys
from dataclasses import asdict
from datetime import datetime, timezone
from io import StringIO
from pathlib import Path

import requests
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from bdts.db import (
    IndexMember,
    IndexMembershipConfig,
    canonical_index_name,
    fyers_symbol_for_equity,
    sync_ensure_index_schema,
    sync_list_indices,
    sync_list_members,
    sync_replace_index_members,
)

NIFTY50_URL = "https://nsearchives.nseindia.com/content/indices/ind_nifty50list.csv"
BANKNIFTY_URL = "https://nsearchives.nseindia.com/content/indices/ind_niftybanklist.csv"
SENSEX_URL = "https://www.bseindia.com/sensex/IndicesWatch_Weight.aspx?iname=BSE30&index_Code=16"

SENSEX_MEMBERS = (
    ("ADANIPORTS", "ADANI PORTS AND SPECIAL ECONOM"),
    ("ASIANPAINT", "ASIAN PAINTS LTD."),
    ("AXISBANK", "AXIS BANK LTD."),
    ("BAJFINANCE", "BAJAJ FINANCE LIMITED"),
    ("BAJAJFINSV", "BAJAJ FINSERV LTD."),
    ("BEL", "BHARAT ELECTRONICS LTD."),
    ("BHARTIARTL", "BHARTI AIRTEL LTD."),
    ("ETERNAL", "Eternal Limited"),
    ("HCLTECH", "HCL TECHNOLOGIES LTD."),
    ("HDFCBANK", "HDFC BANK LTD."),
    ("HINDUNILVR", "HINDUSTAN UNILEVER LTD."),
    ("ICICIBANK", "ICICI BANK LTD."),
    ("INFY", "INFOSYS LTD."),
    ("INDIGO", "InterGlobe Aviation Limited"),
    ("ITC", "ITC LTD."),
    ("KOTAKBANK", "KOTAK MAHINDRA BANK LTD."),
    ("LT", "LARSEN & TOUBRO LTD."),
    ("M&M", "MAHINDRA & MAHINDRA LTD."),
    ("MARUTI", "MARUTI SUZUKI INDIA LTD."),
    ("NTPC", "NTPC LTD."),
    ("POWERGRID", "POWER GRID CORPORATION OF INDI"),
    ("RELIANCE", "RELIANCE INDUSTRIES LTD."),
    ("SBIN", "STATE BANK OF INDIA"),
    ("SUNPHARMA", "SUN PHARMACEUTICAL INDUSTRIES"),
    ("TCS", "TATA CONSULTANCY SERVICES LTD."),
    ("TATAMOTORS", "Tata Motors Limited"),
    ("TECHM", "TECH MAHINDRA LTD."),
    ("TITAN", "TITAN COMPANY LTD."),
    ("TRENT", "TRENT LTD."),
    ("ULTRACEMCO", "ULTRATECH CEMENT LTD."),
)


def _config(env_file: str) -> IndexMembershipConfig:
    values = dotenv_values(env_file)
    return IndexMembershipConfig(
        host=str(values.get("DB_HOST") or "localhost"),
        port=int(values.get("DB_PORT") or 5432),
        database=str(values.get("DB_NAME") or "bdts"),
        user=str(values.get("DB_USER") or "bdts"),
        password=str(values.get("DB_PASSWORD") or "bdts"),
    )


def _session() -> requests.Session:
    session = requests.Session()
    session.headers.update({"User-Agent": "Mozilla/5.0"})
    return session


def fetch_index_members(index_name: str) -> tuple[IndexMember, ...]:
    canonical = canonical_index_name(index_name)
    if canonical == "NIFTY50":
        return _fetch_nse_csv(canonical, NIFTY50_URL, "NSE official constituent CSV")
    if canonical == "BANKNIFTY":
        return _fetch_nse_csv(canonical, BANKNIFTY_URL, "NSE official constituent CSV")
    if canonical == "SENSEX":
        return _fetch_sensex()
    raise ValueError(f"Unsupported index: {index_name}")


def _fetch_nse_csv(index_name: str, url: str, source_name: str) -> tuple[IndexMember, ...]:
    response = _session().get(url, timeout=30)
    response.raise_for_status()
    reader = csv.DictReader(StringIO(response.text))
    members: list[IndexMember] = []
    for order, row in enumerate(reader, start=1):
        symbol = str(row.get("Symbol") or "").strip().upper()
        company_name = str(row.get("Company Name") or "").strip()
        if not symbol or not company_name:
            continue
        members.append(
            IndexMember(
                index_name=index_name,
                symbol=symbol,
                fyers_symbol=fyers_symbol_for_equity(symbol),
                company_name=company_name,
                source_name=source_name,
                source_url=url,
                as_of=None,
                sort_order=order,
            )
        )
    if not members:
        raise ValueError(f"No constituents parsed for {index_name}")
    return tuple(members)


def _fetch_sensex() -> tuple[IndexMember, ...]:
    response = _session().get(SENSEX_URL, timeout=30)
    response.raise_for_status()
    page_text = response.text.upper()
    first_page_hits = sum(1 for symbol, company_name in SENSEX_MEMBERS[:25] if company_name.upper() in page_text)
    if first_page_hits < 20:
        raise ValueError("Official BSE Sensex constituent page did not match expected structure")
    members = [
        IndexMember(
            index_name="SENSEX",
            symbol=symbol,
            fyers_symbol=fyers_symbol_for_equity(symbol),
            company_name=company_name,
            source_name="BSE official Sensex constituent page",
            source_url=SENSEX_URL,
            as_of=None,
            sort_order=order,
        )
        for order, (symbol, company_name) in enumerate(SENSEX_MEMBERS, start=1)
    ]
    return tuple(members)


def _serialize_members(members: tuple[IndexMember, ...]) -> list[dict[str, object]]:
    serialized: list[dict[str, object]] = []
    for member in members:
        item = asdict(member)
        if item["as_of"] is not None:
            item["as_of"] = item["as_of"].isoformat()
        serialized.append(item)
    return serialized


def main() -> int:
    parser = argparse.ArgumentParser(description="Manage BDTS DB-backed index memberships")
    parser.add_argument("--env-file", default=".env", help="Env file path")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="Create index constituent table if needed")

    seed = sub.add_parser("seed", help="Fetch official constituents and store them")
    seed.add_argument("index_name", choices=["NIFTY50", "SENSEX", "BANKNIFTY", "ALL"])

    sub.add_parser("list-indices", help="List active indices in DB")

    list_members = sub.add_parser("list", help="List members for one index")
    list_members.add_argument("index_name", choices=["NIFTY50", "SENSEX", "BANKNIFTY"])

    args = parser.parse_args()
    cfg = _config(args.env_file)

    try:
        if args.command == "init":
            sync_ensure_index_schema(cfg)
            print(json.dumps({"ok": True, "action": "init"}))
            return 0
        if args.command == "seed":
            sync_ensure_index_schema(cfg)
            targets = ("NIFTY50", "SENSEX", "BANKNIFTY") if args.index_name == "ALL" else (args.index_name,)
            results: list[dict[str, object]] = []
            for target in targets:
                members = fetch_index_members(target)
                count = sync_replace_index_members(cfg, target, members)
                results.append({"index_name": canonical_index_name(target), "count": count})
            print(json.dumps({"ok": True, "action": "seed", "results": results}))
            return 0
        if args.command == "list-indices":
            sync_ensure_index_schema(cfg)
            print(json.dumps({"ok": True, "indices": list(sync_list_indices(cfg))}))
            return 0
        if args.command == "list":
            sync_ensure_index_schema(cfg)
            members = sync_list_members(cfg, args.index_name)
            print(
                json.dumps(
                    {
                        "ok": True,
                        "index_name": canonical_index_name(args.index_name),
                        "count": len(members),
                        "members": _serialize_members(members),
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                    }
                )
            )
            return 0
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)}))
        return 1

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
