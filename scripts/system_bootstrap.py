#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from bdts.core import ConfigService
from bdts.runtime.bootstrap import build_runtime_report, ensure_bootstrap_topics


def main() -> int:
    parser = argparse.ArgumentParser(description="BDTS local bootstrap helper")
    parser.add_argument("--env-file", default=".env", help="Env file path")
    parser.add_argument("--api-url", default="http://127.0.0.1:8000", help="API base URL")
    parser.add_argument("--token", default="", help="Bearer token for protected status endpoint")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("ensure-topics", help="Create required local Kafka topics if missing")
    sub.add_parser("report", help="Emit runtime bootstrap report")
    args = parser.parse_args()

    load_dotenv(args.env_file, override=False)
    os.environ.setdefault("BDTS_MODE", "paper")

    try:
        cfg = ConfigService.load()
        if args.command == "ensure-topics":
            print(json.dumps({"ok": True, "kafka": ensure_bootstrap_topics(cfg)}))
            return 0
        if args.command == "report":
            print(json.dumps(build_runtime_report(cfg, token=args.token or None, api_url=args.api_url)))
            return 0
    except Exception as exc:
        print(json.dumps({"ok": False, "error": str(exc)}))
        return 1

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
