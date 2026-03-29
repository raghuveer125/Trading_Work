#!/usr/bin/env python3
from __future__ import annotations

import argparse
import sys
import webbrowser
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from bdts.auth.token_exchange import build_login_url, exchange_to_access_token, write_access_token


def cmd_login_url(args: argparse.Namespace) -> int:
    url = build_login_url(args.env_file)
    print(url)
    if args.open_browser:
        webbrowser.open(url)
    return 0


def cmd_exchange(args: argparse.Namespace) -> int:
    token = exchange_to_access_token(args.raw, args.env_file)
    if args.write_env:
        path = write_access_token(args.env_file, token)
        print(f"FYERS_ACCESS_TOKEN updated in {path}")
    else:
        print(token)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="FYERS auth helpers for BDTS")
    parser.add_argument("--env-file", default=".env", help="Path to env file")
    sub = parser.add_subparsers(dest="command", required=True)

    login_url = sub.add_parser("login-url", help="Generate FYERS login URL")
    login_url.add_argument("--open-browser", action="store_true", help="Open login URL in default browser")
    login_url.set_defaults(func=cmd_login_url)

    exchange = sub.add_parser("exchange", help="Exchange auth-code or accept access token")
    exchange.add_argument("--raw", required=True, help="Raw access token, auth code, or redirect URL")
    exchange.add_argument("--write-env", action="store_true", help="Write token into env file")
    exchange.set_defaults(func=cmd_exchange)

    args = parser.parse_args()
    try:
        return int(args.func(args))
    except ModuleNotFoundError as exc:
        missing = getattr(exc, "name", "") or str(exc)
        print(f"Missing dependency: {missing}. Run: pip install -r requirements.txt", file=sys.stderr)
        return 1
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
