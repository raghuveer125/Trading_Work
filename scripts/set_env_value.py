#!/usr/bin/env python3
from __future__ import annotations

import argparse
from pathlib import Path


def update_env_file(path: Path, key: str, value: str) -> None:
    line = f"{key}={value}\n"
    if not path.exists():
        path.write_text(line, encoding="utf-8")
        return

    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    updated = False
    out: list[str] = []
    for current in lines:
        if current.startswith(f"{key}="):
            out.append(line)
            updated = True
        else:
            out.append(current)

    if not updated:
        if out and not out[-1].endswith("\n"):
            out[-1] = out[-1] + "\n"
        out.append(line)

    path.write_text("".join(out), encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Set or update a KEY=VALUE in .env style file.")
    parser.add_argument("--file", required=True, help="Path to .env file")
    parser.add_argument("--key", required=True, help="Environment key")
    parser.add_argument("--value", required=True, help="Environment value")
    args = parser.parse_args()

    env_path = Path(args.file).expanduser().resolve()
    update_env_file(env_path, args.key, args.value)
    print(f"Updated {args.key} in {env_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

