"""
Runtime entrypoint for BDTS.

Enables:
    python -m bdts.main
used by Makefile targets `make paper` / `make live`.
"""
from __future__ import annotations

from typing import Any

import uvicorn
from dotenv import load_dotenv

from bdts.api import create_app
from bdts.core import ConfigService, SecretsManager


def build_runtime(mode: str | None = None) -> tuple[Any, dict[str, Any]]:
    """
    Build runtime app and uvicorn configuration.
    """
    # Load .env when available so non-programmer startup works by default.
    load_dotenv(override=False)

    cfg = ConfigService.load(mode)
    # Startup guard: required secrets must be present for the selected run mode.
    _ = SecretsManager()

    app = create_app()
    uvicorn_cfg = {
        "host": cfg.get_str("api.host", "127.0.0.1"),
        "port": cfg.get_int("api.port", 8000),
        "log_level": cfg.get_str("observability.log_level", "info").lower(),
    }
    return app, uvicorn_cfg


def main() -> None:
    app, uvicorn_cfg = build_runtime()
    uvicorn.run(app, **uvicorn_cfg)


if __name__ == "__main__":
    main()
