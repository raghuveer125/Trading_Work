"""
Helpers for FYERS auth-code exchange and access-token extraction.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any, Callable
from urllib.parse import parse_qs, unquote, urlparse

from dotenv import dotenv_values


_JWT_PATTERN = re.compile(r"^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$")
_JWT_SEARCH_PATTERN = re.compile(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+")


@dataclass(frozen=True)
class ParsedFyersInput:
    kind: str
    value: str


def _clean(value: str) -> str:
    cleaned = value.strip().strip('"').strip("'")
    return cleaned


def parse_fyers_input(raw: str) -> ParsedFyersInput:
    cleaned = _clean(raw)
    if not cleaned:
        raise ValueError("empty input")

    if _JWT_PATTERN.fullmatch(cleaned):
        return ParsedFyersInput(kind="access_token", value=cleaned)

    parsed = urlparse(cleaned)
    if parsed.scheme and parsed.netloc:
        query = parse_qs(parsed.query)
        for key in ("access_token", "token"):
            values = query.get(key, [])
            for value in values:
                candidate = _clean(unquote(value))
                if _JWT_PATTERN.fullmatch(candidate):
                    return ParsedFyersInput(kind="access_token", value=candidate)
        for key in ("auth_code", "code"):
            values = query.get(key, [])
            for value in values:
                candidate = _clean(unquote(value))
                if candidate:
                    return ParsedFyersInput(kind="auth_code", value=candidate)

    token_match = _JWT_SEARCH_PATTERN.search(cleaned)
    if token_match:
        return ParsedFyersInput(kind="access_token", value=token_match.group(0))

    if " " not in cleaned and "\t" not in cleaned and len(cleaned) >= 8:
        return ParsedFyersInput(kind="auth_code", value=cleaned)

    raise ValueError("no valid access token or auth code found")


def load_fyers_env(env_file: str) -> dict[str, str]:
    values = dotenv_values(env_file)
    client_id = str(values.get("FYERS_CLIENT_ID") or values.get("FYERS_APP_ID") or "").strip()
    secret_key = str(values.get("FYERS_SECRET_KEY") or "").strip()
    redirect_uri = str(values.get("FYERS_REDIRECT_URI") or "").strip()
    if not client_id:
        raise ValueError("FYERS_CLIENT_ID/FYERS_APP_ID missing")
    if not secret_key:
        raise ValueError("FYERS_SECRET_KEY missing")
    if not redirect_uri:
        raise ValueError("FYERS_REDIRECT_URI missing")
    return {
        "client_id": client_id,
        "secret_key": secret_key,
        "redirect_uri": redirect_uri,
    }


def _default_session_factory() -> Callable[..., Any]:
    from fyers_apiv3 import fyersModel

    return fyersModel.SessionModel


def build_login_url(env_file: str, session_factory: Callable[..., Any] | None = None) -> str:
    cfg = load_fyers_env(env_file)
    factory = session_factory or _default_session_factory()
    session = factory(
        client_id=cfg["client_id"],
        redirect_uri=cfg["redirect_uri"],
        response_type="code",
        state="bdts",
        secret_key=cfg["secret_key"],
        grant_type="authorization_code",
    )
    return str(session.generate_authcode())


def exchange_to_access_token(
    raw_input: str,
    env_file: str,
    session_factory: Callable[..., Any] | None = None,
) -> str:
    parsed = parse_fyers_input(raw_input)
    if parsed.kind == "access_token":
        return parsed.value

    cfg = load_fyers_env(env_file)
    factory = session_factory or _default_session_factory()
    session = factory(
        client_id=cfg["client_id"],
        redirect_uri=cfg["redirect_uri"],
        response_type="code",
        state="bdts",
        secret_key=cfg["secret_key"],
        grant_type="authorization_code",
    )
    session.set_token(parsed.value)
    response = session.generate_token()
    token = _extract_access_token_from_response(response)
    if not token:
        raise ValueError(f"FYERS token exchange failed: {response}")
    return token


def _extract_access_token_from_response(response: Any) -> str:
    if not isinstance(response, dict):
        return ""
    for key in ("access_token", "AccessToken", "token"):
        value = response.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def write_access_token(env_file: str, token: str) -> Path:
    from set_env_value import update_env_file

    path = Path(env_file).expanduser().resolve()
    update_env_file(path, "FYERS_ACCESS_TOKEN", token)
    return path
