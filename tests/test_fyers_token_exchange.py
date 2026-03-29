from __future__ import annotations

from pathlib import Path

from bdts.auth.token_exchange import (
    build_login_url,
    exchange_to_access_token,
    parse_fyers_input,
)


class _FakeSession:
    def __init__(self, **kwargs) -> None:
        self.kwargs = kwargs
        self.auth_token = ""

    def generate_authcode(self) -> str:
        return "https://login.example/auth?client_id=test"

    def set_token(self, token: str) -> None:
        self.auth_token = token

    def generate_token(self) -> dict[str, str]:
        return {"access_token": f"access-for-{self.auth_token}"}


def _write_env(tmp_path: Path) -> str:
    env_file = tmp_path / ".env.test"
    env_file.write_text(
        "FYERS_APP_ID=APPID-100\n"
        "FYERS_SECRET_KEY=SECRET\n"
        "FYERS_REDIRECT_URI=http://127.0.0.1:8080/\n",
        encoding="utf-8",
    )
    return str(env_file)


def test_parse_fyers_input_accepts_access_token():
    parsed = parse_fyers_input("aaa.bbb.ccc")
    assert parsed.kind == "access_token"
    assert parsed.value == "aaa.bbb.ccc"


def test_parse_fyers_input_extracts_auth_code_from_url():
    parsed = parse_fyers_input("http://127.0.0.1:8080/?auth_code=CODE12345&state=bdts")
    assert parsed.kind == "auth_code"
    assert parsed.value == "CODE12345"


def test_build_login_url_uses_session_factory(tmp_path: Path):
    env_file = _write_env(tmp_path)
    url = build_login_url(env_file, session_factory=_FakeSession)
    assert url == "https://login.example/auth?client_id=test"


def test_exchange_to_access_token_returns_raw_token_without_exchange(tmp_path: Path):
    env_file = _write_env(tmp_path)
    token = exchange_to_access_token("aaa.bbb.ccc", env_file, session_factory=_FakeSession)
    assert token == "aaa.bbb.ccc"


def test_exchange_to_access_token_exchanges_auth_code(tmp_path: Path):
    env_file = _write_env(tmp_path)
    token = exchange_to_access_token(
        "http://127.0.0.1:8080/?auth_code=CODE12345&state=bdts",
        env_file,
        session_factory=_FakeSession,
    )
    assert token == "access-for-CODE12345"
