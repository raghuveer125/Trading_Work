"""System-wide exception hierarchy for Bhoomi Daksh Trading System."""


class BDTSError(Exception):
    """Base exception for all BDTS errors."""


class ConfigError(BDTSError):
    """Raised when configuration is invalid or missing."""


class SecretNotFoundError(ConfigError):
    """Raised when a required secret environment variable is not set."""

    def __init__(self, key: str) -> None:
        super().__init__(
            f"Required secret '{key}' not found in environment variables. "
            f"Add it to your .env file."
        )
        self.key = key


class ConfigKeyMissingError(ConfigError):
    """Raised when a required config key has no value."""

    def __init__(self, key_path: str) -> None:
        super().__init__(
            f"Required config key '{key_path}' is null or missing. "
            f"Set it in base.yaml, paper.yaml, or live.yaml."
        )
        self.key_path = key_path


class InvalidModeError(ConfigError):
    """Raised when BDTS_MODE is not 'paper' or 'live'."""

    def __init__(self, mode: str) -> None:
        super().__init__(
            f"Invalid BDTS_MODE='{mode}'. Must be 'paper' or 'live'."
        )
        self.mode = mode
