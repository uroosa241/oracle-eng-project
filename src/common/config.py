import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv

# Project directory
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Load environment variables
load_dotenv(PROJECT_ROOT / ".env")


def get_required_env(name: str) -> str:
    """Return a required environment variable."""

    value = os.getenv(name)

    if value is None or not value.strip():
        raise RuntimeError(f"Missing required environment variable: {name}")

    return value.strip()


def get_optional_env(name: str) -> str | None:
    """Return an optional environment variable."""

    value = os.getenv(name)

    if value is None or not value.strip():
        return None

    return value.strip()


def resolve_path(value: str) -> Path:
    """Resolve relative paths from the project root."""

    path = Path(value).expanduser()

    if not path.is_absolute():
        path = PROJECT_ROOT / path

    return path.resolve()


@dataclass(frozen=True)
class Settings:
    """Central application configuration."""

    environment: str
    log_level: str

    fred_api_key: str

    api_timeout: int
    api_max_retries: int

    raw_dir: Path

    oracle_user: str
    oracle_password: str
    oracle_dsn: str
    oracle_wallet_dir: Path
    oracle_wallet_password: str | None


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Load application settings once."""

    settings = Settings(
        environment=os.getenv("APP_ENV", "development").strip(),
        log_level=os.getenv("LOG_LEVEL", "INFO").strip().upper(),
        fred_api_key=get_required_env("FRED_API_KEY"),
        api_timeout=int(os.getenv("API_TIMEOUT", "30")),
        api_max_retries=int(os.getenv("API_MAX_RETRIES", "3")),
        raw_dir=resolve_path(os.getenv("RAW_DIR", "data/raw")),
        oracle_user=get_required_env("ORACLE_USER"),
        oracle_password=get_required_env("ORACLE_PASSWORD"),
        oracle_dsn=get_required_env("ORACLE_DSN"),
        oracle_wallet_dir=resolve_path(get_required_env("ORACLE_WALLET_DIR")),
        oracle_wallet_password=get_optional_env("ORACLE_WALLET_PASSWORD"),
    )

    if settings.api_timeout <= 0:
        raise ValueError("API_TIMEOUT must be greater than zero.")

    if settings.api_max_retries < 0:
        raise ValueError("API_MAX_RETRIES cannot be negative.")

    return settings


def validate_settings() -> None:
    """Validate application configuration without displaying secrets."""

    settings = get_settings()

    if not settings.oracle_wallet_dir.is_dir():
        raise FileNotFoundError(
            f"Oracle wallet directory not found: {settings.oracle_wallet_dir}"
        )

    print("Configuration loaded successfully.")
    print("Environment:", settings.environment)
    print("Log level:", settings.log_level)
    print("Raw directory:", settings.raw_dir)
    print("Oracle username:", settings.oracle_user)
    print("Oracle DSN:", settings.oracle_dsn)
    print("Oracle wallet directory:", settings.oracle_wallet_dir)


if __name__ == "__main__":
    validate_settings()
