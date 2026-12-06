import os
from dataclasses import dataclass
from pathlib import Path
from functools import lru_cache

from dotenv import load_dotenv
load_dotenv()

def _required(name:str) ->str:
    value= os.getenv(name)
    if not value:
        raise RuntimeError(
            f"Missing required environment variable: {name}"
        )
    return value
@dataclass(frozen=True)
class Setting:
    fred_api_key:str
    raw_dir:Path
    oracle_user:str
    oracle_password:str
    oracle_dsn:str
    oracle_wallet_dir:str
    oracle_wallet_password:str
    
@lru_cache(maxsize=1)
cat > src/common/config.py <<'PY'
"""Central configuration for the data platform."""

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(
            f"Missing required environment variable: {name}"
        )
    return value


@dataclass(frozen=True)
class Settings:
    fred_api_key: str
    raw_dir: Path
    oracle_user: str
    oracle_password: str
    oracle_dsn: str
    oracle_wallet_dir: str
    oracle_wallet_password: str


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings(
        fred_api_key=_required("FRED_API_KEY"),
        raw_dir=Path(os.getenv("RAW_DIR", "data/raw")),
        oracle_user=_required("ORACLE_USER"),
        oracle_password=_required("ORACLE_PASSWORD"),
        oracle_dsn=_required("ORACLE_DSN"),
        oracle_wallet_dir=_required("ORACLE_WALLET_DIR"),
        oracle_wallet_password=_required("ORACLE_WALLET_PASSWORD"),
    )
    