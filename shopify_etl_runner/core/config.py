import os
from collections.abc import Mapping
from functools import lru_cache
from pathlib import Path
from typing import Any

# Project root (repo root, two levels up from package root)
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
ENV_PATH = PROJECT_ROOT / ".env"


@lru_cache(maxsize=1)
def _load_env_file(env_path: Path = ENV_PATH) -> None:
    """
    Lightweight .env loader to populate os.environ for this process.
    Does not override variables that are already set.
    """
    if not env_path.is_file():
        return

    try:
        for line in env_path.read_text().splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#") or "=" not in stripped:
                continue
            key, value = stripped.split("=", 1)
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = value
    except Exception:
        # Swallow env load errors to avoid blocking runtime; fall back to defaults.
        return


def get_env(key: str, default=None):
    _load_env_file()
    return os.getenv(key, default)


def _resolve_path(path_str: str) -> Path:
    """
    Resolve a path string relative to the project root when not absolute.
    """
    path = Path(path_str)
    if path.is_absolute():
        return path
    return PROJECT_ROOT / path


# Defaults with env overrides
DEFAULT_MONGO_URI = get_env("SHOPIFY_ETL_MONGO_URI", "mongodb://localhost:27017")
DEFAULT_SHOPIFY_API_VERSION = get_env("SHOPIFY_API_VERSION", "2025-01")
DEFAULT_STOCKY_API_URL = get_env(
    "STOCKY_API_URL", "https://stocky.shopifyapps.com/api/v2/purchase_orders.json"
)
DEFAULT_STOCKY_API_URL_PING = get_env("STOCKY_API_URL_PING", f"{DEFAULT_STOCKY_API_URL}?limit=1")
DEFAULT_REPORT_OUTPUT_DIR = _resolve_path(get_env("SHOPIFY_ETL_REPORT_OUTPUT_DIR", "output/excel"))
DEFAULT_CSV_OUTPUT_DIR = _resolve_path(get_env("SHOPIFY_ETL_CSV_OUTPUT_DIR", "output/csv"))


def get_api_version_from_config(config: Mapping[str, Any]) -> str:
    """
    Normalize API version lookups across config variants.
    Prefers API_VERSION, then ApiVersion, then env default.
    """

    return str(config.get("API_VERSION") or config.get("ApiVersion") or DEFAULT_SHOPIFY_API_VERSION)
