"""Runtime configuration, read from environment variables.

Nothing secret lives in code or Git. Locally the values come from a gitignored
`.env` file (see `.env.example`); in GitHub Actions they come from repository
secrets and variables.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    polymarket_gamma_url: str
    polymarket_clob_url: str
    raw_dir: Path
    http_timeout_s: float
    http_max_attempts: int
    http_min_interval_s: float
    clob_min_interval_s: float
    user_agent: str
    log_level: str
    # Databricks: optional, only the load step needs them.
    databricks_host: str | None
    databricks_http_path: str | None
    databricks_token: str | None
    databricks_catalog: str

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            polymarket_gamma_url=os.getenv(
                "POLYMARKET_GAMMA_URL", "https://gamma-api.polymarket.com"
            ),
            polymarket_clob_url=os.getenv("POLYMARKET_CLOB_URL", "https://clob.polymarket.com"),
            raw_dir=Path(os.getenv("RAW_DIR", "data/raw")),
            http_timeout_s=float(os.getenv("HTTP_TIMEOUT_S", "30")),
            http_max_attempts=int(os.getenv("HTTP_MAX_ATTEMPTS", "5")),
            # 0.25s between requests = 4 req/s, far below Polymarket's published limits.
            http_min_interval_s=float(os.getenv("HTTP_MIN_INTERVAL_S", "0.25")),
            # CLOB price history: 0.1s = at most 10 req/s, a tenth of the documented
            # 1,000 per 10s for /prices-history (sources/clob.py).
            clob_min_interval_s=float(os.getenv("CLOB_MIN_INTERVAL_S", "0.1")),
            user_agent=os.getenv(
                "HTTP_USER_AGENT", "prediction-markets-pipeline/0.1 (personal portfolio project)"
            ),
            log_level=os.getenv("LOG_LEVEL", "INFO"),
            # .strip(): a pasted secret often carries a stray space or newline.
            databricks_host=os.getenv("DATABRICKS_HOST", "").strip() or None,
            databricks_http_path=os.getenv("DATABRICKS_HTTP_PATH", "").strip() or None,
            databricks_token=os.getenv("DATABRICKS_TOKEN", "").strip() or None,
            databricks_catalog=os.getenv("DATABRICKS_CATALOG") or "workspace",
        )
