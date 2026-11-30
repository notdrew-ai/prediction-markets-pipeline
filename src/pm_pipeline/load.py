"""Load landed raw files into Databricks: upload to a Unity Catalog volume, then COPY INTO.

Every step is idempotent, so any part of the job can be rerun safely:
1. Create the schema, volume and raw table if they don't exist yet.
2. Upload each local .jsonl.gz file to the volume under the same relative path.
   Files are named by run_id, so a file that is already there is skipped.
3. COPY INTO the raw table. COPY INTO remembers which files it has loaded,
   so running it twice never duplicates rows.

Files are read as plain text, one JSON line per row, and the payload stays a
JSON string. The raw table's schema never changes when the API adds a field.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from databricks.sdk.errors import NotFound

log = logging.getLogger(__name__)

SCHEMA = "raw"
VOLUME = "landing"
TABLE = "polymarket_markets"
TERMINAL_STATES = frozenset({"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"})
IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def checked_identifier(name: str) -> str:
    """Catalog names go into SQL text, so only plain identifiers are allowed."""
    if not IDENTIFIER_RE.fullmatch(name):
        raise ValueError(f"Not a plain SQL identifier: {name!r}")
    return name


def warehouse_id_from_http_path(http_path: str) -> str:
    """'/sql/1.0/warehouses/abc123' -> 'abc123'."""
    parts = [p for p in http_path.strip().split("/") if p]
    if len(parts) < 2 or parts[-2] != "warehouses":
        raise ValueError(f"Not a SQL warehouse HTTP path: {http_path!r}")
    return parts[-1]


def normalize_host(host: str) -> str:
    host = host.strip().rstrip("/")
    return host if host.startswith("https://") else f"https://{host}"


def volume_root(catalog: str) -> str:
    return f"/Volumes/{checked_identifier(catalog)}/{SCHEMA}/{VOLUME}"


def setup_statements(catalog: str) -> list[str]:
    catalog = checked_identifier(catalog)
    return [
        f"CREATE SCHEMA IF NOT EXISTS {catalog}.{SCHEMA}",
        f"CREATE VOLUME IF NOT EXISTS {catalog}.{SCHEMA}.{VOLUME}",
        f"CREATE TABLE IF NOT EXISTS {catalog}.{SCHEMA}.{TABLE} ("
        " _source STRING, _endpoint STRING, _run_id STRING, _ingested_at TIMESTAMP,"
        " _request_params STRING, payload STRING, _file_path STRING, _loaded_at TIMESTAMP"
        ") COMMENT 'Raw Polymarket market listings: one row per market per ingestion run.'",
    ]


def copy_into_statement(catalog: str) -> str:
    catalog = checked_identifier(catalog)
    # S608 (SQL built from a string) is safe here: the only variable part is a
    # catalog name that checked_identifier() has already validated.
    return f"""COPY INTO {catalog}.{SCHEMA}.{TABLE}
FROM (
  SELECT
    get_json_object(value, '$._source') AS _source,
    get_json_object(value, '$._endpoint') AS _endpoint,
    get_json_object(value, '$._run_id') AS _run_id,
    cast(get_json_object(value, '$._ingested_at') AS TIMESTAMP) AS _ingested_at,
    get_json_object(value, '$._request_params') AS _request_params,
    get_json_object(value, '$.payload') AS payload,
    _metadata.file_path AS _file_path,
    current_timestamp() AS _loaded_at
  FROM '{volume_root(catalog)}/polymarket/'
)
FILEFORMAT = TEXT
PATTERN = '*/ingest_date=*/run_id=*.jsonl.gz'"""  # noqa: S608


@dataclass(frozen=True)
class QueryResult:
    columns: list[str]
    rows: list[list[Any]]


class SqlRunner:
    """Runs SQL on a SQL warehouse through the Statement Execution API and waits for it."""

    def __init__(
        self,
        client: Any,
        warehouse_id: str,
        *,
        poll_s: float = 2.0,
        timeout_s: float = 900.0,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = client
        self._warehouse_id = warehouse_id
        self._poll_s = poll_s
        self._timeout_s = timeout_s
        self._sleep = sleep
        self._clock = clock

    def run(self, statement: str) -> QueryResult:
        api = self._client.statement_execution
        response = api.execute_statement(
            statement=statement, warehouse_id=self._warehouse_id, wait_timeout="30s"
        )
        deadline = self._clock() + self._timeout_s
        while _state(response) not in TERMINAL_STATES:
            if self._clock() > deadline:
                raise TimeoutError(f"Statement still {_state(response)} after {self._timeout_s}s")
            self._sleep(self._poll_s)
            response = api.get_statement(response.statement_id)

        if _state(response) != "SUCCEEDED":
            error = getattr(response.status, "error", None)
            message = getattr(error, "message", None) or "no error message"
            raise RuntimeError(f"Statement {_state(response)}: {message}")

        manifest = getattr(response, "manifest", None)
        schema = getattr(manifest, "schema", None)
        columns = [c.name for c in (getattr(schema, "columns", None) or [])]
        result = getattr(response, "result", None)
        rows = getattr(result, "data_array", None) or []
        return QueryResult(columns=columns, rows=rows)


def _state(response: Any) -> str:
    state = response.status.state
    return str(getattr(state, "value", state))


def upload_files(client: Any, files: list[Path], raw_dir: Path, catalog: str) -> tuple[int, int]:
    """Upload files to the volume, skipping any already there. Returns (uploaded, skipped)."""
    uploaded = skipped = 0
    for path in files:
        target = f"{volume_root(catalog)}/{path.relative_to(raw_dir).as_posix()}"
        try:
            client.files.get_metadata(target)
        except NotFound:
            client.files.create_directory(target.rsplit("/", 1)[0])
            with path.open("rb") as fh:
                client.files.upload(target, fh, overwrite=False)
            uploaded += 1
            log.info("Uploaded %s", target)
        else:
            skipped += 1
            log.info("Already in volume, skipped: %s", target)
    return uploaded, skipped


@dataclass(frozen=True)
class LoadResult:
    files_found: int
    files_uploaded: int
    files_skipped: int
    rows_inserted: int | None


def load_raw_files(client: Any, runner: SqlRunner, raw_dir: Path, catalog: str) -> LoadResult:
    for statement in setup_statements(catalog):
        runner.run(statement)
    files = sorted(raw_dir.rglob("*.jsonl.gz"))
    uploaded, skipped = upload_files(client, files, raw_dir, catalog)
    copy = runner.run(copy_into_statement(catalog))
    rows_inserted = None
    if copy.rows and "num_inserted_rows" in copy.columns:
        rows_inserted = int(copy.rows[0][copy.columns.index("num_inserted_rows")])
    return LoadResult(len(files), uploaded, skipped, rows_inserted)
