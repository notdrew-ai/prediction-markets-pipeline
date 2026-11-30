"""Load landed raw files into Databricks over the SQL warehouse connection.

Everything goes through one SQL warehouse connection, the same kind dbt and
Power BI use, so the access token only ever needs SQL access. (The first
version used the REST APIs and the warehouse-scoped token was rejected.)

Every step is idempotent, so any part of the job can be rerun safely:
1. Create the schema, volume and raw table if they don't exist yet.
2. PUT each local .jsonl.gz file into the volume under the same relative path.
   Files are named by run_id; a file that is already there is skipped.
3. COPY INTO the raw table. COPY INTO remembers which files it has loaded,
   so running it twice never duplicates rows.

Files are read as plain text, one JSON line per row, and the payload stays a
JSON string. The raw table's schema never changes when the API adds a field.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

SCHEMA = "raw"
VOLUME = "landing"
TABLE = "polymarket_markets"
IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
SAFE_PATH_RE = re.compile(r"[A-Za-z0-9_./=-]+")  # what our landing paths look like
ALREADY_EXISTS_RE = re.compile(r"already.?exist", re.IGNORECASE)
HOST_RE = re.compile(r"[a-z0-9-]+(\.[a-z0-9-]+)*\.(databricks\.com|azuredatabricks\.net)")
HTTP_PATH_RE = re.compile(r"/sql/1\.0/warehouses/[0-9a-f]+")
TOKEN_RE = re.compile(r"dapi[0-9a-f]{32}(-\d+)?")


def config_warnings(host: str, http_path: str, token: str) -> list[str]:
    """Shape checks on connection settings, worded so no value is ever revealed.

    Warnings, not errors: a 401 alone says nothing about *why*; these say which
    setting looks off (e.g. a secret pasted with its name in front of it).
    """
    warnings = []
    if not HOST_RE.fullmatch(bare_host(host)):
        warnings.append(
            "DATABRICKS_HOST doesn't look like a workspace hostname "
            "(expected something like dbc-1234abcd-5678.cloud.databricks.com)."
        )
    if not HTTP_PATH_RE.fullmatch(http_path):
        warnings.append("DATABRICKS_HTTP_PATH should look like /sql/1.0/warehouses/<id>.")
    if not TOKEN_RE.fullmatch(token):
        warnings.append(
            "DATABRICKS_TOKEN doesn't look like a personal access token "
            "('dapi' + 32 hex characters, 36 in total). "
            f"It has {len(token)} characters, starts with 'dapi': {token.startswith('dapi')}, "
            f"contains spaces: {any(ch.isspace() for ch in token)}."
        )
    return warnings


def checked_identifier(name: str) -> str:
    """Catalog names go into SQL text, so only plain identifiers are allowed."""
    if not IDENTIFIER_RE.fullmatch(name):
        raise ValueError(f"Not a plain SQL identifier: {name!r}")
    return name


def checked_path(path: str) -> str:
    """File paths go into SQL string literals, so no quotes or odd characters."""
    if not SAFE_PATH_RE.fullmatch(path):
        raise ValueError(f"Unexpected characters in path: {path!r}")
    return path


def bare_host(host: str) -> str:
    """The SQL connector wants 'dbc-123.cloud.databricks.com', without https://."""
    return host.strip().removeprefix("https://").rstrip("/")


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


class Warehouse:
    """Runs SQL on one open connection (a DB-API connection from databricks-sql-connector)."""

    def __init__(self, connection: Any) -> None:
        self._connection = connection

    def query(self, statement: str, parameters: dict[str, Any] | None = None) -> QueryResult:
        """Run one statement. Values go in `parameters` (named `:markers`), never
        pasted into the SQL text."""
        with self._connection.cursor() as cursor:
            if parameters:
                cursor.execute(statement, parameters)
            else:
                cursor.execute(statement)
            if not cursor.description:
                return QueryResult(columns=[], rows=[])
            columns = [column[0] for column in cursor.description]
            return QueryResult(columns=columns, rows=[list(row) for row in cursor.fetchall()])


def connect(host: str, http_path: str, token: str, staging_dir: Path) -> Any:
    """Open a SQL warehouse connection that may PUT files from staging_dir only."""
    from databricks import sql  # imported here so ingest-only runs skip it

    return sql.connect(
        server_hostname=bare_host(host),
        http_path=http_path,
        access_token=token,
        staging_allowed_local_path=str(staging_dir.resolve()),
    )


def check_connection(warehouse: Warehouse) -> dict[str, Any]:
    """Prove the connection works and show where tables land by default."""
    result = warehouse.query("SELECT current_catalog() AS catalog, current_schema() AS schema")
    return dict(zip(result.columns, result.rows[0], strict=True))


def upload_files(
    warehouse: Warehouse, files: list[Path], raw_dir: Path, catalog: str
) -> tuple[int, int]:
    """PUT files into the volume, skipping any already there. Returns (uploaded, skipped)."""
    uploaded = skipped = 0
    for path in files:
        local = checked_path(str(path.resolve()))
        target = checked_path(f"{volume_root(catalog)}/{path.relative_to(raw_dir).as_posix()}")
        try:
            warehouse.query(f"PUT '{local}' INTO '{target}'")
        except Exception as exc:  # the connector raises its own error types
            if not ALREADY_EXISTS_RE.search(str(exc)):
                raise
            skipped += 1
            log.info("Already in volume, skipped: %s", target)
        else:
            uploaded += 1
            log.info("Uploaded %s", target)
    return uploaded, skipped


@dataclass(frozen=True)
class LoadResult:
    files_found: int
    files_uploaded: int
    files_skipped: int
    rows_inserted: int | None


def load_raw_files(warehouse: Warehouse, raw_dir: Path, catalog: str) -> LoadResult:
    for statement in setup_statements(catalog):
        warehouse.query(statement)
    files = sorted(raw_dir.rglob("*.jsonl.gz"))
    uploaded, skipped = upload_files(warehouse, files, raw_dir, catalog)
    copy = warehouse.query(copy_into_statement(catalog))
    rows_inserted = None
    if copy.rows and "num_inserted_rows" in copy.columns:
        rows_inserted = int(copy.rows[0][copy.columns.index("num_inserted_rows")])
    return LoadResult(len(files), uploaded, skipped, rows_inserted)
