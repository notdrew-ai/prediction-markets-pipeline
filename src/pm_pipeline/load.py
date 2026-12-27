"""Load landed raw files into Databricks over the SQL warehouse connection.

Everything goes through one SQL warehouse connection, the same kind dbt and
Power BI use, so the access token only ever needs SQL access. (The first
version used the REST APIs and the warehouse-scoped token was rejected.)

Every step is idempotent, so any part of the job can be rerun safely:
1. Create the schema, volume and raw table if they don't exist yet.
2. PUT each local .jsonl.gz file into the volume under the same relative path.
   Files are named by run_id; a file that is already there is skipped.
3. COPY INTO each raw table. COPY INTO remembers which files it has loaded,
   so running it twice never duplicates rows. A table whose folder doesn't
   exist in the volume yet (nothing ever landed for it) is skipped.

Files are read as plain text, one JSON line per row, and the payload stays a
JSON string. The raw table's schema never changes when the API adds a field.
"""

from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any

import httpx

log = logging.getLogger(__name__)

SCHEMA = "raw"
VOLUME = "landing"
TABLE = "polymarket_markets"
PRICE_HISTORY_TABLE = "polymarket_price_history"


@dataclass(frozen=True)
class RawTable:
    """A raw table and which landed files under the volume's polymarket/ folder feed it."""

    name: str
    pattern: str
    comment: str


RAW_TABLES = (
    RawTable(
        TABLE,
        "markets_*/ingest_date=*/run_id=*.jsonl.gz",
        "Raw Polymarket market listings: one row per market per ingestion run.",
    ),
    RawTable(
        PRICE_HISTORY_TABLE,
        "prices_history/ingest_date=*/run_id=*.jsonl.gz",
        "Raw Polymarket price history (CLOB, then Data API v2): one row per token per fetch.",
    ),
)
IDENTIFIER_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
SAFE_PATH_RE = re.compile(r"[A-Za-z0-9_./=-]+")  # what our landing paths look like
ALREADY_EXISTS_RE = re.compile(r"already.?exist", re.IGNORECASE)
PATH_NOT_FOUND_RE = re.compile(r"\bPATH_NOT_FOUND\b")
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
        *(
            f"CREATE TABLE IF NOT EXISTS {catalog}.{SCHEMA}.{table.name} ("
            " _source STRING, _endpoint STRING, _run_id STRING, _ingested_at TIMESTAMP,"
            " _request_params STRING, payload STRING, _file_path STRING, _loaded_at TIMESTAMP"
            f") COMMENT '{table.comment}'"
            for table in RAW_TABLES
        ),
    ]


def copy_into_statement(catalog: str, table: RawTable = RAW_TABLES[0]) -> str:
    catalog = checked_identifier(catalog)
    # S608 (SQL built from a string) is safe here: the variable parts are a catalog
    # name that checked_identifier() has validated and constants from RAW_TABLES.
    return f"""COPY INTO {catalog}.{SCHEMA}.{table.name}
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
PATTERN = '{table.pattern}'"""  # noqa: S608


@dataclass(frozen=True)
class QueryResult:
    columns: list[str]
    rows: list[list[Any]]


# Errors that mean "not right now" rather than "wrong": compute that couldn't be
# provided, or a server-side timeout (seen 12-08: "DEADLINE_EXCEEDED: Failed to sign
# the Databricks URL" on the first PUT after a cold start).
TRANSIENT_RE = re.compile(
    r"cannot create the resource|resource_exhausted|try again later|"
    r"deadline_exceeded|temporarily_unavailable",
    re.IGNORECASE,
)
QUERY_RETRY_DELAYS_S = (10.0, 30.0)


class Warehouse:
    """Runs SQL on one open connection (a DB-API connection from databricks-sql-connector).

    A statement that hits a transient error is tried again (10s, then 30s later).
    That's safe for everything this pipeline runs: DDL uses IF NOT EXISTS, a repeated
    PUT reports "already exists" and is skipped, COPY INTO skips files it already
    loaded, and the rest are reads.
    """

    def __init__(
        self,
        connection: Any,
        *,
        retry_delays_s: tuple[float, ...] = QUERY_RETRY_DELAYS_S,
        sleep: Any = time.sleep,
    ) -> None:
        self._connection = connection
        self._retry_delays_s = retry_delays_s
        self._sleep = sleep

    def query(self, statement: str, parameters: dict[str, Any] | None = None) -> QueryResult:
        """Run one statement. Values go in `parameters` (named `:markers`), never
        pasted into the SQL text."""
        for attempt, delay in enumerate((*self._retry_delays_s, None), start=1):
            try:
                return self._run(statement, parameters)
            except Exception as exc:
                if delay is None or not TRANSIENT_RE.search(str(exc)):
                    raise
                log.warning(
                    "Transient error (attempt %d), retrying in %.0fs: %s",
                    attempt,
                    delay,
                    str(exc).splitlines()[0][:160],
                )
                self._sleep(delay)
        raise AssertionError("unreachable")  # pragma: no cover

    def _run(self, statement: str, parameters: dict[str, Any] | None) -> QueryResult:
        with self._connection.cursor() as cursor:
            if parameters:
                cursor.execute(statement, parameters)
            else:
                cursor.execute(statement)
            if not cursor.description:
                return QueryResult(columns=[], rows=[])
            columns = [column[0] for column in cursor.description]
            return QueryResult(columns=columns, rows=[list(row) for row in cursor.fetchall()])


WAREHOUSE_PATH_RE = re.compile(r"/sql/1\.0/warehouses/([0-9a-f]+)/?$")
CONNECT_RETRY_DELAYS_S = (30.0, 60.0)


class WarehouseStartError(RuntimeError):
    """The SQL warehouse didn't reach RUNNING. The message carries Databricks' reason."""


class WarehouseAsleepError(WarehouseStartError):
    """Databricks has paused the workspace because nobody signed in for a few days.

    Free Edition does this about four days after the last sign-in, and the pipeline's
    own daily queries don't count. Only a person signing in ends it, so this isn't a
    failure to retry or to fix: the run saves its data and waits (ADR 0010).
    """


@dataclass(frozen=True)
class WarehouseState:
    state: str
    waited_s: float
    health: str | None


def warehouse_api_url(host: str, http_path: str) -> str:
    match = WAREHOUSE_PATH_RE.search(http_path.strip())
    if not match:
        raise ValueError("DATABRICKS_HTTP_PATH should look like /sql/1.0/warehouses/<id>")
    return f"https://{bare_host(host)}/api/2.0/sql/warehouses/{match.group(1)}"


def describe_health(body: dict[str, Any]) -> str | None:
    """The warehouse's health status, summary and failure code, if Databricks gives any."""
    health = body.get("health") or {}
    reason = health.get("failure_reason") or {}
    parts = [health.get("status"), health.get("summary"), reason.get("code")]
    return " | ".join(str(part) for part in parts if part) or None


def refused_start(response: httpx.Response) -> WarehouseStartError:
    """The error for a start that Databricks refused, with the reason it gave.

    The sentence people see ("Cannot create the resource, please try again later") is
    the same for every cause. The cause is in the details behind it: `denyReason` is
    INACTIVE for a workspace that's paused because nobody signed in.
    """
    message, reason, since = response.text[:300], None, ""
    try:
        body = response.json()
        message = str(body.get("message") or message)
        for detail in body.get("details") or []:
            facts = detail.get("metadata") or {}
            reason = reason or facts.get("denyReason") or detail.get("reason")
            if decided := re.search(r"\d{13}", str(facts.get("decisionTimeMs"))):
                when = datetime.fromtimestamp(int(decided[0]) / 1000, UTC)
                since = f", since {when:%Y-%m-%d %H:%M} UTC"
    except (ValueError, AttributeError):  # not JSON, or not in the shape we know
        pass
    kind = WarehouseAsleepError if reason == "INACTIVE" else WarehouseStartError
    return kind(
        f"Databricks refused to start the warehouse (HTTP {response.status_code}, "
        f"reason: {reason or 'none given'}{since}): {message}"
    )


def wake_warehouse(
    host: str,
    http_path: str,
    token: str,
    *,
    timeout_s: float = 300.0,
    poll_s: float = 10.0,
    transport: httpx.BaseTransport | None = None,
    sleep: Any = time.sleep,
    clock: Any = time.monotonic,
) -> WarehouseState:
    """Start the SQL warehouse through the SQL Warehouses API and wait until it runs.

    Without this, the first query starts the warehouse as a side effect, and when
    Databricks can't provide compute the only message is "Cannot create the
    resource, please try again later". Starting it explicitly shows the state,
    the wait, and Databricks' own health summary in the log.
    """
    url = warehouse_api_url(host, http_path)
    headers = {"Authorization": f"Bearer {token}"}
    started = clock()
    start_requested_at: float | None = None
    with httpx.Client(headers=headers, timeout=30.0, transport=transport) as client:
        while True:
            response = client.get(url)
            response.raise_for_status()
            body = response.json()
            state = str(body.get("state"))
            waited = round(clock() - started, 1)
            if state == "RUNNING":
                return WarehouseState(state=state, waited_s=waited, health=describe_health(body))
            if state in {"DELETED", "DELETING"}:
                raise WarehouseStartError(f"The SQL warehouse is {state}.")
            if state == "STOPPED":
                if start_requested_at is None:
                    start = client.post(f"{url}/start")
                    if start.status_code >= 400:
                        raise refused_start(start)
                    start_requested_at = clock()
                elif clock() - start_requested_at > 60:
                    raise WarehouseStartError(
                        "The warehouse stopped again after a start was requested. "
                        f"Databricks says: {describe_health(body) or 'no reason given'}"
                    )
            if waited > timeout_s:
                raise WarehouseStartError(
                    f"The warehouse is still {state} after {waited:.0f}s. "
                    f"Databricks says: {describe_health(body) or 'no reason given'}"
                )
            sleep(poll_s)


def connect(
    host: str,
    http_path: str,
    token: str,
    staging_dir: Path,
    *,
    retry_delays_s: tuple[float, ...] = CONNECT_RETRY_DELAYS_S,
    sleep: Any = time.sleep,
) -> Any:
    """Open a SQL warehouse connection that may PUT files from staging_dir only.

    Retries a few times on a transient error, such as "try again later", which is
    what Databricks says when it briefly can't provide compute. Any other error
    fails at once.
    """
    from databricks import sql  # imported here so ingest-only runs skip it

    for attempt, delay in enumerate((*retry_delays_s, None), start=1):
        try:
            return sql.connect(
                server_hostname=bare_host(host),
                http_path=http_path,
                access_token=token,
                staging_allowed_local_path=str(staging_dir.resolve()),
            )
        except Exception as exc:
            if delay is None or not TRANSIENT_RE.search(str(exc)):
                raise
            log.warning(
                "Databricks said to try again later (attempt %d); waiting %.0fs", attempt, delay
            )
            sleep(delay)
    raise AssertionError("unreachable")  # pragma: no cover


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
    rows_inserted_by_table: dict[str, int | None] = field(default_factory=dict)


def feeds(table: RawTable, path: Path, raw_dir: Path) -> bool:
    """Whether a landed file belongs to this raw table (same rule as COPY INTO's PATTERN)."""
    return PurePosixPath(path.relative_to(raw_dir).as_posix()).match(table.pattern)


def load_raw_files(warehouse: Warehouse, raw_dir: Path, catalog: str) -> LoadResult:
    for statement in setup_statements(catalog):
        warehouse.query(statement)
    files = sorted(raw_dir.rglob("*.jsonl.gz"))
    uploaded, skipped = upload_files(warehouse, files, raw_dir, catalog)
    inserted: dict[str, int | None] = {}
    for table in RAW_TABLES:
        try:
            copy = warehouse.query(copy_into_statement(catalog, table))
        except Exception as exc:  # the connector raises its own error types
            # COPY INTO fails when the table's folder isn't in the volume yet. That is
            # only fine if this load had nothing for the table either.
            if not PATH_NOT_FOUND_RE.search(str(exc)) or any(
                feeds(table, path, raw_dir) for path in files
            ):
                raise
            log.info("Nothing landed for %s yet; skipped COPY INTO.", table.name)
            inserted[table.name] = 0
            continue
        inserted[table.name] = None
        if copy.rows and "num_inserted_rows" in copy.columns:
            inserted[table.name] = int(copy.rows[0][copy.columns.index("num_inserted_rows")])
    known = [rows for rows in inserted.values() if rows is not None]
    rows_inserted = sum(known) if known else None
    return LoadResult(len(files), uploaded, skipped, rows_inserted, inserted)
