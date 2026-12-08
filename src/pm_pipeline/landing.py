"""Land raw API records as gzipped JSON Lines, one new file per run.

Layout (Hive-style partitions, so loaders and humans can find things):

    data/raw/<source>/<endpoint>/ingest_date=YYYY-MM-DD/run_id=<run_id>.jsonl.gz

Each line is an envelope: lineage metadata plus the untouched API payload.

Idempotency: every run writes a *new* file named by its run_id, so a rerun
never overwrites or corrupts an earlier one. Downstream, staging keeps one row
per market per day (latest run wins), so rerunning a day yields the same tables.

A long run can land in parts (run_id=<run_id>-part0001.jsonl.gz, ...), so what
it fetched is safe on disk part by part instead of only at the very end.
"""

from __future__ import annotations

import gzip
import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


def new_run_id(now: datetime | None = None) -> str:
    """Sortable UTC run id, e.g. 20261130T152233Z."""
    return (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%SZ")


@dataclass(frozen=True)
class LandingResult:
    path: Path
    records: int


def land_jsonl_gz(
    records: Iterable[dict[str, Any]],
    *,
    raw_dir: Path,
    source: str,
    endpoint: str,
    run_id: str,
    ingested_at: datetime,
    request_params: dict[str, Any] | None = None,
    part: int | None = None,
) -> LandingResult:
    """Stream records to disk. Writes to a temp file, then renames atomically."""
    if part is not None and not 1 <= part <= 9999:
        raise ValueError("part must be between 1 and 9999")
    partition = f"ingest_date={ingested_at.date().isoformat()}"
    suffix = "" if part is None else f"-part{part:04d}"
    path = raw_dir / source / endpoint / partition / f"run_id={run_id}{suffix}.jsonl.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    count = 0
    try:
        with gzip.open(tmp, "wt", encoding="utf-8") as fh:
            for record in records:
                envelope = {
                    "_source": source,
                    "_endpoint": endpoint,
                    "_run_id": run_id,
                    "_ingested_at": ingested_at.isoformat(),
                    "_request_params": request_params or {},
                    "payload": record,
                }
                fh.write(json.dumps(envelope, separators=(",", ":"), ensure_ascii=False))
                fh.write("\n")
                count += 1
    except BaseException:
        tmp.unlink(missing_ok=True)  # a failed run leaves nothing half-written behind
        raise
    tmp.replace(path)  # atomic rename: readers never see a partial file
    return LandingResult(path=path, records=count)
