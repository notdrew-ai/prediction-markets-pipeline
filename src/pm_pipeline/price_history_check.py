"""Check Data API v2 price history against the CLOB history already stored (ADR 0009).

ADR 0007 defines a forecast as the price at a 12-hour point. If the Data API
labelled its buckets differently from the CLOB (by bucket end instead of start, or
with a different price inside the bucket), forecasts would quietly change meaning
the day the source switched. This samples tokens whose CLOB history is stored,
fetches the same tokens from the Data API, and measures how the two series line
up at offsets of -12 h, 0 and +12 h.
"""

from __future__ import annotations

import bisect
import json
import statistics
from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Any

from pm_pipeline.load import PRICE_HISTORY_TABLE, SCHEMA, checked_identifier

OFFSETS_S = (-43_200, 0, 43_200)
PRICE_TOLERANCE = 0.0005  # prices are quoted to 3 decimals at most
MAX_SAMPLE = 2_000

Series = Sequence[Mapping[str, Any]]


def stored_sample_statement(catalog: str, sample: int) -> str:
    """A random sample of stored CLOB-era histories that have points (one per token)."""
    if not 1 <= sample <= MAX_SAMPLE:
        raise ValueError(f"sample must be between 1 and {MAX_SAMPLE}")
    table = f"{checked_identifier(catalog)}.{SCHEMA}.{PRICE_HISTORY_TABLE}"
    return f"""
select payload
from {table}
where get_json_object(payload, '$.history[0]') is not null
    and get_json_object(payload, '$.api') is null
order by rand()
limit {int(sample)}
"""  # noqa: S608 - the identifier is validated; the limit is an int


def parse_stored(rows: Sequence[Sequence[Any]]) -> dict[str, list[dict[str, Any]]]:
    """token_id -> stored CLOB points, from `select payload` rows."""
    stored: dict[str, list[dict[str, Any]]] = {}
    for (payload,) in rows:
        record = json.loads(payload)
        stored[str(record["token_id"])] = [
            {"t": int(point["t"]), "p": float(point["p"])} for point in record["history"]
        ]
    return stored


def compare(stored: Mapping[str, Series], fetched: Mapping[str, Series]) -> dict[str, Any]:
    """How well the fetched series match the stored ones, at each offset."""
    by_offset: dict[int, dict[str, int]] = {
        offset: {"same_time": 0, "same_price": 0} for offset in OFFSETS_S
    }
    diffs_at_zero: list[float] = []
    stored_points = fetched_points = aligned_fetched = with_points = aligned_stored = 0
    # Diagnostics for when exact timestamps don't line up: where in the 12-hour
    # day the stored points sit, how far each is from the nearest new point, and
    # whether its price equals the new bucket that contains it or the next one.
    stored_offsets: Counter[int] = Counter()
    nearest_gaps: list[int] = []
    bucket_match = {"containing": 0, "next": 0, "compared": 0}
    for token, old in stored.items():
        new = {int(point["t"]): float(point["p"]) for point in fetched.get(token) or []}
        with_points += bool(new)
        stored_points += len(old)
        fetched_points += len(new)
        aligned_fetched += sum(1 for t in new if t % 43_200 == 0)
        new_times = sorted(new)
        for point in old:
            t = int(point["t"])
            aligned_stored += t % 43_200 == 0
            stored_offsets[t % 43_200] += 1
            if new_times:
                i = bisect.bisect_left(new_times, t)
                nearest_gaps.append(
                    min(abs(new_times[j] - t) for j in (i - 1, i) if 0 <= j < len(new_times))
                )
            start = t - t % 43_200
            if start in new or start + 43_200 in new:
                bucket_match["compared"] += 1
                price = float(point["p"])
                bucket_match["containing"] += abs(new.get(start, -9) - price) <= PRICE_TOLERANCE
                bucket_match["next"] += abs(new.get(start + 43_200, -9) - price) <= PRICE_TOLERANCE
            for offset in OFFSETS_S:
                price = new.get(int(point["t"]) + offset)
                if price is None:
                    continue
                by_offset[offset]["same_time"] += 1
                if abs(price - float(point["p"])) <= PRICE_TOLERANCE:
                    by_offset[offset]["same_price"] += 1
                if offset == 0:
                    diffs_at_zero.append(abs(price - float(point["p"])))
    share = (lambda n: round(n / stored_points, 4)) if stored_points else (lambda n: None)
    return {
        "tokens": len(stored),
        "tokens_with_new_points": with_points,
        "stored_points": stored_points,
        "new_points": fetched_points,
        "new_points_on_12h_boundaries": round(aligned_fetched / fetched_points, 4)
        if fetched_points
        else None,
        "by_offset_hours": {
            str(offset // 3600): {
                "same_time": counts["same_time"],
                "same_time_share": share(counts["same_time"]),
                "same_price": counts["same_price"],
                "same_price_share": share(counts["same_price"]),
            }
            for offset, counts in by_offset.items()
        },
        "stored_points_on_12h_boundaries": round(aligned_stored / stored_points, 4)
        if stored_points
        else None,
        "stored_seconds_past_boundary_top5": [
            {"seconds": offset, "points": n} for offset, n in stored_offsets.most_common(5)
        ],
        "gap_to_nearest_new_point_s": {
            "median": statistics.median(nearest_gaps) if nearest_gaps else None,
            "max": max(nearest_gaps) if nearest_gaps else None,
        },
        "price_vs_new_bucket": {
            "compared": bucket_match["compared"],
            "same_as_containing_bucket": bucket_match["containing"],
            "same_as_next_bucket": bucket_match["next"],
        },
        "abs_price_diff_at_same_time": {
            "median": round(statistics.median(diffs_at_zero), 4) if diffs_at_zero else None,
            "p95": round(sorted(diffs_at_zero)[int(0.95 * (len(diffs_at_zero) - 1))], 4)
            if diffs_at_zero
            else None,
        },
    }
