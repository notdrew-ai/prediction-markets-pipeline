"""Profile landed raw files: which fields arrived, with what types and formats.

The docs describe the API; the data is what actually shows up. This prints a
compact profile per file so schema drift is visible: a field that vanished,
changed type, or changed its date format.

Strings are reduced to a "shape" (digits masked, so 2026-11-30T12:00:00Z becomes
9999-99-99T99:99:99Z). Actual values are shown only for enum-like fields: at
least 10 rows, at most 8 distinct values, each 32 characters or less. So free
text such as market questions never ends up in the logs.
"""

from __future__ import annotations

import gzip
import json
import re
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ENUM_MIN_ROWS = 10
ENUM_MAX_DISTINCT = 8
ENUM_MAX_LEN = 32
NUMBER_RE = re.compile(r"-?\d+(\.\d+)?([eE][-+]?\d+)?")
DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")


def value_shape(value: Any) -> str:
    """Type of a JSON value, plus a masked format for strings."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, list):
        return "array"
    if isinstance(value, dict):
        return "object"
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("[") and text.endswith("]"):
            return "string(json-array)"  # JSON encoded as text inside the JSON
        if NUMBER_RE.fullmatch(text):
            return "string(number)"
        if DATE_RE.match(text):
            return f"string(date {re.sub(r'[0-9]', '9', text)[:32]})"
        return "string" if text else "string(empty)"
    return type(value).__name__


@dataclass
class KeyProfile:
    present: int = 0
    nulls: int = 0
    shapes: Counter[str] = field(default_factory=Counter)
    short_values: Counter[str] = field(default_factory=Counter)
    has_long_or_varied_strings: bool = False
    min_date: str | None = None
    max_date: str | None = None

    def add(self, value: Any) -> None:
        self.present += 1
        if value is None:
            self.nulls += 1
        self.shapes[value_shape(value)] += 1
        if isinstance(value, str) and DATE_RE.match(value):
            # Same-format ISO strings sort chronologically, so min/max give the date range.
            self.min_date = value if self.min_date is None else min(self.min_date, value)
            self.max_date = value if self.max_date is None else max(self.max_date, value)
        if isinstance(value, str) and not self.has_long_or_varied_strings:
            if len(value) > ENUM_MAX_LEN:
                self.has_long_or_varied_strings = True
            else:
                self.short_values[value] += 1
                if len(self.short_values) > ENUM_MAX_DISTINCT:
                    self.has_long_or_varied_strings = True

    def enum_values(self) -> list[str] | None:
        if self.has_long_or_varied_strings or not self.short_values:
            return None
        if self.present < ENUM_MIN_ROWS:  # too few rows to tell an enum from free text
            return None
        return sorted(self.short_values)


@dataclass
class FileProfile:
    path: Path
    records: int = 0
    keys: dict[str, KeyProfile] = field(default_factory=dict)

    def lines(self) -> list[str]:
        out = [f"== {self.path} | records={self.records} | keys={len(self.keys)}"]
        for name in sorted(self.keys):
            kp = self.keys[name]
            shapes = ", ".join(f"{s}: {n}" for s, n in kp.shapes.most_common())
            # Nested keys (events[].id) count array elements, not records.
            seen = f"seen={kp.present}" if "[]." in name else f"present={kp.present}/{self.records}"
            line = f"  {name}: {seen} nulls={kp.nulls} [{shapes}]"
            if kp.min_date is not None:
                line += f" range=[{kp.min_date} .. {kp.max_date}]"
            values = kp.enum_values()
            if values is not None:
                line += f" values={values}"
            out.append(line)
        return out


def profile_file(path: Path) -> FileProfile:
    result = FileProfile(path=path)
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            payload = json.loads(line)["payload"]
            result.records += 1
            for key, value in payload.items():
                result.keys.setdefault(key, KeyProfile()).add(value)
                if isinstance(value, list):  # one level into arrays of objects
                    for item in value:
                        if isinstance(item, dict):
                            for sub, sub_value in item.items():
                                result.keys.setdefault(f"{key}[].{sub}", KeyProfile()).add(
                                    sub_value
                                )
    return result


def find_files(paths: Iterable[Path]) -> list[Path]:
    files: list[Path] = []
    for path in paths:
        files.extend(sorted(path.rglob("*.jsonl.gz")) if path.is_dir() else [path])
    return files
