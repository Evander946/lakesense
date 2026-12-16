"""Plain data types shared by every stage. No Iceberg or AWS imports here on purpose:
the cost model and planner can then be tested without a table."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

Scalar = int | float
Bounds = tuple[Scalar, Scalar]
PartitionKey = tuple[tuple[str, Any], ...]

_EPOCH = dt.datetime(1970, 1, 1)


def encode(value: Any) -> Scalar:
    """Map a column value onto a number line, preserving order.

    Strings keep their first 8 bytes. Two strings sharing that prefix become equal, which can
    only make ranges look wider, so pruning estimates stay on the cautious side.
    """
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int | float):
        return value
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dt.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(dt.timezone.utc).replace(tzinfo=None)
        return (value - _EPOCH) // dt.timedelta(microseconds=1)
    if isinstance(value, dt.date):
        return value.toordinal()
    if isinstance(value, str):
        value = value.encode()
    if isinstance(value, bytes):
        return int.from_bytes(value[:8].ljust(8, b"\0"), "big")
    raise TypeError(f"cannot order values of type {type(value).__name__}")


@dataclass(frozen=True)
class FileStats:
    """What Iceberg metadata says about one data file."""

    partition: PartitionKey
    records: int
    bytes: int
    column_bytes: dict[str, int] = field(default_factory=dict)
    bounds: dict[str, Bounds] = field(default_factory=dict)
    path: str = ""

    def scan_bytes(self, columns: tuple[str, ...] | None) -> int:
        """Bytes read to project `columns`. Unknown columns fall back to the whole file."""
        if columns is None or any(c not in self.column_bytes for c in columns):
            return self.bytes
        return sum(self.column_bytes[c] for c in columns)


@dataclass(frozen=True)
class TableProfile:
    name: str
    snapshot_id: int | None
    files: tuple[FileStats, ...]
    partition_columns: tuple[str, ...]
    delete_files: int = 0

    def by_partition(self) -> dict[PartitionKey, tuple[FileStats, ...]]:
        groups: dict[PartitionKey, list[FileStats]] = {}
        for f in self.files:
            groups.setdefault(f.partition, []).append(f)
        return {k: tuple(v) for k, v in groups.items()}

    @property
    def bytes(self) -> int:
        return sum(f.bytes for f in self.files)


@dataclass(frozen=True)
class Predicate:
    """`column` falls in at least one of `ranges` (inclusive, already encoded; None = open)."""

    column: str
    ranges: tuple[tuple[Scalar | None, Scalar | None], ...]

    def may_match(self, f: FileStats) -> bool:
        bounds = f.bounds.get(self.column)
        if bounds is None:  # no statistics: the file can never be skipped
            return True
        lo, hi = bounds
        return any((a is None or a <= hi) and (b is None or b >= lo) for a, b in self.ranges)


@dataclass(frozen=True)
class Query:
    """One recurring query shape: what it filters on, what it reads, how often it runs."""

    name: str
    predicates: tuple[Predicate, ...] = ()
    columns: tuple[str, ...] | None = None
    runs_per_day: float = 1.0
    sql: str = ""

    def matches(self, f: FileStats) -> bool:
        return all(p.may_match(f) for p in self.predicates)
