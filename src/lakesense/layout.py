"""Predict what a partition's files will look like after a rewrite, without rewriting it."""

from __future__ import annotations

import math
from collections.abc import Sequence

from .model import Bounds, FileStats, Scalar


def _merge(files: Sequence[FileStats]) -> dict[str, Bounds]:
    """Widest bounds per column; a column missing from any file has unknown bounds."""
    common = set.intersection(*(set(f.bounds) for f in files))
    return {
        c: (min(f.bounds[c][0] for f in files), max(f.bounds[c][1] for f in files)) for c in common
    }


def _column_bytes(files: Sequence[FileStats]) -> dict[str, int]:
    common = set.intersection(*(set(f.column_bytes) for f in files))
    return {c: sum(f.column_bytes[c] for f in files) for c in common}


def binpack(files: Sequence[FileStats], target: int) -> list[FileStats]:
    """Join neighbouring files into ceil(total / target) outputs of roughly equal size."""
    total = sum(f.bytes for f in files)
    n = max(1, math.ceil(total / target))
    groups: list[list[FileStats]] = [[] for _ in range(n)]
    seen = 0
    for f in files:
        middle = seen + f.bytes / 2
        groups[min(n - 1, int(middle * n / total)) if total else 0].append(f)
        seen += f.bytes
    return [_join(g) for g in groups if g]


def _join(files: Sequence[FileStats]) -> FileStats:
    return FileStats(
        files[0].partition,
        sum(f.records for f in files),
        sum(f.bytes for f in files),
        _column_bytes(files),
        _merge(files),
    )


def quantiles(files: Sequence[FileStats], column: str, n: int) -> list[Scalar]:
    """n+1 cut points splitting `column` into equal row counts.

    Only min, max and row count are known per file, so rows are assumed to be spread evenly
    between a file's bounds. Skewed columns break this; `docs/design.md` covers the effect.
    """
    spans = [(*f.bounds[column], f.records) for f in files]
    lo, hi = min(s[0] for s in spans), max(s[1] for s in spans)
    total = sum(s[2] for s in spans)

    def rows_below(x: float) -> float:
        acc = 0.0
        for a, b, r in spans:
            if x >= b:
                acc += r
            elif x > a:
                acc += r * (x - a) / (b - a)
        return acc

    cuts: list[Scalar] = [lo]
    for i in range(1, n):
        a, b = lo, hi
        for _ in range(60):
            mid = a + (b - a) / 2
            if rows_below(mid) < total * i / n:
                a = mid
            else:
                b = mid
        cuts.append(b)
    return [*cuts, hi]


def sort_by(files: Sequence[FileStats], column: str, target: int) -> list[FileStats]:
    """Sort the whole partition by `column`. Every other column is assumed to lose any
    clustering it had, so it gets the full partition range in every output file."""
    whole = _join(files)
    n = max(1, math.ceil(whole.bytes / target))
    cuts = quantiles(files, column, n)
    return [
        FileStats(
            whole.partition,
            whole.records // n,
            whole.bytes // n,
            {c: b // n for c, b in whole.column_bytes.items()},
            {**whole.bounds, column: (cuts[i], cuts[i + 1])},
        )
        for i in range(n)
    ]
