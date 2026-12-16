"""Does the planner beat simple policies, and are its predictions right?

Every strategy gets its own identical table and the same rewrite budget, and the rewrites really
happen. Results are then measured with Iceberg's scan planning, not with LakeSense's model.
"""

from __future__ import annotations

import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from pyiceberg.table import Table

from . import layout
from .collect import profile_table
from .cost import Pricing
from .execute import apply_local, fingerprint
from .model import FileStats, TableProfile
from .planner import Action, Plan, files_digest, make_plan
from .simulate import (
    PRICING,
    TARGET_FILE_BYTES,
    SimQuery,
    local_catalog,
    make_table,
    workload,
)


@dataclass(frozen=True)
class Measured:
    files: int
    bytes: int


def measure(table: Table, q: SimQuery, columns: tuple[str, ...] | None) -> Measured:
    """Files and projected bytes Iceberg itself would read for this query."""
    scan = table.scan(row_filter=q.iceberg_filter) if q.iceberg_filter else table.scan()
    files = [t.file for t in scan.plan_files()]
    ids = None if columns is None else [table.schema().find_field(c).field_id for c in columns]
    size = sum(
        f.file_size_in_bytes if ids is None else sum(f.column_sizes[i] for i in ids) for f in files
    )
    return Measured(len(files), size)


def fixed_plan(
    profile: TableProfile, budget: int, target: int, pricing: Pricing, sort_column: str | None
) -> Plan:
    """Policy baseline: rewrite the partitions with most small files first, newest on ties,
    always the same way, until the budget runs out."""
    parts = profile.by_partition()

    def rank(key: object) -> tuple[int, object]:
        return sum(f.bytes < target * 0.75 for f in parts[key]), key[0][1]

    actions, used = [], 0
    for key in sorted(parts, key=rank, reverse=True):
        files: Sequence[FileStats] = parts[key]
        size = sum(f.bytes for f in files)
        if len(files) < 2 or used + size > budget:
            continue
        used += size
        if sort_column:
            kind, after, cost = (
                "sort",
                layout.sort_by(files, sort_column, target),
                pricing.sort(size),
            )
        else:
            kind, after, cost = "binpack", layout.binpack(files, target), pricing.binpack(size)
        digest = files_digest(f.path for f in files)
        actions.append(
            Action(key, kind, sort_column, size, len(files), len(after), cost, 0.0, digest)
        )
    return Plan(profile.name, profile.snapshot_id, 0, budget, target, tuple(actions), 0, 0)


@dataclass(frozen=True)
class Result:
    strategy: str
    plan: Plan | None
    measured: dict[str, Measured]
    predicted: dict[str, Measured]
    daily_usd: float
    rewrite_usd: float

    def net(self, baseline: Result, days: float) -> float:
        return (baseline.daily_usd - self.daily_usd) * days - self.rewrite_usd


def _predict(profile: TableProfile, plan: Plan, sims: list[SimQuery]) -> dict[str, Measured]:
    parts = {k: list(v) for k, v in profile.by_partition().items()}
    for a in plan.actions:
        before = parts[a.partition]
        parts[a.partition] = (
            layout.sort_by(before, a.sort_column, plan.target_file_bytes)
            if a.sort_column
            else layout.binpack(before, plan.target_file_bytes)
        )
    files = [f for fs in parts.values() for f in fs]
    out = {}
    for s in sims:
        q = s.parsed()
        hit = [f for f in files if q.matches(f)]
        out[s.name] = Measured(len(hit), sum(f.scan_bytes(q.columns) for f in hit))
    return out


def run(
    *,
    days: int = 14,
    batches: int = 64,
    rows: int = 1000,
    budget_share: float = 0.5,
    horizon_days: float = 30,
    seed: int = 7,
) -> list[Result]:
    sims = workload()
    queries = [s.parsed() for s in sims]
    results = []
    for strategy in ("do nothing", "compact by file count", "sort by top filter", "lakesense"):
        with tempfile.TemporaryDirectory() as tmp:
            table = make_table(local_catalog(Path(tmp)), days, batches, rows, seed)
            profile = profile_table(table)
            budget = int(profile.bytes * budget_share)
            before = fingerprint(table.scan().to_arrow())
            plan = None
            if strategy == "lakesense":
                plan = make_plan(
                    profile,
                    queries,
                    pricing=PRICING,
                    horizon_days=horizon_days,
                    budget_bytes=budget,
                    target_file_bytes=TARGET_FILE_BYTES,
                )
            elif strategy != "do nothing":
                column = "customer_id" if strategy.startswith("sort") else None
                plan = fixed_plan(profile, budget, TARGET_FILE_BYTES, PRICING, column)
            predicted = {}
            if plan:
                predicted = _predict(profile, plan, sims)
                apply_local(table, plan)
                if fingerprint(table.scan().to_arrow()) != before:
                    raise AssertionError(f"{strategy} changed the table contents")
            table.refresh()
            measured = {
                s.name: measure(table, s, q.columns) for s, q in zip(sims, queries, strict=True)
            }
            daily = sum(
                s.runs_per_day
                * PRICING.query_from_totals(measured[s.name].files, measured[s.name].bytes)
                for s in sims
            )
            cost = plan.rewrite_cost if plan else 0.0
            results.append(Result(strategy, plan, measured, predicted, daily, cost))
    return results


def report(results: list[Result], horizon_days: float = 30) -> str:
    base = results[0]
    lines = [
        "| Strategy | Query cost/day | Rewrite cost (once) | Net saving, "
        f"{horizon_days:g} days | Partitions rewritten |",
        "|---|---:|---:|---:|---:|",
    ]
    for r in results:
        n = len(r.plan.actions) if r.plan else 0
        lines.append(
            f"| {r.strategy} | ${r.daily_usd:.2f} | ${r.rewrite_usd:.2f} "
            f"| ${r.net(base, horizon_days):.2f} | {n} |"
        )
    last = results[-1]
    lines += [
        "",
        "| Query | Files before | Files after | Bytes before | Bytes after "
        "| Predicted bytes after | Prediction error |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    mb = 1024**2
    for name, after in last.measured.items():
        was, guess = base.measured[name], last.predicted[name]
        error = (guess.bytes - after.bytes) / after.bytes if after.bytes else 0.0
        lines.append(
            f"| {name} | {was.files} | {after.files} | {was.bytes / mb:.2f} MB "
            f"| {after.bytes / mb:.2f} MB | {guess.bytes / mb:.2f} MB | {error:+.0%} |"
        )
    return "\n".join(lines)
