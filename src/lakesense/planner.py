"""Choose which partitions to rewrite, and how, under a rewrite budget."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass

from . import layout
from .cost import Pricing
from .model import FileStats, PartitionKey, Query, TableProfile


def files_digest(paths: Iterable[str]) -> str:
    return hashlib.sha256("\n".join(sorted(paths)).encode()).hexdigest()[:16]


@dataclass(frozen=True)
class Action:
    partition: PartitionKey
    kind: str  # "binpack" | "sort"
    sort_column: str | None
    input_bytes: int
    input_files: int
    output_files: int
    cost_usd: float
    saving_usd: float  # over the planning horizon, before cost
    digest: str = ""  # identifies the exact input files, so a stale plan can be refused

    @property
    def net_usd(self) -> float:
        return self.saving_usd - self.cost_usd


@dataclass(frozen=True)
class Plan:
    table: str
    snapshot_id: int | None
    horizon_days: float
    budget_bytes: int
    target_file_bytes: int
    actions: tuple[Action, ...]
    daily_cost_before: float
    daily_cost_after: float

    @property
    def rewrite_bytes(self) -> int:
        return sum(a.input_bytes for a in self.actions)

    @property
    def rewrite_cost(self) -> float:
        return sum(a.cost_usd for a in self.actions)

    @property
    def net_usd(self) -> float:
        saved = (self.daily_cost_before - self.daily_cost_after) * self.horizon_days
        return saved - self.rewrite_cost

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2, default=_json_default)

    @classmethod
    def from_json(cls, text: str) -> Plan:
        raw = json.loads(text, object_hook=_json_hook)
        raw["actions"] = tuple(
            Action(**{**a, "partition": tuple((k, v) for k, v in a["partition"])})
            for a in raw["actions"]
        )
        return cls(**raw)


def _json_default(v: object) -> object:
    if isinstance(v, dt.datetime):
        return {"$timestamp": v.isoformat()}
    if isinstance(v, dt.date):
        return {"$date": v.isoformat()}
    raise TypeError(f"cannot store partition value of type {type(v).__name__} in a plan")


def _json_hook(d: dict) -> object:
    if "$timestamp" in d:
        return dt.datetime.fromisoformat(d["$timestamp"])
    if "$date" in d:
        return dt.date.fromisoformat(d["$date"])
    return d


Layout = dict[PartitionKey, Sequence[FileStats]]


def _flatten(parts: Layout) -> list[FileStats]:
    return [f for files in parts.values() for f in files]


def knapsack(groups: Sequence[Sequence[tuple[int, float]]], capacity: int) -> list[int | None]:
    """Pick at most one (weight, value) per group, maximising value within capacity.

    Exact for integer weights. Returns the chosen index per group, or None.
    """
    best = [0.0] * (capacity + 1)
    choices: list[list[int | None]] = []
    for items in groups:
        new, pick = best[:], [None] * (capacity + 1)
        for i, (w, v) in enumerate(items):
            for c in range(w, capacity + 1):
                if best[c - w] + v > new[c]:
                    new[c], pick[c] = best[c - w] + v, i
        best = new
        choices.append(pick)
    c, out = capacity, []
    for items, pick in zip(reversed(groups), reversed(choices), strict=True):
        i = pick[c]
        out.append(i)
        if i is not None:
            c -= items[i][0]
    return out[::-1]


def candidates(
    key: PartitionKey,
    files: Sequence[FileStats],
    marginal: _Marginal,
    sort_columns: Sequence[str],
    pricing: Pricing,
    horizon_days: float,
    target: int,
) -> list[tuple[Action, list[FileStats]]]:
    """Every rewrite of one partition that would pay for itself within the horizon."""
    size = sum(f.bytes for f in files)
    digest = files_digest(f.path for f in files)
    options = []
    if len(files) > 1:
        options.append(("binpack", None, layout.binpack(files, target), pricing.binpack(size)))
    for col in sort_columns:
        if all(col in f.bounds for f in files):
            after = layout.sort_by(files, col, target)
            options.append(("sort", col, after, pricing.sort(size)))
    out = []
    for kind, col, after, cost in options:
        saving = marginal.saving(key, after) * horizon_days
        if saving > cost:
            action = Action(key, kind, col, size, len(files), len(after), cost, saving, digest)
            out.append((action, after))
    return out


class _Marginal:
    """Daily saving from changing one partition while the rest of the table stays as it is.

    Keeps per-query totals per partition so that trying a layout does not rescan the table, and
    so that Athena's per-query minimum is applied to the whole query rather than per partition.
    """

    def __init__(self, parts: Layout, queries: Sequence[Query], pricing: Pricing):
        self.queries, self.pricing = queries, pricing
        self.per_part = {k: [self._totals(q, fs) for q in queries] for k, fs in parts.items()}
        self.total = [
            (
                sum(p[i][0] for p in self.per_part.values()),
                sum(p[i][1] for p in self.per_part.values()),
            )
            for i in range(len(queries))
        ]

    @staticmethod
    def _totals(q: Query, files: Sequence[FileStats]) -> tuple[int, int]:
        hit = [f for f in files if q.matches(f)]
        return len(hit), sum(f.scan_bytes(q.columns) for f in hit)

    def saving(self, key: PartitionKey, after: Sequence[FileStats]) -> float:
        saved = 0.0
        for i, q in enumerate(self.queries):
            (n, b), (pn, pb) = self.total[i], self.per_part[key][i]
            an, ab = self._totals(q, after)
            before = self.pricing.query_from_totals(n, b)
            now = self.pricing.query_from_totals(n - pn + an, b - pb + ab)
            saved += q.runs_per_day * (before - now)
        return saved


def _pick(
    groups: Sequence[Sequence[tuple[Action, list[FileStats]]]], budget: int, resolution: int
) -> list[int | None]:
    """Choose one action per partition without exceeding `budget` bytes."""
    best = [max(range(len(g)), key=lambda i: g[i][0].net_usd) if g else None for g in groups]
    wanted = [g[i][0] for g, i in zip(groups, best, strict=True) if i is not None]
    if sum(a.input_bytes for a in wanted) <= budget:
        return best
    # Measure weights in 1/resolution of the budget, rounded up: a plan can then end slightly
    # under budget but never over it, and one partition that fits exactly still counts as fitting.
    slots = min(resolution, budget)
    if slots <= 0:
        return [None] * len(groups)
    items = [[(-(-a.input_bytes * slots // budget), a.net_usd) for a, _ in g] for g in groups]
    return knapsack(items, slots)


def make_plan(
    profile: TableProfile,
    queries: Sequence[Query],
    *,
    pricing: Pricing | None = None,
    horizon_days: float = 30,
    budget_bytes: int | None = None,
    target_file_bytes: int = 512 * 1024**2,
    resolution: int = 2000,
) -> Plan:
    """Build a plan whose rewritten bytes never exceed `budget_bytes` (default: whole table)."""
    if profile.delete_files:
        raise ValueError(
            f"{profile.name} has {profile.delete_files} delete files; "
            "merge-on-read tables are not supported yet"
        )
    pricing = pricing or Pricing()
    parts: Layout = profile.by_partition()
    budget = profile.bytes if budget_bytes is None else budget_bytes
    sort_columns = sorted(
        {p.column for q in queries for p in q.predicates} - set(profile.partition_columns)
    )

    marginal = _Marginal(parts, queries, pricing)
    keys = list(parts)
    groups = [
        candidates(k, parts[k], marginal, sort_columns, pricing, horizon_days, target_file_bytes)
        for k in keys
    ]

    picks = _pick(groups, budget, resolution)
    chosen = {k: g[i] for k, g, i in zip(keys, groups, picks, strict=True) if i is not None}

    before = pricing.workload_per_day(queries, profile.files)
    after_layout, after = _drop_unprofitable(parts, chosen, queries, pricing, horizon_days)
    return Plan(
        profile.name,
        profile.snapshot_id,
        horizon_days,
        budget,
        target_file_bytes,
        tuple(sorted((a for a, _ in after_layout.values()), key=lambda a: -a.net_usd)),
        before,
        after,
    )


def _drop_unprofitable(
    parts: Layout,
    chosen: dict[PartitionKey, tuple[Action, list[FileStats]]],
    queries: Sequence[Query],
    pricing: Pricing,
    horizon_days: float,
) -> tuple[dict[PartitionKey, tuple[Action, list[FileStats]]], float]:
    """Re-check each action against the combined layout.

    Savings were scored one partition at a time. They stop adding up once a query drops under
    Athena's billing minimum, so an action can look good alone and be worthless in company.
    """
    chosen = dict(chosen)

    def daily() -> float:
        mixed = {k: chosen[k][1] if k in chosen else fs for k, fs in parts.items()}
        return pricing.workload_per_day(queries, _flatten(mixed))

    current = daily()
    for key in sorted(chosen, key=lambda k: chosen[k][0].net_usd):
        kept = chosen.pop(key)
        without = daily()
        if (without - current) * horizon_days > kept[0].cost_usd:
            chosen[key] = kept
        else:
            current = without
    return chosen, current
