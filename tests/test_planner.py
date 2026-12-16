import datetime as dt
import itertools

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from lakesense import layout
from lakesense.cost import Pricing
from lakesense.model import FileStats, Predicate, Query, TableProfile
from lakesense.planner import Plan, knapsack, make_plan

KB = 1024
SCALED = Pricing(byte_scale=4096)


def profile(files):
    return TableProfile("db.t", 1, tuple(files), ("day",))


def lookup(runs=500, day=None):
    preds = [Predicate("id", ((5, 5),))]
    if day is not None:
        preds.append(Predicate("day", ((day, day),)))
    return Query("lookup", tuple(preds), None, runs)


groups = st.lists(
    st.lists(st.tuples(st.integers(1, 12), st.integers(1, 50)), max_size=3), min_size=1, max_size=5
)


@given(groups, st.integers(0, 30))
def test_knapsack_matches_brute_force(items, capacity):
    picks = knapsack(items, capacity)
    weight = sum(g[i][0] for g, i in zip(items, picks, strict=True) if i is not None)
    value = sum(g[i][1] for g, i in zip(items, picks, strict=True) if i is not None)
    best = 0
    for combo in itertools.product(*[[None, *range(len(g))] for g in items]):
        chosen = [g[i] for g, i in zip(items, combo, strict=True) if i is not None]
        if sum(w for w, _ in chosen) <= capacity:
            best = max(best, sum(v for _, v in chosen))
    assert weight <= capacity
    assert value == best


@settings(max_examples=60, deadline=None)
@given(
    st.lists(st.tuples(st.integers(1, 6), st.integers(1, 400)), min_size=1, max_size=30),
    st.floats(0, 1.2),
)
def test_plan_stays_in_budget_and_never_loses_money(spec, share):
    files = [
        FileStats((("day", d),), 100, kb * KB, {}, {"day": (d, d), "id": (0, 100)})
        for d, kb in spec
    ]
    p = profile(files)
    budget = int(p.bytes * share)
    plan = make_plan(p, [lookup()], pricing=SCALED, budget_bytes=budget, target_file_bytes=64 * KB)
    assert plan.rewrite_bytes <= budget
    assert plan.net_usd >= -1e-9
    assert len({a.partition for a in plan.actions}) == len(plan.actions)


def test_budget_goes_to_the_partition_that_is_queried(make_file):
    cold = [make_file(day=1) for _ in range(20)]
    hot = [make_file(day=2) for _ in range(8)]
    plan = make_plan(
        profile(cold + hot),
        [lookup(day=2)],
        pricing=SCALED,
        budget_bytes=sum(f.bytes for f in hot),
        target_file_bytes=100 * KB,
    )
    assert [(a.partition, a.kind, a.sort_column) for a in plan.actions] == [
        ((("day", 2),), "sort", "id")
    ]


def test_clustered_partition_is_left_alone(make_file):
    files = [make_file(lo=i * 10, hi=i * 10 + 9) for i in range(10)]
    plan = make_plan(profile(files), [lookup()], pricing=SCALED, target_file_bytes=100 * KB)
    assert plan.actions == ()


def test_savings_below_athenas_minimum_bill_do_not_count(make_file):
    files = [make_file() for _ in range(8)]  # 800 KB in all; Athena bills 10 MB regardless
    free_requests = Pricing(s3_get_usd=0)
    plan = make_plan(profile(files), [lookup(10_000)], pricing=free_requests)
    assert plan.actions == ()


def test_valuing_time_justifies_plain_compaction(make_file):
    files = [make_file() for _ in range(50)]
    scan = Query("scan", (), None, 100)
    args = dict(pricing=Pricing(usd_per_query_second=0.001), target_file_bytes=10_000 * KB)
    plan = make_plan(profile(files), [scan], **args)
    assert [a.kind for a in plan.actions] == ["binpack"]


def test_delete_files_are_refused(make_file):
    p = TableProfile("db.t", 1, (make_file(),), ("day",), delete_files=2)
    with pytest.raises(ValueError, match="delete files"):
        make_plan(p, [lookup()])


def test_plan_survives_json():
    key = (("d", dt.date(2026, 1, 2)), ("t", dt.datetime(2026, 1, 2, 3)), ("s", None))
    files = [FileStats(key, 100, 100 * KB, {}, {"id": (0, 9)}, f"f{i}") for i in range(9)]
    table = TableProfile("db.t", 1, tuple(files), ("d", "t", "s"))
    plan = make_plan(table, [lookup()], pricing=SCALED, target_file_bytes=100 * KB)
    assert plan.actions
    assert Plan.from_json(plan.to_json()) == plan


@given(
    st.lists(
        st.tuples(st.integers(0, 100), st.integers(0, 100), st.integers(1, 500)),
        min_size=1,
        max_size=15,
    ),
    st.integers(1, 800),
)
def test_predicted_layouts_keep_all_data_in_range(spec, target):
    files = [FileStats((), r, r, {"x": r}, {"x": (a, a + w)}) for a, w, r in spec]
    total = sum(f.bytes for f in files)
    lo, hi = min(f.bounds["x"][0] for f in files), max(f.bounds["x"][1] for f in files)

    packed = layout.binpack(files, target)
    assert sum(f.bytes for f in packed) == total
    assert sum(f.records for f in packed) == total

    ordered = layout.sort_by(files, "x", target)
    edges = [f.bounds["x"] for f in ordered]
    assert edges[0][0] == lo and edges[-1][1] == hi
    assert all(a <= b for a, b in edges)
    assert all(x[1] == y[0] for x, y in itertools.pairwise(edges))
