import datetime as dt

import pyarrow as pa
import pyarrow.compute
import pytest

from lakesense import simulate
from lakesense.collect import profile_table
from lakesense.execute import (
    VerificationError,
    apply_local,
    athena_sql,
    fingerprint,
    spark_sql,
)
from lakesense.planner import Action, make_plan

SMALL = 60 * 1024
QUERIES = [s.parsed() for s in simulate.workload()]


def plan_for(table, target=SMALL):
    plan = make_plan(
        profile_table(table), QUERIES, pricing=simulate.PRICING, target_file_bytes=target
    )
    assert plan.actions
    return plan


def everything(table):
    table.refresh()
    return table.scan().to_arrow()


def some_rows(table, action, n):
    day = action.partition[0][1]
    return everything(table).filter(pa.compute.field("event_date") == day).slice(0, n)


def test_rewrite_keeps_rows_and_produces_the_planned_files(table):
    before = fingerprint(everything(table))
    plan = plan_for(table)
    assert any(a.output_files > 1 for a in plan.actions)  # several files per rewrite
    outcomes = apply_local(table, plan)
    assert {o.status for o in outcomes} == {"rewritten"}
    assert [o.files_after for o in outcomes] == [a.output_files for a in plan.actions]
    assert fingerprint(everything(table)) == before

    after = profile_table(table).by_partition()
    for a in plan.actions:
        files = after[a.partition]
        assert len(files) == a.output_files
        if a.sort_column:
            spans = sorted(f.bounds[a.sort_column] for f in files)
            assert all(x[1] <= y[0] for x, y in zip(spans, spans[1:], strict=False))


def test_each_rewrite_is_one_snapshot(table):
    plan = plan_for(table)
    before = len(table.snapshots())
    apply_local(table, plan)
    table.refresh()
    assert len(table.snapshots()) == before + len(plan.actions)


@pytest.mark.parametrize(
    "damage",
    [
        lambda t: t.slice(1),
        lambda t: pa.concat_tables([t, t.slice(0, 1)]),
        lambda t: pa.concat_tables([t.slice(1), t.slice(1, 1)]),  # same count, one row swapped
    ],
    ids=["lost row", "extra row", "replaced row"],
)
def test_bad_rewrite_is_never_committed(table, damage):
    snapshot = table.current_snapshot().snapshot_id
    before = fingerprint(everything(table))
    with pytest.raises(VerificationError):
        apply_local(table, plan_for(table), corrupt=damage)
    assert fingerprint(everything(table)) == before
    assert table.current_snapshot().snapshot_id == snapshot


def test_partition_changed_since_planning_is_skipped(table):
    plan = plan_for(table)
    target = plan.actions[0].partition
    extra = everything(table).slice(0, 0)
    for row in [
        everything(table).filter(pa.compute.field("event_date") == target[0][1]).slice(0, 5)
    ]:
        extra = pa.concat_tables([extra, row])
    table.append(extra)
    before = fingerprint(everything(table))
    outcomes = apply_local(table, plan)
    assert outcomes[0].status == "stale"
    assert all(o.status == "rewritten" for o in outcomes[1:])
    assert fingerprint(everything(table)) == before


def test_rows_appended_during_a_rewrite_are_not_lost(table, tmp_path):
    """Another writer commits to the same partition between our read and our commit."""
    plan = plan_for(table)
    rows = everything(table)
    late = rows.filter(pa.compute.field("event_date") == plan.actions[0].partition[0][1]).slice(
        0, 7
    )
    raced = []

    def other_writer(_action):
        if not raced:
            raced.append(True)
            simulate.local_catalog(tmp_path).load_table(simulate.TABLE).append(late)

    outcomes = apply_local(table, plan, before_commit=other_writer)
    assert [o.status for o in outcomes] == ["conflict"] + ["rewritten"] * (len(outcomes) - 1)
    assert fingerprint(everything(table)) == fingerprint(pa.concat_tables([rows, late]))


def test_fingerprint_ignores_order_only(table):
    t = everything(table)
    assert fingerprint(t) == fingerprint(t.sort_by("customer_id"))
    assert fingerprint(t) != fingerprint(t.slice(1))
    assert fingerprint(t.slice(0, 0)) == (0, 0)


def test_generated_sql():
    key = (("d", dt.date(2026, 1, 2)), ("c", "O'Brien"), ("n", None))
    pack = Action(key, "binpack", None, 1, 2, 1, 0, 0)
    assert athena_sql("db.t", pack) == (
        "OPTIMIZE db.t REWRITE DATA USING BIN_PACK "
        "WHERE d = DATE '2026-01-02' AND c = 'O''Brien' AND n IS NULL"
    )
    sort = Action(key[:1], "sort", "id", 1, 2, 1, 0, 0)
    with pytest.raises(ValueError, match="cannot sort"):
        athena_sql("db.t", sort)
    assert spark_sql("glue", "db.t", sort, 1024) == (
        "CALL glue.system.rewrite_data_files(table => 'db.t', strategy => 'sort', "
        "sort_order => 'id ASC NULLS LAST', "
        "options => map('target-file-size-bytes', '1024', 'rewrite-all', 'true'), "
        "where => \"d = DATE '2026-01-02'\")"
    )
