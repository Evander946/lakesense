import json

from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.transforms import DayTransform

from lakesense import bench, simulate
from lakesense.cli import main
from lakesense.collect import profile_table


def test_profile_agrees_with_iceberg(table):
    p = profile_table(table)
    tasks = [t.file for t in table.scan().plan_files()]
    assert {f.path for f in p.files} == {f.file_path for f in tasks}
    assert p.bytes == sum(f.file_size_in_bytes for f in tasks)
    assert p.partition_columns == ("event_date",)
    assert all(set(f.bounds) == set(simulate.SCHEMA.column_names) for f in p.files)


def test_model_matches_icebergs_own_scan_planning(table):
    """On a real table the cost model must select the same files and bytes as Iceberg."""
    p = profile_table(table)
    for s in simulate.workload():
        q = s.parsed()
        hit = [f for f in p.files if q.matches(f)]
        real = bench.measure(table, s, q.columns)
        assert (len(hit), sum(f.scan_bytes(q.columns) for f in hit)) == (real.files, real.bytes)


def test_transformed_partitions_are_refused(tmp_path, capsys):
    catalog = simulate.local_catalog(tmp_path)
    catalog.create_namespace("demo")
    spec = PartitionSpec(PartitionField(2, 1000, DayTransform(), "day"))
    catalog.create_table("demo.hidden", simulate.SCHEMA, partition_spec=spec)
    assert main(["profile", "demo.hidden", "--warehouse", str(tmp_path)]) == 1
    assert "not supported" in capsys.readouterr().err


def test_cli_round_trip(tmp_path, capsys):
    wh, plan, log = str(tmp_path / "wh"), str(tmp_path / "plan.json"), tmp_path / "log.jsonl"
    log.write_text(
        "\n".join(
            json.dumps({"name": s.name, "sql": s.sql, "runs_per_day": s.runs_per_day})
            for s in simulate.workload()
        )
        + '\n{"sql": "SELECT a FROM other"}\n'
    )
    assert main(["demo", "--warehouse", wh, "--days", "3", "--batches", "6"]) == 0
    assert main(["profile", simulate.TABLE, "--warehouse", wh]) == 0
    args = ["--workload", str(log), "--byte-scale", "256", "--target-mb", "32", "--out", plan]
    assert main(["plan", simulate.TABLE, "--warehouse", wh, *args]) == 0
    assert "skipped line 5" in capsys.readouterr().err
    assert main(["sql", plan]) == 0
    assert "rewrite_data_files" in capsys.readouterr().out
    assert main(["apply", plan, "--warehouse", wh]) == 0
    assert "dry run" in capsys.readouterr().out
    assert main(["apply", plan, "--warehouse", wh, "--yes"]) == 0
    assert "rewritten" in capsys.readouterr().out
    assert main(["apply", plan, "--warehouse", wh, "--yes"]) == 0  # the old plan is now stale
    assert "stale" in capsys.readouterr().out
