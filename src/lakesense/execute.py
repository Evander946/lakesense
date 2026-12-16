"""Carry out a plan.

`apply_local` rewrites data with PyIceberg in this process. `athena_sql` and `spark_sql` only
produce statements; running them is left to you.
"""

from __future__ import annotations

import datetime as dt
import math
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import duckdb
import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.expressions import AlwaysTrue, And, BooleanExpression, EqualTo, IsNull
from pyiceberg.io.pyarrow import _dataframe_to_data_files
from pyiceberg.table import Table, TableProperties

from .model import PartitionKey
from .planner import Action, Plan, files_digest


class VerificationError(RuntimeError):
    """The rewritten files do not hold the same rows as the originals. Nothing was committed."""


@dataclass(frozen=True)
class Outcome:
    action: Action
    status: str  # "rewritten" | "stale" | "conflict"
    files_before: int = 0
    files_after: int = 0


def fingerprint(data: pa.Table) -> tuple[int, int]:
    """(row count, sum of row hashes). Ignores row order but notices lost, changed and
    duplicated rows. A sum is used because XOR would cancel out a row duplicated twice."""
    if data.num_rows == 0:
        return 0, 0
    con = duckdb.connect()
    try:
        con.register("rewritten", data)
        row = con.execute(
            "SELECT count(*), sum(hash(rewritten)::HUGEINT)::VARCHAR FROM rewritten"
        ).fetchone()
        return row[0], int(row[1])
    finally:
        con.close()


def partition_filter(key: PartitionKey) -> BooleanExpression:
    expr: BooleanExpression = AlwaysTrue()
    for column, value in key:
        expr = And(expr, IsNull(column) if value is None else EqualTo(column, value))
    return expr


def apply_local(
    table: Table,
    plan: Plan,
    *,
    before_commit: Callable[[Action], None] | None = None,
    corrupt: Callable[[pa.Table], pa.Table] | None = None,
) -> list[Outcome]:
    """Rewrite each planned partition in its own atomic commit.

    A partition whose files changed after planning is skipped and reported as stale. One that
    changes while it is being rewritten is reported as a conflict. Both need a new plan.
    `before_commit` and `corrupt` are test hooks for races and for bad rewrites.
    """
    outcomes = []
    for action in plan.actions:
        table.refresh()
        outcomes.append(_rewrite(table, action, plan.target_file_bytes, before_commit, corrupt))
    return outcomes


def _rewrite(
    table: Table,
    action: Action,
    target: int,
    before_commit: Callable[[Action], None] | None,
    corrupt: Callable[[pa.Table], pa.Table] | None,
) -> Outcome:
    where = partition_filter(action.partition)
    scan = table.scan(row_filter=where)
    old = [t.file for t in scan.plan_files()]
    if files_digest(f.file_path for f in old) != action.digest:
        return Outcome(action, "stale")

    rows = scan.to_arrow()
    expected = fingerprint(rows)
    out = rows
    if action.sort_column is not None:
        out = rows.sort_by([(action.sort_column, "ascending")])
    if corrupt is not None:
        out = corrupt(out)

    # Size files by what they occupied on disk. PyIceberg's own splitting goes by uncompressed
    # memory size, which would give files several times smaller than planned.
    count = max(1, math.ceil(sum(f.file_size_in_bytes for f in old) / target))
    step = max(1, math.ceil(out.num_rows / count))
    chunks = [out.slice(i, step) for i in range(0, out.num_rows, step)]

    txn = table.transaction()
    whole_chunk = {**txn.table_metadata.properties}
    whole_chunk[TableProperties.WRITE_TARGET_FILE_SIZE_BYTES] = str(2**62)
    metadata = txn.table_metadata.model_copy(update={"properties": whole_chunk})

    # One snapshot removes exactly the files that were read and adds their replacements. A
    # filter-based overwrite would also delete rows that another writer added in the meantime.
    props = {"lakesense.action": action.kind, "lakesense.sort-column": action.sort_column or ""}
    with txn.update_snapshot(snapshot_properties=props).overwrite() as snapshot:
        for f in old:
            snapshot.delete_data_file(f)
        for chunk in chunks:
            # PyIceberg numbers files from zero per call, so a shared UUID would make every
            # chunk overwrite the one before it.
            for f in _dataframe_to_data_files(
                table_metadata=metadata, write_uuid=uuid.uuid4(), df=chunk, io=table.io
            ):
                snapshot.append_data_file(f)

    # Read the new files back and compare before anyone else can see them.
    staged = txn._scan(where)
    if fingerprint(staged.to_arrow()) != expected:
        raise VerificationError(f"rewrite of {action.partition} changed the data; not committed")
    if before_commit is not None:
        before_commit(action)
    try:
        txn.commit_transaction()
    except (CommitFailedException, ValidationException):
        return Outcome(action, "conflict")  # another writer got there first; their rows are safe
    return Outcome(action, "rewritten", len(old), len(chunks))


def _sql_literal(value: Any) -> str:
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, dt.datetime):
        return f"TIMESTAMP '{value.isoformat(sep=' ')}'"
    if isinstance(value, dt.date):
        return f"DATE '{value.isoformat()}'"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value)


def _sql_where(key: PartitionKey) -> str:
    return " AND ".join(f"{c} IS NULL" if v is None else f"{c} = {_sql_literal(v)}" for c, v in key)


def athena_sql(table: str, action: Action) -> str:
    """Athena can only bin-pack, and only with partition columns in WHERE."""
    if action.kind != "binpack":
        raise ValueError("Athena OPTIMIZE cannot sort; use spark_sql for this action")
    where = _sql_where(action.partition)
    return f"OPTIMIZE {table} REWRITE DATA USING BIN_PACK" + (f" WHERE {where}" if where else "")


def spark_sql(catalog: str, table: str, action: Action, target_file_bytes: int) -> str:
    """Iceberg's Spark procedure, for Glue or EMR."""
    args = [f"table => '{table}'", f"strategy => '{action.kind}'"]
    options = {"target-file-size-bytes": str(target_file_bytes)}
    if action.sort_column:
        args.append(f"sort_order => '{action.sort_column} ASC NULLS LAST'")
        options["rewrite-all"] = "true"  # otherwise files of a healthy size are left unsorted
    pairs = ", ".join(f"'{k}', '{v}'" for k, v in options.items())
    args.append(f"options => map({pairs})")
    if where := _sql_where(action.partition):
        escaped = where.replace("\\", "\\\\").replace('"', '\\"')
        args.append(f'where => "{escaped}"')
    return f"CALL {catalog}.system.rewrite_data_files({', '.join(args)})"
