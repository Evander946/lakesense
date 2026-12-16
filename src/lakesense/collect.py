"""Build a TableProfile from Iceberg metadata. Data files are never opened."""

from __future__ import annotations

from pyiceberg.table import Table
from pyiceberg.transforms import IdentityTransform

from .model import FileStats, TableProfile, encode


class UnsupportedTable(ValueError):
    pass


def partition_columns(table: Table) -> tuple[str, ...]:
    """Source columns of the partition spec. Only identity partitioning is supported for now."""
    schema, names = table.schema(), []
    for f in table.spec().fields:
        if not isinstance(f.transform, IdentityTransform):
            raise UnsupportedTable(
                f"partition transform {f.transform} on {f.name} is not supported"
            )
        names.append(schema.find_column_name(f.source_id))
    return tuple(names)


def profile_table(table: Table) -> TableProfile:
    columns = partition_columns(table)
    name = ".".join(table.name())
    snapshot = table.current_snapshot()
    if snapshot is None:
        return TableProfile(name, None, (), columns)

    by_id = {f.field_id: f.name for f in table.schema().fields}
    spec_id = table.spec().spec_id
    files, deletes = [], 0
    for row in table.inspect.files().to_pylist():
        if row["content"] != 0:
            deletes += 1
            continue
        if row["spec_id"] != spec_id:
            raise UnsupportedTable("table still holds files from an older partition spec")
        partition = row["partition"] or {}
        bounds = {}
        for col, m in row["readable_metrics"].items():
            if m and m["lower_bound"] is not None and m["upper_bound"] is not None:
                bounds[col] = (encode(m["lower_bound"]), encode(m["upper_bound"]))
        files.append(
            FileStats(
                partition=tuple(
                    (c, partition.get(f.name))
                    for c, f in zip(columns, table.spec().fields, strict=True)
                ),
                records=row["record_count"],
                bytes=row["file_size_in_bytes"],
                column_bytes={by_id[i]: n for i, n in row["column_sizes"] or [] if i in by_id},
                bounds=bounds,
                path=row["file_path"],
            )
        )
    return TableProfile(name, snapshot.snapshot_id, tuple(files), columns, deletes)
