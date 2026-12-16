"""A synthetic events table with the usual problems, and a workload that pulls it three ways.

Everything is generated from a seed. No real or employer data is involved.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import DateType, DoubleType, LongType, NestedField, StringType, TimestampType

from .cost import Pricing
from .model import Query
from .workload import parse_query

TABLE = "demo.events"
LAST_DAY = dt.date(2026, 11, 30)
COUNTRIES = np.array(["AE", "BR", "DE", "GB", "IN", "JP", "SG", "US"])
DEVICES = np.array(["android", "ios", "web"])

# One local byte stands for 256, so 60 KB files act like 15 MB ones and 512 KB like 128 MB.
BYTE_SCALE = 256
TARGET_FILE_BYTES = 512 * 1024
PRICING = Pricing(byte_scale=BYTE_SCALE)

SCHEMA = Schema(
    NestedField(1, "event_date", DateType()),
    NestedField(2, "event_ts", TimestampType()),
    NestedField(3, "customer_id", LongType()),
    NestedField(4, "country", StringType()),
    NestedField(5, "device", StringType()),
    NestedField(6, "amount", DoubleType()),
    NestedField(7, "payload", StringType()),
)


def local_catalog(root: str | Path) -> Catalog:
    root = Path(root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    return SqlCatalog("local", uri=f"sqlite:///{root}/catalog.db", warehouse=f"file://{root}")


def make_table(
    catalog: Catalog, days: int = 14, batches: int = 64, rows: int = 1000, seed: int = 7
) -> Table:
    """Each batch covers a slice of every day, so files are small but ordered by event time."""
    catalog.create_namespace_if_not_exists("demo")
    spec = PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "event_date"))
    table = catalog.create_table(TABLE, SCHEMA, partition_spec=spec)
    rng = np.random.default_rng(seed)
    arrow_schema = SCHEMA.as_arrow()
    n = days * rows
    day_offset = np.repeat(np.arange(days), rows)
    first_day = np.datetime64(LAST_DAY - dt.timedelta(days=days - 1), "D")
    slice_us = 86_400_000_000 // batches
    for b in range(batches):
        dates = first_day + day_offset
        ts = dates.astype("datetime64[us]") + b * slice_us + rng.integers(0, slice_us, n)
        table.append(
            pa.table(
                [
                    pa.array(dates),
                    pa.array(ts),
                    pa.array((50_000 * rng.random(n) ** 2).astype("int64")),  # skewed
                    pa.array(COUNTRIES[rng.integers(0, len(COUNTRIES), n)]),
                    pa.array(DEVICES[rng.integers(0, len(DEVICES), n)]),
                    pa.array(np.round(rng.gamma(2.0, 40.0, n), 2)),
                    pa.array([rng.bytes(20).hex() for _ in range(n)]),
                ],
                names=arrow_schema.names,
            ).cast(arrow_schema)
        )
    return table


@dataclass(frozen=True)
class SimQuery:
    name: str
    runs_per_day: float
    sql: str
    iceberg_filter: str  # the same WHERE clause, for measuring with Iceberg's own planner

    def parsed(self) -> Query:
        return parse_query(self.sql, TABLE, self.name, self.runs_per_day)


def workload() -> list[SimQuery]:
    def day(n: int) -> str:
        return (LAST_DAY - dt.timedelta(days=n)).isoformat()

    return [
        SimQuery(
            "customer_lookup",
            300,
            "SELECT event_ts, amount, payload FROM demo.events "
            f"WHERE customer_id = 12345 AND event_date >= DATE '{day(4)}'",
            f"customer_id = 12345 and event_date >= '{day(4)}'",
        ),
        SimQuery(
            "incident_window",
            120,
            "SELECT * FROM demo.events "
            f"WHERE event_date = DATE '{day(5)}' AND event_ts BETWEEN "
            f"TIMESTAMP '{day(5)} 09:00:00' AND TIMESTAMP '{day(5)} 10:00:00'",
            f"event_date = '{day(5)}' and event_ts >= '{day(5)}T09:00:00' "
            f"and event_ts <= '{day(5)}T10:00:00'",
        ),
        SimQuery(
            "country_dashboard",
            48,
            "SELECT country, sum(amount) FROM demo.events "
            f"WHERE country = 'IN' AND event_date >= DATE '{day(2)}' GROUP BY country",
            f"country = 'IN' and event_date >= '{day(2)}'",
        ),
        SimQuery(
            "revenue_trend",
            6,
            "SELECT event_date, sum(amount) FROM demo.events GROUP BY event_date",
            "",
        ),
    ]
