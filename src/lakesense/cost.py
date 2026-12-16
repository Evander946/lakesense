"""What a query costs on a given file layout, in dollars."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

from .model import FileStats, Query

TB = 1024**4
GB = 1024**3


@dataclass(frozen=True)
class Pricing:
    """Defaults are list prices; check your own region.

    The last three fields are assumptions, not prices. They are the knobs to calibrate first.
    """

    athena_usd_per_tb: float = 5.0
    athena_min_bytes: int = 10 * 1024**2
    s3_get_usd: float = 0.0004 / 1000
    glue_usd_per_dpu_hour: float = 0.44

    gets_per_file: float = 3.0  # footer plus a few column-chunk reads
    seconds_per_file: float = 0.02  # planning and open overhead, after engine parallelism
    usd_per_query_second: float = 0.0  # what a second of waiting is worth to you; 0 = only bills
    sort_gb_per_dpu_hour: float = 40.0  # Glue/EMR sort-rewrite throughput

    # Simulation only. Treats each local byte as this many, so that a laptop-sized table is
    # costed like a production one and does not vanish under Athena's 10 MB minimum.
    byte_scale: float = 1.0

    def query(self, q: Query, files: Iterable[FileStats]) -> float:
        """Cost of one run of `q` over `files`."""
        n = scanned = 0
        for f in files:
            if q.matches(f):
                n += 1
                scanned += f.scan_bytes(q.columns)
        return self.query_from_totals(n, scanned)

    def query_from_totals(self, files: int, scanned: float) -> float:
        billed = max(scanned * self.byte_scale, self.athena_min_bytes) if files else 0
        return billed / TB * self.athena_usd_per_tb + self.per_file(files)

    def per_file(self, files: int) -> float:
        return files * (
            self.gets_per_file * self.s3_get_usd + self.seconds_per_file * self.usd_per_query_second
        )

    def workload_per_day(self, queries: Iterable[Query], files: Iterable[FileStats]) -> float:
        files = tuple(files)
        return sum(q.runs_per_day * self.query(q, files) for q in queries)

    def binpack(self, input_bytes: int) -> float:
        """Athena OPTIMIZE is billed on the data it scans."""
        billed = max(input_bytes * self.byte_scale, self.athena_min_bytes)
        return billed / TB * self.athena_usd_per_tb

    def sort(self, input_bytes: int) -> float:
        """A sorted rewrite needs Spark, so it is billed in DPU-hours."""
        gb = input_bytes * self.byte_scale / GB
        return gb / self.sort_gb_per_dpu_hour * self.glue_usd_per_dpu_hour
