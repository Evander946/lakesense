import pytest

from lakesense import simulate
from lakesense.model import FileStats

KB = 1024


@pytest.fixture
def table(tmp_path):
    """Three days, eight small files each."""
    return simulate.make_table(simulate.local_catalog(tmp_path), days=3, batches=8, rows=500)


@pytest.fixture
def make_file():
    def build(day=1, lo=0, hi=100, size=100 * KB, records=1000, path=""):
        return FileStats(
            (("day", day),),
            records,
            size,
            {"id": size // 4},
            {"day": (day, day), "id": (lo, hi)},
            path,
        )

    return build
