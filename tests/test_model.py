import datetime as dt
from decimal import Decimal

from hypothesis import given
from hypothesis import strategies as st

from lakesense.model import FileStats, Predicate, Query, encode

ordered = st.one_of(
    st.tuples(st.integers(), st.integers()),
    st.tuples(st.text(), st.text()),
    st.tuples(st.datetimes(), st.datetimes()),
    st.tuples(st.dates(), st.dates()),
    st.tuples(st.binary(), st.binary()),
)


@given(ordered)
def test_encoding_keeps_order(pair):
    a, b = pair
    if isinstance(a, str):  # Iceberg orders strings by UTF-8 bytes
        a, b = a.encode("utf-8", "surrogatepass"), b.encode("utf-8", "surrogatepass")
    if a <= b:
        assert encode(a) <= encode(b)


def test_encoding_other_types():
    utc = dt.datetime(2026, 1, 1, 12, tzinfo=dt.timezone.utc)
    ist = utc.astimezone(dt.timezone(dt.timedelta(hours=5, minutes=30)))
    assert encode(utc) == encode(ist) == encode(dt.datetime(2026, 1, 1, 12))
    assert encode(Decimal("1.5")) == 1.5


@given(
    st.lists(st.integers(-50, 50), min_size=1, max_size=20),
    st.integers(-60, 60),
    st.integers(-60, 60),
)
def test_a_file_holding_a_matching_row_is_never_skipped(values, lo, hi):
    f = FileStats((), len(values), 1, {}, {"x": (min(values), max(values))})
    if any(lo <= v <= hi for v in values):
        assert Query("q", (Predicate("x", ((lo, hi),)),)).matches(f)


def test_missing_statistics_mean_the_file_is_read():
    f = FileStats((), 1, 100, {"a": 10}, {})
    assert Query("q", (Predicate("x", ((1, 1),)),)).matches(f)
    assert f.scan_bytes(("a",)) == 10
    assert f.scan_bytes(("a", "unknown")) == 100
