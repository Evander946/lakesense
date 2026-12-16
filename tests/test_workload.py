import datetime as dt

import pytest

from lakesense.model import encode
from lakesense.workload import UnsupportedQuery, athena_history, parse_query, summarise_history


def ranges(sql):
    return {p.column: p.ranges for p in parse_query(sql, "db.t").predicates}


def test_extracts_every_supported_filter():
    got = ranges(
        "SELECT a FROM db.t WHERE a = 5 AND b BETWEEN 1 AND 9 AND c IN ('x', 'y') "
        "AND d >= DATE '2026-01-02' AND 7 > e AND f = -3"
    )
    day = encode(dt.date(2026, 1, 2))
    assert got == {
        "a": ((5, 5),),
        "b": ((1, 9),),
        "c": ((encode("x"),) * 2, (encode("y"),) * 2),
        "d": ((day, None),),
        "e": ((None, 7),),
        "f": ((-3, -3),),
    }


@pytest.mark.parametrize(
    "where",
    ["a = 1 OR b = 2", "NOT a = 1", "lower(a) = 'x'", "a = b", "a <> 1", "a NOT IN (1, 2)",
     "a NOT BETWEEN 1 AND 2", "a = current_date"],
)  # fmt: skip
def test_filters_it_cannot_use_are_dropped_not_guessed(where):
    assert ranges(f"SELECT a FROM t WHERE {where}") == {}


def test_or_branch_does_not_hide_its_neighbours():
    assert set(ranges("SELECT a FROM t WHERE (a = 1 OR b = 2) AND c = 3")) == {"c"}


def test_projection():
    assert parse_query("SELECT * FROM t", "t").columns is None
    assert parse_query("SELECT count(*) FROM t WHERE a = 1", "t").columns == ("a",)
    assert parse_query("SELECT sum(b) FROM t GROUP BY a", "t").columns == ("a", "b")


@pytest.mark.parametrize(
    "sql",
    ["SELECT 1 FROM t JOIN u ON t.a = u.a", "SELECT a FROM other", "DELETE FROM t", "SELECT FROM (",
     "WITH x AS (SELECT a FROM t) SELECT a FROM x", "SELECT a FROM t UNION SELECT a FROM t"],
)  # fmt: skip
def test_unsupported_queries_are_refused(sql):
    with pytest.raises(UnsupportedQuery):
        parse_query(sql, "t")


class FakeAthena:
    """Two pages, newest first, as the real API returns them."""

    def __init__(self, now):
        self.now, self.pages_read = now, 0

    def list_query_executions(self, WorkGroup, MaxResults, NextToken="0"):
        self.pages_read += 1
        n = int(NextToken)
        return {"QueryExecutionIds": [f"{n}-{i}" for i in range(3)], "NextToken": str(n + 1)}

    def batch_get_query_execution(self, QueryExecutionIds):
        out = []
        for q in QueryExecutionIds:
            page, i = map(int, q.split("-"))
            out.append(
                {
                    "Query": f"SELECT a FROM t WHERE a = {i}",
                    "StatementType": "DML",
                    "Status": {
                        "State": "FAILED" if i == 2 else "SUCCEEDED",
                        "SubmissionDateTime": self.now - dt.timedelta(days=page),
                    },
                }
            )
        return {"QueryExecutions": out}


def test_athena_history_stops_at_the_window_and_skips_failures():
    now = dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc)
    client = FakeAthena(now)
    sqls = list(athena_history(client, "primary", now - dt.timedelta(days=1, hours=1)))
    assert client.pages_read == 3  # days 0 and 1 are inside the window, day 2 ends it
    assert len(sqls) == 4
    queries, skipped = summarise_history([*sqls, "SELECT b FROM other"], "t", days=2)
    assert skipped == 1
    assert sorted(q.runs_per_day for q in queries) == [1.0, 1.0]
