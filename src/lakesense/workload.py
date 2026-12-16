"""Turn query history into the predicates that matter for file skipping.

Rule of thumb throughout: if a filter is not fully understood, drop it. A dropped filter makes
LakeSense under-promise; a misread one would make it promise savings that never arrive.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

import sqlglot
from sqlglot import exp

from .model import Predicate, Query, encode


class UnsupportedQuery(ValueError):
    """The SQL is not a single-table SELECT on the table being profiled."""


def _literal(node: exp.Expression) -> Any:
    """Return the Python value of a literal, or None when it is not a plain literal."""
    if isinstance(node, exp.Literal):
        if node.is_string:
            return node.this
        return float(node.this) if any(c in node.this for c in ".eE") else int(node.this)
    if isinstance(node, exp.Neg):
        inner = _literal(node.this)
        return -inner if isinstance(inner, int | float) else None
    if isinstance(node, exp.Cast):
        inner = _literal(node.this)
        if not isinstance(inner, str):
            return None
        try:
            if node.to.this == exp.DataType.Type.DATE:
                return dt.date.fromisoformat(inner)
            if node.to.this in (exp.DataType.Type.TIMESTAMP, exp.DataType.Type.DATETIME):
                return dt.datetime.fromisoformat(inner)
        except ValueError:
            return None
    return None


_FLIP = {exp.GT: exp.LT, exp.LT: exp.GT, exp.GTE: exp.LTE, exp.LTE: exp.GTE, exp.EQ: exp.EQ}


def _predicate(node: exp.Expression) -> Predicate | None:
    if isinstance(node, exp.Between) and isinstance(node.this, exp.Column):
        lo, hi = _literal(node.args["low"]), _literal(node.args["high"])
        if lo is not None and hi is not None:
            return Predicate(node.this.name, ((encode(lo), encode(hi)),))
    elif isinstance(node, exp.In) and isinstance(node.this, exp.Column) and node.expressions:
        values = [_literal(e) for e in node.expressions]
        if all(v is not None for v in values):
            return Predicate(node.this.name, tuple((encode(v), encode(v)) for v in values))
    elif type(node) in _FLIP:
        kind, left, right = type(node), node.this, node.expression
        if isinstance(right, exp.Column):
            kind, left, right = _FLIP[kind], right, left
        value = _literal(right)
        if isinstance(left, exp.Column) and value is not None:
            v = encode(value)
            # Strict bounds are treated as inclusive: at worst one extra file looks relevant.
            lo = v if kind in (exp.EQ, exp.GT, exp.GTE) else None
            hi = v if kind in (exp.EQ, exp.LT, exp.LTE) else None
            return Predicate(left.name, ((lo, hi),))
    return None


def parse_query(sql: str, table: str, name: str = "", runs_per_day: float = 1.0) -> Query:
    """Extract AND-ed predicates and the projected columns from Athena SQL."""
    try:
        tree = sqlglot.parse_one(sql, read="athena")
    except sqlglot.errors.SqlglotError as e:
        raise UnsupportedQuery(f"cannot parse: {e}") from e
    tables = list(tree.find_all(exp.Table))
    if not isinstance(tree, exp.Select) or len(tables) != 1 or tree.find(exp.Subquery, exp.CTE):
        raise UnsupportedQuery("only single-table SELECT statements are supported")
    if tables[0].name.lower() != table.split(".")[-1].lower():
        raise UnsupportedQuery(f"query reads {tables[0].name}, not {table}")

    where = tree.args.get("where")
    conjuncts = []
    if where is not None:
        cond = where.this.unnest()
        conjuncts = list(cond.flatten()) if isinstance(cond, exp.And) else [cond]
    predicates = tuple(p for c in conjuncts if (p := _predicate(c.unnest())) is not None)

    # COUNT(*) is the one star that does not mean "read every column".
    stars = [s for s in tree.find_all(exp.Star) if not isinstance(s.parent, exp.Count)]
    columns = None
    if not stars:
        columns = tuple(sorted({c.name for c in tree.find_all(exp.Column)}))
    return Query(name or sql[:60], predicates, columns, runs_per_day, sql)


def load_jsonl(path: str | Path, table: str) -> tuple[list[Query], list[str]]:
    """Read {"name", "sql", "runs_per_day"} lines. Returns (queries, reasons for skips)."""
    queries, skipped = [], []
    for i, line in enumerate(Path(path).read_text().splitlines(), 1):
        if not line.strip():
            continue
        row = json.loads(line)
        try:
            queries.append(
                parse_query(row["sql"], table, row.get("name", ""), row.get("runs_per_day", 1.0))
            )
        except UnsupportedQuery as e:
            skipped.append(f"line {i}: {e}")
    return queries, skipped


def athena_history(client: Any, workgroup: str, since: dt.datetime) -> Iterator[str]:
    """Yield SQL of successful Athena queries since `since` (timezone-aware), newest first.

    `client` is a boto3 Athena client. Athena lists executions newest first, so paging stops at
    the first page that reaches past `since`.
    """
    token: dict[str, str] = {}
    while True:
        page = client.list_query_executions(WorkGroup=workgroup, MaxResults=50, **token)
        ids = page.get("QueryExecutionIds", [])
        reached_start = False
        if ids:
            got = client.batch_get_query_execution(QueryExecutionIds=ids)["QueryExecutions"]
            for q in got:
                if q["Status"]["SubmissionDateTime"] < since:
                    reached_start = True
                elif q["Status"]["State"] == "SUCCEEDED" and q.get("StatementType") == "DML":
                    yield q["Query"]
        if reached_start or "NextToken" not in page:
            return
        token = {"NextToken": page["NextToken"]}


def summarise_history(sqls: Iterable[str], table: str, days: float) -> tuple[list[Query], int]:
    """Group identical statements into recurring queries. Returns (queries, skipped count)."""
    counts: dict[str, int] = {}
    for sql in sqls:
        key = " ".join(sql.split())
        counts[key] = counts.get(key, 0) + 1
    queries, skipped = [], 0
    for sql, n in counts.items():
        try:
            queries.append(parse_query(sql, table, runs_per_day=n / days))
        except UnsupportedQuery:
            skipped += n
    return queries, skipped
