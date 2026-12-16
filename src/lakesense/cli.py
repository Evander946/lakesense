"""Command line: demo, profile, plan, sql, apply, bench."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from pyiceberg.catalog import Catalog, load_catalog

from . import bench, simulate
from .collect import UnsupportedTable, profile_table
from .cost import GB, Pricing
from .execute import VerificationError, apply_local, athena_sql, spark_sql
from .model import PartitionKey
from .planner import Plan, make_plan
from .workload import load_jsonl


def _catalog(args: argparse.Namespace) -> Catalog:
    if args.warehouse:
        return simulate.local_catalog(args.warehouse)
    return load_catalog(args.catalog)


def _name(key: PartitionKey) -> str:
    return ", ".join(f"{c}={v}" for c, v in key) or "(whole table)"


def _size(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def _show_plan(plan: Plan) -> None:
    print(
        f"{plan.table}: rewrite {_size(plan.rewrite_bytes)} of a {_size(plan.budget_bytes)} budget"
    )
    for a in plan.actions:
        how = f"sort by {a.sort_column}" if a.sort_column else "binpack"
        print(
            f"  {_name(a.partition):<26} {how:<22} {a.input_files:>4} -> {a.output_files:<4} "
            f"files  cost ${a.cost_usd:.2f}  saves ${a.saving_usd:.2f}"
        )
    if not plan.actions:
        print("  nothing is worth rewriting")
    print(
        f"query cost/day ${plan.daily_cost_before:.2f} -> ${plan.daily_cost_after:.2f} "
        f"(predicted); net over {plan.horizon_days:g} days ${plan.net_usd:.2f}"
    )


def cmd_demo(args: argparse.Namespace) -> None:
    table = simulate.make_table(simulate.local_catalog(args.warehouse), args.days, args.batches)
    print(f"created {simulate.TABLE} with {len(profile_table(table).files)} files")


def cmd_profile(args: argparse.Namespace) -> None:
    p = profile_table(_catalog(args).load_table(args.table))
    print(f"{p.name}: {len(p.files)} files, {_size(p.bytes)}, {p.delete_files} delete files")
    for key, files in sorted(p.by_partition().items(), key=lambda kv: str(kv[0])):
        size = sum(f.bytes for f in files)
        print(
            f"  {_name(key):<26} {len(files):>5} files  {_size(size):>9}  "
            f"avg {_size(size / len(files))}"
        )


def cmd_plan(args: argparse.Namespace) -> None:
    profile = profile_table(_catalog(args).load_table(args.table))
    queries, skipped = load_jsonl(args.workload, args.table)
    for s in skipped:
        print(f"skipped {s}", file=sys.stderr)
    if not queries:
        raise ValueError("no usable queries in the workload file")
    plan = make_plan(
        profile,
        queries,
        pricing=Pricing(byte_scale=args.byte_scale, usd_per_query_second=args.usd_per_query_second),
        horizon_days=args.horizon_days,
        budget_bytes=None if args.budget_gb is None else int(args.budget_gb * GB / args.byte_scale),
        target_file_bytes=int(args.target_mb * 1024**2 / args.byte_scale),
    )
    _show_plan(plan)
    Path(args.out).write_text(plan.to_json())
    print(f"saved to {args.out}")


def cmd_sql(args: argparse.Namespace) -> None:
    plan = Plan.from_json(Path(args.plan).read_text())
    for a in plan.actions:
        if a.kind == "binpack":
            print(f"-- Athena\n{athena_sql(plan.table, a)};")
        else:
            print(
                f"-- Spark on Glue or EMR\n"
                f"{spark_sql(args.spark_catalog, plan.table, a, plan.target_file_bytes)};"
            )


def cmd_apply(args: argparse.Namespace) -> None:
    plan = Plan.from_json(Path(args.plan).read_text())
    _show_plan(plan)
    if not args.yes:
        print("dry run; add --yes to rewrite")
        return
    for o in apply_local(_catalog(args).load_table(plan.table), plan):
        detail = "files changed since planning; plan again"
        if o.status == "rewritten":
            detail = f"{o.files_before} -> {o.files_after} files"
        elif o.status == "conflict":
            detail = "another writer committed first; plan again"
        print(f"  {_name(o.action.partition):<26} {o.status}: {detail}")


def cmd_bench(args: argparse.Namespace) -> None:
    results = bench.run(budget_share=args.budget_share, seed=args.seed)
    print(bench.report(results))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="lakesense", description=__doc__)
    sub = parser.add_subparsers(required=True)

    def add(name: str, func: object, about: str, catalog: bool = False) -> argparse.ArgumentParser:
        p = sub.add_parser(name, help=about)
        p.set_defaults(func=func)
        if catalog:
            p.add_argument("--catalog", default="default", help="catalog name in .pyiceberg.yaml")
            p.add_argument("--warehouse", help="use a local demo warehouse instead of a catalog")
        return p

    p = add("demo", cmd_demo, "create a synthetic table with small files")
    p.add_argument("--warehouse", default="warehouse")
    p.add_argument("--days", type=int, default=14)
    p.add_argument("--batches", type=int, default=64)

    p = add("profile", cmd_profile, "show file layout per partition", catalog=True)
    p.add_argument("table")

    p = add("plan", cmd_plan, "choose rewrites worth their cost", catalog=True)
    p.add_argument("table")
    p.add_argument("--workload", required=True, help="JSONL with sql and runs_per_day")
    p.add_argument("--budget-gb", type=float, help="most data to rewrite (default: no limit)")
    p.add_argument("--target-mb", type=float, default=512)
    p.add_argument("--horizon-days", type=float, default=30)
    p.add_argument("--usd-per-query-second", type=float, default=0.0)
    p.add_argument("--byte-scale", type=float, default=1.0, help="simulation only")
    p.add_argument("--out", default="plan.json")

    p = add("sql", cmd_sql, "print Athena and Spark statements for a plan")
    p.add_argument("plan")
    p.add_argument("--spark-catalog", default="glue_catalog")

    p = add("apply", cmd_apply, "rewrite with PyIceberg in this process", catalog=True)
    p.add_argument("plan")
    p.add_argument("--yes", action="store_true")

    p = add("bench", cmd_bench, "compare against fixed policies on real rewrites")
    p.add_argument("--budget-share", type=float, default=0.5)
    p.add_argument("--seed", type=int, default=7)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        args.func(args)
    except (ValueError, UnsupportedTable, VerificationError, FileNotFoundError) as e:
        print(f"lakesense: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
