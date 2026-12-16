# LakeSense

**A cost-based maintenance planner for Apache Iceberg tables on AWS.**

Iceberg tables need upkeep: small files pile up, and data ends up in an order that does not match
how it is queried. Managed compaction handles the first problem well. LakeSense asks a different
question:

> Given *these* queries and *this much* rewrite budget, which partitions are worth rewriting, in
> what order should their rows be sorted, and did the saving actually arrive?

It reads file statistics from Iceberg metadata and filters from your query history, prices each
possible rewrite in dollars, picks the best set that fits the budget, carries it out safely, and
compares the result with its own prediction.

> **Status: early (v0.1).** Planning and rewriting are tested locally on real Iceberg tables. It has
> **not yet been run against a live AWS account**. See [what is and isn't tested](#tested-and-not-tested).

## Results

A 14-day synthetic events table with 896 small files and four recurring queries. Each strategy gets
its own identical table and may rewrite at most half of it. The rewrites are really performed, and
the result is measured with Iceberg's own scan planning rather than LakeSense's model.

| Strategy | Query cost/day | Rewrite cost (once) | Net saving, 30 days | Partitions rewritten |
|---|---:|---:|---:|---:|
| do nothing | $4.30 | $0.00 | $0.00 | 0 |
| compact by file count | $4.42 | $0.02 | -$3.52 | 7 |
| sort by top filter | $1.27 | $0.05 | $91.10 | 7 |
| **lakesense** | **$0.94** | $0.04 | **$100.90** | 6 |

How to read this:

- **Most of the gain comes from sorting by the right column.** A person who knows the workload and
  sorts recent partitions by `customer_id` already gets about 90% of it.
- **LakeSense's extra 11% comes from restraint.** One day is queried mostly by time window and is
  already ordered by time. Sorting it by customer makes those queries slower, so LakeSense leaves it
  alone.
- **Compaction alone does not pay here.** Athena bills bytes, not files, and merging files weakens
  the time ordering. It helps latency, which this comparison gives no value (see
  `--usd-per-query-second`).
- **With a tight budget there is no difference.** At 25% of the table, LakeSense and the simple sort
  policy choose the same three partitions and tie at about $61.

The same pattern held for three random seeds at 25%, 50% and 100% budgets. It is one workload, and I
designed it, so treat it as evidence that the mechanism works rather than as a forecast for your
table. Dollar figures use list prices with each local byte counted as 256.

### Were the predictions right?

| Query | Files before | Files after | Bytes after | Predicted | Error |
|---|---:|---:|---:|---:|---:|
| customer_lookup | 320 | 5 | 2.30 MB | 2.22 MB | -3% |
| incident_window | 3 | 3 | 0.11 MB | 0.11 MB | 0% |
| country_dashboard | 192 | 15 | 0.81 MB | 0.95 MB | +18% |
| revenue_trend | 896 | 542 | 3.78 MB | 4.03 MB | +6% |

The 18% miss has a known cause: LakeSense assumes column sizes stay the same after a rewrite, but
larger files compress better.

Reproduce both tables with `lakesense bench` (about a minute).

## How it works

```mermaid
flowchart LR
    M[Iceberg metadata<br/>sizes, min/max, column bytes] --> P[Profile]
    Q[Query history<br/>Athena or JSONL] --> W[Filters and columns]
    P --> C[Candidate rewrites<br/>per partition]
    W --> C
    C --> K[Knapsack<br/>under a byte budget]
    K --> E[Rewrite and verify]
    K --> S[Athena / Spark SQL]
    E --> B[Measure against<br/>the prediction]
```

1. **Profile.** File sizes, column sizes and min/max values come from manifests. No data is read.
2. **Understand the workload.** `sqlglot` extracts AND-ed filters and the columns each query reads.
   A filter it does not fully understand is dropped, so savings are under-promised.
3. **Price the options.** For each partition it predicts the files that bin-packing, or sorting by
   each filtered column, would produce, then what every query would cost on them.
4. **Choose.** A multiple-choice knapsack picks at most one rewrite per partition. A second pass
   drops any action that no longer pays once the others are in place.
5. **Rewrite safely.** New files are read back and compared with the originals *before* the commit.
   Each partition is one atomic snapshot.

[docs/design.md](docs/design.md) has the cost model, its assumptions and the failure cases. Design
decisions are in [docs/adr](docs/adr).

## Try it

Python 3.10+. Nothing here needs an AWS account.

```bash
git clone https://github.com/Evander946/lakesense && cd lakesense
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
pytest

lakesense demo --warehouse warehouse                 # create a table full of small files
lakesense profile demo.events --warehouse warehouse
lakesense plan demo.events --warehouse warehouse \
    --workload examples/workload.jsonl \
    --budget-gb 7 --target-mb 128 --byte-scale 256   # --byte-scale is for the demo only
lakesense apply plan.json --warehouse warehouse      # dry run; add --yes to rewrite
```

### On your own tables

Configure a [PyIceberg catalog](https://py.iceberg.apache.org/configuration/) (for Glue, install
`.[aws]`), then use `--catalog <name>` in place of `--warehouse`. `profile` and `plan` only read
metadata. `lakesense sql plan.json` prints `OPTIMIZE` statements for Athena and
`rewrite_data_files` calls for Spark on Glue or EMR, for you to review and run.

`lakesense apply` loads one partition at a time into memory, so it suits small tables. Use the
generated Spark SQL for large ones.

## Tested and not tested

| | |
|---|---|
| Tested on real local Iceberg tables | Profiling, planning, rewriting, verification, stale plans, a concurrent writer, the full CLI |
| Tested with generated inputs | The knapsack against brute force, budget limits, file skipping, value ordering |
| Tested with a fake client only | Reading Athena query history |
| Checked as text, never executed | Generated Athena and Spark SQL |
| Not tested | A live Glue catalog, S3, tables larger than memory |

**Not supported yet:** tables with delete files, partition transforms such as `day(ts)`, evolved
partition specs, and multi-column or Z-order sorting. The first three are refused with a clear
message.

## Where this is going

See [docs/roadmap.md](docs/roadmap.md). Next up is a first run against Glue and Athena with a hard
spending cap, then learning the cost assumptions from measured results.

## How it is built

I develop this with an AI coding assistant, and commits it contributed to say so. All data is
synthetic, and nothing here comes from an employer or client.

MIT licensed.
