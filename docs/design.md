# Design

## The problem

Rewriting a partition costs money now and saves money on later queries. Whether it pays depends on
how often the partition is queried, which columns the filters use, and how the data is laid out
today. Rules such as "compact when there are more than 100 small files" see only the last of these.

## Cost model

For one run of a query:

```
bytes  = sum of the projected columns' sizes over files whose min/max can match every filter
cost   = max(bytes, 10 MB) x Athena price per TB
       + files x (S3 requests per file x request price + open time per file x value of a second)
```

A bin-pack is priced as an Athena `OPTIMIZE`, which is billed on data scanned. A sort needs Spark and
is priced in Glue DPU-hours.

| Input | Default | Source |
|---|---|---|
| Athena scan | $5 per TB, 10 MB minimum | [Athena pricing](https://aws.amazon.com/athena/pricing/); varies by region |
| Glue | $0.44 per DPU-hour | [Glue pricing](https://aws.amazon.com/glue/pricing/); varies by region |
| S3 GET | $0.0004 per 1,000 | S3 Standard list price; check your region |
| Requests per file | 3 | **Assumption** |
| Open time per file | 20 ms | **Assumption** |
| Sort throughput | 40 GB per DPU-hour | **Assumption** |
| Value of a second | $0 | Your choice |

The three assumptions are guesses until they are calibrated against a real account. Sort throughput
matters most, because it sets the price of every sort.

## Predicting a layout

**Bin-pack.** Neighbouring files are joined into `ceil(total / target)` outputs. Bounds widen to cover
their inputs.

**Sort by X.** Each file says only "n rows between a and b". Assuming rows are spread evenly in that
range gives an estimated distribution for the partition, which is cut into equal row counts to get
each output's range of X. Every other column is assumed to lose its clustering.

Where this goes wrong:

- **Skew.** Cut points are off when values bunch up. For a lookup of one value this rarely changes how
  many files match. For range filters it can.
- **Correlated columns.** Sorting by `order_id` usually keeps `order_time` in order too. The model
  does not know that and undervalues such sorts.
- **Compression.** Column sizes are assumed to add up. In the benchmark, merging small files shrank the
  columns read by the dashboard query by about 15%.

All three are visible as prediction error in `lakesense bench`.

## Choosing actions

This is a multiple-choice knapsack: at most one action per partition, with bytes rewritten as weight
and net saving as value. If every partition's best action fits the budget, they are all taken.
Otherwise dynamic programming runs over the budget divided into 2,000 slots. Weights are rounded up,
so a plan may end slightly under budget but never over it.

Savings are scored one partition at a time, but they do not simply add up: once a query falls below
Athena's 10 MB minimum, further savings are worth nothing. A final pass rebuilds the combined layout
and drops actions that no longer pay. This is a heuristic. It cannot add back an action that the
knapsack rejected.

## Rewriting safely

For each partition:

1. List current files and compare their digest with the plan. If they differ, report `stale`.
2. Read the rows and take a fingerprint: row count plus the sum of all row hashes.
3. Write new files and stage one snapshot that removes exactly the files read and adds the new ones.
4. Read the staged files back and compare fingerprints. If they differ, stop without committing.
5. Commit. If another writer changed the partition meanwhile, report `conflict`.

Step 4 earned its place during development. PyIceberg numbers output files from zero on every call,
so writing several files with one shared UUID made each overwrite the last. The check stopped the
commit, and a test now covers rewrites with several output files.

A failed or refused rewrite leaves unreferenced files in storage. Iceberg's orphan-file cleanup
removes them.

## Known limits

- **The workload is assumed to stay the same** over the horizon. Queries for "the last 5 days" move on
  each day, so the saving on any one partition is overstated. Fixing this is the top roadmap item.
- `apply` holds one partition in memory.
- Old files stay in S3 until snapshots expire, and that storage is not priced.
