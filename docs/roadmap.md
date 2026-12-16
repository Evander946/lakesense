# Roadmap

Ordered by how much each item would change the quality of the plans.

## 1. First run on AWS
- Run `profile`, `plan` and the generated SQL against Glue and Athena on a small table
- Refuse to start if the estimated cost is above a hard cap
- Compare predicted bytes with what Athena reports as scanned

## 2. Workloads that move
- Recognise relative filters ("last 5 days") and model how a partition cools as it ages
- Plan for partitions that do not exist yet, by recommending a table sort order

## 3. Learn from results
- Store prediction and outcome for each action
- Fit sort throughput, per-file overhead and compression change from that history
- Report confidence, and hold back when past predictions were poor

## 4. Better layouts
- Multi-column and Z-order sorting
- Distinct-value sketches (Puffin) in place of the even-spread assumption
- Recommend partition spec changes

## 5. Wider table support
- Merge-on-read tables: include the cost of applying delete files
- Partition transforms (`day`, `bucket`, `truncate`) and evolved specs
- Stream rewrites so that a partition need not fit in memory

## 6. Running unattended
- Scheduled planning on Step Functions with an approval step
- Metrics and an audit trail of every rewrite
