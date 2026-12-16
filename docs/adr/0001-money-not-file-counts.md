# 1. Score rewrites in money, not file counts

**Status:** accepted, December 2026

**Context.** Common maintenance rules use thresholds on file count or size. They are simple, but they
treat a partition nobody reads the same as one read 300 times a day.

**Decision.** Express the benefit and the cost of every action in dollars over a fixed horizon.

**Consequences.** Different actions become comparable and "do nothing" is a real option. The price is
a set of assumptions about throughput and file overhead. They are listed in one place (`Pricing`), and
the benchmark reports prediction error so that bad assumptions show.
