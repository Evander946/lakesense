# 2. Verify before committing, not after

**Status:** accepted, December 2026

**Context.** A rewrite must never change data. Iceberg can roll back to an earlier snapshot, so one
option is to commit, check, and roll back on failure.

**Decision.** Stage the snapshot, read the new files back, compare fingerprints, and only then commit.

**Consequences.** Readers never see a bad rewrite, and no rollback can undo another writer's commit.
Each rewrite reads its output once more, which the cost model does not yet include. The fingerprint is
a sum of 64-bit row hashes: strong against accidents, not against a deliberate attacker.
