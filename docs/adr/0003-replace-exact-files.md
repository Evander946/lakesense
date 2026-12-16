# 3. Replace exact files, using PyIceberg internals

**Status:** accepted, December 2026. Revisit when PyIceberg offers a public rewrite API.

**Context.** PyIceberg's public `overwrite(filter)` deletes whatever matches the filter and creates
separate delete and append snapshots. It also splits output by uncompressed memory size, so files come
out several times smaller than the target.

**Decision.** Build one overwrite snapshot that names the input files. Write the output with the
private `_dataframe_to_data_files`, and read the staged result with the private `Transaction._scan`.

**Consequences.** One atomic snapshot per partition, and files of the planned size. Private functions
can change without notice, so PyIceberg is pinned to 0.12.x and the tests cover this path on real
tables.
