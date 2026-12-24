# Decisions and their reasons

**1. The dimension is a function of an event log.**
`customer_changes` (customer, effective time, attributes, ingest sequence) is the source of truth; `dim_customer` is derived from it. Consequence: a late-arriving change is just another event, the full rebuild and the incremental update are two ways to compute the same function, and the test suite can assert they are equal.

**2. The incremental step rebuilds the affected customers from the event log, not from the dimension.**
The dimension collapses events that change nothing. A back-dated change can turn such an event into a real one (SMB at t=100, SMB again at t=200, then a back-dated "Public" at t=150: the truth is SMB → Public → SMB). Rebuilding from the dimension alone yields SMB → Public and *loses the return*. `test_rebuilding_from_the_dimension_loses_a_return_to_a_previous_value` demonstrates it.

**3. Surrogate key = `customer_id * 2^32 + valid_from_s`.**
Deterministic and identical across engines (so results can be compared), and stable: adding a later version never renumbers earlier ones. A back-dated change that *splits* a version creates a new key for the later part, so facts of that customer are re-keyed (stage `facts: re-key + new sales`); facts of other customers are not touched.

**4. Half-open validity intervals `[valid_from, valid_to)`; the current row has `valid_to = 9999-12-31`.**
No instant belongs to two versions, so the point-in-time join cannot fan out. A sale exactly at `valid_from` belongs to the new version (tested).

**5. Unknown member (`customer_sk = -1`) for facts that arrive before the customer's first version.**
Dropping them would lose revenue; guessing the first version would invent history. Generated data has a small share (~0.7%) of such sales.

**6. Epoch seconds as BIGINT instead of timestamps.**
It removes time-zone and type-mapping differences between DuckDB, Spark and Postgres from the comparison, so what is measured is the engine, not the date library. A real model would use timestamps; that translation is mechanical and not benchmarked.

**7. Same SQL, different idioms only where the engines differ.**
The transformation SQL is written once (window functions, `IS DISTINCT FROM`, CTAS). Three things differ and are in `engines.py`: how to load, how to materialise, and how to **replace rows by key**: DELETE+INSERT in a transaction on DuckDB and Postgres; a rewrite of the whole table through a left anti join on Spark, because plain Parquet has no row-level DELETE (a table format such as Delta or Iceberg would remove that cost, and is not measured here).

**8. Same envelope for every engine: Linux container, 2 CPUs, 3.5 GB.**
That is what Docker gets on the development machine, and running all three in Linux containers removes the Windows/Linux difference (Spark does not run natively on Windows without `winutils`). The numbers answer "which engine on 2 cores and 3.5 GB", not "which engine is best".

**9. Same data bytes for every engine.** Generated once with DuckDB, stored as Parquet (and CSV for Postgres' COPY), read by all three.

**10. Postgres is given its normal tools**: indexes on the join/lookup columns, `ANALYZE`, a few memory settings (`shared_buffers=1GB`, `work_mem=64MB`) and `--shm-size=1g` (its default 64 MB made the first 10M run fail: parallel hash join needs shared memory). It is not given partitioning or columnar storage; that would be a different comparison.

**11. The 100M scale is DuckDB-only, with a different engine memory setting, and says so.**
At 100M the three engines did not all finish inside the 3.5 GB envelope: DuckDB ran out of memory in the invariant checks at 2 GB; Spark at 2 GB died rewriting the fact table incrementally; Spark at 3 GB stalled in garbage collection and was killed after 11 hours; Postgres was not run (no CSV generated, an estimated ~20 GB of database growth and hours of runtime). I re-ran DuckDB with `--memory-gb 3` (recorded as `memory_gb` in the result file and shown in the report header) and kept every failed run's log in `reports/logs/`. The alternative, quietly lowering the scale or reporting only what worked, would have hidden that "Spark could not finish an incremental rewrite of 100M rows in 3.5 GB" is itself a finding. **Consequence:** cross-engine equality is established only up to 10M, and the 100M numbers are one engine, one run.

**12. Cross-engine comparison is per scale.** `compare` takes the result files of one scale; passing files from different scales reports spurious differences (I did it once by mistake). The test and the documented command use one scale at a time.
