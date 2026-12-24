# Questions a data team would ask

**Which engine should we use?** This repository does not answer that. It shows how three engines behave on one schema in one small envelope: At 1M and 10M, where all three ran, DuckDB was fastest on nearly every stage (Postgres matched or beat it only on the 1,000-customer history lookup, 0.01 s vs 0.02 s at 10M), and at 100M, where only DuckDB completed, Spark was faster on one query (Q3); Spark in local mode pays a fixed overhead and gains nothing from an incremental update on plain Parquet; Postgres is slowest on the big join but is the only one that is a database you can also serve queries from. With real skew, a cluster, or a table format, the ranking can change.

**Is the incremental update worth it?** Measured: on DuckDB and Postgres yes (dimension 12x and 3.9x faster than rebuilding at 10M; 2.2x at 100M on DuckDB); on Spark with Parquet no (9.5 s vs 9.1 s), because replacing rows means rewriting the table.

**How do we know the incremental result is right?** It must equal a full rebuild from the event log (hand-made cases, random property tests and every benchmark run), and 8 invariants run on every engine; each invariant has a test that corrupts the model and requires it to notice.

**How do you handle late-arriving data?** A late change splits a version; facts of *that* customer are re-keyed (stage "facts: re-key + new sales"); other customers' facts are untouched. Duplicate events and no-ops are collapsed.

**What happens to facts that predate a customer's first version?** They point to an unknown member (`-1`) instead of being dropped or guessed (about 0.7% of the generated sales).

**What did not work?** At 100M: DuckDB ran out of memory at 2 GB in the invariant checks; Spark ran out of memory at 2 GB rewriting facts incrementally and stalled at 3 GB; Postgres was not run. Logs are in `reports/logs/`.

**Can I trust the 100M numbers?** One engine, one run, a shared machine, and a different memory setting from the other scales. Use them as "this fits in 3 GB on DuckDB", not as a benchmark.

**Cost?** $0 locally; on a cloud warehouse the cost model is different (bytes scanned or cluster-hours) and is not measured here.
