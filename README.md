# modelado-dimensional-escala

**A slowly-changing customer dimension (SCD Type 2) and a fact table with point-in-time joins, built once in portable SQL and run on DuckDB, Spark and Postgres at 20 thousand, 1 million, 10 million and 100 million sales** — with every engine held to the same Linux container (2 CPUs, 3.5 GB), the same bytes of input, and a correctness check that compares all engines' results, not only their speed.

> Spanish summary: [README.es.md](README.es.md). All numbers: [reports/benchmark.md](reports/benchmark.md). Decisions: [docs/DECISIONS.md](docs/DECISIONS.md).

## The problem

Customers change segment, city and plan over time. A sale must be reported under **what was true when it happened** ("as-was"), and also under what is true today ("as-is"). That is a Type 2 dimension: one row per version of a customer, with a validity interval, and facts that point at the *version* in force at the sale time. Three things make it hard in practice:

* **Late-arriving changes.** A change effective last March can arrive today. It splits an existing version, so the *facts* of that customer must be re-keyed.
* **Duplicates and no-ops.** The event feed repeats events and sends "changes" that change nothing.
* **Scale.** The point-in-time join is the expensive part, and engines differ by an order of magnitude on it.

## Design in four lines

1. `customer_changes` (an event log) is the source of truth; `dim_customer` is a *function* of it. So a full rebuild and an incremental update are two ways to compute the same thing, and a test can demand they are equal.
2. The incremental step rebuilds the *affected customers from the event log*, not from the dimension (rebuilding from the dimension alone loses "SMB → Public → SMB"; there is a test that shows it).
3. Surrogate key = `customer_id * 2^32 + valid_from_s`: deterministic, identical on every engine, and stable when later versions are added.
4. Intervals are half-open `[valid_from, valid_to)`, so the point-in-time join cannot fan out; sales before a customer's first version point to an *unknown member* (`-1`) instead of being dropped.

## What was measured

Same SQL, same Parquet/CSV bytes, same container limits (`scripts/run_matrix.py`). One run per cell; queries are one cold run plus the median of three warm runs. Full tables: [reports/benchmark.md](reports/benchmark.md).

**Correctness first.** On the three scales where all engines ran (tiny, 1M, 10M), `python -m dimscale compare` reports that DuckDB, Spark and Postgres agree on every digest and query result, that incremental == full rebuild, and that all 8 invariants hold (no gap or overlap in validity, one current row per customer, fact grain, point-in-time correctness, unknown member only before the first version, ...).

**10 million sales** (1M customers, engine memory 2 GB):

| stage | DuckDB | Spark | Postgres |
|---|---:|---:|---:|
| build SCD2 dimension (full) | 1.80 s | 12.6 s | 27.6 s |
| build facts (point-in-time join) | 2.66 s | 14.6 s | 134 s |
| dimension: apply the batch (incremental) | 0.16 s | 9.46 s | 8.40 s |
| dimension: full rebuild instead | 1.94 s | 9.14 s | 32.4 s |
| facts: re-key + new sales | 0.51 s | 16.0 s | 46.4 s |
| Q1 revenue as-was (warm) | 0.65 s | 10.8 s | 17.1 s |
| Q3 top 100 customers (warm) | 0.64 s | 6.98 s | 11.6 s |
| peak memory | 797 MB | 2,551 MB | 2,503 MB |

Two things worth reading in that table. **On Spark the incremental update is no faster than a full rebuild** (9.46 s vs 9.14 s): plain Parquet has no row-level `DELETE`, so replacing rows means rewriting the table; a table format (Delta, Iceberg) would change that and was not measured. On DuckDB and Postgres the incremental step wins (12× and 3.9× on the dimension).

**100 million sales** (10M customers) — **only DuckDB completed; this is the result with the most caveats, read all of it:**

| stage | DuckDB (engine memory 3 GB) |
|---|---:|
| load sources | 55 s |
| dimension (full) / facts (full) | 27.9 s / 142 s |
| dimension incremental / full rebuild instead | 10.0 s / 21.7 s |
| facts: re-key + new sales | 76 s |
| Q1 / Q2 / Q3 / Q4 (warm) | 7.5 s / 75.7 s / 341 s / 0.08 s |
| peak memory | 3,031 MB |

Incremental == full rebuild: **true**; all 8 invariants: **0 violations**. What did not complete, with the evidence kept in [reports/logs/](reports/logs):

* **DuckDB at the default 2 GB** built everything and ran the queries, then ran **out of memory in the invariant checks** (`L-duckdb-OOM-at-2GB-invariants.log`). I re-ran it with a 3 GB engine setting inside the same 3.5 GB container; that setting is recorded in the result file (`memory_gb: 3`) and in the report header. So the 100M DuckDB run **does not have the same engine setting as the other scales**.
* **Spark at 2 GB** loaded, built the dimension and facts (169 s, 750 s), ran the four queries (warm: Q1 313 s, Q2 303 s, **Q3 125 s**, Q4 1.9 s), applied the batch to the dimension (81 s) and then died with `SparkOutOfMemoryError` rewriting the fact table incrementally (`L-spark-OOM-at-2GB-incremental.log`). Those timings come from the log: no result file was written, so **Spark's 100M results were never checked against DuckDB's** and cross-engine equality at 100M is **not established**.
* **Spark at 3 GB** made it worse: a 3 GB JVM heap inside a 3.5 GB container left no headroom, it spent its time in garbage collection (under 10% CPU), and I killed it after 11 hours having finished only the load and the dimension (`L-spark-3GB-stalled-killed.log`).
* **Postgres at 100M was not run.** The 100M data set was generated as Parquet only (no CSV for `COPY`), and I decided not to generate ~3 GB of CSV and let a 100M-row database grow by an estimated ~20 GB for what the Spark attempt suggested would be hours. That is a scoping choice, not a result.
* **Spark was faster than DuckDB on Q3 at 100M** (125 s vs 341 s warm), the opposite of every smaller scale. I did not investigate; with one run each, on a machine that was also doing other work, and a DuckDB warm run *slower* than its cold run (276 s cold), I would not claim a ranking from it.

## What this does NOT prove

* **Not "which engine is best".** It is "which engine on 2 cores and 3.5 GB, with this schema". Spark in local mode on one machine is its least favourable setting; Postgres was given indexes and a few memory settings but no partitioning or columnar storage.
* **One run per cell, no confidence intervals**, on a laptop shared with other work. At 100M a single query varied 10× between the 2 GB and 3 GB DuckDB runs (Q1 warm 74 s vs 7.5 s), which is more than any engine difference at that scale. Use the 1M and 10M tables for comparisons; treat 100M as "DuckDB can do this in 3 GB, Spark could not finish in 2".
* **Synthetic data**, six years of history, five segments, a uniform-ish customer distribution; real skew (a few giant customers) changes join cost.
* **Epoch seconds instead of timestamps** (to remove time-zone/type differences between engines). A real model uses timestamps; the translation is mechanical and not measured.
* **No table format** (Delta/Iceberg) and no distributed Spark.
* Cross-engine equality is established at tiny, 1M and 10M only.

## Run it

```bash
python -m unittest discover -s tests          # 22 tests (property tests + the 8 invariants + corrupt-the-model tests); the cross-engine test skips unless Spark and Postgres are available
python -m dimscale generate S --data data     # deterministic data, Parquet + CSV (CSV not written for L)
python -m dimscale bench duckdb S --data data # one engine, one scale
python -m dimscale compare reports/results/S-*.json   # compare engines on ONE scale
python scripts/run_matrix.py S M              # all three engines in Docker with the same limits
python scripts/run_matrix.py L --engines duckdb --memory-gb 3
python -m dimscale report reports/results/*.json --out reports/benchmark.md
```

Python 3.12; `requirements.txt`: DuckDB 2.0.1, PySpark 4.0.0 (needs Java 17), psycopg 3.3.9, psutil. Docker is needed only for the matrix.

## Layout

```
dimscale/gen.py        deterministic data generator (DuckDB), Parquet + CSV
dimscale/pipeline.py   the portable SQL: SCD2 build, incremental update, facts, queries, the 8 invariants
dimscale/engines.py    DuckDB, Spark, Postgres adapters (load / materialise / replace-by-key)
dimscale/bench.py      timed stages, peak memory, digests
scripts/run_matrix.py  the same Docker envelope for every engine
reports/               benchmark.md, results/*.json, logs/ (the runs that did not complete)
docs/                  DECISIONS, CONFIGURATION, enterprise-qa, risk-matrix
```

Part of a portfolio of data-engineering projects: [lakehouse-chile](https://github.com/crisvd/lakehouse-chile), [orquestacion-datos](https://github.com/crisvd/orquestacion-datos), [calidad-datos-contratos](https://github.com/crisvd/calidad-datos-contratos), [rag-ingesta-incremental](https://github.com/crisvd/rag-ingesta-incremental).
