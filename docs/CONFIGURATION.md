# Configuration

| Setting | Where | Default | Effect |
|---|---|---|---|
| Scale | `dimscale generate/bench <scale>` | `tiny`, `S`, `M`, `L` | sales = 20 thousand, 1 million, 10 million, 100 million; customers = sales / 10 (min 500); products = sales / 1000 (200 to 50,000). An integer is also accepted |
| Threads | `--threads` | 2 | Engine parallelism (DuckDB threads, Spark `local[n]`) |
| Engine memory | `--memory-gb` (`bench`), `scripts/run_matrix.py --memory-gb` | 3 for `bench`, **2 for the matrix** | DuckDB `memory_limit`; Spark `spark.driver.memory`. Recorded in the result JSON. At 100M, 2 GB ran out of memory (DuckDB, Spark); 3 GB worked for DuckDB and stalled Spark |
| Container limit | `LIMITS` in `scripts/run_matrix.py` | 2 CPUs, 3,500 MB | Same for DuckDB and Spark; Postgres gets the same limit in its own container |
| Postgres tuning | `pg_up()` | `shared_buffers=1GB`, `work_mem=64MB`, `maintenance_work_mem=256MB`, `max_wal_size=4GB`, 2 parallel workers, `--shm-size=1g` | Default shared memory (64 MB) failed the first 10M run |
| Postgres DSN | env `DIMSCALE_PG_DSN` | `127.0.0.1:5434`, db `dim` | Used by tests and `bench postgres` |
| History span / batch | `SPAN`, `BATCH_DAYS` in `gen.py` | 6 years from 2019-01-01 / 30 days | Shape of the synthetic data (changing them changes every digest) |
| Docker data volume | named volume `dimscale-data` | | Data lives in a volume (ext4), not a Windows bind mount, which would distort I/O. The Docker disk can be moved with Docker Desktop's "Disk image location" |

Memory note for the host: the matrix runs one engine at a time; Docker/WSL is capped at 4 GB in `.wslconfig` on the development machine (11.4 GB RAM). Stop the containers when a run ends.
