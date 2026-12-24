"""Three engines behind one small interface. The pipeline SQL is shared; only what genuinely differs is here:
how to load, how to materialise a table, and how to REPLACE rows by key (the idiom that differs most:
DELETE+INSERT in a transactional engine, anti-join rewrite in Spark without a table format)."""
from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

PG_DSN = os.environ.get("DIMSCALE_PG_DSN", "host=127.0.0.1 port=5434 dbname=dim user=postgres password=dimscale_dev connect_timeout=3")

DDL = {
    "customer_changes": "customer_id BIGINT, effective_s BIGINT, segment TEXT, city TEXT, plan_tier TEXT, ingest_seq INTEGER",
    "sales": "sale_id BIGINT, customer_id BIGINT, product_id BIGINT, sale_s BIGINT, qty INTEGER",
    "products": "product_id BIGINT, category TEXT, unit_price_cents BIGINT",
    "batch_changes": "customer_id BIGINT, effective_s BIGINT, segment TEXT, city TEXT, plan_tier TEXT, ingest_seq INTEGER",
    "batch_sales": "sale_id BIGINT, customer_id BIGINT, product_id BIGINT, sale_s BIGINT, qty INTEGER",
}
INITIAL = ["customer_changes", "sales", "products"]
BATCH = ["batch_changes", "batch_sales"]


class Engine:
    name = "?"

    def __init__(self, data_dir: str | Path, work_dir: str | Path, threads: int = 2, memory_gb: int = 3):
        self.data = Path(data_dir)
        self.work = Path(work_dir)
        self.threads = threads
        self.memory_gb = memory_gb

    # -- interface -------------------------------------------------------------------------------
    def load(self, tables: list[str]) -> None: raise NotImplementedError
    def run(self, sql: str) -> None: raise NotImplementedError
    def rows(self, sql: str) -> list[tuple]: raise NotImplementedError
    def ctas(self, name: str, select: str) -> None: raise NotImplementedError
    def replace_by_key(self, table: str, key: str, part: str) -> None: raise NotImplementedError
    def append(self, table: str, select: str) -> None:
        self.run(f"INSERT INTO {table} {select}")
    def drop(self, name: str) -> None:
        self.run(f"DROP TABLE IF EXISTS {name}")
    def analyze(self) -> None: pass
    def close(self) -> None: pass

    def scalar(self, sql: str):
        r = self.rows(sql)
        return r[0][0]


def _norm(v):
    from decimal import Decimal
    if isinstance(v, Decimal):
        return int(v) if v == v.to_integral_value() else float(v)
    return v


class DuckDBEngine(Engine):
    name = "duckdb"

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        import duckdb
        self.work.mkdir(parents=True, exist_ok=True)
        path = self.work / "duck.db"
        for p in (path, Path(str(path) + ".wal")):
            if p.exists():
                p.unlink()
        self.con = duckdb.connect(str(path))
        self.con.execute(f"PRAGMA threads={self.threads}")
        self.con.execute(f"PRAGMA memory_limit='{self.memory_gb}GB'")
        self.con.execute(f"PRAGMA temp_directory='{(self.work / 'tmp').as_posix()}'")

    def load(self, tables):
        for t in tables:
            self.con.execute(f"CREATE OR REPLACE TABLE {t} AS SELECT * FROM read_parquet('{(self.data / (t + '.parquet')).as_posix()}')")

    def run(self, sql): self.con.execute(sql)
    def rows(self, sql): return [tuple(_norm(v) for v in r) for r in self.con.execute(sql).fetchall()]
    def ctas(self, name, select):
        self.con.execute(f"CREATE OR REPLACE TABLE {name} AS {select}")

    def replace_by_key(self, table, key, part):
        self.con.execute("BEGIN")
        self.con.execute(f"DELETE FROM {table} WHERE {key} IN (SELECT {key} FROM {part})")
        self.con.execute(f"INSERT INTO {table} SELECT * FROM {part}")
        self.con.execute("COMMIT")

    def close(self):
        self.con.close()


class PostgresEngine(Engine):
    name = "postgres"

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        import psycopg
        self.con = psycopg.connect(PG_DSN, autocommit=True)

    def load(self, tables):
        for t in tables:
            self.con.execute(f"DROP TABLE IF EXISTS {t}")
            self.con.execute(f"CREATE TABLE {t} ({DDL[t]})")
            with self.con.cursor() as cur, cur.copy(f"COPY {t} FROM STDIN (FORMAT csv)") as cp:
                with open(self.data / (t + ".csv"), "rb") as fh:
                    while chunk := fh.read(1 << 20):
                        cp.write(chunk)
        self.analyze()

    def run(self, sql): self.con.execute(sql)
    def rows(self, sql):
        return [tuple(_norm(v) for v in r) for r in self.con.execute(sql).fetchall()]

    def ctas(self, name, select):
        self.con.execute(f"DROP TABLE IF EXISTS {name}")
        self.con.execute(f"CREATE TABLE {name} AS {select}")
        self.con.execute(f"ANALYZE {name}")
        if name.startswith("dim_customer"):
            self.con.execute(f"CREATE INDEX ON {name} (customer_id)")
            self.con.execute(f"CREATE INDEX ON {name} (customer_sk)")
        if name.startswith("fct_sales"):
            self.con.execute(f"CREATE INDEX ON {name} (customer_id)")
            self.con.execute(f"CREATE INDEX ON {name} (sale_id)")

    def replace_by_key(self, table, key, part):
        with self.con.transaction():
            self.con.execute(f"DELETE FROM {table} WHERE {key} IN (SELECT {key} FROM {part})")
            self.con.execute(f"INSERT INTO {table} SELECT * FROM {part}")
        self.con.execute(f"ANALYZE {table}")

    def append(self, table, select):
        super().append(table, select)

    def analyze(self):
        self.con.execute("ANALYZE")

    def close(self):
        self.con.close()


class SparkEngine(Engine):
    name = "spark"

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        from pyspark.sql import SparkSession
        wh = self.work / "spark-warehouse"
        if wh.exists():
            shutil.rmtree(wh, ignore_errors=True)
        self.work.mkdir(parents=True, exist_ok=True)
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        b = (SparkSession.builder.master(f"local[{self.threads}]").appName("dimscale")
             .config("spark.driver.memory", f"{self.memory_gb}g")
             .config("spark.sql.shuffle.partitions", str(max(8, self.threads * 4)))
             .config("spark.sql.warehouse.dir", wh.as_posix())
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false")
             .config("spark.local.dir", (self.work / "spark-tmp").as_posix())
             .config("spark.sql.ansi.enabled", "false"))
        self.spark = b.getOrCreate()
        self.spark.sparkContext.setLogLevel("ERROR")

    def load(self, tables):
        for t in tables:
            self.spark.sql(f"DROP TABLE IF EXISTS {t}")
            df = self.spark.read.parquet((self.data / (t + ".parquet")).as_posix())
            df.write.format("parquet").saveAsTable(t)

    def run(self, sql): self.spark.sql(sql)
    def rows(self, sql): return [tuple(_norm(v) for v in r) for r in self.spark.sql(sql).collect()]

    def ctas(self, name, select):
        self.spark.sql(f"DROP TABLE IF EXISTS {name}")
        self.spark.sql(f"CREATE TABLE {name} USING parquet AS {select}")

    def append(self, table, select):
        self.spark.sql(f"INSERT INTO {table} {select}")

    def replace_by_key(self, table, key, part):
        # No row-level UPDATE/DELETE on plain Parquet: rewrite the whole table (what a table format would avoid).
        new = f"{table}__new"
        self.spark.sql(f"DROP TABLE IF EXISTS {new}")
        self.spark.sql(f"CREATE TABLE {new} USING parquet AS "
                       f"SELECT t.* FROM {table} t LEFT ANTI JOIN {part} p ON t.{key} = p.{key} "
                       f"UNION ALL SELECT * FROM {part}")
        self.spark.sql(f"DROP TABLE {table}")
        self.spark.sql(f"ALTER TABLE {new} RENAME TO {table}")

    def close(self):
        self.spark.stop()


ENGINES = {"duckdb": DuckDBEngine, "postgres": PostgresEngine, "spark": SparkEngine}
