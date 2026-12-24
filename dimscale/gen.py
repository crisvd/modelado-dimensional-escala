"""Deterministic synthetic data, generated with DuckDB and cached as Parquet (+ CSV for Postgres).

Everything is derived from hash() of keys, so a given (scale, version of DuckDB) always yields the same
files, and every engine reads the SAME bytes. Timestamps are epoch seconds (BIGINT) on purpose: it removes
time-zone and type-mapping differences between engines from the comparison (a limitation noted in the README).

Tables
  customer_changes  event log of attribute changes (the source of truth for the SCD2 dimension)
  sales             fact source, one row per sale
  products          small SCD1 dimension
  batch_changes     a later batch of change events: current-period changes, BACK-DATED (late-arriving)
                    changes, exact duplicates of old events and no-op changes
  batch_sales       new sales of the batch period
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path

import duckdb

T0 = 1546300800            # 2019-01-01
SPAN = 6 * 365 * 86400     # six years of history
BATCH_DAYS = 30
SEGMENTS = "['SMB','MidMarket','Enterprise','Consumer','Public']"
CITIES = ("['Santiago','Valparaiso','Concepcion','Antofagasta','Temuco','Iquique','Rancagua','Talca',"
          "'Arica','Puerto Montt','La Serena','Osorno']")
TIERS = "['free','basic','pro','enterprise']"

SCALES = {"tiny": 20_000, "S": 1_000_000, "M": 10_000_000, "L": 100_000_000}


@dataclass(frozen=True)
class Sizes:
    sales: int
    customers: int
    products: int

    @staticmethod
    def of(scale: str) -> "Sizes":
        n = SCALES[scale] if scale in SCALES else int(scale)
        return Sizes(sales=n, customers=max(500, n // 10), products=max(200, min(50_000, n // 1000)))


def _attrs(cid: str, idx: str) -> str:
    return (f"list_extract({SEGMENTS}, 1 + (hash({cid}, {idx}, 's') % 5)::INT) AS segment, "
            f"list_extract({CITIES}, 1 + (hash({cid}, {idx}, 'c') % 12)::INT) AS city, "
            f"list_extract({TIERS}, 1 + (hash({cid}, {idx}, 'p') % 4)::INT) AS plan_tier")


def generate(scale: str, root: str | Path, threads: int | None = None) -> Path:
    z = Sizes.of(scale)
    out = Path(root) / f"data-{scale}"
    marker = out / "MANIFEST.json"
    if marker.exists():
        return out
    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    if threads:
        con.execute(f"PRAGMA threads={threads}")
    con.execute("PRAGMA memory_limit='3GB'")
    con.execute(f"PRAGMA temp_directory='{(out / 'tmp').as_posix()}'")

    # 1. customer_changes: version 0 = first appearance (first 30 days), then 0..3 later changes, monotonic in time.
    con.execute(f"""
    CREATE TABLE customer_changes AS
    WITH c AS (SELECT range + 1 AS customer_id FROM range({z.customers})),
    k AS (SELECT customer_id, unnest(range(0, 1 + (hash(customer_id, 'n') % 4)::INT)) AS v FROM c),
    g AS (
      SELECT customer_id, v,
             CASE WHEN v = 0 THEN {T0} + (hash(customer_id, 'first') % (30 * 86400))::BIGINT
                  ELSE 1 + (hash(customer_id, v, 'gap') % ({SPAN} // 4))::BIGINT END AS gap,
             (v > 0 AND hash(customer_id, v, 'noop') % 5 = 0) AS is_noop
      FROM k),
    t AS (
      SELECT customer_id, v, is_noop,
             SUM(gap) OVER (PARTITION BY customer_id ORDER BY v) AS effective_s,
             SUM(CASE WHEN is_noop THEN 0 ELSE 1 END) OVER (PARTITION BY customer_id ORDER BY v) AS state_idx
      FROM g)
    SELECT customer_id::BIGINT AS customer_id, effective_s::BIGINT AS effective_s,
           {_attrs('customer_id', 'state_idx')}, 0::INTEGER AS ingest_seq
    FROM t
    """)

    # 2. products (SCD1)
    con.execute(f"""
    CREATE TABLE products AS
    SELECT (range + 1)::BIGINT AS product_id,
           list_extract(['hardware','software','services','support','training','licenses'], 1 + (hash(range,'cat') % 6)::INT) AS category,
           (500 + hash(range, 'price') % 99500)::BIGINT AS unit_price_cents
    FROM range({z.products})
    """)

    # 3. sales (uniform over the six years; a small share predates the customer's first appearance)
    con.execute(f"""
    CREATE TABLE sales AS
    SELECT range::BIGINT AS sale_id,
           (1 + hash(range, 'cust') % {z.customers})::BIGINT AS customer_id,
           (1 + hash(range, 'prod') % {z.products})::BIGINT AS product_id,
           ({T0} + hash(range, 'ts') % {SPAN})::BIGINT AS sale_s,
           (1 + hash(range, 'qty') % 5)::INTEGER AS qty
    FROM range({z.sales})
    """)

    # 4. the later batch: 1% of customers change in the batch period; 20% of those also get a BACK-DATED change;
    #    about 10% of the old events of those customers are re-delivered old events exactly (duplicates); 10% of the batch changes nothing (no-op).
    con.execute(f"""
    CREATE TABLE batch_changes AS
    WITH hit AS (SELECT customer_id FROM (SELECT range + 1 AS customer_id FROM range({z.customers}))
                 WHERE hash(customer_id, 'batch') % 100 = 0),
    last AS (
      SELECT customer_id, arg_max(segment, effective_s) AS segment, arg_max(city, effective_s) AS city,
             arg_max(plan_tier, effective_s) AS plan_tier, min(effective_s) AS first_s, max(effective_s) AS last_s
      FROM customer_changes WHERE customer_id IN (SELECT customer_id FROM hit) GROUP BY customer_id),
    current_period AS (
      SELECT l.customer_id, ({T0} + {SPAN} + 86400 + hash(l.customer_id, 'bt') % ({BATCH_DAYS} * 86400 - 86400))::BIGINT AS effective_s,
             CASE WHEN hash(l.customer_id, 'bn') % 10 = 0 THEN l.segment
                  ELSE list_extract({SEGMENTS}, 1 + (hash(l.customer_id, 'bs') % 5)::INT) END AS segment,
             CASE WHEN hash(l.customer_id, 'bn') % 10 = 0 THEN l.city
                  ELSE list_extract({CITIES}, 1 + (hash(l.customer_id, 'bc') % 12)::INT) END AS city,
             CASE WHEN hash(l.customer_id, 'bn') % 10 = 0 THEN l.plan_tier
                  ELSE list_extract({TIERS}, 1 + (hash(l.customer_id, 'bp') % 4)::INT) END AS plan_tier
      FROM last l),
    backdated AS (
      SELECT l.customer_id, (l.first_s + 1 + hash(l.customer_id, 'bd') % GREATEST(1, (l.last_s - l.first_s)))::BIGINT AS effective_s,
             {_attrs('l.customer_id', "'late'")}
      FROM last l WHERE hash(l.customer_id, 'late') % 5 = 0),
    dup AS (
      SELECT customer_id, effective_s, segment, city, plan_tier FROM customer_changes
      WHERE hash(customer_id, effective_s, 'dup') % 10 = 0 AND customer_id IN (SELECT customer_id FROM hit))
    SELECT *, 1::INTEGER AS ingest_seq FROM (
      SELECT * FROM current_period UNION ALL SELECT * FROM backdated UNION ALL SELECT * FROM dup)
    """)
    con.execute(f"""
    CREATE TABLE batch_sales AS
    WITH n AS (SELECT {max(1, z.sales // 100)} AS n)
    SELECT ({z.sales} + range)::BIGINT AS sale_id,
           (1 + hash(range, 'bcust') % {z.customers})::BIGINT AS customer_id,
           (1 + hash(range, 'bprod') % {z.products})::BIGINT AS product_id,
           ({T0} + {SPAN} + hash(range, 'bts') % ({BATCH_DAYS} * 86400))::BIGINT AS sale_s,
           (1 + hash(range, 'bqty') % 5)::INTEGER AS qty
    FROM range((SELECT n FROM n))
    """)

    counts = {}
    for t in ["customer_changes", "sales", "products", "batch_changes", "batch_sales"]:
        con.execute(f"COPY {t} TO '{(out / (t + '.parquet')).as_posix()}' (FORMAT parquet, COMPRESSION zstd)")
        if scale != "L":   # CSV is only for Postgres' COPY; the 100M scale is not run on Postgres
            con.execute(f"COPY {t} TO '{(out / (t + '.csv')).as_posix()}' (FORMAT csv, HEADER false)")
        counts[t] = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
    con.close()
    tmp = out / "tmp"
    if tmp.exists():
        for p in tmp.glob("*"):
            p.unlink()
        tmp.rmdir()
    marker.write_text(json.dumps({"scale": scale, "duckdb": duckdb.__version__, "rows": counts,
                                  "bytes": {p.name: p.stat().st_size for p in sorted(out.glob("*.parquet"))}},
                                 indent=2), encoding="utf-8")
    return out


if __name__ == "__main__":
    import sys
    print(generate(sys.argv[1], os.environ.get("DIMSCALE_DATA", "data")))
