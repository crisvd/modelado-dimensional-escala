"""The dimensional pipeline, written once as portable SQL and run on every engine.

Model
  dim_customer  SCD type 2. One row per (customer, period during which the attributes were constant).
                customer_sk = customer_id * 2^32 + valid_from_s   (deterministic, stable when a later version is added)
                valid interval is half-open: valid_from_s <= t < valid_to_s ; current row has valid_to_s = FOREVER.
                customer_sk = -1 is the 'unknown member' that facts arriving before the first version point to.
  fct_sales     grain = one sale. customer_sk comes from a POINT-IN-TIME join (sale time inside the version's interval).
  customer_changes is kept as the event log (source of truth). The dimension is a function of it.

Why the incremental step rebuilds the affected customers FROM THE EVENT LOG and not from the dimension:
a back-dated change can turn an earlier no-op event (collapsed in the dimension) into a real change. Rebuilding from
the dimension alone loses it; a test shows that.
"""
from __future__ import annotations

FOREVER = 253402300799  # 9999-12-31T23:59:59Z in epoch seconds
SK_SHIFT = 4294967296   # 2^32
UNKNOWN_ROW = f"SELECT -1 AS customer_sk, 0 AS customer_id, 'UNKNOWN' AS segment, 'UNKNOWN' AS city, 'UNKNOWN' AS plan_tier, 0 AS valid_from_s, {FOREVER} AS valid_to_s, 1 AS is_current"

COLS = "customer_sk, customer_id, segment, city, plan_tier, valid_from_s, valid_to_s, is_current"
FCOLS = "sale_id, customer_sk, customer_id, product_id, sale_s, qty, amount_cents"


def scd2_select(scope: str = "") -> str:
    """SCD2 versions from the event log. `scope` restricts the customers (incremental)."""
    where = f"WHERE customer_id IN (SELECT customer_id FROM {scope})" if scope else ""
    return f"""
    WITH ranked AS (
      SELECT customer_id, effective_s, segment, city, plan_tier,
             ROW_NUMBER() OVER (PARTITION BY customer_id, effective_s ORDER BY ingest_seq DESC) AS rn
      FROM customer_changes {where}
    ), uniq AS (
      SELECT customer_id, effective_s, segment, city, plan_tier FROM ranked WHERE rn = 1
    ), chg AS (
      SELECT customer_id, effective_s, segment, city, plan_tier,
             LAG(segment)   OVER (PARTITION BY customer_id ORDER BY effective_s) AS p_seg,
             LAG(city)      OVER (PARTITION BY customer_id ORDER BY effective_s) AS p_city,
             LAG(plan_tier) OVER (PARTITION BY customer_id ORDER BY effective_s) AS p_plan,
             ROW_NUMBER()   OVER (PARTITION BY customer_id ORDER BY effective_s) AS pos
      FROM uniq
    ), kept AS (
      SELECT * FROM chg
      WHERE pos = 1 OR segment IS DISTINCT FROM p_seg OR city IS DISTINCT FROM p_city OR plan_tier IS DISTINCT FROM p_plan
    )
    SELECT customer_id * {SK_SHIFT} + effective_s AS customer_sk, customer_id, segment, city, plan_tier,
           effective_s AS valid_from_s,
           COALESCE(LEAD(effective_s) OVER (PARTITION BY customer_id ORDER BY effective_s), {FOREVER}) AS valid_to_s,
           CASE WHEN LEAD(effective_s) OVER (PARTITION BY customer_id ORDER BY effective_s) IS NULL THEN 1 ELSE 0 END AS is_current
    FROM kept"""


def fact_select(scope_sql: str = "") -> str:
    """Point-in-time join. `scope_sql` is an extra WHERE on `s` (incremental)."""
    where = f"WHERE {scope_sql}" if scope_sql else ""
    return f"""
    SELECT s.sale_id, COALESCE(d.customer_sk, -1) AS customer_sk, s.customer_id, s.product_id, s.sale_s, s.qty,
           s.qty * p.unit_price_cents AS amount_cents
    FROM sales s
    JOIN products p ON p.product_id = s.product_id
    LEFT JOIN dim_customer d ON d.customer_id = s.customer_id AND s.sale_s >= d.valid_from_s AND s.sale_s < d.valid_to_s
    {where}"""


# ---- stages ------------------------------------------------------------------------------------
def dim_full(e) -> None:
    e.ctas("dim_customer", f"SELECT {COLS} FROM ({scd2_select()}) v UNION ALL {UNKNOWN_ROW}")


def fct_full(e) -> None:
    e.ctas("fct_sales", fact_select())


def load_batch(e) -> None:
    e.load(["batch_changes", "batch_sales"])


def dim_incremental(e) -> None:
    """Append the batch to the event log, rebuild only the affected customers from the log, replace them."""
    # idempotent: an event already in the log (same key AND same attributes) is not appended again
    e.append("customer_changes", """SELECT b.customer_id, b.effective_s, b.segment, b.city, b.plan_tier, b.ingest_seq FROM batch_changes b
        WHERE NOT EXISTS (SELECT 1 FROM customer_changes c WHERE c.customer_id = b.customer_id AND c.effective_s = b.effective_s
                          AND c.segment = b.segment AND c.city = b.city AND c.plan_tier = b.plan_tier)""")
    e.ctas("affected", "SELECT DISTINCT customer_id FROM batch_changes")
    e.ctas("dim_part", f"SELECT {COLS} FROM ({scd2_select('affected')}) v")
    e.replace_by_key("dim_customer", "customer_id", "dim_part")


def fct_incremental(e) -> None:
    """New sales + re-key every sale of an affected customer (a back-dated change moves the version boundary)."""
    e.append("sales", """SELECT b.sale_id, b.customer_id, b.product_id, b.sale_s, b.qty FROM batch_sales b
        WHERE NOT EXISTS (SELECT 1 FROM sales s WHERE s.sale_id = b.sale_id)""")
    e.ctas("sale_todo", "SELECT sale_id FROM sales WHERE customer_id IN (SELECT customer_id FROM affected) "
                         "UNION SELECT sale_id FROM batch_sales")
    e.ctas("fct_part", fact_select("s.sale_id IN (SELECT sale_id FROM sale_todo)"))
    e.replace_by_key("fct_sales", "sale_id", "fct_part")


def rebuild_reference(e) -> None:
    """Full rebuild from the complete event log into *_ref: what the incremental result must equal."""
    e.ctas("dim_ref", f"SELECT {COLS} FROM ({scd2_select()}) v UNION ALL {UNKNOWN_ROW}")


# ---- queries (Q1..Q4) --------------------------------------------------------------------------
YEAR = "CAST(FLOOR(f.sale_s / 31557600.0) AS BIGINT)"


def queries(history_ids: list[int]) -> dict[str, str]:
    ids = ",".join(str(i) for i in history_ids)
    return {
        "q1_revenue_as_was": f"""SELECT {YEAR} AS yr, d.segment, SUM(f.amount_cents) AS revenue, COUNT(*) AS n
            FROM fct_sales f JOIN dim_customer d ON d.customer_sk = f.customer_sk GROUP BY 1, 2 ORDER BY 1, 2""",
        "q2_as_was_vs_as_is": """SELECT w.segment AS seg_then, c.segment AS seg_now, SUM(f.amount_cents) AS revenue
            FROM fct_sales f JOIN dim_customer w ON w.customer_sk = f.customer_sk
            JOIN dim_customer c ON c.customer_id = f.customer_id AND c.is_current = 1
            GROUP BY 1, 2 ORDER BY 1, 2""",
        "q3_top_customers": """SELECT f.customer_id, c.segment, c.city, SUM(f.amount_cents) AS revenue
            FROM fct_sales f JOIN dim_customer c ON c.customer_id = f.customer_id AND c.is_current = 1
            GROUP BY f.customer_id, c.segment, c.city ORDER BY revenue DESC, f.customer_id LIMIT 100""",
        "q4_history_lookup": f"""SELECT customer_id, COUNT(*) AS versions, MIN(valid_from_s) AS first_s, MAX(valid_to_s) AS last_to
            FROM dim_customer WHERE customer_id IN ({ids}) GROUP BY customer_id ORDER BY customer_id""",
    }


# ---- digests and invariants (portable SQL, engine-independent integers) ------------------------
def dim_digest_sql(t: str = "dim_customer") -> str:
    return f"""SELECT COUNT(*), SUM(valid_from_s % 1000003), SUM(valid_to_s % 1000003),
        SUM(LENGTH(segment) * 7 + LENGTH(city) * 3 + LENGTH(plan_tier)), SUM(is_current),
        SUM((customer_id * 31 + valid_from_s) % 1000000007), SUM(customer_sk % 1000003) FROM {t}"""


def fct_digest_sql(t: str = "fct_sales") -> str:
    return f"""SELECT COUNT(*), SUM(amount_cents), SUM(customer_sk % 1000003), SUM(CASE WHEN customer_sk = -1 THEN 1 ELSE 0 END),
        SUM(sale_id % 1000003) FROM {t}"""


INVARIANTS = {
    # every non-last version ends exactly where the next one starts (no gap, no overlap)
    "contiguous_validity": """SELECT COUNT(*) FROM (
        SELECT valid_to_s, LEAD(valid_from_s) OVER (PARTITION BY customer_id ORDER BY valid_from_s) AS nxt
        FROM dim_customer) x WHERE nxt IS NOT NULL AND nxt <> valid_to_s""",
    # exactly one current row per customer
    "one_current_per_customer": """SELECT COUNT(*) FROM (SELECT customer_id FROM dim_customer GROUP BY customer_id
        HAVING SUM(is_current) <> 1) x""",
    "sk_unique": "SELECT COUNT(*) - COUNT(DISTINCT customer_sk) FROM dim_customer",
    "no_empty_interval": "SELECT COUNT(*) FROM dim_customer WHERE valid_to_s <= valid_from_s",
    # fact grain: one fact row per sale
    "fact_grain": "SELECT COUNT(*) - COUNT(DISTINCT sale_id) FROM fct_sales",
    "fact_count_matches_sales": "SELECT (SELECT COUNT(*) FROM fct_sales) - (SELECT COUNT(*) FROM sales)",
    # every fact's surrogate key exists and the sale time falls inside that version's interval (or it is the unknown member)
    "fact_points_to_valid_version": """SELECT COUNT(*) FROM fct_sales f LEFT JOIN dim_customer d ON d.customer_sk = f.customer_sk
        WHERE d.customer_sk IS NULL OR (f.customer_sk <> -1 AND NOT (f.sale_s >= d.valid_from_s AND f.sale_s < d.valid_to_s))""",
    # unknown member is only used when the sale predates the customer's first version
    "unknown_only_when_before_first_version": """SELECT COUNT(*) FROM fct_sales f
        JOIN (SELECT customer_id, MIN(valid_from_s) AS first_s FROM dim_customer WHERE customer_id > 0 GROUP BY customer_id) m
          ON m.customer_id = f.customer_id WHERE f.customer_sk = -1 AND f.sale_s >= m.first_s""",
}
