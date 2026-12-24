"""SCD2 + point-in-time facts: hand-made cases, random property tests (incremental == full rebuild), the checks
themselves (they must be able to fail), and cross-engine equivalence on the generated data.

Cross-engine tests need Spark (Java) and Postgres; they SKIP, loudly, when an engine is unavailable."""
from __future__ import annotations

import os
import random
import tempfile
import unittest
from pathlib import Path

from dimscale import pipeline as P
from dimscale.engines import DuckDBEngine, ENGINES, INITIAL, BATCH
from dimscale.gen import generate, Sizes

HERE = Path(__file__).resolve().parent.parent
FOREVER = P.FOREVER


def new_engine(events=(), sales=(), batch_events=(), batch_sales=(), products=None):
    """A DuckDB engine with hand-made tables. events: (customer, effective_s, segment, city, tier, ingest_seq)."""
    e = DuckDBEngine(tempfile.mkdtemp(), tempfile.mkdtemp(), threads=1, memory_gb=1)
    c = e.con
    c.execute("CREATE TABLE customer_changes (customer_id BIGINT, effective_s BIGINT, segment TEXT, city TEXT, plan_tier TEXT, ingest_seq INTEGER)")
    c.execute("CREATE TABLE batch_changes AS SELECT * FROM customer_changes WHERE false")
    c.execute("CREATE TABLE sales (sale_id BIGINT, customer_id BIGINT, product_id BIGINT, sale_s BIGINT, qty INTEGER)")
    c.execute("CREATE TABLE batch_sales AS SELECT * FROM sales WHERE false")
    c.execute("CREATE TABLE products (product_id BIGINT, category TEXT, unit_price_cents BIGINT)")
    def ins(sql, rows):
        rows = list(rows)
        if rows:
            c.executemany(sql, rows)
    ins("INSERT INTO products VALUES (?,?,?)", products or [(1, "x", 100)])
    ins("INSERT INTO customer_changes VALUES (?,?,?,?,?,?)", events)
    ins("INSERT INTO sales VALUES (?,?,?,?,?)", sales)
    ins("INSERT INTO batch_changes VALUES (?,?,?,?,?,?)", batch_events)
    ins("INSERT INTO batch_sales VALUES (?,?,?,?,?)", batch_sales)
    return e


def dim(e, customer=None):
    where = f"WHERE customer_id = {customer}" if customer else "WHERE customer_id > 0"
    return e.rows(f"SELECT valid_from_s, valid_to_s, segment, is_current FROM dim_customer {where} ORDER BY customer_id, valid_from_s")


class Scd2Basics(unittest.TestCase):
    def test_versions_are_contiguous_half_open_and_the_last_is_current(self):
        e = new_engine([(1, 100, "SMB", "A", "free", 0), (1, 200, "MidMarket", "A", "free", 0), (1, 300, "Enterprise", "B", "pro", 0)])
        P.dim_full(e)
        self.assertEqual(dim(e), [(100, 200, "SMB", 0), (200, 300, "MidMarket", 0), (300, FOREVER, "Enterprise", 1)])
        self.assertEqual(e.scalar("SELECT customer_sk FROM dim_customer WHERE customer_id=1 AND valid_from_s=200"), 1 * 2**32 + 200)

    def test_event_order_in_the_log_does_not_matter(self):
        ev = [(1, 300, "Enterprise", "B", "pro", 0), (1, 100, "SMB", "A", "free", 0), (1, 200, "MidMarket", "A", "free", 0)]
        e = new_engine(ev)
        P.dim_full(e)
        self.assertEqual([r[0] for r in dim(e)], [100, 200, 300])

    def test_a_no_op_change_creates_no_new_version(self):
        e = new_engine([(1, 100, "SMB", "A", "free", 0), (1, 200, "SMB", "A", "free", 0), (1, 300, "Public", "A", "free", 0)])
        P.dim_full(e)
        self.assertEqual(dim(e), [(100, 300, "SMB", 0), (300, FOREVER, "Public", 1)])

    def test_a_correction_with_higher_ingest_seq_replaces_the_event_for_the_same_instant(self):
        e = new_engine([(1, 100, "SMB", "A", "free", 0), (1, 100, "Public", "A", "free", 1)])
        P.dim_full(e)
        self.assertEqual(dim(e), [(100, FOREVER, "Public", 1)])

    def test_exact_duplicate_events_collapse(self):
        e = new_engine([(1, 100, "SMB", "A", "free", 0)] * 3)
        P.dim_full(e)
        self.assertEqual(len(dim(e)), 1)

    def test_unknown_member_row_exists_once(self):
        e = new_engine([(1, 100, "SMB", "A", "free", 0)])
        P.dim_full(e)
        self.assertEqual(e.rows("SELECT customer_sk, segment FROM dim_customer WHERE customer_id = 0"), [(-1, "UNKNOWN")])


class PointInTime(unittest.TestCase):
    def test_boundaries_and_early_arriving_facts(self):
        ev = [(1, 100, "SMB", "A", "free", 0), (1, 200, "Public", "A", "free", 0)]
        sales = [(1, 1, 1, 99, 1), (2, 1, 1, 100, 1), (3, 1, 1, 199, 1), (4, 1, 1, 200, 1), (5, 1, 1, 10**6, 1)]
        e = new_engine(ev, sales)
        P.dim_full(e); P.fct_full(e)
        got = dict(e.rows("SELECT sale_id, customer_sk FROM fct_sales"))
        old, new = 1 * 2**32 + 100, 1 * 2**32 + 200
        self.assertEqual(got, {1: -1, 2: old, 3: old, 4: new, 5: new})   # t == valid_from belongs to the NEW version
        self.assertEqual(e.scalar("SELECT COUNT(*) FROM fct_sales"), 5, "no fact may be dropped or duplicated")

    def test_fact_amount_uses_the_product_price(self):
        e = new_engine([(1, 0, "SMB", "A", "free", 0)], [(1, 1, 1, 5, 3)], products=[(1, "x", 250)])
        P.dim_full(e); P.fct_full(e)
        self.assertEqual(e.scalar("SELECT amount_cents FROM fct_sales"), 750)


class LateArriving(unittest.TestCase):
    def test_back_dated_change_splits_a_version_and_facts_are_re_keyed(self):
        ev = [(1, 100, "SMB", "A", "free", 0), (1, 400, "Public", "A", "free", 0)]
        sales = [(1, 1, 1, 150, 1), (2, 1, 1, 250, 1), (3, 1, 1, 450, 1)]
        e = new_engine(ev, sales, batch_events=[(1, 200, "Enterprise", "A", "free", 1)])
        P.dim_full(e); P.fct_full(e)
        before = dict(e.rows("SELECT sale_id, customer_sk FROM fct_sales"))
        P.dim_incremental(e); P.fct_incremental(e)
        after = dict(e.rows("SELECT sale_id, customer_sk FROM fct_sales"))
        self.assertEqual(dim(e), [(100, 200, "SMB", 0), (200, 400, "Enterprise", 0), (400, FOREVER, "Public", 1)])
        self.assertEqual(before[1], after[1], "a sale before the split keeps its key")
        self.assertNotEqual(before[2], after[2], "a sale inside the split part must move to the new version")
        self.assertEqual(after[2], 1 * 2**32 + 200)
        self.assertEqual(before[3], after[3])
        self.assertEqual(self._violations(e), {})

    def test_rebuilding_from_the_dimension_loses_a_return_to_a_previous_value(self):
        """Why the incremental step reads the EVENT LOG: E2 repeats E1's attributes (collapsed in the dimension),
        then a back-dated change in between turns E2 into a real change back to 'SMB'."""
        ev = [(1, 100, "SMB", "A", "free", 0), (1, 200, "SMB", "A", "free", 0)]
        e = new_engine(ev, batch_events=[(1, 150, "Public", "A", "free", 1)])
        P.dim_full(e)
        self.assertEqual(len(dim(e)), 1)          # E2 was collapsed
        P.dim_incremental(e)
        correct = dim(e)
        self.assertEqual([r[2] for r in correct], ["SMB", "Public", "SMB"])
        # the naive alternative: re-derive the events from the OLD dimension rows + the batch
        e2 = new_engine(ev, batch_events=[(1, 150, "Public", "A", "free", 1)])
        P.dim_full(e2)
        e2.run("DELETE FROM customer_changes")
        e2.run("INSERT INTO customer_changes SELECT customer_id, valid_from_s, segment, city, plan_tier, 0 FROM dim_customer WHERE customer_id > 0")
        P.dim_incremental(e2)
        self.assertEqual([r[2] for r in dim(e2)], ["SMB", "Public"], "the naive way loses the return to SMB")

    def test_applying_the_same_batch_twice_changes_nothing(self):
        ev = [(1, 100, "SMB", "A", "free", 0), (2, 100, "SMB", "A", "free", 0)]
        sales = [(1, 1, 1, 150, 1), (2, 2, 1, 150, 1)]
        e = new_engine(ev, sales, batch_events=[(1, 120, "Public", "A", "free", 1)], batch_sales=[(3, 1, 1, 500, 2)])
        P.dim_full(e); P.fct_full(e)
        P.dim_incremental(e); P.fct_incremental(e)
        once = (e.rows(P.dim_digest_sql()), e.rows(P.fct_digest_sql()), e.scalar("SELECT COUNT(*) FROM customer_changes"))
        P.dim_incremental(e); P.fct_incremental(e)
        twice = (e.rows(P.dim_digest_sql()), e.rows(P.fct_digest_sql()), e.scalar("SELECT COUNT(*) FROM customer_changes"))
        self.assertEqual(once, twice)

    def test_a_batch_that_changes_nothing_leaves_the_dimension_equal(self):
        ev = [(1, 100, "SMB", "A", "free", 0), (1, 200, "Public", "A", "free", 0)]
        e = new_engine(ev, batch_events=[(1, 100, "SMB", "A", "free", 1), (1, 200, "Public", "A", "free", 1)])
        P.dim_full(e)
        d0 = e.rows(P.dim_digest_sql())
        P.dim_incremental(e)
        self.assertEqual(d0, e.rows(P.dim_digest_sql()))

    @staticmethod
    def _violations(e):
        return {k: v for k, v in ((k, int(e.scalar(q))) for k, q in P.INVARIANTS.items()) if v}


class Property(unittest.TestCase):
    """Random logs and batches: the incremental result must equal a rebuild from the full log, and every invariant must hold."""

    def test_incremental_equals_full_rebuild_for_random_histories(self):
        for seed in range(12):
            with self.subTest(seed=seed):
                rnd = random.Random(seed)
                segs = ["A", "B", "C"]
                n_c = rnd.randint(3, 25)
                ev, batch = [], []
                for c in range(1, n_c + 1):
                    for _ in range(rnd.randint(1, 5)):
                        ev.append((c, rnd.randint(0, 1000), rnd.choice(segs), "X", rnd.choice(["f", "p"]), 0))
                for c in rnd.sample(range(1, n_c + 1), k=max(1, n_c // 3)):
                    for _ in range(rnd.randint(1, 3)):        # back-dated, current, no-op and duplicate events mixed
                        if rnd.random() < 0.2 and ev:
                            batch.append(rnd.choice(ev)[:5] + (1,))
                        else:
                            batch.append((c, rnd.randint(0, 1400), rnd.choice(segs), "X", rnd.choice(["f", "p"]), 1))
                sales = [(i, rnd.randint(1, n_c), 1, rnd.randint(0, 1400), rnd.randint(1, 4)) for i in range(200)]
                bsales = [(1000 + i, rnd.randint(1, n_c), 1, rnd.randint(1000, 1500), 1) for i in range(20)]
                e = new_engine(ev, sales, batch, bsales)
                P.dim_full(e); P.fct_full(e)
                P.dim_incremental(e); P.fct_incremental(e)
                P.rebuild_reference(e)
                self.assertEqual(e.rows(P.dim_digest_sql()), e.rows(P.dim_digest_sql("dim_ref")))
                # and the facts equal a from-scratch fact build against the final dimension
                e.run("CREATE TABLE fct_scratch AS " + P.fact_select())
                self.assertEqual(e.rows(P.fct_digest_sql()), e.rows(P.fct_digest_sql("fct_scratch")))
                self.assertEqual(LateArriving._violations(e), {})


class ChecksCanFail(unittest.TestCase):
    """A check that cannot fail proves nothing: corrupt the model and require each invariant to notice."""

    def setUp(self):
        self.e = new_engine([(1, 100, "SMB", "A", "free", 0), (1, 200, "Public", "A", "free", 0)], [(1, 1, 1, 150, 1)])
        P.dim_full(self.e); P.fct_full(self.e)
        self.assertEqual(LateArriving._violations(self.e), {})

    def count(self, name):
        return int(self.e.scalar(P.INVARIANTS[name]))

    def test_gap(self):
        self.e.run("UPDATE dim_customer SET valid_to_s = 150 WHERE customer_id = 1 AND valid_from_s = 100")
        self.assertGreater(self.count("contiguous_validity"), 0)

    def test_overlap(self):
        self.e.run("UPDATE dim_customer SET valid_to_s = 250 WHERE customer_id = 1 AND valid_from_s = 100")
        self.assertGreater(self.count("contiguous_validity"), 0)

    def test_two_current_rows(self):
        self.e.run("UPDATE dim_customer SET is_current = 1 WHERE customer_id = 1")
        self.assertGreater(self.count("one_current_per_customer"), 0)

    def test_fact_fan_out(self):
        self.e.run("INSERT INTO fct_sales SELECT * FROM fct_sales")
        self.assertGreater(self.count("fact_grain"), 0)

    def test_fact_pointing_to_the_wrong_version(self):
        self.e.run(f"UPDATE fct_sales SET customer_sk = {1 * 2**32 + 200}")
        self.assertGreater(self.count("fact_points_to_valid_version"), 0)

    def test_fact_pointing_nowhere(self):
        self.e.run("UPDATE fct_sales SET customer_sk = 123")
        self.assertGreater(self.count("fact_points_to_valid_version"), 0)

    def test_unknown_member_misused(self):
        self.e.run("UPDATE fct_sales SET customer_sk = -1")
        self.assertGreater(self.count("unknown_only_when_before_first_version"), 0)


class Generator(unittest.TestCase):
    def test_is_deterministic_and_has_the_hard_cases(self):
        a = generate("100000", tempfile.mkdtemp())
        b = generate("100000", tempfile.mkdtemp())
        import duckdb
        def q(d, t):
            return duckdb.connect().execute(f"SELECT sum(hash(customer_id, effective_s)) FROM read_parquet('{(d / (t + '.parquet')).as_posix()}')").fetchone()
        self.assertEqual(q(a, "customer_changes"), q(b, "customer_changes"))
        z = Sizes.of("100000")
        self.assertEqual(duckdb.connect().execute(f"SELECT count(*) FROM read_parquet('{(a / 'sales.parquet').as_posix()}')").fetchone()[0], z.sales)
        con = duckdb.connect()
        con.execute(f"CREATE VIEW ev AS SELECT * FROM read_parquet('{(a / 'customer_changes.parquet').as_posix()}')")
        con.execute(f"CREATE VIEW bt AS SELECT * FROM read_parquet('{(a / 'batch_changes.parquet').as_posix()}')")
        # the batch contains back-dated events (earlier than the customer's latest old event) and exact duplicates
        back = con.execute("SELECT count(*) FROM bt b WHERE b.effective_s < (SELECT max(effective_s) FROM ev e WHERE e.customer_id = b.customer_id)").fetchone()[0]
        dup = con.execute("SELECT count(*) FROM bt b JOIN ev e USING (customer_id, effective_s, segment, city, plan_tier)").fetchone()[0]
        self.assertGreater(back, 0)
        self.assertGreater(dup, 0)


def available(name):
    try:
        with tempfile.TemporaryDirectory() as d:
            e = ENGINES[name](generate("tiny", HERE / "data"), d, threads=2, memory_gb=1)
            try:
                e.load(["products"])      # a real statement: on Windows Spark starts but cannot write without winutils
            finally:
                e.close()
        return True, ""
    except Exception as ex:   # noqa: BLE001 - any failure to start means "not available here"
        return False, f"{type(ex).__name__}: {str(ex)[:80]}"


class CrossEngine(unittest.TestCase):
    """The same pipeline on every engine yields identical digests, query results and invariants (tiny scale)."""

    def test_engines_agree(self):
        from dimscale.bench import run_benchmark, compare_results
        outs = []
        for name in ("duckdb", "spark", "postgres"):
            ok, why = available(name)
            if not ok:
                print(f"\n[SKIPPED engine {name}: {why}]")
                continue
            with tempfile.TemporaryDirectory() as w:
                out = Path(w) / f"{name}.json"
                run_benchmark(name, "tiny", 2, 1, str(HERE / "data"), w, str(out), log=lambda *_: None)
                outs.append(Path(tempfile.mkdtemp()) / f"{name}.json")
                outs[-1].write_text(out.read_text(encoding="utf-8"), encoding="utf-8")
        self.assertGreaterEqual(len(outs), 1)
        if len(outs) == 1:
            self.skipTest("only one engine available: nothing to compare")
        self.assertEqual(compare_results([str(o) for o in outs]), [])


if __name__ == "__main__":
    unittest.main()
