"""Benchmark runner: the same stages on one engine, timed, with peak memory, invariants and result digests.

Honest-measurement choices (also in the README):
  * every engine gets the same threads and memory limit (default 2 / 3 GB, the envelope Docker gets on this machine);
  * load stages are measured once (cold); queries once cold + median of 3 warm;
  * a stage's time includes the engine's own materialisation (a table or a Parquet table), not just the plan;
  * the results of every stage are reduced to digests so engines can be compared for CORRECTNESS, not only speed.
"""
from __future__ import annotations

import hashlib
import json
import statistics
import threading
import time
from pathlib import Path

from . import pipeline as P
from .engines import ENGINES, INITIAL, BATCH
from .gen import Sizes, generate


class MemorySampler:
    """Peak resident memory of the engine, sampled once per second (process tree, or the container for Postgres)."""

    def __init__(self, engine: str):
        self.engine = engine
        self.peak = 0
        self._stop = threading.Event()
        self._t = threading.Thread(target=self._run, daemon=True)

    def _sample(self) -> int:
        if self.engine == "postgres":
            return 0   # the server is another container: scripts/run_matrix.py samples it with `docker stats`
        import psutil
        me = psutil.Process()
        total = me.memory_info().rss
        for c in me.children(recursive=True):
            try:
                total += c.memory_info().rss
            except psutil.Error:
                pass
        return total

    def _run(self):
        while not self._stop.is_set():
            self.peak = max(self.peak, self._sample())
            self._stop.wait(1.0)

    def __enter__(self):
        self._t.start()
        return self

    def __exit__(self, *a):
        self._stop.set()
        self._t.join()


def _digest(rows) -> str:
    return hashlib.sha256(repr(rows).encode()).hexdigest()[:16]


def run_benchmark(engine: str, scale: str, threads: int, memory_gb: int, data_root: str, work_root: str,
                  out: str | None = None, log=print) -> dict:
    data = generate(scale, data_root)
    z = Sizes.of(scale)
    e = ENGINES[engine](data, Path(work_root) / f"{engine}-{scale}-{threads}", threads=threads, memory_gb=memory_gb)
    res: dict = {"engine": engine, "scale": scale, "threads": threads, "memory_gb": memory_gb, "sizes": z.__dict__,
                 "stages": {}, "digests": {}, "invariants": {}, "queries": {}}
    history_ids = [1 + (i * 7919) % z.customers for i in range(1000)]
    qs = P.queries(history_ids)

    def stage(name, fn):
        with MemorySampler(engine) as m:
            t = time.perf_counter()
            fn()
            dt = time.perf_counter() - t
        res["stages"][name] = {"seconds": round(dt, 3), "peak_mb": round(m.peak / 2**20)}
        log(f"  {engine:9s} {name:22s} {dt:8.2f}s  peak {m.peak / 2**20:7.0f} MB")

    try:
        stage("load_sources", lambda: e.load(INITIAL))
        stage("dim_full", lambda: P.dim_full(e))
        stage("fct_full", lambda: P.fct_full(e))
        res["digests"]["dim_initial"] = e.rows(P.dim_digest_sql())[0]
        res["digests"]["fct_initial"] = e.rows(P.fct_digest_sql())[0]

        for name, sql in qs.items():
            times = []
            rows = None
            for i in range(4):          # 1 cold + 3 warm
                with MemorySampler(engine) as m:
                    t = time.perf_counter()
                    rows = e.rows(sql)
                    times.append(time.perf_counter() - t)
            res["queries"][name] = {"cold_s": round(times[0], 3), "warm_median_s": round(statistics.median(times[1:]), 3),
                                    "rows": len(rows), "digest": _digest(rows)}
            log(f"  {engine:9s} {name:22s} cold {times[0]:7.2f}s  warm {statistics.median(times[1:]):7.2f}s  ({len(rows)} rows)")

        stage("load_batch", lambda: e.load(BATCH))
        stage("dim_incremental", lambda: P.dim_incremental(e))
        stage("fct_incremental", lambda: P.fct_incremental(e))
        stage("dim_rebuild_full", lambda: P.rebuild_reference(e))   # cost of NOT being incremental
        res["digests"]["dim_incremental"] = e.rows(P.dim_digest_sql())[0]
        res["digests"]["dim_reference"] = e.rows(P.dim_digest_sql("dim_ref"))[0]
        res["digests"]["fct_after_batch"] = e.rows(P.fct_digest_sql())[0]
        res["incremental_equals_rebuild"] = res["digests"]["dim_incremental"] == res["digests"]["dim_reference"]
        log(f"  {engine:9s} incremental == full rebuild: {res['incremental_equals_rebuild']}")

        for name, sql in qs.items():
            res["queries"][name]["digest_after_batch"] = _digest(e.rows(sql))
        for name, sql in P.INVARIANTS.items():
            res["invariants"][name] = int(e.scalar(sql))
        log(f"  {engine:9s} invariants violated: {[k for k, v in res['invariants'].items() if v]}")
    finally:
        e.close()
    if out:
        Path(out).parent.mkdir(parents=True, exist_ok=True)
        Path(out).write_text(json.dumps(res, indent=2), encoding="utf-8")
    return res


def compare_results(files: list[str]) -> list[str]:
    """Cross-engine correctness: every digest and query result must be identical. Returns a list of differences."""
    rs = [json.loads(Path(f).read_text(encoding="utf-8")) for f in files]
    diffs = []
    base = rs[0]
    for r in rs[1:]:
        for k, v in base["digests"].items():
            if r["digests"].get(k) != v and k != "dim_reference":
                diffs.append(f"{base['engine']} vs {r['engine']}: digest {k} {v} != {r['digests'].get(k)}")
        for q, d in base["queries"].items():
            for key in ("digest", "digest_after_batch"):
                if r["queries"][q][key] != d[key]:
                    diffs.append(f"{base['engine']} vs {r['engine']}: {q}.{key} differs")
    for r in rs:
        if not r["incremental_equals_rebuild"]:
            diffs.append(f"{r['engine']}: incremental != full rebuild")
        bad = [k for k, v in r["invariants"].items() if v]
        if bad:
            diffs.append(f"{r['engine']}: invariants violated {bad}")
    return diffs
