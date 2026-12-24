from __future__ import annotations

import argparse
import sys

from .bench import compare_results, run_benchmark
from .gen import generate


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="dimscale")
    sub = p.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate"); g.add_argument("scale"); g.add_argument("--data", default="data")
    b = sub.add_parser("bench", help="run the pipeline on one engine and write a results JSON")
    b.add_argument("engine", choices=["duckdb", "spark", "postgres"]); b.add_argument("scale")
    b.add_argument("--threads", type=int, default=2); b.add_argument("--memory-gb", type=int, default=3)
    b.add_argument("--data", default="data"); b.add_argument("--work", default="work"); b.add_argument("--out")
    c = sub.add_parser("compare", help="cross-engine correctness on results JSON files"); c.add_argument("files", nargs="+")
    r = sub.add_parser("report", help="render reports/benchmark.md from results JSON files"); r.add_argument("files", nargs="+")
    r.add_argument("--out", default="reports/benchmark.md")
    a = p.parse_args(argv)
    if a.cmd == "generate":
        print(generate(a.scale, a.data)); return 0
    if a.cmd == "bench":
        out = a.out or f"reports/results/{a.scale}-{a.engine}-{a.threads}t.json"
        run_benchmark(a.engine, a.scale, a.threads, a.memory_gb, a.data, a.work, out)
        print("wrote", out); return 0
    if a.cmd == "compare":
        d = compare_results(a.files)
        print("\n".join(d) if d else "all engines agree: digests, queries, invariants, incremental == rebuild")
        return 1 if d else 0
    if a.cmd == "report":
        from .report import render
        render(a.files, a.out); print("wrote", a.out); return 0
    return 2
