"""Run the benchmark matrix in Docker so every engine gets the SAME envelope: Linux, 2 CPUs, 3.5 GB container limit.

  python scripts/run_matrix.py S M          # engines duckdb, spark, postgres on scales S and M
  python scripts/run_matrix.py L --engines duckdb

DuckDB and Spark run inside the `dimscale` image; Postgres is its own container (sampled with `docker stats`).
Data lives in a named volume (fast ext4), not a Windows bind mount (which would distort I/O)."""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LIMITS = ["--cpus", "2", "--memory", "3500m"]
PG = "dimscale-pg"
NET = "dimscale-net"


def sh(*a, check=True, **k):
    return subprocess.run(list(a), check=check, text=True, **k)


def pg_up():
    sh("docker", "rm", "-f", PG, check=False, capture_output=True)
    sh("docker", "run", "-d", "--name", PG, "--network", NET, *LIMITS, "-e", "POSTGRES_PASSWORD=dimscale_dev",
       "-e", "POSTGRES_DB=dim", "--shm-size=1g", "postgres:16-alpine", "-c", "shared_buffers=1GB", "-c", "work_mem=64MB",
       "-c", "maintenance_work_mem=256MB", "-c", "max_wal_size=4GB", "-c", "max_parallel_workers_per_gather=2",
       "-c", "effective_cache_size=2GB", capture_output=True)
    for _ in range(60):
        r = sh("docker", "exec", PG, "pg_isready", "-U", "postgres", "-d", "dim", check=False, capture_output=True)
        if r.returncode == 0:
            time.sleep(2)
            return
        time.sleep(1)
    raise SystemExit("postgres did not start")


def docker_mem_mb() -> float:
    r = sh("docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", PG, check=False, capture_output=True)
    out = r.stdout.split("/")[0].strip()
    digits = "".join(c for c in out if c.isdigit() or c == ".")
    if not digits:
        return 0.0
    v = float(digits)
    return v * 1024 if "GiB" in out else v if "MiB" in out else v / 1024


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("scales", nargs="+")
    ap.add_argument("--engines", nargs="+", default=["duckdb", "spark", "postgres"])
    ap.add_argument("--threads", type=int, default=2)
    ap.add_argument("--memory-gb", type=int, default=2, help="engine memory limit inside the 3.5 GB container (recorded in the result JSON)")
    a = ap.parse_args()
    sh("docker", "build", "-t", "dimscale", str(ROOT))
    sh("docker", "network", "create", NET, check=False, capture_output=True)
    sh("docker", "volume", "create", "dimscale-data", capture_output=True)
    out = ROOT / "reports" / "results"
    out.mkdir(parents=True, exist_ok=True)
    base = ["docker", "run", "--rm", "-v", "dimscale-data:/data", "-v", f"{out.as_posix()}:/results", "--network", NET]
    for scale in a.scales:
        sh(*base, "dimscale", "python", "-m", "dimscale", "generate", scale, "--data", "/data")
        for eng in a.engines:
            print(f"=== {eng} @ {scale} ===", flush=True)
            env = ["-e", f"DIMSCALE_PG_DSN=host={PG} port=5432 dbname=dim user=postgres password=dimscale_dev"]
            peak = [0.0]
            stop = threading.Event()
            if eng == "postgres":
                pg_up()

                def sample():
                    while not stop.is_set():
                        peak[0] = max(peak[0], docker_mem_mb())
                        stop.wait(2)
                t = threading.Thread(target=sample, daemon=True)
                t.start()
            cmd = [*base, *env, *(LIMITS if eng != "postgres" else []), "dimscale", "python", "-m", "dimscale", "bench", eng,
                   scale, "--threads", str(a.threads), "--memory-gb", str(a.memory_gb), "--data", "/data", "--work", "/data/work",
                   "--out", f"/results/{scale}-{eng}-{a.threads}t.json"]
            r = sh(*cmd, check=False)
            stop.set()
            if eng == "postgres":
                sh("docker", "rm", "-f", PG, check=False, capture_output=True)
                f = out / f"{scale}-{eng}-{a.threads}t.json"
                if f.exists():
                    d = json.loads(f.read_text(encoding="utf-8"))
                    d["server_peak_mb"] = round(peak[0])
                    f.write_text(json.dumps(d, indent=2), encoding="utf-8")
            if r.returncode:
                print(f"!! {eng} @ {scale} exited {r.returncode}", flush=True)


if __name__ == "__main__":
    main()
