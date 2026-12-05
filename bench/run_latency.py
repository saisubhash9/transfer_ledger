"""The latency run (make bench): no faults. Row locks vs SERIALIZABLE, uniform vs one hot account.

For each isolation mode, traffic shape, offered rate and trial, k6 warms up, then measures
POST /transfers at a fixed arrival rate (open loop). Each trial also records how long a posted
transfer takes to appear in its statement (statement_lines.applied_at - posted_at), and how many
times the service had to retry inside the request (deadlocks, serialization failures, timeouts).

Resets the Compose stack. Needs `make images` first (make bench does it).
    ISOLATIONS="row-locks serializable" SHAPES="uniform hot" RATES="100 500 1000 2000" TRIALS=3 python3 bench/run_latency.py
    SHAPES=hot RATES="1000 2000" RESULT_TAG=hot-high python3 bench/run_latency.py   # an extra file, merged by make readme
"""

import json
import os
import re
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from machine import machine_info, image_versions  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
TMP = ROOT / "bench" / "tmp" / "latency"
ISOLATIONS = os.environ.get("ISOLATIONS", "row-locks serializable").split()
SHAPES = os.environ.get("SHAPES", "uniform hot").split()
RATES = [int(r) for r in os.environ.get("RATES", "100 500 1000 2000").split()]
TRIALS = int(os.environ.get("TRIALS", "3"))
WARMUP = int(os.environ.get("WARMUP", "15"))
DURATION = int(os.environ.get("DURATION", "30"))
HOT_SHARE = os.environ.get("HOT_SHARE", "0.3")
COMPOSE = ["docker", "compose", "--profile", "apps"]


def run(args: list[str], env: dict | None = None, check: bool = True) -> str:
    result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, env={**os.environ, **(env or {})})
    if check and result.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} failed: {result.stderr[-800:]}")
    return result.stdout


def sql(db: str, query: str) -> str:
    user = "ledger" if db == "ledger-db" else "statements"
    return run(["docker", "compose", "exec", "-T", db, "psql", "-U", user, "-d", user, "-At", "-c", query]).strip()


def http(url: str) -> tuple[int, str]:
    try:
        with urllib.request.urlopen(url, timeout=3) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, ""
    except (urllib.error.URLError, ConnectionError, TimeoutError, OSError):
        return 0, ""


def wait(what: str, timeout_s: float, condition) -> None:
    started = time.monotonic()
    while time.monotonic() - started < timeout_s:
        try:
            if condition():
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise TimeoutError(f"timed out waiting for {what}")


def retries_by_reason() -> dict[str, float]:
    """In-request retries so far, from the API's Prometheus endpoint."""
    status, body = http("http://localhost:8080/actuator/prometheus")
    counts: dict[str, float] = {}
    for line in body.splitlines():
        match = re.match(r'ledger_transfer_retries_total\{.*reason="([^"]+)".*\}\s+(\S+)', line)
        if match:
            counts[match.group(1)] = counts.get(match.group(1), 0) + float(match.group(2))
    return counts


def drained() -> bool:
    if sql("ledger-db", "SELECT count(*) FROM outbox WHERE published_at IS NULL") != "0":
        return False
    outbox = sql("ledger-db", "SELECT count(*) FROM outbox")
    return sql("statements-db", "SELECT count(*) FROM inbox") == outbox


def commit_to_statement_ms(start_ms: int, end_ms: int) -> dict:
    row = sql("statements-db", f"""
        SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP
               (ORDER BY extract(epoch FROM applied_at - posted_at) * 1000), count(*)
          FROM statement_lines
         WHERE posted_at BETWEEN to_timestamp({start_ms} / 1000.0) AND to_timestamp({end_ms} / 1000.0)""")
    percentiles, count = row.split("|")
    p50, p95, p99 = (round(float(v), 1) for v in percentiles.strip("{}").split(","))
    return {"p50": p50, "p95": p95, "p99": p99, "lines": int(count)}


def start_api(isolation: str) -> None:
    run(COMPOSE + ["up", "-d", "--wait"], env={"LEDGER_POSTING_ISOLATION": isolation})
    wait("the API", 120, lambda: http("http://localhost:8080/actuator/health")[0] == 200)
    wait("a relay leader", 60, lambda: http("http://localhost:8082/actuator/health")[0] == 200)


def measure_started(name: str) -> bool:
    return sql("ledger-db", f"SELECT count(*) FROM transfers WHERE idempotency_key LIKE 'lat-{name}-measure-%'") != "0"


def one_trial(isolation: str, shape: str, rate: int, trial: int) -> dict:
    name = f"{isolation}-{shape}-{rate}-t{trial}"
    k6 = subprocess.Popen(
        ["docker", "compose", "--profile", "tools", "run", "--rm",
         "-e", f"RATE={rate}", "-e", f"SHAPE={shape}", "-e", f"HOT_SHARE={HOT_SHARE}",
         "-e", f"WARMUP={WARMUP}", "-e", f"DURATION={DURATION}", "-e", f"RUN_NAME={name}", "-e", f"LABEL={isolation}",
         "k6", "run", "--quiet", "/bench/k6/latency.js"],
        # To a file, not a pipe: an unread pipe can fill up and stall k6 while we wait below.
        cwd=ROOT, stdout=subprocess.DEVNULL, stderr=(TMP / f"{name}.k6.log").open("w"))
    # Count server retries over the measured window only: not seeding, not warm-up.
    wait("the measured phase to start", 600, lambda: k6.poll() is not None or measure_started(name))
    if k6.poll() is not None:
        raise RuntimeError(f"k6 exited before measuring {name}: see bench/tmp/latency/{name}.k6.log")
    before = retries_by_reason()
    if k6.wait() != 0:
        raise RuntimeError(f"k6 failed for {name}: see bench/tmp/latency/{name}.k6.log")
    after = retries_by_reason()
    result = json.loads((TMP / f"{name}.json").read_text())
    wait("the pipeline to drain", 300, drained)
    result["trial"] = trial
    result["isolation"] = isolation
    result["server_retries"] = {k: round(after.get(k, 0) - before.get(k, 0)) for k in set(before) | set(after)}
    result["commit_to_statement_ms"] = commit_to_statement_ms(result["measure_start_ms"], result["measure_end_ms"])
    busy = result["status_counts"].get("busy", 0)
    print(f"{name}: {result['achieved_rps']:.0f} req/s, p50 {result['latency_ms']['all']['p50']} ms, "
          f"p99 {result['latency_ms']['all']['p99']} ms, busy {busy}, retries {result['server_retries']}, "
          f"commit->statement p95 {result['commit_to_statement_ms']['p95']} ms", flush=True)
    return result


def summarize(runs: list[dict]) -> list[dict]:
    """Median of the trials for each (isolation, shape, rate)."""
    groups: dict[tuple, list[dict]] = {}
    for r in runs:
        groups.setdefault((r["isolation"], r["shape"], r["rate"]), []).append(r)
    rows = []
    for (isolation, shape, rate), trials in groups.items():
        def med(f):
            return round(statistics.median(f(t) for t in trials), 1)
        requests = sum(t["requests"] for t in trials)
        retries = sum(sum(t["server_retries"].values()) for t in trials)
        rows.append({
            "isolation": isolation, "shape": shape, "offered_rps": rate, "trials": len(trials),
            "achieved_rps": med(lambda t: t["achieved_rps"]),
            "p50_ms": med(lambda t: t["latency_ms"]["all"]["p50"]),
            "p95_ms": med(lambda t: t["latency_ms"]["all"]["p95"]),
            "p99_ms": med(lambda t: t["latency_ms"]["all"]["p99"]),
            "busy_pct": round(100 * sum(t["status_counts"].get("busy", 0) for t in trials) / max(requests, 1), 2),
            "error_pct": round(100 * sum(t["status_counts"].get("error", 0) for t in trials) / max(requests, 1), 2),
            "retries_per_1k": round(1000 * retries / max(requests, 1), 1),
            "dropped_iterations": sum(t.get("dropped_iterations", 0) for t in trials),
            "commit_to_statement_p95_ms": med(lambda t: t["commit_to_statement_ms"]["p95"]),
        })
    return rows


def main() -> int:
    TMP.mkdir(parents=True, exist_ok=True)
    for stale in list(TMP.glob("*.json")) + list(TMP.glob("*.k6.log")):
        stale.unlink()
    started = datetime.now(timezone.utc)

    runs = []
    for isolation in ISOLATIONS:
        # Each mode starts from empty databases, so neither runs on the other's leftover rows.
        run(COMPOSE + ["--profile", "tools", "--profile", "observability", "down", "-v"], check=False)
        start_api(isolation)
        for shape in SHAPES:
            for rate in RATES:
                for trial in range(1, TRIALS + 1):
                    runs.append(one_trial(isolation, shape, rate, trial))

    machine = machine_info()
    result = {
        "kind": "latency",
        "date": started.isoformat(timespec="seconds"),
        "config": {"isolations": ISOLATIONS, "shapes": SHAPES, "rates": RATES, "trials": TRIALS,
                   "warmup_s": WARMUP, "duration_s": DURATION, "hot_share": float(HOT_SHARE)},
        "machine": machine,
        "images": image_versions(ROOT),
        "summary": summarize(runs),
        "runs": runs,
    }
    tag = os.environ.get("RESULT_TAG", "")
    out = ROOT / "bench" / "results" / f"{started.strftime('%Y%m%d')}-{machine['id']}-latency{'-' + tag if tag else ''}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(result, indent=2))
    print(f"results written to {out.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
