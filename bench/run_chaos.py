"""The correctness run (make chaos): load with retries and duplicates, faults during the load, then
a full reconciliation. Pass/fail. Latency numbers from this run mean nothing, by design.

Faults, while k6 sends TRANSFERS logical transfers at RATE per second:
  - the leading relay is crashed 3 times in the ack-before-mark window (the standby takes over),
  - the statement consumer is crashed 2 times after its DB commit, before its offset commit,
  - statements-db is stopped for 30 s,
  - ledger-db is restarted once.

Resets the Compose stack. Needs `make images` first (make chaos does it).
    TRANSFERS=10000 RATE=100 ACCOUNTS=1000 python3 bench/run_chaos.py
"""

import json
import os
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
TMP = ROOT / "bench" / "tmp" / "chaos"
TRANSFERS = int(os.environ.get("TRANSFERS", "10000"))
RATE = int(os.environ.get("RATE", "100"))
ACCOUNTS = int(os.environ.get("ACCOUNTS", "1000"))
FUNDING = int(os.environ.get("FUNDING", "150000"))
COMPOSE = ["docker", "compose", "--profile", "apps"]
RELAYS = {"relay-a": 8082, "relay-b": 8083}
TIMELINE: list[dict] = []
START = time.monotonic()


def log(message: str) -> None:
    elapsed = time.monotonic() - START
    print(f"[{elapsed:7.1f}s] {message}", flush=True)
    TIMELINE.append({"t": round(elapsed, 1), "event": message})


def run(args: list[str], env: dict | None = None, check: bool = True) -> str:
    result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, env={**os.environ, **(env or {})})
    if check and result.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} failed: {result.stderr[-800:]}")
    return result.stdout


def sql(db: str, query: str) -> str:
    user = "ledger" if db == "ledger-db" else "statements"
    return run(["docker", "compose", "exec", "-T", db, "psql", "-U", user, "-d", user, "-At", "-c", query]).strip()


def http(url: str, method: str = "GET") -> tuple[int, str]:
    request = urllib.request.Request(url, method=method)
    try:
        with urllib.request.urlopen(request, timeout=3) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except (urllib.error.URLError, ConnectionError, TimeoutError, OSError):
        return 0, ""


def wait(what: str, timeout_s: float, condition, interval_s: float = 0.25) -> float:
    """Polls until condition() is true. Returns the seconds it took."""
    started = time.monotonic()
    while time.monotonic() - started < timeout_s:
        try:
            if condition():
                return time.monotonic() - started
        except Exception:  # a database that is restarting answers with errors; keep polling
            pass
        time.sleep(interval_s)
    raise TimeoutError(f"timed out after {timeout_s} s waiting for {what}")


def answers(port: int) -> bool:
    """The process is up (any HTTP answer, even 503 while its database is down)."""
    return http(f"http://localhost:{port}/actuator/health")[0] != 0


def is_leader(relay: str) -> bool:
    status, body = http(f"http://localhost:{RELAYS[relay]}/actuator/metrics/ledger.relay.leader")
    return status == 200 and json.loads(body)["measurements"][0]["value"] == 1.0


def leader() -> str | None:
    leaders = [r for r in RELAYS if is_leader(r)]
    return leaders[0] if len(leaders) == 1 else None


def fault_count(service: str, point: str) -> int:
    logs = run(["docker", "compose", "logs", "--no-color", service], check=False)
    return logs.count(f"fault {point} fired")


def relay_crash(failovers: list[float]) -> None:
    wait("a single relay leader", 30, lambda: leader() is not None)
    current = leader()
    standby = next(r for r in RELAYS if r != current)
    before = fault_count(current, "relay-after-ack")
    http(f"http://localhost:{RELAYS[current]}/internal/faults/relay-after-ack", "POST")
    log(f"armed relay-after-ack on the leader, {current}")
    wait(f"{current} to halt", 60, lambda: fault_count(current, "relay-after-ack") > before, 0.05)
    took = wait(f"{standby} to take over", 30, lambda: is_leader(standby), 0.05)
    failovers.append(round(took, 2))
    log(f"{current} halted in the crash window; {standby} took over in {took:.2f} s")
    wait(f"{current} to restart", 90, lambda: answers(RELAYS[current]))
    log(f"{current} restarted (Docker restart policy) and is now the standby")


def consumer_crash() -> None:
    before = fault_count("statement-service", "consumer-after-commit")
    http("http://localhost:8081/internal/faults/consumer-after-commit", "POST")
    log("armed consumer-after-commit on statement-service")
    wait("the consumer to halt", 120, lambda: fault_count("statement-service", "consumer-after-commit") > before, 0.1)
    log("statement-service halted after a DB commit, before the offset commit")
    wait("statement-service to restart", 90, lambda: answers(8081))
    log("statement-service restarted")


def main() -> int:
    TMP.mkdir(parents=True, exist_ok=True)
    for stale in TMP.glob("*"):
        stale.unlink()
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    log("resetting the Compose stack")
    run(COMPOSE + ["--profile", "tools", "--profile", "observability", "down", "-v"], check=False)
    run(COMPOSE + ["up", "-d", "--wait"], env={"FAULT_ADMIN": "true"})
    for port in (8080, 8081, 8082, 8083):
        wait(f"port {port}", 120, lambda p=port: http(f"http://localhost:{p}/actuator/health")[0] == 200)
    wait("a relay leader", 30, lambda: leader() is not None)
    log(f"stack up; relay leader is {leader()}")

    k6_out = (TMP / "k6.out").open("w")
    k6 = subprocess.Popen(
        ["docker", "compose", "--profile", "tools", "run", "--rm",
         "-e", f"TRANSFERS={TRANSFERS}", "-e", f"RATE={RATE}", "-e", f"ACCOUNTS={ACCOUNTS}", "-e", f"RUN_ID={run_id}", "-e", f"FUNDING={FUNDING}",
         "k6", "run", "--log-format=raw", "--log-output=file=/bench/tmp/chaos/ops.log", "/bench/k6/chaos.js"],
        cwd=ROOT, stdout=k6_out, stderr=subprocess.STDOUT)
    log(f"k6 started: {TRANSFERS} transfers at {RATE}/s over {ACCOUNTS} seeded accounts")
    wait("seeding to finish and load to start", 900,
         lambda: int(sql("ledger-db", "SELECT count(*) FROM transfers WHERE idempotency_key LIKE 'op-%'")) > 0, 1)
    load_started = time.monotonic()
    log("load started")

    failovers: list[float] = []
    outage = {}

    def at(seconds: float) -> None:
        delay = load_started + seconds - time.monotonic()
        if delay > 0:
            time.sleep(delay)

    at(10); relay_crash(failovers)
    at(20); consumer_crash()
    at(30)
    run(["docker", "compose", "stop", "statements-db"])
    outage["stopped"] = time.monotonic()
    log("statements-db stopped")
    at(40); relay_crash(failovers)
    at(50)
    consumer_before = fault_count("statement-service", "consumer-after-commit")
    http("http://localhost:8081/internal/faults/consumer-after-commit", "POST")
    log("armed consumer-after-commit again (it fires once statements-db is back)")
    # Hold the outage at least 31 s from the moment the stop finished, not from its scheduled time.
    time.sleep(max(0.0, outage["stopped"] + 31 - time.monotonic()))
    run(["docker", "compose", "start", "statements-db"])
    outage_s = round(time.monotonic() - outage["stopped"], 1)
    log(f"statements-db started again after {outage_s} s")
    wait("the second consumer crash", 120,
         lambda: fault_count("statement-service", "consumer-after-commit") >= consumer_before + 1, 0.2)
    log("statement-service halted again after a DB commit")
    wait("statement-service to restart", 90, lambda: answers(8081))
    at(70)
    run(["docker", "compose", "restart", "ledger-db"])
    log("ledger-db restarted")
    at(80); relay_crash(failovers)

    log("waiting for k6 to finish")
    k6_exit = k6.wait()
    k6_out.close()
    log(f"k6 finished with exit code {k6_exit}")

    drained = wait("the outbox to drain", 300,
                   lambda: sql("ledger-db", "SELECT count(*) FROM outbox WHERE published_at IS NULL") == "0", 1)
    outbox_rows = sql("ledger-db", "SELECT count(*) FROM outbox WHERE event_type = 'TransferPosted'")
    caught_up = wait("statements to catch up", 300,
                     lambda: sql("statements-db", "SELECT count(*) FROM inbox") == outbox_rows, 1)
    log(f"drained in {drained:.0f} s, statements caught up in {caught_up:.0f} s")

    facts = {
        "run_id": run_id,
        "date": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "transfers": TRANSFERS, "rate": RATE, "accounts": ACCOUNTS, "funding_per_account": FUNDING,
        "seed_transfers": ACCOUNTS,
        "relay_faults_fired": sum(fault_count(r, "relay-after-ack") for r in RELAYS),
        "consumer_faults_fired": fault_count("statement-service", "consumer-after-commit"),
        "statements_db_outage_s": outage_s,
        "ledger_db_restarts": 1,
        "relay_failover_s": failovers,
        "k6_exit_code": k6_exit,
        "k6_dropped_iterations": int(json.loads((TMP / "k6-summary.json").read_text())["metrics"]
                                     .get("dropped_iterations", {}).get("values", {}).get("count", 0)),
        "drain_s": round(drained + caught_up, 1),
        "timeline": TIMELINE,
        "machine": machine_info(),
        "images": image_versions(ROOT),
    }
    (TMP / "facts.json").write_text(json.dumps(facts, indent=2))

    out = ROOT / "bench" / "results" / f"{run_id[:8]}-{facts['machine']['id']}-chaos.json"
    reconcile = subprocess.run([sys.executable, "bench/reconcile.py", "--ops", str(TMP / "ops.log"),
                                "--facts", str(TMP / "facts.json"), "--out", str(out)], cwd=ROOT)
    log(f"results written to {out.relative_to(ROOT)}")
    return reconcile.returncode


if __name__ == "__main__":
    sys.exit(main())
