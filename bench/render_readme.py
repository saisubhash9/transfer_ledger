"""Writes the README's results section from the newest bench/results/*.json files (make readme).

Every number in the README comes from a results file, so nothing is typed by hand.
The section lives between <!-- results:start --> and <!-- results:end -->.
"""

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "bench" / "results"
README = ROOT / "README.md"
START, END = "<!-- results:start -->", "<!-- results:end -->"


def newest(kind: str) -> tuple[Path, dict] | None:
    files = sorted(RESULTS.glob(f"*-{kind}.json"))
    return (files[-1], json.loads(files[-1].read_text())) if files else None


def newest_latency() -> tuple[list[Path], dict] | None:
    """The newest latency file plus any tagged extras from the same day and machine, merged."""
    files = sorted(RESULTS.glob("*-latency*.json"))
    if not files:
        return None
    prefix = files[-1].name.split("-latency")[0]
    # The untagged file first: its config describes the main sweep.
    same_run = sorted((f for f in files if f.name.startswith(prefix + "-latency")),
                      key=lambda f: (f.name != prefix + "-latency.json", f.name))
    merged = json.loads(same_run[0].read_text())
    for extra in same_run[1:]:
        merged["summary"] += json.loads(extra.read_text())["summary"]
    return same_run, merged


def machine_line(machine: dict) -> str:
    return (f"{machine['cpu']}, {machine['cores']} cores, {machine['memory_gb']} GB; Docker Desktop "
            f"{machine['docker_version']} with {machine['docker_cpus']} CPUs and {machine['docker_memory_gb']} GB. "
            "Everything (Postgres ×2, Kafka, the API, two relays, statement-service and k6) on that one machine.")


def chaos_section(path: Path, r: dict) -> list[str]:
    run, load, kafka = r["run"], r["load"], r["kafka"]
    by_kind = load["by_kind"]
    resent = by_kind.get("resend", 0) + by_kind.get("concurrent", 0)
    verdict = "**PASS**" if r["pass"] else "**FAIL**"
    outcomes = load["by_outcome"]
    lines = [
        "### Correctness under faults (`make chaos`)",
        "",
        f"{verdict}: {load['ops']:,} logical transfers at {run['rate']}/s over {run['accounts']:,} accounts "
        f"({outcomes.get('201', 0):,} posted, {outcomes.get('422', 0):,} rejected for insufficient funds), "
        f"{load['http_requests']:,} HTTP requests. {resent:,} were sent twice on purpose "
        f"({by_kind.get('concurrent', 0):,} of them at the same moment) and {by_kind.get('reuse', 0):,} reused a key "
        f"with a different body. During the load the leading relay was killed {run['relay_faults_fired']} times "
        f"in the ack-before-mark window, the consumer {run['consumer_faults_fired']} times after its DB commit, "
        f"statements-db was down for {run['statements_db_outage_s']:.0f} s and ledger-db restarted once.",
        "",
        "| Result | Value |",
        "|---|---|",
        f"| Events republished to Kafka by relay crashes | {kafka['republished']:,} |",
        f"| Events applied twice | {r['statements']['duplicate_applications']} |",
        f"| Transfers that disagree with the client's log | "
        f"{0 if next(c for c in r['checks'] if c['name'] == 'every_op_has_one_transfer')['pass'] else 'see checks'} |",
        f"| Balance or journal violations (`check.sql`) | "
        f"{next(c for c in r['checks'] if c['name'] == 'check_sql')['detail'].split()[0]} |",
        f"| Dead-lettered or quarantined events | {kafka['dlt_records']} |",
        f"| Relay failover after the leader died | {', '.join(f'{s:.1f} s' for s in run['relay_failover_s'])} |",
        f"| Time to drain after the load | {run['drain_s']:.0f} s |",
        "",
        "<details><summary>All reconciliation checks</summary>",
        "",
        "| Check | Result | Detail |",
        "|---|---|---|",
    ]
    lines += [f"| `{c['name']}` | {'pass' if c['pass'] else '**FAIL**'} | {c['detail']} |" for c in r["checks"]]
    lines += ["", "</details>", "", f"Source: [`{path.relative_to(ROOT)}`]({path.relative_to(ROOT)}). "
              + machine_line(run["machine"]), ""]
    return lines


def latency_section(paths: list[Path], r: dict) -> list[str]:
    c = r["config"]
    lines = [
        "### Latency, no faults (`make bench`)",
        "",
        f"Open-loop arrival rate, {c['warmup_s']} s warm-up then {c['duration_s']} s measured, median of "
        f"{c['trials']} trials. *Hot* sends {c['hot_share']:.0%} of transfers through one account. "
        "*Retries* are the server's own in-request retries (serialization failures, deadlocks, lock timeouts). "
        "*Commit → statement* is how long a posted transfer takes to appear in statement-service. *Dropped* counts "
        "iterations k6 could not start because all its virtual users were waiting (warm-up included), so the "
        "offered rate was not fully delivered.",
        "",
        "How to read it: row locks never fail a transfer; under a hot account they make transfers wait in line, which "
        "shows up as p99. SERIALIZABLE does not wait in line; it aborts conflicting transactions, so the cost shows up "
        "as retries and, past three attempts, 503s that the client must retry.",
        "",
        "| Isolation | Shape | Offered/s | Achieved/s | p50 ms | p95 ms | p99 ms | 503s | Retries per 1k | Dropped | Commit → statement p95 ms |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for s in sorted(r["summary"], key=lambda s: (s["shape"] != "uniform", s["offered_rps"], s["isolation"])):
        lines.append(f"| {s['isolation']} | {s['shape']} | {s['offered_rps']:,} | {s['achieved_rps']:,.0f} | "
                     f"{s['p50_ms']} | {s['p95_ms']} | {s['p99_ms']} | {s['busy_pct']}% | {s['retries_per_1k']} | "
                     f"{s['dropped_iterations']:,} | {s['commit_to_statement_p95_ms']:,.0f} |")
    sources = ", ".join(f"[`{p.relative_to(ROOT)}`]({p.relative_to(ROOT)})" for p in paths)
    lines += ["", f"Source: {sources}. " + machine_line(r["machine"]), ""]
    return lines


def main() -> int:
    body = []
    chaos = newest("chaos")
    latency = newest_latency()
    if chaos:
        body += chaos_section(*chaos)
    if latency:
        body += latency_section(*latency)
    if not body:
        print("no results in bench/results yet", file=sys.stderr)
        return 1
    text = README.read_text()
    if START not in text or END not in text:
        print(f"README.md needs {START} and {END} markers", file=sys.stderr)
        return 1
    before, rest = text.split(START, 1)
    _, after = rest.split(END, 1)
    README.write_text(before + START + "\n" + "\n".join(body) + END + after)
    print("README results section updated")
    return 0


if __name__ == "__main__":
    sys.exit(main())
