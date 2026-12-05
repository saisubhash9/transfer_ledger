"""Compare a chaos run's client log with the ledger, Kafka and statements."""

import argparse
from collections import Counter, defaultdict
from dataclasses import dataclass
import json
from pathlib import Path
import subprocess
import sys


LEDGER_SQL = [
    "docker", "compose", "exec", "-T", "ledger-db", "psql", "-U", "ledger", "-d", "ledger", "-At",
]
STATEMENTS_SQL = [
    "docker", "compose", "exec", "-T", "statements-db", "psql", "-U", "statements", "-d", "statements", "-At",
]
KAFKA = ["docker", "compose", "exec", "-T", "kafka"]
TOPIC = "ledger.transfer-posted.v1"
DLT = f"{TOPIC}.DLT"

Entry = tuple[int, str, int, int]
AccountTotals = dict[str, tuple[int, int, int]]


@dataclass
class Transfer:
    id: str
    status: str
    amount: int


@dataclass
class Ledger:
    transfers: dict[str, list[Transfer]]
    entries: list[Entry]
    totals: AccountTotals
    outbox_rows: int
    unpublished: int
    failed: int


@dataclass
class Statements:
    lines: list[Entry]
    totals: AccountTotals
    inbox: int


@dataclass
class TopicRead:
    lines: int
    distinct_ids: int
    missing_ids: int


def command_output(result):
    if result.returncode != 0:
        message = (result.stderr.strip() or result.stdout.strip())[:500]
        raise RuntimeError(f"{' '.join(result.args[:6])} exited {result.returncode}: {message}")
    return result.stdout


def query(database, sql):
    result = subprocess.run([*database, "-F", "\t", "-c", sql], capture_output=True, text=True)
    return [line.split("\t") for line in command_output(result).splitlines()]


def check_sql():
    sql = Path(__file__).with_name("check.sql").read_text(encoding="utf-8")
    # psql otherwise continues after errors in SQL read from stdin.
    result = subprocess.run(
        [*LEDGER_SQL, "-v", "ON_ERROR_STOP=1"], input=sql, capture_output=True, text=True,
    )
    return command_output(result).splitlines()


def entry_rows(rows):
    return [(int(entry_id), account, int(amount), int(balance)) for entry_id, account, amount, balance in rows]


def account_totals(rows):
    return {account: (int(debits), int(credits), int(count)) for account, debits, credits, count in rows}


def read_ledger():
    transfers = defaultdict(list)
    for key, transfer_id, status, amount in query(LEDGER_SQL, """
        SELECT idempotency_key, id, status, amount_minor FROM transfers
    """):
        transfers[key].append(Transfer(transfer_id, status, int(amount)))

    entries = entry_rows(query(LEDGER_SQL, """
        SELECT id, account_id, amount_minor, balance_after_minor FROM journal_entries
    """))
    totals = account_totals(query(LEDGER_SQL, """
        SELECT account_id,
               coalesce(sum(-amount_minor) FILTER (WHERE amount_minor < 0), 0),
               coalesce(sum(amount_minor) FILTER (WHERE amount_minor > 0), 0),
               count(*)
          FROM journal_entries
         GROUP BY account_id
    """))
    [counts] = query(LEDGER_SQL, """
        SELECT count(*) FILTER (WHERE event_type = 'TransferPosted'),
               count(*) FILTER (WHERE published_at IS NULL),
               count(*) FILTER (WHERE failed_at IS NOT NULL)
          FROM outbox
    """)
    outbox_rows, unpublished, failed = map(int, counts)
    return Ledger(dict(transfers), entries, totals, outbox_rows, unpublished, failed)


def read_statements():
    lines = entry_rows(query(STATEMENTS_SQL, """
        SELECT entry_id, account_id, amount_minor, balance_after_minor FROM statement_lines
    """))
    totals = account_totals(query(STATEMENTS_SQL, """
        SELECT account_id, sum(debits_minor), sum(credits_minor), sum(entry_count)
          FROM daily_totals
         GROUP BY account_id
    """))
    [[inbox]] = query(STATEMENTS_SQL, "SELECT count(*) FROM inbox")
    return Statements(lines, totals, int(inbox))


def kafka_offsets(topic):
    result = subprocess.run(
        [*KAFKA, "/opt/kafka/bin/kafka-get-offsets.sh",
         "--bootstrap-server", "localhost:9092", "--topic", topic],
        capture_output=True, text=True,
    )
    if topic == DLT:
        message = (result.stdout + result.stderr).lower()
        if ("could not match any topic-partitions" in message
                or "unknowntopicorpartition" in message
                or "unknown_topic_or_partition" in message
                or (topic.lower() in message and "does not exist" in message)):
            return 0

    count = 0
    for line in command_output(result).splitlines():
        name, partition, offset = line.split(":")
        if name != topic or not partition.isdecimal() or not offset.isdecimal():
            raise ValueError(f"unexpected Kafka offset line for {topic}: {line!r}")
        count += int(offset)
    return count


def consume_event_ids(timeout_ms):
    result = subprocess.run(
        [*KAFKA, "/opt/kafka/bin/kafka-console-consumer.sh",
         "--bootstrap-server", "localhost:9092", "--topic", TOPIC, "--from-beginning",
         "--timeout-ms", str(timeout_ms), "--formatter-property", "print.headers=true",
         "--formatter-property", "print.key=false", "--formatter-property", "print.value=false"],
        capture_output=True, text=True,
    )
    # The consumer can report an idle timeout when it reaches the end of the topic.
    output = result.stdout if "TimeoutException" in result.stderr else command_output(result)
    lines = output.splitlines()
    event_ids = set()
    missing_ids = 0
    for line in lines:
        event_id = ""
        for header in line.split(","):
            name, _, value = header.partition(":")
            if name == "event_id":
                event_id = value
                break
        if event_id:
            event_ids.add(event_id)
        else:
            missing_ids += 1
    return TopicRead(len(lines), len(event_ids), missing_ids)


def read_ops(path):
    ops = {}
    with path.open(encoding="utf-8") as log:
        for line_number, line in enumerate(log, start=1):
            if not line.startswith("OP "):
                continue
            try:
                op = json.loads(line[3:])
                key = op["key"]
                if key in ops:
                    raise ValueError(f"duplicate op key {key!r}")
                ops[key] = op
            except (ValueError, KeyError, TypeError) as error:
                raise ValueError(f"{path}:{line_number}: {error}") from error
    return ops


def load_summary(ops):
    by_kind = Counter()
    by_outcome = Counter()
    statuses = Counter()
    http_requests = 0
    client_retries = 0
    replayed = 0
    for op in ops.values():
        by_kind[op["kind"]] += 1
        by_outcome[str(op["outcome"])] += 1
        statuses.update(op["statuses"])
        http_requests += op["requests"]
        # Each kind has a fixed number of initial sends, including deliberate duplicates.
        initial_sends = 1 if op["kind"] == "single" else 2
        client_retries += op["requests"] - initial_sends
        replayed += op["replayed"]
    return {
        "ops": len(ops),
        "by_kind": dict(by_kind),
        "by_outcome": dict(by_outcome),
        "http_requests": http_requests,
        "client_retries": client_retries,
        "replayed_responses": replayed,
        "status_counts": dict(statuses),
    }


def op_checks(ops, transfers):
    final_statuses = {201: "posted", 422: "rejected"}
    known = mismatched = unexpected = 0
    unknown = unknown_with_rows = unknown_with_multiple_rows = 0
    reuses = bad_reuses = wrong_amounts = 0

    for key, op in ops.items():
        rows = transfers.get(key, [])
        outcome = op["outcome"]
        if outcome in final_statuses:
            known += 1
            if len(rows) != 1 or rows[0].status != final_statuses[outcome] or rows[0].id != op["transfer_id"]:
                mismatched += 1
        elif outcome == "unknown":
            unknown += 1
            if rows:
                unknown_with_rows += 1
            if len(rows) > 1:
                unknown_with_multiple_rows += 1
        else:
            unexpected += 1

        if op["kind"] == "reuse":
            reuses += 1
            if op["reuse_status"] != 409:
                bad_reuses += 1
            if len(rows) != 1 or rows[0].amount != op["amount"]:
                wrong_amounts += 1

    return [
        check("every_op_has_one_transfer", mismatched == unexpected == 0,
              f"{known} known, {mismatched} mismatched, {unexpected} unexpected outcomes"),
        check("unknown_ops", unknown == 0,
              f"{unknown} unknown, {unknown_with_rows} with rows, {unknown_with_multiple_rows} with multiple rows"),
        check("key_reuse_rejected", bad_reuses == wrong_amounts == 0,
              f"{reuses} reuses, {bad_reuses} without 409, {wrong_amounts} missing or wrong stored amount"),
    ]


def check(name, passed, detail):
    return {"name": name, "pass": passed, "detail": detail}


def check_faults(facts):
    """Every planned fault must be recorded as having happened. A missing fact fails the check."""
    minimums = (
        ("relay_faults_fired", "relay", 3),
        ("consumer_faults_fired", "consumer", 2),
        ("statements_db_outage_s", "outage s", 30),
        ("ledger_db_restarts", "restarts", 1),
    )
    passed = True
    details = []
    for key, label, minimum in minimums:
        if key not in facts:
            passed = False
            details.append(f"{label} missing")
            continue
        actual = facts[key]
        if actual < minimum:
            passed = False
        details.append(f"{label} {actual}/{minimum}")
    return check("faults_fired", passed, ", ".join(details))


def reconcile(ops, facts):
    violations = check_sql()
    ledger = read_ledger()
    statements = read_statements()
    records = kafka_offsets(TOPIC)
    dlt_records = kafka_offsets(DLT)
    topic_read = consume_event_ids(15_000)
    if topic_read.lines != records:
        topic_read = consume_event_ids(30_000)

    checks = [check("check_sql", not violations, f"{len(violations)} violations")]
    if "transfers" in facts:
        dropped = facts.get("k6_dropped_iterations", 0)
        checks.append(check("all_ops_started", len(ops) == facts["transfers"],
                            f"{len(ops)} of {facts['transfers']} logged, k6 dropped {dropped} iterations"))
    if "k6_exit_code" in facts:
        checks.append(check("k6_completed", facts["k6_exit_code"] == 0, f"k6 exit code {facts['k6_exit_code']}"))
    checks.extend(op_checks(ops, ledger.transfers))

    seed_count = other_count = 0
    transfer_statuses = Counter()
    for key, rows in ledger.transfers.items():
        transfer_statuses.update(row.status for row in rows)
        if key.startswith("seed-"):
            seed_count += len(rows)
        elif key not in ops:
            other_count += len(rows)
    checks.append(check("nothing_else_posted", other_count == 0, f"{other_count} unlogged non-seed transfers"))
    if "seed_transfers" in facts:
        expected = facts["seed_transfers"]
        checks.append(check("seed_complete", seed_count == expected, f"{seed_count} of {expected} seed transfers"))
    else:
        checks.append(check("seed_complete", True, "not provided"))
    checks.append(check("outbox_drained", ledger.unpublished == ledger.failed == 0,
                        f"{ledger.unpublished} unpublished, {ledger.failed} failed"))

    distinct = topic_read.distinct_ids
    republished = records - distinct
    topic_read_complete = topic_read.lines == records and topic_read.missing_ids == 0
    checks.append(check("kafka_republished", topic_read_complete and republished > 0,
                        f"{records} records, {distinct} distinct IDs, {republished} republished"))
    kafka_detail = f"{distinct} distinct IDs, {ledger.outbox_rows} outbox rows"
    if topic_read.lines != records:
        kafka_detail += f", read {topic_read.lines} of {records} records after retry"
    if topic_read.missing_ids:
        kafka_detail += f", {topic_read.missing_ids} without event_id"
    checks.append(check("kafka_complete", topic_read_complete and distinct == ledger.outbox_rows, kafka_detail))

    entry_count = len(ledger.entries)
    line_count = len(statements.lines)
    checks.append(check("applied_once", statements.inbox == ledger.outbox_rows and line_count == entry_count,
                        f"{statements.inbox}/{ledger.outbox_rows} inbox/outbox, {line_count}/{entry_count} lines/entries"))
    journal_set = set(ledger.entries)
    statement_set = set(statements.lines)
    missing_in_statements = len(journal_set - statement_set)
    missing_in_ledger = len(statement_set - journal_set)
    checks.append(check("statement_lines_match", missing_in_statements == missing_in_ledger == 0,
                        f"{missing_in_statements} missing in statements, {missing_in_ledger} missing in ledger"))

    accounts = ledger.totals.keys() | statements.totals.keys()
    mismatches = sum(ledger.totals.get(account) != statements.totals.get(account) for account in accounts)
    checks.append(check("daily_totals_match", mismatches == 0, f"{mismatches} of {len(accounts)} accounts differ"))
    checks.append(check("dlt_empty", dlt_records == 0, f"{dlt_records} DLT records"))
    checks.append(check_faults(facts))

    return {
        "kind": "chaos",
        "pass": all(result["pass"] for result in checks),
        "run": facts,
        "load": load_summary(ops),
        "ledger": {
            "transfers": sum(transfer_statuses.values()),
            "posted": transfer_statuses["posted"],
            "rejected": transfer_statuses["rejected"],
            "journal_entries": entry_count,
            "outbox_rows": ledger.outbox_rows,
        },
        "kafka": {"records": records, "distinct_event_ids": distinct, "republished": republished, "dlt_records": dlt_records},
        "statements": {
            "inbox": statements.inbox,
            "lines": line_count,
            "duplicate_applications": sum(count for _, _, count in statements.totals.values()) - entry_count,
        },
        "checks": checks,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ops", required=True, type=Path)
    parser.add_argument("--facts", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()

    try:
        ops = read_ops(args.ops)
        facts = json.loads(args.facts.read_text(encoding="utf-8"))
        if not isinstance(facts, dict):
            raise ValueError("facts must be a JSON object")
        report = reconcile(ops, facts)
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    except (OSError, RuntimeError, ValueError, KeyError, TypeError) as error:
        print(f"reconcile: {error}", file=sys.stderr)
        return 1

    print(f"{'Check':<25} {'Result':<6} Detail")
    for result in report["checks"]:
        status = "PASS" if result["pass"] else "FAIL"
        print(f"{result['name']:<25} {status:<6} {result['detail']}")
    return 0 if report["pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
