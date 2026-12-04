"""
SEQUENCE OF EVENTS + LOGIC:
1.) - Pick a fixed, repeatable set of test rows for each fragment (the first rows in key order
      that exist exactly once on Node 1 and on the fragment), so every run uses the same data.
    - Pre-flight checks: all nodes reachable, replication_log has the new columns, no leftover
      PENDING / FAILED log entries, and Node 1 and the fragment agree on the test rows.

2.) - Simulate the 4 failure cases (the node outage is simulated by FailureInjector, so no VM is
      stopped), each with CONCURRENT write transactions plus a concurrent reader:
        Case 1: replication to the central node fails (fragment -> Node 1, Node 1 down)
        Case 2: the central node recovers and replays the writes it missed
        Case 3: replication to a fragment fails (Node 1 -> fragment, fragment down)
        Case 4: the fragment recovers and replays the writes it missed
      Concurrent writers hit different rows and also the SAME row, so recovery is shown with
      transactions executing at the same time.

3.) - For every run, verify user shielding (every write returns success, nothing raised to the
      user, reads on the surviving node keep working) and, for Cases 2 and 4, that after recovery
      both nodes hold identical values for every row and no PENDING / FAILED entries are left.

4.) - Restore the original values, remove this run's log entries, repeat each case --runs times
      for each fragment, print a summary, and save the results to
      logs/recovery_results.json and logs/recovery_results.txt (for the report appendix).

Usage:
    python failure_cases.py                      # 4 cases x node2/node3 x 3 runs
    python failure_cases.py --runs 5 --fragments node2 --cases 1 2
    python failure_cases.py --clear-log          # wipe leftover replication_log entries first
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
import sys
import threading
import time
from typing import Any

from common import (
    ALL_NODES, CENTRAL_NODE, DEFAULT_CUTOFF_DATE, FRAGMENT_NODES,
    FailureInjector, InterleavingTracker, fetch_row, is_node_up,
    make_failure_aware_factory, make_pymysql_factory,
)
from recovery import RecoveryManager
from replication import write_with_replication
from retry_queue import RetryQueue


CASES: dict[int, dict[str, Any]] = {
    1: {"name": "Replication to the central node fails (fragment -> Node 1)",
        "direction": "to_central", "recover": False},
    2: {"name": "Central node recovers and replays the writes it missed",
        "direction": "to_central", "recover": True},
    3: {"name": "Replication to a fragment fails (Node 1 -> fragment)",
        "direction": "to_fragment", "recover": False},
    4: {"name": "Fragment recovers and replays the writes it missed",
        "direction": "to_fragment", "recover": True},
}

real = make_pymysql_factory()   # never affected by the failure injector (used to inspect/cleanup)


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #

def pick_rows(fragment: str, count: int) -> list[dict[str, Any]]:
    """Deterministic test rows: first rows in key order that are unique on Node 1 and the fragment."""
    conn = real(fragment)
    try:
        conn.execute(
            """
            SELECT service_rdt_id, service_date, stop_station_name, stop_arrival_delay
              FROM train_services
             WHERE stop_arrival_delay IS NOT NULL AND stop_station_name IS NOT NULL
             ORDER BY service_rdt_id, service_date, stop_station_name
             LIMIT 60
            """
        )
        candidates = conn.fetchall()
        conn.commit()
    finally:
        conn.close()

    def occurrences(node: str, key: tuple) -> int:
        c = real(node)
        try:
            c.execute(
                "SELECT COUNT(*) FROM train_services "
                "WHERE service_rdt_id = %s AND service_date = %s AND stop_station_name = %s", key)
            n = c.fetchall()[0][0]
            c.commit()
            return int(n)
        finally:
            c.close()

    chosen: list[dict[str, Any]] = []
    for rid, date, station, delay in candidates:
        key = (rid, date, station)
        if occurrences(CENTRAL_NODE, key) == 1 and occurrences(fragment, key) == 1:
            chosen.append({"rid": int(rid), "date": str(date), "station": station, "delay": int(delay)})
        if len(chosen) == count:
            break
    return chosen


def delay_on(node: str, row: dict[str, Any]) -> Any:
    r = fetch_row(node, row["rid"], row["station"], real)
    return r["stop_arrival_delay"] if r else "ROW MISSING"


def consistent(rows: list[dict[str, Any]], a: str, b: str) -> tuple[bool, list[str]]:
    bad = [f"{r['rid']}: {a}={delay_on(a, r)} vs {b}={delay_on(b, r)}"
           for r in rows if delay_on(a, r) != delay_on(b, r)]
    return (not bad, bad)


def outstanding_for(node: str, txn_ids: list[str]) -> dict[str, int]:
    """Status counts of the given transactions' entries in `node`'s replication_log."""
    if not txn_ids:
        return {}
    marks = ", ".join(["%s"] * len(txn_ids))
    conn = real(node)
    try:
        conn.execute(f"SELECT status, COUNT(*) FROM replication_log WHERE txn_id IN ({marks}) GROUP BY status",
                     tuple(txn_ids))
        out = {s: int(n) for s, n in conn.fetchall()}
        conn.commit()
        return out
    finally:
        conn.close()


def count_outstanding_everywhere() -> int:
    total = 0
    for node in ALL_NODES:
        conn = real(node)
        try:
            conn.execute("SELECT COUNT(*) FROM replication_log WHERE status IN ('PENDING','FAILED')")
            total += int(conn.fetchall()[0][0])
            conn.commit()
        finally:
            conn.close()
    return total


def clear_logs() -> None:
    for node in ALL_NODES:
        conn = real(node)
        try:
            conn.execute("DELETE FROM replication_log")
            conn.commit()
        finally:
            conn.close()


# --------------------------------------------------------------------------- #
# One run of one case
# --------------------------------------------------------------------------- #

def run_one(case_no: int, fragment: str, run_no: int, rows: list[dict[str, Any]],
            args: argparse.Namespace) -> dict[str, Any]:
    case = CASES[case_no]
    origin = fragment if case["direction"] == "to_central" else CENTRAL_NODE
    target = CENTRAL_NODE if origin == fragment else fragment

    tracker = InterleavingTracker()
    injector = FailureInjector()
    factory = make_failure_aware_factory(real, injector)
    rq = RetryQueue(factory, tracker, max_retries=2, base_delay=0.2)
    rm = RecoveryManager(factory, tracker, retry_queue=rq, poll_interval=0.2)

    checks: list[dict[str, Any]] = []
    metrics: dict[str, Any] = {}
    error: str | None = None
    txn_ids: list[str] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "passed": bool(ok), "detail": detail})

    n_writers = args.writers
    plan = [(j, rows[j % len(rows)]) for j in range(n_writers)]            # rows 0,1,2,0,1 -> same-row pairs
    written: dict[int, set[int]] = {}
    for j, row in plan:
        written.setdefault(row["rid"], set()).add(row["delay"] + 1000 + run_no * 10 + j)

    started = time.perf_counter()
    try:
        rq.start()
        if case["recover"]:
            rm.start()

        injector.take_down(target)
        tracker.record("TEST", target, "NODE_DOWN", "failure injected by test")
        if case["recover"]:
            time.sleep(0.5)   # let the monitor observe the outage

        # ---- concurrent transactions during the outage ----
        results: list[Any] = [None] * n_writers
        errors: list[str] = []
        barrier = threading.Barrier(n_writers)
        reads = {"ok": 0, "err": 0}
        stop_reader = threading.Event()

        def writer(j: int, row: dict[str, Any]) -> None:
            try:
                barrier.wait()
                results[j] = write_with_replication(
                    factory, origin_node=origin, service_rdt_id=row["rid"], service_date=row["date"],
                    stop_station_name=row["station"], new_delay=row["delay"] + 1000 + run_no * 10 + j,
                    cutoff_date=DEFAULT_CUTOFF_DATE, tracker=tracker, retry_queue=rq,
                )
            except Exception as exc:
                errors.append(f"{type(exc).__name__}: {exc}")

        def reader() -> None:
            while not stop_reader.is_set():
                for row in rows:
                    try:
                        fetch_row(origin, row["rid"], row["station"], factory)
                        reads["ok"] += 1
                    except Exception:
                        reads["err"] += 1
                time.sleep(0.01)

        threads = [threading.Thread(target=writer, args=(j, row)) for j, row in plan]
        rt = threading.Thread(target=reader)
        rt.start()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        time.sleep(0.1)
        stop_reader.set()
        rt.join()

        txn_ids = [r.txn_id for r in results if r is not None]

        # ---- user shielding + failure behaviour ----
        check("every user write returned success; nothing was raised to the user",
              not errors and all(r is not None and r.success for r in results),
              "; ".join(errors))
        check(f"no write reached the failed node ({target}) immediately",
              all(r is not None and not r.replicated for r in results))
        check(f"reads on {origin} kept working during the outage",
              reads["ok"] > 0 and reads["err"] == 0, f"ok={reads['ok']} errors={reads['err']}")
        check(f"{origin} holds one of the newly written values for every row",
              all(delay_on(origin, row) in written[row["rid"]] for row in rows))
        check(f"{target} still holds the old values while it is down",
              all(delay_on(target, row) == row["delay"] for row in rows))
        pending_now = outstanding_for(origin, txn_ids)
        not_applied = sum(n for s, n in pending_now.items() if s != "APPLIED")
        check("every missed write is recorded in the log (PENDING / FAILED)",
              not_applied == n_writers, f"log status counts: {pending_now}")

        time.sleep(args.outage)
        metrics["log_status_before_recovery"] = outstanding_for(origin, txn_ids)

        # ---- recovery ----
        tracker.record("TEST", target, "NODE_UP", "failure cleared by test")
        injector.bring_up(target)

        if case["recover"]:
            t0 = time.perf_counter()
            deadline = t0 + args.recovery_timeout
            while time.perf_counter() < deadline:
                st = outstanding_for(origin, txn_ids)
                if st.get("APPLIED", 0) == n_writers:
                    break
                time.sleep(0.05)
            metrics["recovery_seconds"] = round(time.perf_counter() - t0, 2)
            final = outstanding_for(origin, txn_ids)
            metrics["log_status_after_recovery"] = final

            check("all missed writes were replayed (no PENDING / FAILED left)",
                  final.get("APPLIED", 0) == n_writers, f"log status counts: {final}")
            ok, bad = consistent(rows, CENTRAL_NODE, fragment)
            check("Node 1 and the fragment hold identical values for every row", ok, "; ".join(bad))
            actions = {e["action"] for e in tracker.timeline()}
            check("timeline records the node coming back (NODE_UP)", "NODE_UP" in actions)
            metrics["replayed_by_recovery"] = sum(1 for e in tracker.timeline() if e["action"] == "RECOVERY_REPLAY")
            metrics["retries_by_queue"] = sum(1 for e in tracker.timeline() if e["action"] == "RETRY")
        metrics["reads_during_outage"] = reads["ok"]

    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
        check("run completed without an unexpected error", False, error)
    finally:
        # stop background threads first, then restore data so nothing re-dirties it
        for stopper in (rm.stop, rq.stop):
            try:
                stopper()
            except Exception:
                pass
        injector.bring_up(target)
        cleanup_ok = True
        for node in (CENTRAL_NODE, fragment):
            try:
                conn = real(node)
                try:
                    for row in rows:
                        conn.execute(
                            "UPDATE train_services SET stop_arrival_delay = %s WHERE service_rdt_id = %s "
                            "AND service_date = %s AND stop_station_name = %s",
                            (row["delay"], row["rid"], row["date"], row["station"]))
                    for txn in txn_ids:
                        conn.execute("DELETE FROM replication_log WHERE txn_id = %s", (txn,))
                    conn.commit()
                finally:
                    conn.close()
            except Exception:
                cleanup_ok = False
        metrics["cleanup_ok"] = cleanup_ok

    metrics["duration_seconds"] = round(time.perf_counter() - started, 2)
    passed = bool(checks) and all(c["passed"] for c in checks) and cleanup_ok
    return {
        "case": case_no, "case_name": case["name"], "fragment": fragment, "run": run_no,
        "origin": origin, "target": target, "passed": passed, "checks": checks,
        "metrics": metrics, "error": error, "timeline": tracker.timeline(),
        "human_log": tracker.render_human_log(
            title=f"Case {case_no} | {fragment} | run {run_no}: {case['name']}"),
    }


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #

def preflight(fragments: list[str], row_count: int, clear: bool) -> dict[str, list[dict[str, Any]]] | None:
    for node in ALL_NODES:
        if not is_node_up(node, real):
            print(f"Pre-flight failed: {node} is not reachable. Start the VM / check the port.")
            return None
    try:
        for node in ALL_NODES:
            conn = real(node)
            try:
                conn.execute("SELECT service_date, last_attempt_at FROM replication_log LIMIT 1")
                conn.fetchall()
                conn.commit()
            finally:
                conn.close()
    except Exception as exc:
        print(f"Pre-flight failed: replication_log is missing or outdated ({exc}).\n"
              f"Run: python log_setup.py --reset")
        return None

    if clear:
        clear_logs()
    leftover = count_outstanding_everywhere()
    if leftover:
        print(f"Pre-flight failed: {leftover} PENDING/FAILED entries are already in the logs.\n"
              f"Run again with --clear-log to delete them (they would be replayed during the tests).")
        return None

    rows_by_fragment: dict[str, list[dict[str, Any]]] = {}
    for fragment in fragments:
        rows = pick_rows(fragment, row_count)
        if len(rows) < row_count:
            print(f"Pre-flight failed: found only {len(rows)} usable rows on {fragment} (need {row_count}).")
            return None
        ok, bad = consistent(rows, CENTRAL_NODE, fragment)
        if not ok:
            print(f"Pre-flight failed: Node 1 and {fragment} already disagree on the test rows: {bad}")
            return None
        rows_by_fragment[fragment] = rows
    return rows_by_fragment


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the 4 failure/recovery cases (repeatable).")
    parser.add_argument("--runs", type=int, default=3, help="runs per case per fragment (default 3)")
    parser.add_argument("--fragments", nargs="+", default=list(FRAGMENT_NODES), choices=FRAGMENT_NODES)
    parser.add_argument("--cases", nargs="+", type=int, default=[1, 2, 3, 4], choices=[1, 2, 3, 4])
    parser.add_argument("--writers", type=int, default=5, help="concurrent write transactions per run")
    parser.add_argument("--rows", type=int, default=3, help="test rows per fragment")
    parser.add_argument("--outage", type=float, default=1.5, help="seconds the node stays down after the writes")
    parser.add_argument("--recovery-timeout", type=float, default=20.0)
    parser.add_argument("--out-dir", default="logs")
    parser.add_argument("--clear-log", action="store_true", help="delete ALL replication_log entries first")
    args = parser.parse_args()

    rows_by_fragment = preflight(args.fragments, args.rows, args.clear_log)
    if rows_by_fragment is None:
        return 2

    print("Test rows (fixed, so runs are repeatable):")
    for frag, rows in rows_by_fragment.items():
        for r in rows:
            print(f"  {frag}: service_rdt_id={r['rid']} {r['date']} {r['station']} (delay {r['delay']})")
    print(f"Cutoff date: {DEFAULT_CUTOFF_DATE}\n")

    all_runs: list[dict[str, Any]] = []
    for fragment in args.fragments:
        for case_no in args.cases:
            for run_no in range(1, args.runs + 1):
                res = run_one(case_no, fragment, run_no, rows_by_fragment[fragment], args)
                all_runs.append(res)
                tag = "PASS" if res["passed"] else "FAIL"
                print(f"[{tag}] case {case_no} | {fragment} | run {run_no} | {res['metrics'].get('duration_seconds')}s")
                for c in res["checks"]:
                    if not c["passed"]:
                        print(f"        failed: {c['name']}  {c['detail']}")

    # ---- summary ----
    print("\n" + "=" * 78)
    print(f"{'Case':<6}{'Fragment':<10}{'Passed':<10}Description")
    print("-" * 78)
    for fragment in args.fragments:
        for case_no in args.cases:
            runs = [r for r in all_runs if r["case"] == case_no and r["fragment"] == fragment]
            ok = sum(1 for r in runs if r["passed"])
            print(f"{case_no:<6}{fragment:<10}{f'{ok}/{len(runs)}':<10}{CASES[case_no]['name']}")
    total_ok = sum(1 for r in all_runs if r["passed"])
    print("-" * 78)
    print(f"TOTAL: {total_ok}/{len(all_runs)} runs passed")

    # ---- save results ----
    os.makedirs(args.out_dir, exist_ok=True)
    json_path = os.path.join(args.out_dir, "recovery_results.json")
    txt_path = os.path.join(args.out_dir, "recovery_results.txt")
    with open(json_path, "w", encoding="utf-8") as fh:
        json.dump({
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "cutoff_date": DEFAULT_CUTOFF_DATE,
            "config": {k: v for k, v in vars(args).items()},
            "test_rows": rows_by_fragment,
            "total_passed": total_ok, "total_runs": len(all_runs),
            "runs": all_runs,
        }, fh, indent=2, default=str)
    with open(txt_path, "w", encoding="utf-8") as fh:
        for r in all_runs:
            fh.write(r["human_log"] + "\n")
            fh.write(f"Result: {'PASS' if r['passed'] else 'FAIL'}\n")
            for c in r["checks"]:
                fh.write(f"  [{'PASS' if c['passed'] else 'FAIL'}] {c['name']} {c['detail']}\n")
            fh.write(f"  metrics: {json.dumps(r['metrics'], default=str)}\n\n")
    print(f"\nSaved: {json_path}\n       {txt_path}")
    return 0 if total_ok == len(all_runs) else 1


if __name__ == "__main__":
    sys.exit(main())