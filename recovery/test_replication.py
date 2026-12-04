"""
Quick manual test of replication.py against your real nodes.

Run:  python recovery/test_replication.py

It asks for a valid service_rdt_id, then runs three checks on that one row:
  A. normal write on Node 1 -> replicates to the owning fragment
  B. fragment is "down": write on Node 1 still succeeds, entry stays PENDING, replay fixes it
  C. Node 1 is "down": a write on the fragment still succeeds, entry stays PENDING, replay fixes it
Afterwards it restores the original delay on both nodes and deletes its own log entries.

"Down" is simulated with FailureInjector, so no VM is stopped.
"""

from common import (
    CENTRAL_NODE, DEFAULT_CUTOFF_DATE, FailureInjector, InterleavingTracker,
    fetch_row, make_failure_aware_factory, make_pymysql_factory,
    prompt_valid_service_rdt_id,
)
from replication import attempt_replication, load_entries, write_with_replication

real = make_pymysql_factory()
injector = FailureInjector()
factory = make_failure_aware_factory(real, injector)
tracker = InterleavingTracker()

failures: list[str] = []


def check(label: str, ok: bool) -> None:
    print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
    if not ok:
        failures.append(label)


def delay_on(node: str, rid: int, station: str):
    r = fetch_row(node, rid, station, real)
    return r["stop_arrival_delay"] if r else "ROW MISSING"


info = prompt_valid_service_rdt_id(cutoff_date=DEFAULT_CUTOFF_DATE, conn_factory=factory)
row = info["target_row"]
frag = info["owning_fragment_node"]
rid = int(row["service_rdt_id"])
date = str(row["service_date"])
station = row["stop_station_name"]
original = row["stop_arrival_delay"]
base = int(original or 0)
txn_ids: list[tuple[str, str]] = []   # (origin_node, txn_id) for cleanup


def do_write(origin: str, new_delay: int):
    res = write_with_replication(
        factory, origin_node=origin, service_rdt_id=rid, service_date=date,
        stop_station_name=station, new_delay=new_delay,
        cutoff_date=DEFAULT_CUTOFF_DATE, tracker=tracker,
    )
    txn_ids.append((origin, res.txn_id))
    return res


try:
    print(f"\nTesting row {rid} / {station} / {date}  (central={CENTRAL_NODE}, fragment={frag}, original delay={original})")

    print("\nA. Normal write on node1")
    res = do_write(CENTRAL_NODE, base + 1001)
    check("user got success", res.success)
    check("replicated immediately", res.replicated)
    check(f"node1 and {frag} both have {base + 1001}",
          delay_on(CENTRAL_NODE, rid, station) == delay_on(frag, rid, station) == base + 1001)

    print(f"\nB. {frag} is down, write on node1")
    injector.take_down(frag)
    res = do_write(CENTRAL_NODE, base + 1002)
    check("user still got success (shielded)", res.success)
    check("replication did not reach the fragment", not res.replicated)
    check("node1 has the new value", delay_on(CENTRAL_NODE, rid, station) == base + 1002)
    pending = load_entries(factory, CENTRAL_NODE, target_node=frag)
    check("a PENDING log entry exists for the fragment", len(pending) >= 1)
    injector.bring_up(frag)
    for e in pending:
        attempt_replication(e, factory, tracker, count_as_retry=True)
    check(f"after replay {frag} has {base + 1002}", delay_on(frag, rid, station) == base + 1002)
    check("no PENDING entries left", load_entries(factory, CENTRAL_NODE, target_node=frag) == [])

    print("\nC. node1 is down, write on the fragment")
    injector.take_down(CENTRAL_NODE)
    res = do_write(frag, base + 1003)
    check("user still got success (shielded)", res.success)
    check("replication did not reach node1", not res.replicated)
    check(f"{frag} has the new value", delay_on(frag, rid, station) == base + 1003)
    injector.bring_up(CENTRAL_NODE)
    pending = load_entries(factory, frag, target_node=CENTRAL_NODE)
    check("a PENDING log entry exists for node1", len(pending) >= 1)
    for e in pending:
        attempt_replication(e, factory, tracker, count_as_retry=True)
    check(f"after replay node1 has {base + 1003}", delay_on(CENTRAL_NODE, rid, station) == base + 1003)

finally:
    injector.bring_up(CENTRAL_NODE)
    injector.bring_up(frag)
    # Restore the original delay and remove this test's log entries.
    for node in (CENTRAL_NODE, frag):
        conn = real(node)
        try:
            conn.execute(
                "UPDATE train_services SET stop_arrival_delay = %s "
                "WHERE service_rdt_id = %s AND service_date = %s AND stop_station_name = %s",
                (original, rid, date, station),
            )
            for origin, txn in txn_ids:
                if origin == node:
                    conn.execute("DELETE FROM replication_log WHERE txn_id = %s", (txn,))
            conn.commit()
        finally:
            conn.close()
    print(f"\nRestored delay to {original} on node1 and {frag}; test log entries removed.")

print("\n" + tracker.render_human_log(title="TIMELINE"))
print("\nRESULT:", "ALL PASSED" if not failures else f"{len(failures)} FAILED -> {failures}")