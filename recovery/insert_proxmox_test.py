import time
from common import (
    DEFAULT_CUTOFF_DATE,
    InterleavingTracker,
    fetch_row,
    is_node_up,
    make_pymysql_factory,
)
from recovery import RecoveryManager
from replication import apply_entry_to_target, insert_with_replication, load_entries
from retry_queue import RetryQueue


def count_rows(node, rid):
    conn = real(node)
    try:
        conn.execute("SELECT COUNT(*) FROM train_services WHERE service_rdt_id = %s", (rid,))
        return conn.fetchall()[0][0]
    finally:
        conn.close()

        
real = make_pymysql_factory()
tracker = InterleavingTracker()
rq = RetryQueue(real, tracker, max_retries=2, base_delay=0.2)
rm = RecoveryManager(real, tracker, retry_queue=rq, poll_interval=0.5)

inserted_keys: list[tuple[str, int, str, str]] = []
txn_ids: list[tuple[str, str]] = []

try:
    rq.start()
    rm.start()
    rm.pause()

    # 1. Healthy INSERT: node2 -> node1 (service_date < cutoff)
    r1 = insert_with_replication(
        real,
        origin_node="node2",
        service_rdt_id=990001,
        service_date="2026-10-12",
        stop_station_name="Hollandsche Rading",
        stop_arrival_delay=5,
        completely_cancelled="False",
        cutoff_date=DEFAULT_CUTOFF_DATE,
        tracker=tracker,
        retry_queue=rq,
    )
    txn_ids.append(("node2", r1.txn_id))
    inserted_keys.append(("node2", 990001, "2026-10-12", "Hollandsche Rading"))
    inserted_keys.append(("node1", 990001, "2026-10-12", "Hollandsche Rading"))
    print("Healthy INSERT:", r1)
    print("  on node2:", fetch_row("node2", 990001, "Hollandsche Rading", real))
    print("  on node1:", fetch_row("node1", 990001, "Hollandsche Rading", real))

    # Idempotency check: re-applying the same entry should not fail
    pending_after_1 = load_entries(real, "node2", statuses=("PENDING", "APPLIED"), target_node="node1")
    matching = [e for e in pending_after_1 if e.txn_id == r1.txn_id]
    for _ in range(3):
        apply_entry_to_target(matching[0], real)
    assert count_rows("node1", 990001) == 1, "replay created duplicate rows"
    print("  Idempotent replay check passed (still exactly 1 row after 3 replays).")
    # 2. Outage + Recovery INSERT: stop node1 (62035), insert on node2, start node1
    print("\nStop node1 (container 62035) in Proxmox UI now, then press Enter...")
    input()
    while is_node_up("node1", real):
        time.sleep(0.5)

    r2 = insert_with_replication(
        real,
        origin_node="node2",
        service_rdt_id=990002,
        service_date="2026-10-13",
        stop_station_name="Hollandsche Rading",
        stop_arrival_delay=12,
        completely_cancelled="False",
        cutoff_date=DEFAULT_CUTOFF_DATE,
        tracker=tracker,
        retry_queue=rq,
    )
    txn_ids.append(("node2", r2.txn_id))
    inserted_keys.append(("node2", 990002, "2026-10-13", "Hollandsche Rading"))
    inserted_keys.append(("node1", 990002, "2026-10-13", "Hollandsche Rading"))
    print("Outage INSERT:", r2)
    print("  pending on node2 for node1:", load_entries(real, "node2", target_node="node1"))

    print("\nStart node1 (container 62035) in Proxmox UI now, then press Enter...")
    input()
    while not is_node_up("node1", real):
        time.sleep(1.0)

    rec = rm.recover_node("node1")
    print("Recovery after INSERT:", rec)
    print("  on node1:", fetch_row("node1", 990002, "Hollandsche Rading", real))
    print("  remaining pending on node2:", load_entries(real, "node2", target_node="node1"))

    # 3. Fragment 2 INSERT: node3 -> node1 (service_date >= cutoff)
    if is_node_up("node3", real):
        r3 = insert_with_replication(
            real,
            origin_node="node3",
            service_rdt_id=990003,
            service_date="2026-10-18",
            stop_station_name="Hollandsche Rading",
            stop_arrival_delay=3,
            completely_cancelled="False",
            cutoff_date=DEFAULT_CUTOFF_DATE,
            tracker=tracker,
            retry_queue=rq,
        )
        txn_ids.append(("node3", r3.txn_id))
        inserted_keys.append(("node3", 990003, "2026-10-18", "Hollandsche Rading"))
        inserted_keys.append(("node1", 990003, "2026-10-18", "Hollandsche Rading"))
        print("Node3 INSERT:", r3)
        print("  on node1:", fetch_row("node1", 990003, "Hollandsche Rading", real))

        # 4. Case 3/4 with INSERT: node1 -> node2 while node2 is down (service_date < cutoff)
    print("\nStop node2 (container 67035) in Proxmox UI now, then press Enter...")
    input()
    while is_node_up("node2", real):
        time.sleep(0.5)

    r4 = insert_with_replication(
        real, origin_node="node1", service_rdt_id=990004, service_date="2026-10-14",
        stop_station_name="Hollandsche Rading", stop_arrival_delay=7,
        completely_cancelled="False", cutoff_date=DEFAULT_CUTOFF_DATE,
        tracker=tracker, retry_queue=rq,
    )
    txn_ids.append(("node1", r4.txn_id))
    inserted_keys.append(("node1", 990004, "2026-10-14", "Hollandsche Rading"))
    inserted_keys.append(("node2", 990004, "2026-10-14", "Hollandsche Rading"))
    print("Outage INSERT (node1 -> node2):", r4)
    print("  pending on node1 for node2:", load_entries(real, "node1", target_node="node2"))

    print("\nStart node2 (container 67035) in Proxmox UI now, then press Enter...")
    input()
    while not is_node_up("node2", real):
        time.sleep(1.0)

    print("Recovery after INSERT:", rm.recover_node("node2"))
    print("  on node2:", fetch_row("node2", 990004, "Hollandsche Rading", real))
    print("  rows on node2:", count_rows("node2", 990004))
    print("\nPress Enter to delete synthetic test rows and test log entries...")
    
    input()
finally:
    for stopper in (rm.stop, rq.stop):
        try:
            stopper()
        except Exception:
            pass
    for node, rid, sdate, station in inserted_keys:
        if not is_node_up(node, real):
            continue
        conn = real(node)
        try:
            conn.execute(
                "DELETE FROM train_services "
                "WHERE service_rdt_id = %s AND service_date = %s AND stop_station_name = %s",
                (rid, sdate, station),
            )
            conn.commit()
        finally:
            conn.close()
    for origin, tid in txn_ids:
        if not is_node_up(origin, real):
            continue
        conn = real(origin)
        try:
            conn.execute("DELETE FROM replication_log WHERE txn_id = %s", (tid,))
            conn.commit()
        finally:
            conn.close()
    print("\n" + tracker.render_human_log(title="INSERT TEST TIMELINE"))