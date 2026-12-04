import time
from common import (
    DEFAULT_CUTOFF_DATE,
    InterleavingTracker,
    fetch_row,
    is_node_up,
    make_pymysql_factory,
)
from recovery import RecoveryManager
from replication import load_entries, write_with_replication
from retry_queue import RetryQueue

RID = 19357163
DATE = "2026-10-11"
STATION = "Hollandsche Rading"
ORIG_DELAY = 0
NEW_DELAY = 25

real = make_pymysql_factory()
tracker = InterleavingTracker()
rq = RetryQueue(real, tracker, max_retries=2, base_delay=0.2)
rm = RecoveryManager(real, tracker, retry_queue=rq, poll_interval=0.5)

txn_id = None
try:
    rq.start()
    rm.start()
    rm.pause()

    print("1. Stop node2 (container 67035) in Proxmox UI now, then press Enter...")
    input()
    print("is_node_up('node1'):", is_node_up("node1", real))
    print("is_node_up('node2'):", is_node_up("node2", real))

    print("\n2. Writing to node1 while node2 is down (Case 3)...")
    res = write_with_replication(
        real,
        origin_node="node1",
        service_rdt_id=RID,
        service_date=DATE,
        stop_station_name=STATION,
        new_delay=NEW_DELAY,
        cutoff_date=DEFAULT_CUTOFF_DATE,
        tracker=tracker,
        retry_queue=rq,
    )
    txn_id = res.txn_id
    print("success:", res.success, "| replicated:", res.replicated, "| txn_id:", txn_id)
    print("node1 delay:", fetch_row("node1", RID, STATION, real)["stop_arrival_delay"])
    print("pending on node1 for node2:", load_entries(real, "node1", target_node="node2"))

    print("\n3. Start node2 (container 67035) in Proxmox UI now, then press Enter...")
    input()
    while not is_node_up("node2", real):
        print("Waiting for node2 MySQL to come up...")
        time.sleep(1.0)

    print("node2 is back up. Running recovery (Case 4)...")
    rec = rm.recover_node("node2")
    print("recovery result:", rec)
    print("node1 delay:", fetch_row("node1", RID, STATION, real)["stop_arrival_delay"])
    print("node2 delay:", fetch_row("node2", RID, STATION, real)["stop_arrival_delay"])
    print("remaining pending on node1 for node2:", load_entries(real, "node1", target_node="node2"))

    print("\n4. Press Enter to restore delay=0 and clean up test log entry...")
    input()
finally:
    for stopper in (rm.stop, rq.stop):
        try:
            stopper()
        except Exception:
            pass
    for node in ("node1", "node2"):
        conn = real(node)
        try:
            conn.execute(
                "UPDATE train_services SET stop_arrival_delay = %s "
                "WHERE service_rdt_id = %s AND service_date = %s AND stop_station_name = %s",
                (ORIG_DELAY, RID, DATE, STATION),
            )
            if txn_id:
                conn.execute("DELETE FROM replication_log WHERE txn_id = %s", (txn_id,))
            conn.commit()
        finally:
            conn.close()
    print("Cleaned up test row and replication_log entry.")
    print("\n" + tracker.render_human_log(title="CASE 3 & 4 TIMELINE"))