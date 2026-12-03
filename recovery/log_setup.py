"""
SEQUENCE OF EVENTS + LOGIC:
1.) - Connect to each node (Node 1, Node 2, Node 3) using the shared connection factory.

2.) - Create the `replication_log` table on each node if it does not exist (InnoDB, so a log
      entry commits atomically with the data change it describes).
    - Each entry records: txn_id, origin_node, target_node, operation, service_rdt_id,
      stop_station_name, old_value / new_value (JSON row images for undo and redo),
      status (PENDING / APPLIED / FAILED), retry_count, and timestamps.

3.) - Print a confirmation per node. Safe to re-run (CREATE TABLE IF NOT EXISTS).
    - Run this once before replication.py, retry_queue.py, recovery.py or failure_cases.py.
"""

from __future__ import annotations

import argparse
import sys
from typing import Callable

from common import ALL_NODES, DBConnection, make_pymysql_factory


REPLICATION_LOG_DDL = """
CREATE TABLE IF NOT EXISTS replication_log (
    log_id            BIGINT AUTO_INCREMENT PRIMARY KEY,
    txn_id            VARCHAR(36) NOT NULL,
    origin_node       VARCHAR(10) NOT NULL,
    target_node       VARCHAR(10) NOT NULL,
    operation         ENUM('INSERT', 'UPDATE', 'DELETE') NOT NULL,
    service_rtd_id    VARCHAR(50) NOT NULL,
    stop_station_name VARCHAR(50) NOT NULL,
    old_value         JSON NULL,
    new_value         JSON NULL,
    status            ENUM('PENDING', 'APPLIED', 'FAILED') NOT NULL DEFAULT 'PENDING',
    retry_count       INT NOT NULL DEFAULT 0,
    created_at        DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    last_attempted_at DATETIME(6) NULL,
    INDEX idx_target_status (target_node, status, log_id).
    INDEX idx_row (service_rdt_id, stop_station_name, log_id)
    ) ENGINE=InnoDB
"""

EXPECTED_COLUMNS = {
    "log_id", "txn_id", "origin_node", "target_node", "operation",
    "service_rdt_id", "stop_station_name", "old_value", "new_value",
    "status", "retry_count", "created_at", "last_attempt_at",
}

def _status_one_node(conn: DBConnection, *, reset: bool) -> set[str]:
  if reset:
    conn.execute("DROP TABLE IF EXISTS replication_log")
  conn.execute(REPLICATION_LOG_DDL)
  conn.commit()

  conn.execute("SHOW COLUMNS FROM replication_log")
  cols = {row[0] for row in conn.fetchall()}
  conn.commit()
  return cols

def _setup_one_node(conn: DBConnection, *, reset: bool) -> set[str]:
    """Creates (or recreates) the table on one node; returns the column names found."""
    if reset:
        conn.execute("DROP TABLE IF EXISTS replication_log")
    conn.execute(REPLICATION_LOG_DDL)
    conn.commit()

    conn.execute("SHOW COLUMNS FROM replication_log")
    cols = {row[0] for row in conn.fetchall()}
    conn.commit()
    return cols

def create_log_tables(
    conn_factory: Callable[[str], DBConnection] | None = None, 
    *,
    reset: bool = False,
) -> dict[str, bool]:

  factory = conn_factory or make_pymysql_factory()
  results: dict[str, bool] = {}

  for node_id in ALL_NODES:
    conn: DBConnection | None = None
    try: 
      conn = factory(node_id)
      cols = _setup_one_node(conn, reset=reset)

      missing = EXPECTED_COLUMNS = cols
      if missing:
        print(
          f"[{node_id}] table exists but missing columns: {sorted(missing)}. "
          f"Re-run with --reset to recreate it."
        )
        results [node_id] = False
      else:
        action = "recreated" if reset else "ready"
        print(f"[{node_id}] replication_log {action} ({len(cols)} columns.)")
        results[node_id] = True

    except Exception as exc:
            print(f"[{node_id}] FAILED: {type(exc).__name__}: {exc}")
            results[node_id] = False
    finally:
      if conn is not None:
          try:
            conn.close()
          except Exception:
            pass

  return results

def main() -> int:
    parser = argparse.ArgumentParser(description="Create replication_log on all nodes.")
    parser.add_argument(
        "--reset",
        action="store_true",
        help="DROP and recreate replication_log (deletes all existing log entries).",
    )
    args = parser.parse_args()

    if args.reset:
        confirm = input("This deletes ALL replication_log entries on every node. Type 'yes' to continue: ")
        if confirm.strip().lower() != "yes":
            print("Cancelled.")
            return 1

    results = create_log_tables(reset=args.reset)

    failed = [n for n, ok in results.items() if not ok]
    if failed:
        print(f"\nSetup incomplete. Problem nodes: {failed}")
        print("If you see 'access denied', grant CREATE on the database to app_user,")
        print("or run the DDL once as root on that VM.")
        return 1

    print("\nAll nodes ready.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

