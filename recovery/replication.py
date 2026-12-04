"""
SEQUENCE OF EVENTS + LOGIC:
1.) - Accept a write request (UPDATE of stop_arrival_delay for a service_rdt_id + station).
    - Determine the counterpart node: Node 1 <-> owning fragment (node2 or node3),
      using service_date vs. cutoff_date. Node 2 and Node 3 never replicate to each other.

2.) - On the origin node, in ONE transaction: read the old row (SELECT ... FOR UPDATE), apply
      the UPDATE, and write a PENDING replication_log entry for the target node. Commit.
      The write is now durable and logged.

3.) - Try to apply the change on the target node (idempotent, so replays are safe).
    - On success: mark the log entry APPLIED.
    - On failure (node down / timeout): leave the entry PENDING, hand it to the retry queue,
      and still return success to the caller (user shielding).

4.) - Record every step with the InterleavingTracker (LOCAL_WRITE, LOG_PENDING, REPLICATE_OK /
      REPLICATE_FAIL, QUEUED).
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import uuid
from typing import Any, Callable, Protocol

from common import (
    CENTRAL_NODE,
    DEFAULT_CUTOFF_DATE,
    SCHEMA_COLUMNS,
    DBConnection,
    InterleavingTracker,
    get_owning_fragment_node,
    set_session_isolation,
)


@dataclass
class LogEntry:
    """One row of replication_log. """
    log_id: int
    txn_id: str
    origin_node: str
    target_node: str
    operation: str
    service_rdt_id: int
    service_date: str
    stop_station_name: str
    old_value: dict[str, Any] | None
    new_value: dict[str, Any] | None
    retry_count: int = 0

dataclass
class WriteResult:
    """What the caller (the web app) gets back from write_with_replication."""
    success: bool                 
    txn_id: str
    origin_node: str
    target_node: str | None
    replicated: bool              
    log_id: int | None = None
    error: str | None = None     

class RetryQueue(Protocol):
    def enqueue(self, entry: LogEntry) -> None: ...



def counterpart_node(origin_node: str, service_date: str, cutoff_date: str) -> str:
    """
    Where a write on `origin_node` must be replicated to:
      - origin is Node 1          -> the fragment that owns service_date
      - origin is the owning frag -> Node 1
    Raises ValueError if a fragment is asked to take a row it doesn't own.
    """

# --------------------------------------------------------------------------- #
# Log helpers
# --------------------------------------------------------------------------- #

def _to_json(value: dict[str, Any] | None) -> str | None:
    return json.dumps(value, default=str) if value is not None else None


def _from_json(value: Any) -> dict[str, Any] | None:
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    if isinstance(value, str):
        return json.loads(value)
    return value  # already a dict


def write_log_entry(
    conn: DBConnection,
    *,
    txn_id: str,
    origin_node: str,
    target_node: str,
    operation: str,
    service_rdt_id: int,
    service_date: str,
    stop_station_name: str,
    old_value: dict[str, Any] | None,
    new_value: dict[str, Any] | None,
) -> int:
    """
    Inserts a PENDING replication_log row using the caller's open connection, so it joins the
    caller's transaction (commit/rollback together with the data change). Returns the log_id.
    """
    conn.execute(
        """
        INSERT INTO replication_log
            (txn_id, origin_node, target_node, operation,
             service_rdt_id, service_date, stop_station_name, old_value, new_value)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            txn_id, origin_node, target_node, operation,
            service_rdt_id, service_date, stop_station_name,
            _to_json(old_value), _to_json(new_value),
        ),
    )
    conn.execute("SELECT LAST_INSERT_ID()")
    return int(conn.fetchall()[0][0])

def attempt_replication(
        entry: LogEntry, 
        conn_factory: Callable[[str], DBConnection], 
        tracker: InterleavingTracker,*,
        tx_id:str | None = None, 
        count_as_retry: bool =False, 
) -> bool:
    """
        First Replication Attempt: apply entry on target. update its status in origin
        Returns True if target is changed.
            success -> status APPLIED
            failure -> status stays pending (retry_queue / recovery decide what to do next)

            pass count_retry = True from retry worker / recovery so retry)_count goes up
    """
    tx = tx_id or entry.txn_id
    detail = f"log_id={entry.log_id}"

# --------------------------------------------------------------------------- #
# Main Entry Point
# --------------------------------------------------------------------------- #


def write_with_replication(
        conn_factory: Callable[[str], DBConnection],
        *,
        origin_node: str,
        service_rdt_id: int,
        service_date: str,
        stop_station_name: str,
        new_delay: int,
        cutoff_date: str = DEFAULT_CUTOFF_DATE,
        tracker: InterleavingTracker | None = None,
        retry_queue: RetryQueue | None = None,
        txn_id: str | None =None,
) -> WriteResult:
    """
    Appies delayed update to 'origin_node' and replicates it to target_node with a log entry.

    User Shielding: success = True if Origin transaction commits even if repliation on the other node fails.
                    success = False if write itself failed on origin 

    ValueError : Impssible Input
    """

    tracker = tracker or InterleavingTracker()
    txn_id = txn_id or f"W_{uuid.uuid4().hex[:8]}"
    service_date = str(service_date)
    # target_node = counterpart_node(origin_node, service_date, cutoff_date)

    key = (service_rdt_id, service_date, stop_station_name)
    conn: DBConnection | None =None

    # Phase 1: local write + PENDING log entry: transaction on origin

    try:
        conn = conn_factory(origin_node)
        tracker.record(txn_id, origin_node, "CONNECT")
        set_session_isolation(conn, "READ COMMITED")
        tracker.record(txn_id, origin_node, "START_TX")
        
        conn.execute(
            """
            SELECT service_rdt_i, service_date, stop_station_name,
                stop_arrival_delay, completely_cancelled
            FROM train_services
            WHERE service_rdt_id = %s AND service_date = %s AND stop_station_name = %s
                FOR UPDATE
            """,
            key,
        )

        rows = conn.fetchall()
        if not rows:
            conn.rollback()
            tracker.record(txn_id, origin_node, "ERROR_ROLLBACK", "row not found")
            return WriteResult(
                success=False, txn_id=txn_id, origin_node=origin_node,
                target_node = target_node, replicated = False
                error = f"Row {key} not found on {origin node}.",
            )

        old_row = dict(zip(SCHEMA_COLUMNS, rows[0]))
        new_row = {**old_row, "stop_arrival_delay": new_delay}

        conn.execute(
            """
            UPDATE train_serices
                SET stop_arrival_delay = %s
            WHERE service_rdt_id = %s AND service_date = %s AND stop_station_name = %s
            """,
            (new_delay, *key),
        )
        tracker.record(
            txn_id, origin_node, "LOCAL_WRITE",
            f"delay {old_row['stop_arrival_delay']}->{new_delay}",
        )

        log_id = write_log_entry(
            conn,
            txn_id=txn_id, origin_node=origin_node, target_node=target_node,
            operation="UPDATE",
            service_rdt_id=service_rdt_id, service_date=service_date,
            stop_station_name=stop_station_name,
            old_value=old_row, new_value=new_row,
        )

        conn.commit()
        tracker.record(txn_id, origin_node, "LOG_PENDING", f"log_id={log_id} -> {target_node}")
        tracker.record(txn_id, origin_node, "COMMIT")

    except Exception as exc:
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
        tracker.record(txn_id, origin_node, "ERROR_ROLLBACK", f"{type(exc).__name__}: {exc}")
        return WriteResult(
            success=False, txn_id=txn_id, origin_node=origin_node,
            target_node=target_node, replicated=False,
            error=f"Write failed on {origin_node}: {type(exc).__name__}: {exc}",
        )
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

#Phase 2: 