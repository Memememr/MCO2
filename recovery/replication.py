"""
SEQUENCE OF EVENTS + LOGIC:
1.) - Accept a write request: an UPDATE of stop_arrival_delay for a service_rdt_id + service_date
      + station row (write_with_replication), or an INSERT of a new row (insert_with_replication).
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
import threading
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


# train_services has no primary key or unique index, so INSERT IGNORE / "duplicate key" tricks cannot
# stop duplicate rows. Instead every insert does "does this row exist?" then "insert", and this lock
# makes that check-then-insert atomic. (Limitation: it only protects against other threads in this
# process, not against inserts coming from a different process.)
_insert_lock = threading.Lock()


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

@dataclass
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
    owner = get_owning_fragment_node(str(service_date), cutoff_date)
    if origin_node == CENTRAL_NODE:
        return owner
    if origin_node == owner:
        return CENTRAL_NODE
    raise ValueError(
        f"{origin_node} does not own service_date {service_date} "
        f"(cutoff {cutoff_date}); the owning fragment is {owner}."
    )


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
def mark_entry(
    conn_factory: Callable[[str], DBConnection],
    entry: LogEntry,
    status: str,
    *,
    count_retry: bool = False,
) -> None:
    """
    Updates the entry's status (PENDING / APPLIED / FAILED) and last_attempt_at on the origin
    node's log. With count_retry=True also increments retry_count. Raises if the origin node
    can't be reached.
    """
    if status not in ("PENDING", "APPLIED", "FAILED"):
        raise ValueError(f"Invalid status: {status}")

    conn = conn_factory(entry.origin_node)
    try:
        conn.execute(
            """
            UPDATE replication_log
               SET status = %s,
                   last_attempt_at = NOW(6),
                   retry_count = retry_count + %s
             WHERE log_id = %s
            """,
            (status, 1 if count_retry else 0, entry.log_id),
        )
        conn.commit()
        if count_retry:
            entry.retry_count += 1
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        try:
            conn.close()
        except Exception:
            pass

def load_entries(
    conn_factory: Callable[[str], DBConnection],
    origin_node: str,
    *,
    statuses: tuple[str, ...] = ("PENDING",),
    target_node: str | None = None,
) -> list[LogEntry]:
    """
    Reads log entries from `origin_node`'s replication_log, oldest first (log_id order).
    Used by retry_queue.py (reload after a crash) and recovery.py (find what a node missed).
    """
    placeholders = ", ".join(["%s"] * len(statuses))
    sql = f"""
        SELECT log_id, txn_id, origin_node, target_node, operation,
               service_rdt_id, service_date, stop_station_name,
               old_value, new_value, retry_count
          FROM replication_log
         WHERE status IN ({placeholders})
    """
    params: list[Any] = list(statuses)
    if target_node is not None:
        sql += " AND target_node = %s"
        params.append(target_node)
    sql += " ORDER BY log_id"

    conn = conn_factory(origin_node)
    try:
        conn.execute(sql, tuple(params))
        rows = conn.fetchall()
        conn.commit()
    finally:
        try:
            conn.close()
        except Exception:
            pass

    return [
        LogEntry(
            log_id=int(r[0]),
            txn_id=r[1],
            origin_node=r[2],
            target_node=r[3],
            operation=r[4],
            service_rdt_id=int(r[5]),
            service_date=str(r[6]),
            stop_station_name=r[7],
            old_value=_from_json(r[8]),
            new_value=_from_json(r[9]),
            retry_count=int(r[10]),
        )
        for r in rows
    ]

# --------------------------------------------------------------------------- #
# Log entry to target node
# --------------------------------------------------------------------------- #
def apply_entry_to_target(
    entry: LogEntry,
    conn_factory: Callable[[str], DBConnection],
) -> None:
    """
    Applies one logged INSERT or UPDATE on entry.target_node. Idempotent so
    replaying the same entry leaves the target row in the expected state.
    """
    conn = conn_factory(entry.target_node)
    try:
        if entry.operation == "INSERT":
            with _insert_lock:   # the check-then-insert AND its commit must be one atomic step
                _apply_insert_to_target(entry, conn)
                conn.commit()
            return

        if entry.operation != "UPDATE":
            raise NotImplementedError(f"Unsupported Operation: {entry.operation}")
        if not entry.new_value or "stop_arrival_delay" not in entry.new_value:
            raise ValueError(f"log_id={entry.log_id}: new_value has no stop_arrival_delay")

        new_delay = entry.new_value["stop_arrival_delay"]
        key = (entry.service_rdt_id, entry.service_date, entry.stop_station_name)

        conn.execute(
            """
            UPDATE train_services
               SET stop_arrival_delay = %s
             WHERE service_rdt_id = %s AND service_date = %s AND stop_station_name = %s
            """,
            (new_delay, *key),
        )
        conn.execute(
            """
            SELECT stop_arrival_delay
              FROM train_services
             WHERE service_rdt_id = %s AND service_date = %s AND stop_station_name = %s
            """,
            key,
        )
        rows = conn.fetchall()
        if not rows:
            raise LookupError(
                f"row {key} not found on {entry.target_node} "
                f"(wrong cutoff / row missing from this fragment?)"
            )
        if any(str(r[0]) != str(new_delay) for r in rows):
            raise RuntimeError(
                f"row {key} on {entry.target_node} has {[r[0] for r in rows]} "
                f"after update, expected {new_delay}"
            )
        conn.commit()
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _apply_insert_to_target(entry: LogEntry, conn: DBConnection) -> None:
    if not entry.new_value:
        raise ValueError(f"log_id={entry.log_id}: INSERT entry has no new_value")

    row_dict = {
        "service_rdt_id": entry.new_value.get("service_rdt_id", entry.service_rdt_id),
        "service_date": str(entry.new_value.get("service_date", entry.service_date)),
        "stop_station_name": entry.new_value.get("stop_station_name", entry.stop_station_name),
        "stop_arrival_delay": entry.new_value["stop_arrival_delay"],
        "completely_cancelled": entry.new_value["completely_cancelled"],
    }
    key = (
        row_dict["service_rdt_id"],
        row_dict["service_date"],
        row_dict["stop_station_name"],
    )

    cols_sql = ", ".join(SCHEMA_COLUMNS)
    placeholders = ", ".join(["%s"] * len(SCHEMA_COLUMNS))
    values = tuple(row_dict[col] for col in SCHEMA_COLUMNS)

    # Idempotent insert. The table has no unique key, so INSERT IGNORE would add a duplicate row on
    # every replay. Check first and only insert if the row is not already on target_node. The caller
    # holds _insert_lock and commits, so the check and the insert are atomic.
    conn.execute(
        """
        SELECT COUNT(*) FROM train_services
         WHERE service_rdt_id = %s AND service_date = %s AND stop_station_name = %s
        """,
        key,
    )
    if int(conn.fetchall()[0][0]) == 0:
        conn.execute(
            f"""
            INSERT INTO train_services ({cols_sql})
            VALUES ({placeholders})
            """,
            values,
        )
    conn.execute(
        """
        SELECT stop_arrival_delay, completely_cancelled
          FROM train_services
         WHERE service_rdt_id = %s AND service_date = %s AND stop_station_name = %s
        """,
        key,
    )
    rows = conn.fetchall()
    if not rows:
        raise LookupError(
            f"row {key} missing after INSERT on {entry.target_node} "
            f"(wrong cutoff / partition mismatch?)"
        )


def attempt_replication(
    entry: LogEntry,
    conn_factory: Callable[[str], DBConnection],
    tracker: InterleavingTracker,
    *,
    tx_id: str | None = None,
    count_as_retry: bool = False,
) -> bool:
    """
    Attempts to apply `entry` on `entry.target_node` and updates `replication_log`
    on `entry.origin_node` (`APPLIED` on success, `PENDING` on failure).
    """
    tx = tx_id or entry.txn_id
    detail = f"log_id={entry.log_id}"

    try:
        apply_entry_to_target(entry, conn_factory)
    except Exception as exc:
        tracker.record(tx, entry.target_node, "REPLICATE_FAIL", f"{detail}, {type(exc).__name__}: {exc}")
        try:
            mark_entry(conn_factory, entry, "PENDING", count_retry=count_as_retry)
        except Exception:
            pass
        return False

    tracker.record(tx, entry.target_node, "REPLICATE_OK", detail)
    try:
        mark_entry(conn_factory, entry, "APPLIED", count_retry=count_as_retry)
        tracker.record(tx, entry.origin_node, "LOG_APPLIED", detail)
    except Exception as exc:
        tracker.record(
            tx, entry.origin_node, "REPLICATE_FAIL",
            f"{detail}, applied on target but could not mark log: {type(exc).__name__}",
        )
    return True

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
    target_node = counterpart_node(origin_node, service_date, cutoff_date)

    key = (service_rdt_id, service_date, stop_station_name)
    conn: DBConnection | None =None

    # Phase 1: local write + PENDING log entry: transaction on origin

    try:
        conn = conn_factory(origin_node)
        tracker.record(txn_id, origin_node, "CONNECT")
        set_session_isolation(conn, "READ COMMITTED")
        tracker.record(txn_id, origin_node, "START_TX")
        
        conn.execute(
            """
            SELECT service_rdt_id, service_date, stop_station_name,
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
                target_node = target_node, replicated = False,
                error = f"Row {key} not found on {origin_node}.",
            )

        old_row = dict(zip(SCHEMA_COLUMNS, rows[0]))
        new_row = {**old_row, "stop_arrival_delay": new_delay}

        conn.execute(
            """
            UPDATE train_services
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
            target_node= target_node, replicated=False,
            error=f"Write failed on {origin_node}: {type(exc).__name__}: {exc}",
        )
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

#Phase 2: Replicate
    entry = LogEntry(
        log_id=log_id, txn_id=txn_id, origin_node=origin_node, target_node=target_node,
        operation="UPDATE", service_rdt_id=service_rdt_id, service_date=service_date,
        stop_station_name=stop_station_name, old_value=old_row, new_value=new_row,
    )
    replicated = attempt_replication(entry, conn_factory, tracker, tx_id=txn_id)

    if not replicated and retry_queue is not None:
        retry_queue.enqueue(entry)
        tracker.record(txn_id, target_node, "QUEUED", f"log_id={log_id}")

    return WriteResult(
        success=True, txn_id=txn_id, origin_node=origin_node,
        target_node=target_node, replicated=replicated, log_id=log_id,
    )

def insert_with_replication(
    conn_factory: Callable[[str], DBConnection],
    *,
    origin_node: str,
    service_rdt_id: int,
    service_date: str,
    stop_station_name: str,
    stop_arrival_delay: int = 0,
    completely_cancelled: str = "False",
    cutoff_date: str = DEFAULT_CUTOFF_DATE,
    tracker: InterleavingTracker | None = None,
    retry_queue: RetryQueue | None = None,
    txn_id: str | None = None,
) -> WriteResult:
    """
    Inserts a new train_services row on `origin_node` and replicates it to its
    counterpart node (owning fragment <-> central node) with a PENDING log entry.
    Returns success=False if the row already exists on the origin (no duplicate rows).
    """
    tracker = tracker or InterleavingTracker()
    txn_id = txn_id or f"I_{uuid.uuid4().hex[:8]}"
    service_date = str(service_date)
    target_node = counterpart_node(origin_node, service_date, cutoff_date)

    new_row: dict[str, Any] = {
        "service_rdt_id": service_rdt_id,
        "service_date": service_date,
        "stop_station_name": stop_station_name,
        "stop_arrival_delay": stop_arrival_delay,
        "completely_cancelled": completely_cancelled,
    }
    cols_sql = ", ".join(SCHEMA_COLUMNS)
    placeholders = ", ".join(["%s"] * len(SCHEMA_COLUMNS))
    values = tuple(new_row[col] for col in SCHEMA_COLUMNS)

    conn: DBConnection | None = None
    with _insert_lock:   # "does it exist?" + insert + commit must be atomic (no primary key)
        try:
            conn = conn_factory(origin_node)
            tracker.record(txn_id, origin_node, "CONNECT")
            set_session_isolation(conn, "READ COMMITTED")
            tracker.record(txn_id, origin_node, "START_TX")

            conn.execute(
                """
                SELECT COUNT(*) FROM train_services
                 WHERE service_rdt_id = %s AND service_date = %s AND stop_station_name = %s
                """,
                (service_rdt_id, service_date, stop_station_name),
            )
            if int(conn.fetchall()[0][0]) > 0:
                conn.rollback()
                tracker.record(txn_id, origin_node, "ERROR_ROLLBACK", "row already exists")
                return WriteResult(
                    success=False,
                    txn_id=txn_id,
                    origin_node=origin_node,
                    target_node=target_node,
                    replicated=False,
                    error=f"Row ({service_rdt_id}, {service_date}, {stop_station_name}) already exists on {origin_node}.",
                )

            conn.execute(
                f"""
                INSERT INTO train_services ({cols_sql})
                VALUES ({placeholders})
                """,
                values,
            )
            tracker.record(
                txn_id,
                origin_node,
                "LOCAL_WRITE",
                f"insert ({service_rdt_id}, {service_date}, {stop_station_name})",
            )

            log_id = write_log_entry(
                conn,
                txn_id=txn_id,
                origin_node=origin_node,
                target_node=target_node,
                operation="INSERT",
                service_rdt_id=service_rdt_id,
                service_date=service_date,
                stop_station_name=stop_station_name,
                old_value=None,
                new_value=new_row,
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
                success=False,
                txn_id=txn_id,
                origin_node=origin_node,
                target_node=target_node,
                replicated=False,
                error=f"Insert failed on {origin_node}: {type(exc).__name__}: {exc}",
            )
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    entry = LogEntry(
        log_id=log_id,
        txn_id=txn_id,
        origin_node=origin_node,
        target_node=target_node,
        operation="INSERT",
        service_rdt_id=service_rdt_id,
        service_date=service_date,
        stop_station_name=stop_station_name,
        old_value=None,
        new_value=new_row,
    )
    replicated = attempt_replication(entry, conn_factory, tracker, tx_id=txn_id)

    if not replicated and retry_queue is not None:
        retry_queue.enqueue(entry)
        tracker.record(txn_id, target_node, "QUEUED", f"log_id={log_id}")

    return WriteResult(
        success=True,
        txn_id=txn_id,
        origin_node=origin_node,
        target_node=target_node,
        replicated=replicated,
        log_id=log_id,
    )