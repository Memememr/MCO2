"""
SEQUENCE OF EVENTS + LOGIC:
1.) - Ask user for a valid service ID that exists on the database.
    - Look it up on Node 1 (Central Node that has all the rows) to check if it exists.
    - Check which fragment has the row data (Node 2 or Node 3). Its determined using service_date vs. cutoff_date since that is what we used for fragmentation.
    - Verifies if it exists on the fragment as well.

2.) - Assigns a test value to change 'stop_arrival-delay' (ranging from 101 to 104)
    - Create three threads: T1 (writer in the Primary node), T2 (Reader on central node), T3 (Reader on the Fragment Data).

3.) - T1 sets the isolation level for the current test, starts the transaction, and executes an uncommitted update on the primary node, signals that writer has started, and holds briefly.
    - T2 and T3 set their respective isolation levels, starts their transactions and performs the first round of reads while T1 is uncommitted (or wait if under Serializable)
    - T1 commits on the primary node, then replicates and commits the update to the counterpart fragment node.
    - T2 and T3 pause, perform read #2 inside the same transaction, then commit.

4.) - Verify the data stored in 'stop-arrival-delay' after the commit if it matches on both nodes
    - restore the original stored value, print the timeline log, and save the results as JSON.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import threading
import time
from typing import Any, Callable, Protocol

import pymysql


# All four isolation levels tested in the 3x4 matrix.
ISOLATION_LEVELS = (
    "READ UNCOMMITTED",
    "READ COMMITTED",
    "REPEATABLE READ",
    "SERIALIZABLE",
)

# 5-column from clean_fragment.py for train_services.
SCHEMA_COLUMNS = [
    "service_rdt_id",
    "service_date",
    "stop_station_name",
    "stop_arrival_delay",
    "completely_cancelled",
]


@dataclass
class NodeConfig:
    """Connection parameters for a single Proxmox VM running MySQL."""
    host: str
    port: int
    user: str
    password: str
    database: str


# Update these with your connection details in MySQL for the three nodes (check Myrvin's vids on how to setup the connection).
DEFAULT_NODES: dict[str, NodeConfig] = {
    "node1": NodeConfig(
        host=os.getenv("NODE1_HOST", "103.231.240.136"),
        port=int(os.getenv("NODE1_PORT", "61105")),
        user=os.getenv("NODE1_USER", "app_user"),
        password=os.getenv("NODE1_PASSWORD", "node0"),
        database=os.getenv("NODE1_DB", "railway_db"),
    ),
    "node2": NodeConfig(
        host=os.getenv("NODE2_HOST", "103.231.240.136"),
        port=int(os.getenv("NODE2_PORT", "61106")),
        user=os.getenv("NODE2_USER", "app_user"),
        password=os.getenv("NODE2_PASSWORD", "node0"),
        database=os.getenv("NODE2_DB", "railway_db"),
    ),
    "node3": NodeConfig(
        host=os.getenv("NODE3_HOST", "103.231.240.136"),
        port=int(os.getenv("NODE3_PORT", "61107")),
        user=os.getenv("NODE3_USER", "app_user"),
        password=os.getenv("NODE3_PASSWORD", "node0"),
        database=os.getenv("NODE3_DB", "railway_db"),
    ),
}


class DBConnection(Protocol):
    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> Any: ...
    def fetchall(self) -> list[tuple[Any, ...]]: ...
    def commit(self) -> None: ...
    def rollback(self) -> None: ...
    def close(self) -> None: ...


class PyMySQLAdapter:
    """Wraps a pymysql connection with autocommit OFF for explicit transaction control."""

    def __init__(self, cfg: NodeConfig) -> None:
        self._conn = pymysql.connect(
            host=cfg.host,
            port=cfg.port,
            user=cfg.user,
            password=cfg.password,
            database=cfg.database,
            autocommit=False,
            connect_timeout=10,
            read_timeout=30,
            write_timeout=30,
        )
        self._cursor = self._conn.cursor()

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> Any:
        return self._cursor.execute(sql, params)

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows = self._cursor.fetchall()
        return list(rows) if rows else []

    def commit(self) -> None:
        self._conn.commit()

    def rollback(self) -> None:
        self._conn.rollback()

    def close(self) -> None:
        try:
            self._cursor.close()
        finally:
            self._conn.close()


    """
    Thread-safe event logger that records the order of steps across
    concurrent transactions, then formats them into readable timeline logs.
    """
class InterleavingTracker:

    def __init__(self, tx_ids: list[str]) -> None:
        self._lock = threading.Lock()
        self._t0 = time.perf_counter()
        self._events: list[dict[str, Any]] = []
        self._tx_ids = sorted(tx_ids)

    def record(self, tx_id: str, node_id: str, action: str, detail: str = "") -> None:
        with self._lock:
            now_dt = datetime.now(timezone.utc)
            offset_ms = round((time.perf_counter() - self._t0) * 1000, 2)
            self._events.append(
                {
                    "step_no": len(self._events) + 1,
                    "offset_ms": offset_ms,
                    "timestamp": now_dt.isoformat(),
                    "tx_id": tx_id,
                    "node_id": node_id,
                    "action": action,
                    "detail": detail,
                }
            )

    def timeline(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._events)

    def table_rows(self) -> list[dict[str, Any]]:
        with self._lock:
            rows: list[dict[str, Any]] = []
            for ev in self._events:
                cell_text = f"{ev['action']} ({ev['detail']})" if ev["detail"] else ev["action"]
                row: dict[str, Any] = {
                    "step": ev["step_no"],
                    "offset_ms": ev["offset_ms"],
                }
                for tid in self._tx_ids:
                    row[tid] = cell_text if tid == ev["tx_id"] else ""
                rows.append(row)
            return rows

    # Used to log events to make it more readable
    @staticmethod
    def _humanize_event(ev: dict[str, Any]) -> str:
        tx = ev["tx_id"]
        node = ev["node_id"]
        action = ev["action"]
        detail = ev.get("detail", "")

        if action == "CONNECT":
            return f"{tx}: Connected to {node}."
        if action == "SET_ISOLATION":
            return f"{tx}: Isolation level set to {detail} on {node}."
        if action == "START_TX":
            return f"{tx}: Transaction started on {node}."
        if action == "UPDATE_UNCOMMITTED":
            return f"{tx}: Updated stop_arrival_delay on {node} ({detail}) (uncommitted)."
        if action == "HOLD_LOCK":
            return f"{tx}: Holding uncommitted update on {node} for {detail}."
        if action == "COMMIT_PRIMARY":
            return f"{tx}: COMMIT executed on {node}."
        if action == "REPLICATE_COMMIT":
            return f"{tx}: Replicated and committed update on {node} ({detail})."
        if action == "READ_1":
            return f"{tx}: Read #1 on {node} -> {detail}."
        if action == "READ_2":
            return f"{tx}: Read #2 on {node} -> {detail}."
        if action == "COMMIT":
            return f"{tx}: COMMIT executed on {node}."
        if action == "ERROR_ROLLBACK":
            return f"{tx}: ROLLBACK executed on {node} ({detail})."
        if action == "CLOSE":
            return f"{tx}: Connection closed on {node}."

        return f"{tx}: {action}" + (f" ({detail})." if detail else ".")

    # This is to display the timeline table
    def render_human_log(
        self,
        *,
        title: str,
        initial_line: str | None = None,
        result_lines: list[str] | None = None,
    ) -> str:
        bar = "=" * max(len(title), 50)
        lines = [bar, title, bar]

        if initial_line:
            lines.append(f"[  0.00s] {initial_line}")

        with self._lock:
            events_copy = list(self._events)

        for ev in events_copy:
            sec = ev["offset_ms"] / 1000.0
            lines.append(f"[{sec:6.2f}s] {self._humanize_event(ev)}")

        if result_lines:
            last_sec = (events_copy[-1]["offset_ms"] / 1000.0) if events_copy else 0.0
            for rline in result_lines:
                lines.append(f"[{last_sec:6.2f}s] {rline}")

        return "\n".join(lines)


"""Stores outcome, timing, and observed values for a single transaction in Case #2 (refer to specs, but TLDR: one node writes, and another reads)."""
@dataclass
class Case2TxResult:
    case_id: int
    isolation_level: str
    node_id: str
    tx_id: str
    role: str  # "WRITER" or "READER"
    rows_affected_or_read: int
    observed_rows: list[dict[str, Any]]
    status: str
    error: str | None
    duration_ms: float
    started_at: str
    finished_at: str


def set_session_isolation(conn: DBConnection, isolation_level: str) -> None:
    level = isolation_level.upper().strip()
    if level not in ISOLATION_LEVELS:
        raise ValueError(f"Unsupported isolation level: {isolation_level}")
    conn.execute(f"SET SESSION TRANSACTION ISOLATION LEVEL {level}")


def make_pymysql_factory(
    nodes: dict[str, NodeConfig] = DEFAULT_NODES,
) -> Callable[[str], DBConnection]:
    def _factory(node_id: str) -> DBConnection:
        if node_id not in nodes:
            raise KeyError(f"Unknown node_id '{node_id}'. Expected one of {list(nodes)}")
        return PyMySQLAdapter(nodes[node_id])

    return _factory


def get_owning_fragment_node(service_date_str: str, cutoff_date: str) -> str:
    """
    Determines which fragment node owns a row based on clean_fragment.py rules:
      - node2 holds service_date < cutoff_date (historical)
      - node3 holds service_date >= cutoff_date (recent)
    """
    return "node2" if str(service_date_str) < str(cutoff_date) else "node3"


def lookup_and_validate_rdt_id(
    *,
    service_rdt_id: str,
    cutoff_date: str,
    conn_factory: Callable[[str], DBConnection],
) -> dict[str, Any] | None:
    """
    Checks Node 1 (has the entire database) for `service_rdt_id`.
    If found, picks the first matching stop row so there is an exact composite target
    (service_rdt_id + stop_station_name + service_date) and verifies which fragment
    node (node2 or node3) also holds that row.
    """
    conn1 = conn_factory("node1")
    try:
        conn1.execute(
            """
            SELECT service_rdt_id, service_date, stop_station_name,
                   stop_arrival_delay, completely_cancelled
            FROM train_services
            WHERE service_rdt_id = %s
            LIMIT 5
            """,
            (service_rdt_id,),
        )
        rows = conn1.fetchall()
        conn1.commit()
    finally:
        conn1.close()

    if not rows:
        return None

    mapped = [dict(zip(SCHEMA_COLUMNS, r)) for r in rows]
    target = mapped[0]
    owning_node = get_owning_fragment_node(str(target["service_date"]), cutoff_date)

    # Verify the row also exists on the owning fragment node
    conn_frag = conn_factory(owning_node)
    try:
        conn_frag.execute(
            """
            SELECT service_rdt_id, service_date, stop_station_name,
                   stop_arrival_delay, completely_cancelled
            FROM train_services
            WHERE service_rdt_id = %s AND stop_station_name = %s
            LIMIT 1
            """,
            (target["service_rdt_id"], target["stop_station_name"]),
        )
        frag_rows = conn_frag.fetchall()
        conn_frag.commit()
    finally:
        conn_frag.close()

    return {
        "target_row": target,
        "matching_rows_on_node1": len(mapped),
        "owning_fragment_node": owning_node,
        "exists_on_fragment_node": len(frag_rows) > 0,
    }


def prompt_valid_service_rdt_id(
    *,
    cutoff_date: str,
    conn_factory: Callable[[str], DBConnection],
) -> dict[str, Any]:
    """
    Loops until the user enters a valid `service_rdt_id` that exists in `train_services`
    on Node 1 (and checks if its in Node 2 or Node 3).
    """
    while True:
        user_val = input("\nEnter a valid service ID (service_rdt_id): ").strip()
        if not user_val:
            print("  Input cannot be empty. Please enter a service_rdt_id.")
            continue

        info = lookup_and_validate_rdt_id(
            service_rdt_id=user_val,
            cutoff_date=cutoff_date,
            conn_factory=conn_factory,
        )
        if info is None:
            print(f"  '{user_val}' was NOT found in Node 1 (train_services). Try another ID.")
            continue

        target = info["target_row"]
        print(f"  Found service_rdt_id='{target['service_rdt_id']}'!")
        print(f"    Station:        {target['stop_station_name']}")
        print(f"    Service Date:   {target['service_date']} (cutoff={cutoff_date})")
        print(f"    Current Delay:  {target['stop_arrival_delay']}")
        print(f"    Owning Fragment:{info['owning_fragment_node']} "
              f"(verified_present={info['exists_on_fragment_node']})")
        return info


def run_writer_with_replication(
    *,
    isolation_level: str,
    primary_write_node: str,
    replica_target_node: str,
    tx_id: str,
    target_row: dict[str, Any],
    new_delay_value: Any,
    conn_factory: Callable[[str], DBConnection],
    tracker: InterleavingTracker,
    writer_started_event: threading.Event,
    hold_before_commit_s: float = 0.25,
) -> Case2TxResult:
    """
    Executes an UPDATE on `primary_write_node`, holds briefly while uncommitted so
    concurrent readers overlap, commits, and replicates the change to `replica_target_node`
    (routing ONLY between Node 1 and the owning fragment node so Node 2 & Node 3 stay disjoint).
    """
    started_dt = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    conn_primary: DBConnection | None = None
    conn_replica: DBConnection | None = None

    rdt_id = target_row["service_rdt_id"]
    station = target_row["stop_station_name"]
    old_delay = target_row["stop_arrival_delay"]

    try:
        # 1. Open transaction on the node receiving the initial write
        conn_primary = conn_factory(primary_write_node)
        tracker.record(tx_id, primary_write_node, "CONNECT", f"primary={primary_write_node}")

        set_session_isolation(conn_primary, isolation_level)
        tracker.record(tx_id, primary_write_node, "SET_ISOLATION", isolation_level)

        conn_primary.execute("START TRANSACTION")
        tracker.record(tx_id, primary_write_node, "START_TX")

        # 2. Acquire write lock and update stop_arrival_delay on the target row
        affected = conn_primary.execute(
            """
            UPDATE train_services
            SET stop_arrival_delay = %s
            WHERE service_rdt_id = %s AND stop_station_name = %s
            """,
            (new_delay_value, rdt_id, station),
        )
        tracker.record(
            tx_id,
            primary_write_node,
            "UPDATE_UNCOMMITTED",
            f"from {old_delay} to {new_delay_value}, rows={affected}",
        )

        # Signal concurrent readers that the writer now holds an uncommitted update
        writer_started_event.set()

        # 3. Hold uncommitted briefly so readers can test dirty-read / locking behavior
        if hold_before_commit_s > 0:
            tracker.record(tx_id, primary_write_node, "HOLD_LOCK", f"{hold_before_commit_s}s")
            time.sleep(hold_before_commit_s)

        # 4. Commit on primary write node
        conn_primary.commit()
        tracker.record(tx_id, primary_write_node, "COMMIT_PRIMARY", primary_write_node)

        # 5. Replicate the update to the counterpart node (Node 1 <-> owning fragment)
        conn_replica = conn_factory(replica_target_node)
        set_session_isolation(conn_replica, isolation_level)
        conn_replica.execute("START TRANSACTION")
        rep_affected = conn_replica.execute(
            """
            UPDATE train_services
            SET stop_arrival_delay = %s
            WHERE service_rdt_id = %s AND stop_station_name = %s
            """,
            (new_delay_value, rdt_id, station),
        )
        conn_replica.commit()
        tracker.record(
            tx_id,
            replica_target_node,
            "REPLICATE_COMMIT",
            f"to={replica_target_node}, rows={rep_affected}",
        )

        finished_dt = datetime.now(timezone.utc)
        elapsed_ms = (time.perf_counter() - t0) * 1000
        return Case2TxResult(
            case_id=2,
            isolation_level=isolation_level,
            node_id=primary_write_node,
            tx_id=tx_id,
            role="WRITER",
            rows_affected_or_read=int(affected),
            observed_rows=[{**target_row, "stop_arrival_delay": new_delay_value}],
            status="OK",
            error=None,
            duration_ms=round(elapsed_ms, 2),
            started_at=started_dt.isoformat(),
            finished_at=finished_dt.isoformat(),
        )
    except Exception as exc:
        writer_started_event.set()  # Unblock readers if writer fails early
        tracker.record(tx_id, primary_write_node, "ERROR_ROLLBACK", type(exc).__name__)
        for c in (conn_primary, conn_replica):
            if c is not None:
                try:
                    c.rollback()
                except Exception:
                    pass
        finished_dt = datetime.now(timezone.utc)
        elapsed_ms = (time.perf_counter() - t0) * 1000
        return Case2TxResult(
            case_id=2,
            isolation_level=isolation_level,
            node_id=primary_write_node,
            tx_id=tx_id,
            role="WRITER",
            rows_affected_or_read=0,
            observed_rows=[],
            status="ERROR",
            error=f"{type(exc).__name__}: {exc}",
            duration_ms=round(elapsed_ms, 2),
            started_at=started_dt.isoformat(),
            finished_at=finished_dt.isoformat(),
        )
    finally:
        for c in (conn_primary, conn_replica):
            if c is not None:
                try:
                    c.close()
                except Exception:
                    pass


def run_concurrent_reader(
    *,
    isolation_level: str,
    node_id: str,
    tx_id: str,
    target_row: dict[str, Any],
    conn_factory: Callable[[str], DBConnection],
    tracker: InterleavingTracker,
    writer_started_event: threading.Event,
    second_read_delay_s: float = 0.30,
) -> Case2TxResult:
    """
    Reads the same data item twice inside one transaction:
      - Read #1 happens right after the writer makes its uncommitted UPDATE
        (tests dirty reads in READ UNCOMMITTED or lock blocking in SERIALIZABLE).
      - Read #2 happens after the writer commits (tests non-repeatable reads in
        READ COMMITTED vs. snapshot in REPEATABLE READ).
    """
    started_dt = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    conn: DBConnection | None = None

    rdt_id = target_row["service_rdt_id"]
    station = target_row["stop_station_name"]

    try:
        conn = conn_factory(node_id)
        tracker.record(tx_id, node_id, "CONNECT")

        set_session_isolation(conn, isolation_level)
        tracker.record(tx_id, node_id, "SET_ISOLATION", isolation_level)

        conn.execute("START TRANSACTION")
        tracker.record(tx_id, node_id, "START_TX")

        # Wait until the writer has executed its uncommitted UPDATE so reads overlap
        writer_started_event.wait(timeout=5.0)

        # Read #1 (while writer is still uncommitted)
        conn.execute(
            """
            SELECT service_rdt_id, service_date, stop_station_name,
                   stop_arrival_delay, completely_cancelled
            FROM train_services
            WHERE service_rdt_id = %s AND stop_station_name = %s
            """,
            (rdt_id, station),
        )
        first_rows = [dict(zip(SCHEMA_COLUMNS, r)) for r in conn.fetchall()]
        first_delay = first_rows[0]["stop_arrival_delay"] if first_rows else None
        tracker.record(tx_id, node_id, "READ_1", f"stop_arrival_delay = {first_delay}")

        # Wait long enough for writer to commit & replicate, then read again in same tx
        if second_read_delay_s > 0:
            time.sleep(second_read_delay_s)

        conn.execute(
            """
            SELECT service_rdt_id, service_date, stop_station_name,
                   stop_arrival_delay, completely_cancelled
            FROM train_services
            WHERE service_rdt_id = %s AND stop_station_name = %s
            """,
            (rdt_id, station),
        )
        second_rows = [dict(zip(SCHEMA_COLUMNS, r)) for r in conn.fetchall()]
        second_delay = second_rows[0]["stop_arrival_delay"] if second_rows else None
        tracker.record(tx_id, node_id, "READ_2", f"stop_arrival_delay = {second_delay}")

        conn.commit()
        tracker.record(tx_id, node_id, "COMMIT")

        finished_dt = datetime.now(timezone.utc)
        elapsed_ms = (time.perf_counter() - t0) * 1000
        return Case2TxResult(
            case_id=2,
            isolation_level=isolation_level,
            node_id=node_id,
            tx_id=tx_id,
            role="READER",
            rows_affected_or_read=len(second_rows),
            observed_rows=second_rows,
            status="OK",
            error=None,
            duration_ms=round(elapsed_ms, 2),
            started_at=started_dt.isoformat(),
            finished_at=finished_dt.isoformat(),
        )
    except Exception as exc:
        tracker.record(tx_id, node_id, "ERROR_ROLLBACK", type(exc).__name__)
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
        finished_dt = datetime.now(timezone.utc)
        elapsed_ms = (time.perf_counter() - t0) * 1000
        return Case2TxResult(
            case_id=2,
            isolation_level=isolation_level,
            node_id=node_id,
            tx_id=tx_id,
            role="READER",
            rows_affected_or_read=0,
            observed_rows=[],
            status="ERROR",
            error=f"{type(exc).__name__}: {exc}",
            duration_ms=round(elapsed_ms, 2),
            started_at=started_dt.isoformat(),
            finished_at=finished_dt.isoformat(),
        )
    finally:
        if conn is not None:
            try:
                conn.close()
                tracker.record(tx_id, node_id, "CLOSE")
            except Exception:
                pass


def verify_and_restore_row(
    *,
    target_row: dict[str, Any],
    owning_fragment_node: str,
    expected_delay: Any,
    original_delay: Any,
    conn_factory: Callable[[str], DBConnection],
    restore_original: bool = True,
) -> dict[str, Any]:
    """
    Checks that Node 1 and the node that has the ID has matching values after replication.
    Then, optionally restores the original delay data on both nodes so each isolation level starts
    from the exact same clean state.
    """
    rdt_id = target_row["service_rdt_id"]
    station = target_row["stop_station_name"]
    observed: dict[str, Any] = {}

    for nid in ("node1", owning_fragment_node):
        conn = conn_factory(nid)
        try:
            conn.execute(
                """
                SELECT stop_arrival_delay
                FROM train_services
                WHERE service_rdt_id = %s AND stop_station_name = %s
                """,
                (rdt_id, station),
            )
            row = conn.fetchall()
            observed[nid] = row[0][0] if row else None

            if restore_original:
                conn.execute(
                    """
                    UPDATE train_services
                    SET stop_arrival_delay = %s
                    WHERE service_rdt_id = %s AND stop_station_name = %s
                    """,
                    (original_delay, rdt_id, station),
                )
            conn.commit()
        finally:
            conn.close()

    replicas_match = (
        str(observed.get("node1")) == str(expected_delay)
        and str(observed.get(owning_fragment_node)) == str(expected_delay)
    )
    return {
        "post_commit_values": observed,
        "expected_value": expected_delay,
        "replicas_consistent": replicas_match,
        "restored_to_original": restore_original,
    }


def run_case2_matrix(
    *,
    validated_info: dict[str, Any],
    conn_factory: Callable[[str], DBConnection],
    isolation_levels: tuple[str, ...] = ISOLATION_LEVELS,
    write_on_fragment_first: bool = True,
    log_path: str | Path = "logs/case2_results.json",
) -> list[dict[str, Any]]:
    """
    Runs Case #2 across all
    4 isolation levels and logs the interleaving schedule + consistency verification.
    """
    out_file = Path(log_path)
    out_file.parent.mkdir(parents=True, exist_ok=True)

    target_row = validated_info["target_row"]
    owning_frag = validated_info["owning_fragment_node"]
    original_delay = target_row["stop_arrival_delay"]

    # Choose whether the write originates on the fragment node (Node 2/3 -> Node 1)
    # or on the central node (Node 1 -> Node 2/3).
    if write_on_fragment_first:
        primary_write_node = owning_frag
        replica_target_node = "node1"
    else:
        primary_write_node = "node1"
        replica_target_node = owning_frag

    all_records: list[dict[str, Any]] = []

    for idx, level in enumerate(isolation_levels, start=1):
        # Use a distinct test delay value per isolation level so changes are obvious
        test_delay = f"{100 + idx}" if isinstance(original_delay, str) else (100 + idx)

        tx_ids = [
            f"T1_WRITE_{primary_write_node.upper()}",
            "T2_READ_NODE1",
            f"T3_READ_{owning_frag.upper()}",
        ]
        tracker = InterleavingTracker(tx_ids)
        writer_started = threading.Event()
        results: list[Case2TxResult] = []

        with ThreadPoolExecutor(max_workers=3) as pool:
            futures = [
                pool.submit(
                    run_writer_with_replication,
                    isolation_level=level,
                    primary_write_node=primary_write_node,
                    replica_target_node=replica_target_node,
                    tx_id=tx_ids[0],
                    target_row=target_row,
                    new_delay_value=test_delay,
                    conn_factory=conn_factory,
                    tracker=tracker,
                    writer_started_event=writer_started,
                    hold_before_commit_s=0.25,
                ),
                pool.submit(
                    run_concurrent_reader,
                    isolation_level=level,
                    node_id="node1",
                    tx_id=tx_ids[1],
                    target_row=target_row,
                    conn_factory=conn_factory,
                    tracker=tracker,
                    writer_started_event=writer_started,
                    second_read_delay_s=0.35,
                ),
                pool.submit(
                    run_concurrent_reader,
                    isolation_level=level,
                    node_id=owning_frag,
                    tx_id=tx_ids[2],
                    target_row=target_row,
                    conn_factory=conn_factory,
                    tracker=tracker,
                    writer_started_event=writer_started,
                    second_read_delay_s=0.35,
                ),
            ]
            for fut in as_completed(futures):
                results.append(fut.result())

        results.sort(key=lambda r: r.tx_id)

        verification = verify_and_restore_row(
            target_row=target_row,
            owning_fragment_node=owning_frag,
            expected_delay=test_delay,
            original_delay=original_delay,
            conn_factory=conn_factory,
            restore_original=True,
        )

        all_ok = all(r.status == "OK" for r in results) and verification["replicas_consistent"]

        human_log = tracker.render_human_log(
            title=f"=== CASE #2 EXPERIMENT: {level} ===",
            initial_line=(
                f"Initial stop_arrival_delay = {original_delay} "
                f"(service_rdt_id={target_row['service_rdt_id']}, "
                f"station={target_row['stop_station_name']}, frag={owning_frag})"
            ),
            result_lines=[
                f"RESULT: replicas_consistent={verification['replicas_consistent']} | "
                f"post_commit={verification['post_commit_values']}",
                f"DATABASE CHECK: Original delay ({original_delay}) restored={verification['restored_to_original']}.",
            ],
        )

        summary = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "case_id": 2,
            "case_name": "concurrent_write_and_reads_same_item",
            "isolation_level": level,
            "target_service_rdt_id": target_row["service_rdt_id"],
            "target_station": target_row["stop_station_name"],
            "primary_write_node": primary_write_node,
            "replicated_to_node": replica_target_node,
            "consistent_state": all_ok,
            "verification": verification,
            "interleaving_table": tracker.table_rows(),
            "interleaving_timeline": tracker.timeline(),
            "node_results": [asdict(r) for r in results],
            "_human_log": human_log,
        }
        all_records.append(summary)

    serializable = [
        {k: v for k, v in rec.items() if k not in ("_ascii_table", "_human_log")}
        for rec in all_records
    ]
    with out_file.open("w", encoding="utf-8") as f:
        json.dump(serializable, f, indent=2, default=str)

    return all_records


if __name__ == "__main__":
    # Match the cutoff date used in clean_fragment.py
    cutoff_date = os.getenv("CUTOFF_DATE", "2026-10-16")
    factory = make_pymysql_factory(DEFAULT_NODES)

    # Ask the user for a valid service_rdt_id and validate it on Node 1 + fragment node
    validated = prompt_valid_service_rdt_id(
        cutoff_date=cutoff_date,
        conn_factory=factory,
    )

    # Run Case #2 across all 4 isolation levels
    records = run_case2_matrix(
        validated_info=validated,
        conn_factory=factory,
        write_on_fragment_first=True,  # Set False to originate the write on Node 1 instead
        log_path="logs/case2_results.json",
    )

    for rec in records:
        print("\n" + rec["_human_log"])

    print("\n=== ALL ISOLATION LEVEL EXPERIMENTS FINISHED ===\n")