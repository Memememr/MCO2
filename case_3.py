"""
SEQUENCE OF EVENTS + LOGIC:
1.) - Ask user for a valid service ID that exists on the central database.
    - Look it up on Node 1 (Central Node that has all the rows) to check if it exists.
    - Check which fragment has the row data (Node 2 or Node 3). Its determined using service_date vs. cutoff_date since that is what we used for fragmentation.
    - Verifies if it exists on the fragment as well.

2.) - For each isolation level, assign distinct test values for stop_arrival_delay (201..204 for the fragment writer, 301..304 for the Node 1 writer).
    - Create two concurrent writer threads: one on the owning fragment node (Node 2 or Node 3) and one on Node 1.

3.) - Both writers set their session isolation level, start a transaction, and synchronize at a barrier right before doing concurrent updates.
    - Each writer holds its uncommitted write briefly, commits on its primary node, and replicates/commits the update to the counterpart node.

4.) - Check whether stop_arrival_delay converged across Node 1 and the fragment node
    - Restore the original delay on both, print the timeline log, and save results to JSON.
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


# All four isolation levels tested across the Case #3 matrix.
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
    """Minimal connection interface so real PyMySQL connections or mocks can be passed."""
    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> Any: ...
    def fetchall(self) -> list[tuple[Any, ...]]: ...
    def commit(self) -> None: ...
    def rollback(self) -> None: ...
    def close(self) -> None: ...


class PyMySQLAdapter:
    """Wraps a pymysql connection with autocommit OFF for explicit transaction control."""

    def __init__(self, cfg: NodeConfig) -> None:
        # autocommit=False ensures changes stay uncommitted until .commit() or .rollback().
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
        if action == "WRITE_UNCOMMITTED":
            return f"{tx}: Updated stop_arrival_delay on {node} ({detail}) (uncommitted)."
        if action == "HOLD_WRITE":
            return f"{tx}: Holding uncommitted write on {node} for {detail}."
        if action == "COMMIT_PRIMARY":
            return f"{tx}: COMMIT executed on {node} ({detail})."
        if action == "REPLICATE_COMMIT":
            return f"{tx}: Replicated and committed write on {node} ({detail})."
        if action == "ERROR_ROLLBACK":
            return f"{tx}: ROLLBACK executed on {node} ({detail})."

        return f"{tx}: {action}" + (f" ({detail})." if detail else ".")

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


"""Stores outcome, timing, and observed values for a single transaction in Case #3 (refer to specs, but TLDR: two nodes writing concurrently)."""
@dataclass
class Case3TxResult:
    case_id: int
    isolation_level: str
    primary_node: str
    replica_node: str
    tx_id: str
    written_value: Any
    rows_affected_primary: int
    rows_affected_replica: int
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
    """Routes historical rows (< cutoff_date) to node2 and recent rows (>= cutoff_date) to node3."""
    return "node2" if str(service_date_str) < str(cutoff_date) else "node3"


def lookup_and_validate_rdt_id(
    *,
    service_rdt_id: str,
    cutoff_date: str,
    conn_factory: Callable[[str], DBConnection],
) -> dict[str, Any] | None:
    """
    Looks up `service_rdt_id` on Node 1, routes to `node2` or `node3` based on
    `service_date` vs `cutoff_date`, and confirms the row exists on both Node 1
    and that owning fragment node.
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

    # Confirm the matching stop row exists on the owning fragment node (node2 or node3).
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
        "owning_fragment_node": owning_node,
        "exists_on_fragment_node": len(frag_rows) > 0,
    }


def prompt_valid_service_rdt_id(
    *,
    cutoff_date: str,
    conn_factory: Callable[[str], DBConnection],
) -> dict[str, Any]:
    """
    Prompts until the user enters a valid `service_rdt_id` present on Node 1 and
    its corresponding fragment node (Node 2 or Node 3).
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
            print(f"  '{user_val}' was NOT found on Node 1. Try another ID.")
            continue

        if not info["exists_on_fragment_node"]:
            print(
                f"  '{user_val}' was found on Node 1, but not on {info['owning_fragment_node']}. "
                "Try another ID."
            )
            continue

        target = info["target_row"]
        print(f"  Valid row found for service_rdt_id='{target['service_rdt_id']}'!")
        print(f"    Station:         {target['stop_station_name']}")
        print(f"    Service Date:    {target['service_date']} (cutoff={cutoff_date})")
        print(f"    Current Delay:   {target['stop_arrival_delay']}")
        print(f"    Owning Fragment: {info['owning_fragment_node']} (paired with node1)")
        return info


def run_concurrent_writer(
    *,
    isolation_level: str,
    primary_node: str,
    replica_node: str,
    tx_id: str,
    target_row: dict[str, Any],
    new_delay_value: Any,
    conn_factory: Callable[[str], DBConnection],
    tracker: InterleavingTracker,
    both_ready_barrier: threading.Barrier,
    hold_before_commit_s: float = 0.20,
) -> Case3TxResult:
    """
    Updates `stop_arrival_delay` on `primary_node`, holds briefly while uncommitted so
    the concurrent writer on the counterpart node overlaps, commits on `primary_node`,
    and replicates the write to `replica_node`.
    """
    started_dt = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    conn_primary: DBConnection | None = None
    conn_replica: DBConnection | None = None

    rdt_id = target_row["service_rdt_id"]
    station = target_row["stop_station_name"]
    old_delay = target_row["stop_arrival_delay"]
    rep_affected = 0

    try:
        conn_primary = conn_factory(primary_node)
        tracker.record(tx_id, primary_node, "CONNECT", f"primary={primary_node}")

        set_session_isolation(conn_primary, isolation_level)
        tracker.record(tx_id, primary_node, "SET_ISOLATION", isolation_level)

        conn_primary.execute("START TRANSACTION")
        tracker.record(tx_id, primary_node, "START_TX")

        # Synchronize both writers right before issuing concurrent writes.
        both_ready_barrier.wait(timeout=5.0)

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
            primary_node,
            "WRITE_UNCOMMITTED",
            f"from {old_delay} to {new_delay_value}, rows={affected}",
        )

        if hold_before_commit_s > 0:
            tracker.record(tx_id, primary_node, "HOLD_WRITE", f"{hold_before_commit_s}s")
            time.sleep(hold_before_commit_s)

        conn_primary.commit()
        tracker.record(tx_id, primary_node, "COMMIT_PRIMARY", f"val={new_delay_value}")

        # Replicate only between the owning fragment (node2/node3) and central node1.
        conn_replica = conn_factory(replica_node)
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
            replica_node,
            "REPLICATE_COMMIT",
            f"to={replica_node}, val={new_delay_value}, rows={rep_affected}",
        )

        finished_dt = datetime.now(timezone.utc)
        elapsed_ms = (time.perf_counter() - t0) * 1000
        return Case3TxResult(
            case_id=3,
            isolation_level=isolation_level,
            primary_node=primary_node,
            replica_node=replica_node,
            tx_id=tx_id,
            written_value=new_delay_value,
            rows_affected_primary=int(affected),
            rows_affected_replica=int(rep_affected),
            status="OK",
            error=None,
            duration_ms=round(elapsed_ms, 2),
            started_at=started_dt.isoformat(),
            finished_at=finished_dt.isoformat(),
        )
    except Exception as exc:
        both_ready_barrier.abort()
        tracker.record(tx_id, primary_node, "ERROR_ROLLBACK", type(exc).__name__)
        for c in (conn_primary, conn_replica):
            if c is not None:
                try:
                    c.rollback()
                except Exception:
                    pass
        finished_dt = datetime.now(timezone.utc)
        elapsed_ms = (time.perf_counter() - t0) * 1000
        return Case3TxResult(
            case_id=3,
            isolation_level=isolation_level,
            primary_node=primary_node,
            replica_node=replica_node,
            tx_id=tx_id,
            written_value=new_delay_value,
            rows_affected_primary=0,
            rows_affected_replica=int(rep_affected),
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


def check_convergence_and_restore(
    *,
    target_row: dict[str, Any],
    fragment_node: str,
    original_delay: Any,
    conn_factory: Callable[[str], DBConnection],
    restore_original: bool = True,
) -> dict[str, Any]:
    """
    Reads `stop_arrival_delay` on both `node1` and `fragment_node` (`node2` or `node3`)
    to check convergence, then optionally restores `original_delay` on both.
    """
    rdt_id = target_row["service_rdt_id"]
    station = target_row["stop_station_name"]
    final_values: dict[str, Any] = {}

    for nid in ("node1", fragment_node):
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
            final_values[nid] = row[0][0] if row else None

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

    converged = final_values.get("node1") == final_values.get(fragment_node)
    return {
        "final_values": final_values,
        "converged": converged,
        "restored_to_original": restore_original,
    }


def run_case3_matrix(
    *,
    validated_info: dict[str, Any],
    conn_factory: Callable[[str], DBConnection],
    isolation_levels: tuple[str, ...] = ISOLATION_LEVELS,
    log_path: str | Path = "logs/case3_results.json",
) -> list[dict[str, Any]]:
    """
    Runs Case #3 across all 4 isolation levels with two concurrent writers on
    only two nodes: `owning_frag` (`node2` or `node3`) and `node1`.
    """
    out_file = Path(log_path)
    out_file.parent.mkdir(parents=True, exist_ok=True)

    target_row = validated_info["target_row"]
    frag_node = validated_info["owning_fragment_node"]
    frag_tx_id = f"T1_WRITE_{frag_node.upper()}"
    node1_tx_id = "T2_WRITE_NODE1"
    original_delay = target_row["stop_arrival_delay"]
    all_records: list[dict[str, Any]] = []

    for idx, level in enumerate(isolation_levels, start=1):
        is_str = isinstance(original_delay, str)
        val_frag = f"{200 + idx}" if is_str else (200 + idx)
        val_node1 = f"{300 + idx}" if is_str else (300 + idx)

        tx_ids = [frag_tx_id, node1_tx_id]
        tracker = InterleavingTracker(tx_ids)
        barrier = threading.Barrier(2)
        results: list[Case3TxResult] = []

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [
                pool.submit(
                    run_concurrent_writer,
                    isolation_level=level,
                    primary_node=frag_node,
                    replica_node="node1",
                    tx_id=frag_tx_id,
                    target_row=target_row,
                    new_delay_value=val_frag,
                    conn_factory=conn_factory,
                    tracker=tracker,
                    both_ready_barrier=barrier,
                    hold_before_commit_s=0.20,
                ),
                pool.submit(
                    run_concurrent_writer,
                    isolation_level=level,
                    primary_node="node1",
                    replica_node=frag_node,
                    tx_id=node1_tx_id,
                    target_row=target_row,
                    new_delay_value=val_node1,
                    conn_factory=conn_factory,
                    tracker=tracker,
                    both_ready_barrier=barrier,
                    hold_before_commit_s=0.20,
                ),
            ]
            for fut in as_completed(futures):
                results.append(fut.result())

        results.sort(key=lambda r: r.tx_id)

        convergence = check_convergence_and_restore(
            target_row=target_row,
            fragment_node=frag_node,
            original_delay=original_delay,
            conn_factory=conn_factory,
            restore_original=True,
        )

        human_log = tracker.render_human_log(
            title=f"=== CASE #3 EXPERIMENT: {level} ===",
            initial_line=(
                f"Initial stop_arrival_delay = {original_delay} "
                f"(service_rdt_id={target_row['service_rdt_id']}, "
                f"station={target_row['stop_station_name']}, pair={frag_node}<->node1, "
                f"{frag_node}_val={val_frag}, node1_val={val_node1})"
            ),
            result_lines=[
                f"RESULT: converged={convergence['converged']} | final={convergence['final_values']}",
                f"DATABASE CHECK: Original delay ({original_delay}) restored={convergence['restored_to_original']}.",
            ],
        )

        summary = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "case_id": 3,
            "case_name": "concurrent_writes_fragment_and_node1",
            "isolation_level": level,
            "target_service_rdt_id": target_row["service_rdt_id"],
            "target_station": target_row["stop_station_name"],
            "fragment_node": frag_node,
            "fragment_written_value": val_frag,
            "node1_written_value": val_node1,
            "convergence": convergence,
            "interleaving_timeline": tracker.timeline(),
            "writer_results": [asdict(r) for r in results],
            "_human_log": human_log,
        }
        all_records.append(summary)

    serializable = [
        {k: v for k, v in rec.items() if k != "_human_log"}
        for rec in all_records
    ]
    with out_file.open("w", encoding="utf-8") as f:
        json.dump(serializable, f, indent=2, default=str)

    return all_records


if __name__ == "__main__":
    cutoff_date = os.getenv("CUTOFF_DATE", "2026-10-16")
    factory = make_pymysql_factory(DEFAULT_NODES)

    validated = prompt_valid_service_rdt_id(
        cutoff_date=cutoff_date,
        conn_factory=factory,
    )

    records = run_case3_matrix(
        validated_info=validated,
        conn_factory=factory,
        log_path="logs/case3_results.json",
    )

    for rec in records:
        print("\n" + rec["_human_log"])
        for wr in rec["writer_results"]:
            if wr["status"] != "OK":
                print(f"  [!] {wr['tx_id']} failed: {wr['error']}")

    print("\n=== ALL ISOLATION LEVEL EXPERIMENTS FINISHED ===\n")