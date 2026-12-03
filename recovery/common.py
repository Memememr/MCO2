"""
common.py - shared building blocks for the replication & recovery work.

Consolidates the pieces that were copy-pasted across case_1.py / case_2.py / case_3.py
(based on the case_2.py versions, which have the thread-safe tracker), plus a few
additions needed for failure simulation:

  * InterleavingTracker: thread-safe, tx_ids optional (retry worker can log from a
    background thread with a new tx_id), extra actions for logging/retry/recovery.
  * FailureInjector + make_failure_aware_factory: makes a node "down" on demand so the
    4 failure cases are repeatable without stopping the real MySQL VMs.

Imported by: setup_logs.py, replication.py, retry_queue.py, recovery.py, failure_cases.py
"""


from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import os
import threading
import time
from typing import Any, Callable, Protocol

import pymysql

# All four isolation levels tested across each case.
ISOLATION_LEVELS = (
    "READ UNCOMMITTED",
    "READ COMMITTED",
    "REPEATABLE READ",
    "SERIALIZABLE",
)

# 5-column schema for train_services.
SCHEMA_COLUMNS = [
    "service_rdt_id",
    "service_date",
    "stop_station_name",
    "stop_arrival_delay",
    "completely_cancelled",
]

CENTRAL_NODE = "node1"
FRAGMENT_NODES = ("node2", "node3")
ALL_NODES = (CENTRAL_NODE, *FRAGMENT_NODES)

DEFAULT_CUTOFF_DATE = os.getenv("CUTOFF_DATE", "2026-10-16")

@dataclass
class NodeConfig:
    """Connection parameters for a single Proxmox VM running MySQL."""
    host: str
    port: int
    user: str
    password: str
    database: str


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


def make_pymysql_factory(
    nodes: dict[str, NodeConfig] = DEFAULT_NODES,
) -> Callable[[str], DBConnection]:
    """Returns conn_factory(node_id) -> DBConnection."""
    def _factory(node_id: str) -> DBConnection:
        if node_id not in nodes:
            raise KeyError(f"Unknown node_id '{node_id}'. Expected one of {list(nodes)}")
        return PyMySQLAdapter(nodes[node_id])

    return _factory


def set_session_isolation(conn: DBConnection, isolation_level: str) -> None:
    level = isolation_level.upper().strip()
    if level not in ISOLATION_LEVELS:
        raise ValueError(f"Unsupported isolation level: {isolation_level}")
    conn.execute(f"SET SESSION TRANSACTION ISOLATION LEVEL {level}")

# --------------------------------------------------------------------------- #
# Failure injection (for simulating the 4 failure cases)
# --------------------------------------------------------------------------- #
class FailureInjector:
    """
    Thread-safe registry of which nodes are currently "down".

    Usage:
        injector = FailureInjector()
        factory = make_failure_aware_factory(make_pymysql_factory(), injector)
        injector.take_down("node1")   # any conn_factory("node1") now raises ConnectionError
        injector.bring_up("node1")    # connections work again

    Note: this only affects connections opened AFTER take_down(). A connection that is
    already open keeps working, so don't hold connections across a simulated crash.
    """
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._down: set[str] = set()

    def take_down(self, node_id: str) -> None:
        with self._lock:
            self._down.add(node_id)

    def bring_up(self, node_id: str) -> None:
        with self._lock:
            self._down.discard(node_id)

    def is_down(self, node_id: str) -> bool:
        with self._lock:
            return node_id in self._down

    def down_nodes(self) -> list[str]:
        with self._lock:
            return sorted(self._down)

def make_failure_aware_factory(
    inner: Callable[[str], DBConnection],
    injector: FailureInjector,
) -> Callable[[str], DBConnection]:
    """Wraps a conn_factory so connecting to a downed node raises ConnectionError."""
    def _factory(node_id: str) -> DBConnection:
        if injector.is_down(node_id):
            raise ConnectionError(f"[simulated failure] {node_id} is down")
        return inner(node_id)

    return _factory

def is_node_up(node_id: str, conn_factory: Callable[[str], DBConnection]) -> bool:
    """Health check: can we connect and run SELECT 1?"""
    conn: DBConnection | None = None
    try:
        conn = conn_factory(node_id)
        conn.execute("SELECT 1")
        conn.fetchall()
        conn.commit()
        return True
    except Exception:
        return False
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass

# --------------------------------------------------------------------------- #
# Interleaving tracker (thread-safe)
# --------------------------------------------------------------------------- #

class InterleavingTracker:
    """
    Thread-safe event logger that records the order of steps across concurrent
    transactions / threads, then formats them into readable timeline logs.

    `tx_ids` is optional. Any tx_id seen in record() is added automatically, so the
    retry worker / recovery routine can log under their own IDs.
    """

    def __init__(self, tx_ids: list[str] | None = None) -> None:
        self._lock = threading.Lock()
        self._t0 = time.perf_counter()
        self._events: list[dict[str, Any]] = []
        self._tx_ids: list[str] = sorted(tx_ids) if tx_ids else []

    def record(self, tx_id: str, node_id: str, action: str, detail: str = "") -> None:
        with self._lock:
            if tx_id not in self._tx_ids:
                self._tx_ids.append(tx_id)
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
                row: dict[str, Any] = {"step": ev["step_no"], "offset_ms": ev["offset_ms"]}
                for tid in sorted(self._tx_ids):
                    row[tid] = cell_text if tid == ev["tx_id"] else ""
                rows.append(row)
            return rows

    @staticmethod
    def _humanize_event(ev: dict[str, Any]) -> str:
        tx = ev["tx_id"]
        node = ev["node_id"]
        action = ev["action"]
        detail = ev.get("detail", "")

        # --- actions from case_1/2/3 ---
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

        # --- actions for replication & recovery ---
        if action == "LOCAL_WRITE":
            return f"{tx}: Local write applied on {node} ({detail})."
        if action == "LOG_PENDING":
            return f"{tx}: PENDING log entry written on {node} ({detail})."
        if action == "REPLICATE_OK":
            return f"{tx}: Replication to {node} succeeded ({detail})."
        if action == "REPLICATE_FAIL":
            return f"{tx}: Replication to {node} FAILED ({detail})."
        if action == "QUEUED":
            return f"{tx}: Entry queued for retry to {node} ({detail})."
        if action == "RETRY":
            return f"{tx}: Retrying replication to {node} ({detail})."
        if action == "LOG_APPLIED":
            return f"{tx}: Log entry marked APPLIED on {node} ({detail})."
        if action == "LOG_FAILED":
            return f"{tx}: Log entry marked FAILED on {node} ({detail})."
        if action == "NODE_DOWN":
            return f"{tx}: {node} marked DOWN ({detail})."
        if action == "NODE_UP":
            return f"{tx}: {node} is back UP ({detail})."
        if action == "RECOVERY_START":
            return f"{tx}: Recovery started for {node} ({detail})."
        if action == "RECOVERY_REPLAY":
            return f"{tx}: Replaying log entry on {node} ({detail})."
        if action == "RECOVERY_DONE":
            return f"{tx}: Recovery finished for {node} ({detail})."
        if action == "USER_RESULT":
            return f"{tx}: User-facing result ({detail})."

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

        events_copy = self.timeline()
        for ev in events_copy:
            sec = ev["offset_ms"] / 1000.0
            lines.append(f"[{sec:6.2f}s] {self._humanize_event(ev)}")

        if result_lines:
            last_sec = (events_copy[-1]["offset_ms"] / 1000.0) if events_copy else 0.0
            for rline in result_lines:
                lines.append(f"[{last_sec:6.2f}s] {rline}")

        return "\n".join(lines)


# --------------------------------------------------------------------------- #
# Routing + row lookup
# --------------------------------------------------------------------------- #

def get_owning_fragment_node(service_date_str: str, cutoff_date: str) -> str:
    """
    Fragmentation rule from clean_fragment.py:
      - node2 holds service_date <  cutoff_date (historical)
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
    Checks Node 1 (full copy) for `service_rdt_id`. If found, picks the first matching
    stop row as the exact target (service_rdt_id + stop_station_name) and verifies it
    also exists on the owning fragment node. Returns None if not found on Node 1.
    """
    conn1 = conn_factory(CENTRAL_NODE)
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
    """Loops until the user enters a service_rdt_id that exists on Node 1."""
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
        print(f"    Station:         {target['stop_station_name']}")
        print(f"    Service Date:    {target['service_date']} (cutoff={cutoff_date})")
        print(f"    Current Delay:   {target['stop_arrival_delay']}")
        print(
            f"    Owning Fragment: {info['owning_fragment_node']} "
            f"(verified_present={info['exists_on_fragment_node']})"
        )
        return info


def fetch_row(
    node_id: str,
    service_rdt_id: str,
    stop_station_name: str,
    conn_factory: Callable[[str], DBConnection],
) -> dict[str, Any] | None:
    """Reads the single target row from one node (None if the row isn't there)."""
    conn = conn_factory(node_id)
    try:
        conn.execute(
            """
            SELECT service_rdt_id, service_date, stop_station_name,
                   stop_arrival_delay, completely_cancelled
            FROM train_services
            WHERE service_rdt_id = %s AND stop_station_name = %s
            LIMIT 1
            """,
            (service_rdt_id, stop_station_name),
        )
        rows = conn.fetchall()
        conn.commit()
    finally:
        conn.close()
    return dict(zip(SCHEMA_COLUMNS, rows[0])) if rows else None