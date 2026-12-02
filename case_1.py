"""
SEQUENCE OF EVENTS + LOGIC:
1.) - Ask user for a valid service ID that exists on the central database.
    - Ask user for a valid service ID that exists on the central database.
    - Check which fragment has the row data (Node 2 or Node 3). Its determined using service_date vs. cutoff_date since that is what we used for fragmentation.
    - Verifies if it exists on the fragment as well.

2.) - Run concurrent read transactions across Node 1 and the owning fragment node for each isolation level (READ UNCOMMITTED, READ COMMITTED, REPEATABLE READ,
      SERIALIZABLE)
    - Query rows matching the requested service_rdt_id.

3.) - Record each step with timestamps
    - Format the output as a readable console timeline log, while saving structured results to case1_results.json.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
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
    """Wraps a pymysql connection with autocommit disabled."""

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


class InterleavingTracker:
    """ Thread-safe event logger that records the order of steps across
        concurrent transactions, then formats them into readable timeline logs."""

    def __init__(self) -> None:
        self._t0 = time.perf_counter()
        self._events: list[dict[str, Any]] = []

    def record(self, tx_id: str, node_id: str, action: str, detail: str = "") -> None:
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
        if action == "SELECT":
            return f"{tx}: Queried service_rdt_id on {node} ({detail})."
        if action == "FETCH":
            return f"{tx}: Read {detail} on {node}."
        if action == "HOLD":
            return f"{tx}: Holding transaction open on {node} for {detail}."
        if action == "COMMIT":
            return f"{tx}: COMMIT executed on {node}."
        if action == "ERROR_ROLLBACK":
            return f"{tx}: ROLLBACK executed on {node} ({detail})."
        if action == "CLOSE":
            return f"{tx}: Connection closed on {node}."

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

        for ev in self._events:
            sec = ev["offset_ms"] / 1000.0
            lines.append(f"[{sec:6.2f}s] {self._humanize_event(ev)}")

        if result_lines:
            last_sec = (self._events[-1]["offset_ms"] / 1000.0) if self._events else 0.0
            for rline in result_lines:
                lines.append(f"[{last_sec:6.2f}s] {rline}")

        return "\n".join(lines)

"""Stores outcome, timing, and observed values for a single transaction in Case #2 (refer to specs, but TLDR: both nodes read)."""
@dataclass
class ReadTaskResult:
    case_id: int
    isolation_level: str
    node_id: str
    tx_id: str
    query_label: str
    row_count: int
    sample_rows: list[dict[str, Any]]
    status: str
    error: str | None
    duration_ms: float
    started_at: str
    finished_at: str
    extra: dict[str, Any] = field(default_factory=dict)


def set_session_isolation(conn: DBConnection, isolation_level: str) -> None:
    level = isolation_level.upper().strip()
    if level not in ISOLATION_LEVELS:
        raise ValueError(f"Unsupported isolation level: {isolation_level}")
    conn.execute(f"SET SESSION TRANSACTION ISOLATION LEVEL {level}")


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
    Looks up `service_rdt_id` on Node 1, finds its owning fragment node (`node2` or `node3`),
    and checks whether matching rows exist on that fragment node too.
    """
    conn1 = conn_factory("node1")
    try:
        conn1.execute(
            """
            SELECT service_rdt_id, service_date, stop_station_name,
                   stop_arrival_delay, completely_cancelled
            FROM train_services
            WHERE service_rdt_id = %s
            LIMIT 10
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
            WHERE service_rdt_id = %s
            LIMIT 10
            """,
            (service_rdt_id,),
        )
        frag_rows = conn_frag.fetchall()
        conn_frag.commit()
    finally:
        conn_frag.close()

    return {
        "target_row": target,
        "matching_rows_on_node1": len(mapped),
        "owning_fragment_node": owning_node,
        "fragment_row_count": len(frag_rows),
        "exists_on_fragment_node": len(frag_rows) > 0,
    }


def prompt_valid_service_rdt_id(
    *,
    cutoff_date: str,
    conn_factory: Callable[[str], DBConnection],
) -> dict[str, Any]:
    """Loops until the user enters a valid `service_rdt_id` that exists in `train_services`
        on Node 1 (and checks if its in Node 2 or Node 3)."""
    while True:
        user_val = input("\nEnter a valid service_rdt_id to test Case #1: ").strip()
        if not user_val:
            print("  Input cannot be empty. Please enter a service_rdt_id.")
            continue

        info = lookup_and_validate_rdt_id(
            service_rdt_id=user_val,
            cutoff_date=cutoff_date,
            conn_factory=conn_factory,
        )
        if info is None:
            print(f"  '{user_val}' was NOT found on Node 1 (train_services). Try another ID.")
            continue

        target = info["target_row"]
        print(f"  Found service_rdt_id='{target['service_rdt_id']}'!")
        print(f"    Station:         {target['stop_station_name']}")
        print(f"    Service Date:    {target['service_date']} (cutoff={cutoff_date})")
        print(f"    Current Delay:   {target['stop_arrival_delay']}")
        print(
            f"    Owning Fragment: {info['owning_fragment_node']} "
            f"(exists_on_fragment={info['exists_on_fragment_node']}, "
            f"fragment_rows={info['fragment_row_count']})"
        )
        return info


def run_single_read_tx(
    *,
    isolation_level: str,
    node_id: str,
    tx_id: str,
    query_label: str,
    sql: str,
    params: tuple[Any, ...],
    columns: list[str],
    conn_factory: Callable[[str], DBConnection],
    tracker: InterleavingTracker,
    hold_seconds: float = 0.0,
) -> ReadTaskResult:
    started_dt = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    conn: DBConnection | None = None

    try:
        conn = conn_factory(node_id)
        tracker.record(tx_id, node_id, "CONNECT")

        set_session_isolation(conn, isolation_level)
        tracker.record(tx_id, node_id, "SET_ISOLATION", isolation_level)

        conn.execute("START TRANSACTION")
        tracker.record(tx_id, node_id, "START_TX")

        conn.execute(sql, params)
        tracker.record(tx_id, node_id, "SELECT", query_label)

        raw_rows = conn.fetchall()
        tracker.record(tx_id, node_id, "FETCH", f"{len(raw_rows)} row(s)")

        if hold_seconds > 0:
            tracker.record(tx_id, node_id, "HOLD", f"{hold_seconds}s")
            time.sleep(hold_seconds)

        conn.commit()
        tracker.record(tx_id, node_id, "COMMIT")

        mapped_rows = [dict(zip(columns, row)) for row in raw_rows]
        finished_dt = datetime.now(timezone.utc)
        elapsed_ms = (time.perf_counter() - t0) * 1000

        return ReadTaskResult(
            case_id=1,
            isolation_level=isolation_level,
            node_id=node_id,
            tx_id=tx_id,
            query_label=query_label,
            row_count=len(mapped_rows),
            sample_rows=mapped_rows[:3],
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
        return ReadTaskResult(
            case_id=1,
            isolation_level=isolation_level,
            node_id=node_id,
            tx_id=tx_id,
            query_label=query_label,
            row_count=0,
            sample_rows=[],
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


def run_case1_matrix(
    *,
    validated_info: dict[str, Any],
    conn_factory: Callable[[str], DBConnection],
    isolation_levels: tuple[str, ...] = ISOLATION_LEVELS,
    hold_seconds: float = 0.05,
    log_path: str | Path = "logs/case1_results.json",
) -> list[dict[str, Any]]:
    """
    Runs Case #1 across all 4 isolation levels for the user-supplied `service_rdt_id`,
    reading from `node1` and the owning fragment (`node2` or `node3`).
    """
    out_file = Path(log_path)
    out_file.parent.mkdir(parents=True, exist_ok=True)

    target_row = validated_info["target_row"]
    rdt_id = target_row["service_rdt_id"]
    owning_frag = validated_info["owning_fragment_node"]

    node_queries = [
        {
            "node_id": "node1",
            "tx_id": "T1_READ_NODE1",
            "query_label": f"service_rdt_id={rdt_id}",
            "sql": (
                "SELECT service_rdt_id, service_date, stop_station_name, "
                "stop_arrival_delay, completely_cancelled "
                "FROM train_services WHERE service_rdt_id = %s"
            ),
            "params": (rdt_id,),
            "columns": SCHEMA_COLUMNS,
        },
        {
            "node_id": owning_frag,
            "tx_id": f"T2_READ_{owning_frag.upper()}",
            "query_label": f"service_rdt_id={rdt_id}",
            "sql": (
                "SELECT service_rdt_id, service_date, stop_station_name, "
                "stop_arrival_delay, completely_cancelled "
                "FROM train_services WHERE service_rdt_id = %s"
            ),
            "params": (rdt_id,),
            "columns": SCHEMA_COLUMNS,
        },
    ]

    all_records: list[dict[str, Any]] = []

    for level in isolation_levels:
        results: list[ReadTaskResult] = []
        tracker = InterleavingTracker()

        with ThreadPoolExecutor(max_workers=len(node_queries)) as pool:
            futures = [
                pool.submit(
                    run_single_read_tx,
                    isolation_level=level,
                    node_id=item["node_id"],
                    tx_id=item["tx_id"],
                    query_label=item["query_label"],
                    sql=item["sql"],
                    params=item["params"],
                    columns=item["columns"],
                    conn_factory=conn_factory,
                    tracker=tracker,
                    hold_seconds=hold_seconds,
                )
                for item in node_queries
            ]
            for fut in as_completed(futures):
                results.append(fut.result())

        results.sort(key=lambda r: r.tx_id)
        all_ok = all(r.status == "OK" for r in results)
        total_rows = sum(r.row_count for r in results)

        human_log = tracker.render_human_log(
            title=f"=== CASE #1 EXPERIMENT: {level} ===",
            initial_line=(
                f"Target service_rdt_id = {rdt_id} "
                f"(station={target_row['stop_station_name']}, "
                f"service_date={target_row['service_date']}, frag={owning_frag})"
            ),
            result_lines=[
                f"RESULT: status_ok={all_ok} | total_rows_read={total_rows} | "
                f"counts={{r.node_id: r.row_count for r in results}}"
            ],
        )

        summary = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "case_id": 1,
            "case_name": "concurrent_reads_target_service_id",
            "isolation_level": level,
            "target_service_rdt_id": rdt_id,
            "owning_fragment_node": owning_frag,
            "consistent_state": all_ok,
            "node_count": len(results),
            "total_rows_read": total_rows,
            "interleaving_timeline": tracker.timeline(),
            "node_results": [asdict(r) for r in results],
            "_human_log": human_log,
        }
        all_records.append(summary)

    serializable_records = [
        {k: v for k, v in rec.items() if k != "_human_log"}
        for rec in all_records
    ]
    with out_file.open("w", encoding="utf-8") as f:
        json.dump(serializable_records, f, indent=2, default=str)

    return all_records


def make_pymysql_factory(
    nodes: dict[str, NodeConfig] = DEFAULT_NODES,
) -> Callable[[str], DBConnection]:
    def _factory(node_id: str) -> DBConnection:
        if node_id not in nodes:
            raise KeyError(f"Unknown node_id '{node_id}'. Expected one of {list(nodes)}")
        return PyMySQLAdapter(nodes[node_id])

    return _factory


if __name__ == "__main__":
    cutoff_date = os.getenv("CUTOFF_DATE", "2026-10-16")
    factory = make_pymysql_factory(DEFAULT_NODES)

    validated = prompt_valid_service_rdt_id(
        cutoff_date=cutoff_date,
        conn_factory=factory,
    )

    records = run_case1_matrix(
        validated_info=validated,
        conn_factory=factory,
        hold_seconds=0.05,
        log_path="logs/case1_results.json",
    )

    for rec in records:
        print("\n" + rec["_human_log"])

    print("\n=== ALL ISOLATION LEVEL EXPERIMENTS FINISHED ===\n")