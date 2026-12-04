"""
SEQUENCE OF EVENTS + LOGIC:
- start the app and connect  database nodes.
- look up the service ID on Node 1 as it has the complete db entries plus its date-based fragment.
- run a concurrency case, replicated write or simulation of a failed replica.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import asdict
import os
from pathlib import Path
import sys
from typing import Any
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

import case_1
import case_2
import case_3

# The recovery files import each other as sibling modules. Add their folder here so
# the web app can reuse them without changing those existing files.
ROOT = Path(__file__).resolve().parent
RECOVERY_DIR = ROOT / "recovery"
if str(RECOVERY_DIR) not in sys.path:
    sys.path.insert(0, str(RECOVERY_DIR))

import common as recovery_common
import replication as recovery_replication
import retry_queue as recovery_retry_queue


def _initialize(app: FastAPI) -> None:
    # Keep the real database connections separate from the failure simulator.
    real_factory = recovery_common.make_pymysql_factory()
    injector = recovery_common.FailureInjector()
    conn_factory = recovery_common.make_failure_aware_factory(real_factory, injector)
    tracker = recovery_common.InterleavingTracker()

    # By default, only the Node 1 app runs the background retry worker.
    app_node_id = os.getenv("APP_NODE_ID", "node1")
    default_retry_setting = "true" if app_node_id == "node1" else "false"
    retry_setting = os.getenv("START_RETRY_WORKER", default_retry_setting)
    retry_worker_enabled = (
        retry_setting.strip().lower() in {"1", "true", "yes", "on"}
    )
    retry_queue = recovery_retry_queue.RetryQueue(conn_factory, tracker)

    app.state.app_node_id = app_node_id
    app.state.cutoff_date = os.getenv(
        "CUTOFF_DATE", recovery_common.DEFAULT_CUTOFF_DATE
    )
    app.state.real_factory = real_factory
    app.state.injector = injector
    app.state.conn_factory = conn_factory
    app.state.retry_queue = retry_queue
    app.state.retry_worker_enabled = retry_worker_enabled
    app.state.failure_lock = asyncio.Lock()
    app.state.active_failure = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Start retrying saved replication work when the app starts, then stop when it shuts down.
    _initialize(app)
    retry_queue = app.state.retry_queue
    if app.state.retry_worker_enabled:
        await asyncio.to_thread(retry_queue.reload_pending)
        retry_queue.start()
    try:
        yield
    finally:
        if app.state.retry_worker_enabled:
            retry_queue.stop()


app = FastAPI(
    title="STADVDB Demo",
    lifespan=lifespan,
)


# These models check the data sent by the browser before a route uses it.
class ServiceRequest(BaseModel):
    #From the db, service_rdt_id has a max length of 8, keep string format for trailing and leading zeros.
    service_rdt_id: str = Field(min_length=1, max_length=8)


class WriteRequest(ServiceRequest):
    #The new delay corresponds to the stop_arrival_delay column in the db, which is an int.
    new_delay: int
    origin_node: str | None = None


def _lookup(
    service_rdt_id: str,
    cutoff_date: str,
    conn_factory: Any,
) -> dict[str, Any]:
    # Find the row on the central node, then confirm it exists on its owning fragment.
    info = recovery_common.lookup_and_validate_rdt_id(
        service_rdt_id=service_rdt_id,
        cutoff_date=cutoff_date,
        conn_factory=conn_factory,
    )
    if info is None:
        raise HTTPException(
            status_code=404,
            detail="Couldn't find that service ID on Node 1. Check the ID and try again.",
        )
    if not info["exists_on_fragment_node"]:
        raise HTTPException(
            status_code=409,
            detail=(
                f"Node 1 has this service ID, but its matching row wasn't found on "
                f"{info['owning_fragment_node']}. Check the fragment data."
            ),
        )
    return info


def _write_status_message(result: recovery_replication.WriteResult) -> str:
    if not result.success:
        reason = result.error or "the update could not be saved on the origin node."
        return f"The write did not complete on {result.origin_node}: {reason}"
    if result.replicated:
        return (
            f"The update was saved on {result.origin_node} and copied to "
            f"{result.target_node}."
        )
    return (
        f"The update was saved on {result.origin_node}, but the copy to "
        f"{result.target_node} is still pending."
    )


def _read_delay(conn_factory: Any, node_id: str, entry: Any) -> Any:
    # Read the changed value from one node so recovery can compare both copies.
    conn = conn_factory(node_id)
    try:
        conn.execute(
            """
            SELECT stop_arrival_delay
              FROM train_services
             WHERE service_rdt_id = %s
               AND service_date = %s
               AND stop_station_name = %s
            """,
            (entry.service_rdt_id, entry.service_date, entry.stop_station_name),
        )
        rows = conn.fetchall()
        conn.commit()
        return rows[0][0] if rows else None
    finally:
        conn.close()


def _recover_node(
    node_id: str,
    conn_factory: Any,
    tracker: Any,
    retry_queue: Any,
) -> dict[str, Any]:
    # Reapply updates the node missed during simulated downtime
    if node_id not in recovery_common.ALL_NODES:
        raise ValueError(f"Unknown node: {node_id}")
    if not recovery_common.is_node_up(node_id, conn_factory):
        raise ConnectionError(f"{node_id} is still unavailable")

    tracker.record(f"RECOVERY_{node_id.upper()}", node_id, "RECOVERY_START")
    found = 0
    applied = 0
    failed = 0
    skipped_queued = 0
    touched: dict[tuple[str, int, str, str], tuple[str, Any]] = {}

    # Each "healthy" origin keeps the log of updates it still needs to send.
    for origin_node in recovery_common.ALL_NODES:
        if origin_node == node_id:
            continue
        entries = recovery_replication.load_entries(
            conn_factory,
            origin_node,
            statuses=("PENDING", "FAILED"),
            target_node=node_id,
        )
        for entry in entries:
            found += 1
            key = (
                origin_node,
                entry.service_rdt_id,
                entry.service_date,
                entry.stop_station_name,
            )
            touched[key] = (origin_node, entry)

            # The background worker may already be handling this entry.
            if retry_queue is not None and retry_queue.holds(origin_node, entry.log_id):
                skipped_queued += 1
                continue

            tracker.record(
                entry.txn_id,
                node_id,
                "RECOVERY_REPLAY",
                f"log_id={entry.log_id}, origin={origin_node}",
            )
            if recovery_replication.attempt_replication(
                entry, conn_factory, tracker, tx_id=entry.txn_id
            ):
                applied += 1
            else:
                failed += 1

    # Check that every replayed row now has the same delay on both copies.
    converged = True
    for (origin_node, _, _, _), (entry_origin, entry) in touched.items():
        if retry_queue is not None and retry_queue.holds(entry_origin, entry.log_id):
            continue
        source_value = _read_delay(conn_factory, origin_node, entry)
        recovered_value = _read_delay(conn_factory, node_id, entry)
        if str(source_value) != str(recovered_value):
            converged = False

    result = {
        "node_id": node_id,
        "found": found,
        "applied": applied,
        "skipped_queued": skipped_queued,
        "failed": failed,
        "converged": converged,
        "interrupted": bool(failed or skipped_queued),
    }
    tracker.record(
        f"RECOVERY_{node_id.upper()}",
        node_id,
        "RECOVERY_DONE",
        f"found={found}, applied={applied}, failed={failed}, converged={converged}",
    )
    return result


# Locate where frontend is
@app.get("/", response_class=FileResponse)
def home() -> FileResponse:
    return FileResponse(ROOT / "static" / "index.html")


# Check reachable nodes
@app.get("/api/health")
def health(request: Request) -> dict[str, Any]:
    conn_factory = request.app.state.conn_factory
    return {
        "app_node_id": request.app.state.app_node_id,
        "nodes": {
            node_id: recovery_common.is_node_up(node_id, conn_factory)
            for node_id in recovery_common.ALL_NODES
        },
        "simulated_down": request.app.state.injector.down_nodes(),
        "retry_worker_enabled": request.app.state.retry_worker_enabled,
        "queued_retries": request.app.state.retry_queue.pending_count(),
    }


# Check a service ID and return its row and owning fragment.
@app.get("/api/lookup/{service_rdt_id}")
async def lookup(service_rdt_id: str, request: Request) -> dict[str, Any]:
    result = await asyncio.to_thread(
        _lookup,
        service_rdt_id,
        request.app.state.cutoff_date,
        request.app.state.conn_factory,
    )
    return jsonable_encoder(result)


# Send each concurrency case to the existing case runner.
@app.post("/api/concurrency/{case_id}")
async def run_concurrency(
    case_id: int,
    body: ServiceRequest,
    request: Request,
) -> dict[str, Any]:
    runner = {
        1: case_1.run_case1_matrix,
        2: case_2.run_case2_matrix,
        3: case_3.run_case3_matrix,
    }.get(case_id)
    if runner is None:
        raise HTTPException(
            status_code=404,
            detail="I don't recognize that concurrency case. Choose Case 1, 2, or 3.",
        )
    if request.app.state.injector.down_nodes():
        raise HTTPException(
            status_code=409,
            detail="Finish recovering the simulated failure before running another case.",
        )

    info = await asyncio.to_thread(
        _lookup,
        body.service_rdt_id,
        request.app.state.cutoff_date,
        request.app.state.conn_factory,
    )
    log_path = ROOT / "logs" / "web" / f"case{case_id}_{uuid4().hex}.json"
    # The existing runners use blocking database calls, so run them off the event loop.
    records = await asyncio.to_thread(
        runner,
        validated_info=info,
        conn_factory=request.app.state.conn_factory,
        log_path=log_path,
    )
    return jsonable_encoder(
        {
            "case_id": case_id,
            "message": f"Case {case_id} finished. Review the results for each isolation level.",
            "result_file": str(log_path.relative_to(ROOT)),
            "records": records,
        }
    )


# Apply one update on the chosen origin and replicate it to the matching node.
@app.post("/api/writes")
async def replicated_write(body: WriteRequest, request: Request) -> dict[str, Any]:
    info = await asyncio.to_thread(
        _lookup,
        body.service_rdt_id,
        request.app.state.cutoff_date,
        request.app.state.conn_factory,
    )
    row = info["target_row"]
    fragment_node = info["owning_fragment_node"]
    origin_node = body.origin_node or fragment_node
    if origin_node not in {"node1", fragment_node}:
        raise HTTPException(
            status_code=422,
            detail=f"Choose Node 1 or the owning fragment ({fragment_node}) as the write origin.",
        )

    tracker = recovery_common.InterleavingTracker()
    retry_queue = (
        request.app.state.retry_queue
        if request.app.state.retry_worker_enabled
        else None
    )
    result = await asyncio.to_thread(
        recovery_replication.write_with_replication,
        request.app.state.conn_factory,
        origin_node=origin_node,
        service_rdt_id=int(row["service_rdt_id"]),
        service_date=str(row["service_date"]),
        stop_station_name=str(row["stop_station_name"]),
        new_delay=body.new_delay,
        cutoff_date=request.app.state.cutoff_date,
        tracker=tracker,
        retry_queue=retry_queue,
    )
    message = _write_status_message(result)
    return jsonable_encoder(
        {
            "write": asdict(result),
            "message": message,
            "timeline": tracker.timeline(),
            "human_log": tracker.render_human_log(
                title="Normal replicated write",
                result_lines=[message],
            ),
        }
    )


# Cases 1 and 3 simulate a failed replica; cases 2 and 4 bring it back and recover.
@app.post("/api/failures/{case_id}/start")
async def start_failure(
    case_id: int,
    body: WriteRequest,
    request: Request,
) -> dict[str, Any]:
    if case_id not in (1, 3):
        raise HTTPException(
            status_code=400,
            detail="Start with failure Case 1 or 3. Cases 2 and 4 are recovery actions.",
        )

    info = await asyncio.to_thread(
        _lookup,
        body.service_rdt_id,
        request.app.state.cutoff_date,
        request.app.state.real_factory,
    )
    fragment_node = info["owning_fragment_node"]
    # Case 1 sends fragment -> central; Case 3 sends central -> fragment.
    failed_node = "node1" if case_id == 1 else fragment_node
    origin_node = fragment_node if case_id == 1 else "node1"
    row = info["target_row"]

    async with request.app.state.failure_lock:
        if request.app.state.active_failure is not None:
            raise HTTPException(
                status_code=409,
                detail="A failure demo is already active. Run its recovery before starting another.",
            )
        request.app.state.active_failure = {
            "failure_case": case_id,
            "recovery_case": case_id + 1,
            "failed_node": failed_node,
        }

    tracker = recovery_common.InterleavingTracker()
    txn_id = f"WEB_FAILURE_{case_id}_{uuid4().hex[:8]}"
    # Only the replica is marked down. The local write should still commit on its origin.
    request.app.state.injector.take_down(failed_node)
    tracker.record(txn_id, failed_node, "NODE_DOWN", "simulated by web UI")
    try:
        result = await asyncio.to_thread(
            recovery_replication.write_with_replication,
            request.app.state.conn_factory,
            origin_node=origin_node,
            service_rdt_id=int(row["service_rdt_id"]),
            service_date=str(row["service_date"]),
            stop_station_name=str(row["stop_station_name"]),
            new_delay=body.new_delay,
            cutoff_date=request.app.state.cutoff_date,
            tracker=tracker,
            retry_queue=None,
            txn_id=txn_id,
        )
        if not result.success or result.replicated:
            if not result.success:
                detail = _write_status_message(result)
            else:
                detail = (
                    f"The write reached {failed_node}; the simulated replication failure "
                    "was not observed."
                )
            raise HTTPException(
                status_code=503,
                detail=detail,
            )
    except Exception:
        request.app.state.injector.bring_up(failed_node)
        async with request.app.state.failure_lock:
            request.app.state.active_failure = None
        raise

    message = (
        f"Failure Case {case_id} was demonstrated: the write was saved on "
        f"{origin_node}, while replication to {failed_node} is pending."
    )
    return jsonable_encoder(
        {
            "failure_case": case_id,
            "next_recovery_case": case_id + 1,
            "failed_node": failed_node,
            "message": message,
            "write": asdict(result),
            "timeline": tracker.timeline(),
            "human_log": tracker.render_human_log(
                title=f"Failure case {case_id}",
                result_lines=[message],
            ),
        }
    )


# Restore the node, replay its pending log entries, and report whether it caught up.
@app.post("/api/failures/{case_id}/recover")
async def recover_failure(case_id: int, request: Request) -> dict[str, Any]:
    if case_id not in (2, 4):
        raise HTTPException(
            status_code=400,
            detail="Choose recovery Case 2 or 4.",
        )
    async with request.app.state.failure_lock:
        active = request.app.state.active_failure
        if active is None or active["recovery_case"] != case_id:
            raise HTTPException(
                status_code=409,
                detail=(
                    "No matching failure is active on this app. Start its failure case "
                    "here first, then run recovery."
                ),
            )
        failed_node = active["failed_node"]

    request.app.state.injector.bring_up(failed_node)
    tracker = recovery_common.InterleavingTracker()
    tracker.record(f"RECOVERY_{case_id}", failed_node, "NODE_UP", "node restored by UI")
    retry_queue = (
        request.app.state.retry_queue
        if request.app.state.retry_worker_enabled
        else None
    )
    try:
        result = await asyncio.to_thread(
            _recover_node,
            failed_node,
            request.app.state.conn_factory,
            tracker,
            retry_queue,
        )
    except ConnectionError as exc:
        raise HTTPException(
            status_code=503,
            detail=f"Could not reach {failed_node} after bringing it back up. Check its connection and retry.",
        ) from exc

    if result["converged"] and not result["interrupted"]:
        async with request.app.state.failure_lock:
            request.app.state.active_failure = None
        message = (
            f"Recovery complete: {failed_node} is back in sync. "
            f"{result['applied']} update(s) replayed."
        )
    else:
        message = (
            f"Recovery for {failed_node} needs attention. Check the replay results "
            "and any pending retries."
        )
    return jsonable_encoder(
        {
            "recovery_case": case_id,
            "message": message,
            "result": result,
            "timeline": tracker.timeline(),
            "human_log": tracker.render_human_log(
                title=f"Recovery case {case_id}",
                result_lines=[
                    message,
                    f"Found: {result['found']}; applied: {result['applied']}; "
                    f"failed: {result['failed']}; already queued: {result['skipped_queued']}.",
                ],
            ),
        }
    )
