"""
SEQUENCE OF EVENTS + LOGIC:
1.) - Check whether a node is reachable (is_node_up). Run on startup and whenever a previously
      downed node comes back.

2.) - Read every PENDING / FAILED replication_log entry targeting the recovering node,
      ordered by log_id.

3.) - Replay each entry on the recovering node (redo). Replay is idempotent, so entries that
      were already applied cause no harm. Mark each entry APPLIED. Entries from transactions
      that never committed their log entry are not replayed (undo / ignored).

4.) - Verify convergence: compare the affected rows on Node 1 and the owning fragment, and
      report whether the replicas match after recovery.
    - Record every step with the InterleavingTracker (NODE_UP, RECOVERY_START,
      RECOVERY_REPLAY, RECOVERY_DONE).
"""

from __future__ import annotations

from dataclasses import dataclass
import threading
from typing import Callable

from common import ALL_NODES, DBConnection, InterleavingTracker, is_node_up
from replication import LogEntry, attempt_replication, load_entries, mark_entry
from retry_queue import RetryQueue

@dataclass
class RecoveryResult:
    node_id: str
    found: int = 0                 # missed entries found for this node
    applied: int = 0               # replayed successfully
    skipped_superseded: int = 0    # skipped: a newer update to the same row was already applied
    failed: int = 0                # replay attempts that failed (node went down again, etc.)
    interrupted: bool = False      # recovery stopped before finishing

@dataclass
class RecoveryResult:
    node_id: str
    found: int = 0                 # missed entries found for this node
    applied: int = 0               # replayed successfully
    skipped_superseded: int = 0    # skipped: a newer update to the same row was already applied
    failed: int = 0                # replay attempts that failed (node went down again, etc.)
    interrupted: bool = False      # recovery stopped before finishing


class RecoveryManager:
    """
    Monitors node health and replays missed writes onto nodes that come back.

        rm = RecoveryManager(conn_factory, tracker, retry_queue=rq, poll_interval=2.0)
        rm.start()                  # automatic recovery
        ...
        rm.recover_node("node1")    # manual trigger (also safe while the monitor runs)
        rm.stop()
    """
    def __init__(
        self,
        conn_factory: Callable[[str], DBConnection],
        tracker: InterleavingTracker,
        *,
        retry_queue: RetryQueue | None = None,
        nodes: tuple[str, ...] = ALL_NODES,
        poll_interval: float = 2.0,
        max_attempts: int = 10,
    ) -> None:
        self._factory = conn_factory
        self._tracker = tracker
        self._rq = retry_queue
        self.nodes = nodes
        self.poll_interval = poll_interval
        self.max_attempts = max_attempts

        self._state: dict[str, bool] = {}          
        self._recover_lock = threading.Lock()     
        self._paused = threading.Event()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
# ------------------------------------------------------------------ #
# Recovery Controls
# ------------------------------------------------------------------ #
    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._monitor, name="recovery-monitor", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout)

    def pause(self) -> None:
        """Stop automatic replay (health tracking continues). recover_node() still works."""
        self._paused.set()

    def resume(self) -> None:
        self._paused.clear()

    def is_paused(self) -> bool:
        return self._paused.is_set()
# ------------------------------------------------------------------ #
# Monitoring methods
# ------------------------------------------------------------------ #

    def _monitor(self) -> None:
        while True:
            self.check_now()
            if self._stop.wait(self.poll_interval):
                return

    def check_now(self) -> None:
        """One monitoring cycle: update node states, recover every node that is up."""
        for node in self.nodes:
            up = is_node_up(node, self._factory)
            prev = self._state.get(node)
            if not up and prev is not False:
                self._tracker.record("MONITOR", node, "NODE_DOWN", "health check failed")
            elif up and prev is False:
                self._tracker.record("MONITOR", node, "NODE_UP", "health check passed")
            self._state[node] = up

            if up and not self._paused.is_set():
                try:
                    self.recover_node(node)
                except Exception as exc:  # the monitor must never die
                    self._tracker.record(
                        f"RECOVERY_{node}", node, "REPLICATE_FAIL",
                        f"recovery error: {type(exc).__name__}: {exc}",
                    )

