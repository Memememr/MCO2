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