"""
SEQUENCE OF EVENTS + LOGIC:
1.) - Failed replications from replication.py are placed on a thread-safe in-memory queue.
    - The queue is backed by the PENDING rows in replication_log, so entries are not lost if
      the process crashes (they can be reloaded on startup).

2.) - A background worker thread takes entries off the queue and retries replicate() with
      exponential backoff (e.g. 1s, 2s, 4s) up to a maximum retry count.
    - Entries for the same service_rdt_id + station are retried in log order so an older
      update is never applied after a newer one.

3.) - On success: mark the entry APPLIED. On exhausting retries: mark it FAILED and leave it
      for recovery.py to replay once the node is confirmed back up.

4.) - Every attempt is logged with the InterleavingTracker (RETRY, REPLICATE_OK / REPLICATE_FAIL,
      LOG_APPLIED, LOG_FAILED).
"""

from __future__ import annotations

from dataclasses import dataclass
import threading
import time
from typing import Callable

from common import ALL_NODES, DBConnection, InterleavingTracker
from replication import LogEntry, attempt_replication, load_entries, mark_entry

@dataclass
class _Item:
    entry: LogEntry
    attempts: int          
    next_time: float       
    in_flight: bool = False

def _row_key(entry: LogEntry) -> tuple:
    """Entries with the same key must be applied in log_id order."""
    return (entry.target_node, entry.service_rdt_id, entry.service_date, entry.stop_station_name)



class RetryQueue:
    """
    Rretry failed replications. Matches replication.RetryQueue (has enqueue()).

        rq = RetryQueue(conn_factory, tracker)
        rq.start()
        write_with_replication(..., retry_queue=rq)
        ...
        rq.stop()
    """

    def __init__(
        self,
        conn_factory: Callable[[str], DBConnection],
        tracker: InterleavingTracker,
        *,
        max_retries: int = 3,
        base_delay: float = 1.0,
        max_delay: float = 30.0,
    ) -> None:
        self._factory = conn_factory
        self._tracker = tracker
        self.max_retries = max_retries
        self.base_delay = base_delay
        self.max_delay = max_delay

        self._cond = threading.Condition()
        self._rows: dict[tuple, list[_Item]] = {}     # row key -> items in log_id order
        self._known: set[tuple[str, int]] = set()     # (origin_node, log_id) already queued
        self._finalizing = 0                          # entries being marked FAILED right now
        self._stop = False
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------------ #
    # Public API
    # ------------------------------------------------------------------ #

    def delay_for(self, attempt: int) -> float:
        """Backoff before retry number `attempt` (1-based): base, 2*base, 4*base, ... capped."""
        return min(self.base_delay * (2 ** (attempt - 1)), self.max_delay)

    def enqueue(self, entry: LogEntry) -> None:
        """Adds a failed entry. Safe to call from any thread; duplicates are ignored."""
        ident = (entry.origin_node, entry.log_id)
        with self._cond:
            if ident in self._known:
                return
            self._known.add(ident)
            item = _Item(
                entry=entry,
                attempts=entry.retry_count,
                next_time=time.monotonic() + self.delay_for(entry.retry_count + 1),
            )
            items = self._rows.setdefault(_row_key(entry), [])
            items.append(item)
            items.sort(key=lambda i: i.entry.log_id)
            self._cond.notify_all()

    def reload_pending(self, nodes: tuple[str, ...] = ALL_NODES) -> int:
        """
        Rebuilds the queue from the PENDING rows in each node's log (use after a restart).
        Nodes that can't be reached are skipped, and entries that already used up their
        retries are left for recovery.py. Returns how many entries were queued.
        """
        queued = 0
        for origin in nodes:
            try:
                entries = load_entries(self._factory, origin, statuses=("PENDING",))
            except Exception as exc:
                self._tracker.record("RETRY_WORKER", origin, "REPLICATE_FAIL",
                                     f"could not reload log: {type(exc).__name__}")
                continue
            for e in entries:
                if e.retry_count >= self.max_retries:
                    continue
                self.enqueue(e)
                queued += 1
        return queued

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop = False
        self._thread = threading.Thread(target=self._run, name="retry-worker", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        with self._cond:
            self._stop = True
            self._cond.notify_all()
        if self._thread:
            self._thread.join(timeout)

    def pending_count(self) -> int:
        with self._cond:
            return sum(len(v) for v in self._rows.values())

    def drain(self, timeout: float = 30.0) -> bool:
        """Waits until the queue is empty and idle. Returns False if the timeout hits first."""
        deadline = time.monotonic() + timeout
        with self._cond:
            while self._rows or self._finalizing:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._cond.wait(timeout=min(remaining, 0.1))
            return True

    # ------------------------------------------------------------------ #
    # Worker
    # ------------------------------------------------------------------ #

    def _pick(self) -> tuple[_Item | None, float | None]:
        """(Under lock) the oldest due entry of any row, or how long to wait for one."""
        now = time.monotonic()
        earliest: float | None = None
        for items in self._rows.values():
            head = items[0]                       # only the oldest entry of a row may run
            if head.in_flight:
                continue
            if head.next_time <= now:
                head.in_flight = True
                return head, 0.0
            if earliest is None or head.next_time < earliest:
                earliest = head.next_time
        return None, (max(earliest - now, 0.0) if earliest is not None else None)

    def _run(self) -> None:
        while True:
            with self._cond:
                item: _Item | None = None
                while not self._stop:
                    item, wait = self._pick()
                    if item is not None:
                        break
                    self._cond.wait(timeout=wait)
                if self._stop:
                    return
            self._process(item)

    def _process(self, item: _Item) -> None:
        entry = item.entry
        attempt_no = item.attempts + 1
        self._tracker.record(
            entry.txn_id, entry.target_node, "RETRY",
            f"log_id={entry.log_id}, attempt {attempt_no}/{self.max_retries}",
        )

        ok = attempt_replication(
            entry, self._factory, self._tracker,
            tx_id=entry.txn_id, count_as_retry=True,
        )

        to_fail: list[_Item] = []
        with self._cond:
            item.in_flight = False
            item.attempts = attempt_no
            key = _row_key(entry)
            items = self._rows.get(key, [])

            if ok:
                if item in items:
                    items.remove(item)
                self._known.discard((entry.origin_node, entry.log_id))
            elif attempt_no >= self.max_retries:
                # Give up on this row: fail the entry and every newer one queued behind it.
                to_fail = list(items)
                items.clear()
                for it in to_fail:
                    self._known.discard((it.entry.origin_node, it.entry.log_id))
                self._finalizing += len(to_fail)
            else:
                item.next_time = time.monotonic() + self.delay_for(attempt_no + 1)

            if not items:
                self._rows.pop(key, None)
            self._cond.notify_all()

        # Mark FAILED outside the lock (it talks to the database).
        for it in to_fail:
            try:
                mark_entry(self._factory, it.entry, "FAILED")
                self._tracker.record(
                    it.entry.txn_id, it.entry.origin_node, "LOG_FAILED",
                    f"log_id={it.entry.log_id}, gave up after {self.max_retries} retries",
                )
            except Exception as exc:
                self._tracker.record(
                    it.entry.txn_id, it.entry.origin_node, "REPLICATE_FAIL",
                    f"log_id={it.entry.log_id}, could not mark FAILED: {type(exc).__name__}",
                )

        if to_fail:
            with self._cond:
                self._finalizing -= len(to_fail)
                self._cond.notify_all()
