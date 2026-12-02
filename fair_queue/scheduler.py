"""Fair request queue for a single backend with limited capacity.

Rules (see AGREEMENTS.md):
  * `capacity` slots in total;
  * at most ONE in-flight request per user -> strict FIFO order inside a user;
  * users in the global queue are ordered by their last SUCCESS time
    (oldest success -> closest to the head); a success moves the user to the
    tail, an error leaves the position unchanged;
  * users with no success yet ("newcomers", last_success = -inf) come before
    all served users; among themselves they keep first-request arrival order.

Single asyncio event loop only (one proxy process); state lives in memory.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional


class QueueFullError(Exception):
    """The queue reached its pending limit (QUEUE_MAX_PENDING)."""


class QueueWaitTimeoutError(Exception):
    """Waiting for a slot exceeded QUEUE_WAIT_TIMEOUT."""


@dataclass
class _UserState:
    # each waiter: {"fut": Future, "info": dict|None, "queued_at": float}
    waiters: Deque[dict] = field(default_factory=deque)
    inflight: bool = False
    running: Optional[dict] = None  # {"info": dict|None, "started_at": float}
    ever_succeeded: bool = False


class FairScheduler:
    def __init__(
        self,
        capacity: int = 2,
        max_pending: Optional[int] = None,
        wait_timeout: Optional[float] = None,
    ) -> None:
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        self.capacity = capacity
        self.max_pending = max_pending
        self.wait_timeout = wait_timeout

        # Ordering invariant of self._order:
        #   newcomers (ever_succeeded=False) first, in arrival order,
        #   then served users by ascending last-success time.
        # A success moves the user to the tail; a newcomer is inserted before
        # the first served user - the invariant always holds.
        self._order: List[str] = []
        self._users: Dict[str, _UserState] = {}
        self._inflight = 0
        self._pending = 0

    # ---------------------------------------------------------------- state

    def _get_or_create(self, user: str) -> _UserState:
        st = self._users.get(user)
        if st is not None:
            return st
        st = _UserState()
        self._users[user] = st
        # insert a newcomer at the end of the newcomer block,
        # i.e. before the first served user
        pos = next(
            (i for i, u in enumerate(self._order) if self._users[u].ever_succeeded),
            len(self._order),
        )
        self._order.insert(pos, user)
        return st

    def _move_to_end(self, user: str) -> None:
        try:
            self._order.remove(user)
        except ValueError:
            pass
        self._order.append(user)

    def _maybe_drop(self, user: str) -> None:
        """Forget a newcomer that neither waits nor holds a slot: newcomer
        ordering is by arrival, empty records must not pile up. Served users
        stay - their last-success position matters when they return."""
        st = self._users.get(user)
        if (
            st is not None
            and not st.inflight
            and not st.waiters
            and not st.ever_succeeded
        ):
            self._users.pop(user, None)
            try:
                self._order.remove(user)
            except ValueError:
                pass

    # ------------------------------------------------------------- dispatch

    def _dispatch(self) -> None:
        now = time.monotonic()
        while self._inflight < self.capacity:
            target = None
            for user in self._order:
                st = self._users[user]
                while st.waiters and st.waiters[0]["fut"].cancelled():
                    st.waiters.popleft()
                    self._pending -= 1
                if st.waiters and not st.inflight:
                    target = (user, st)
                    break
            if target is None:
                return
            user, st = target
            st.inflight = True
            self._inflight += 1
            self._pending -= 1
            entry = st.waiters.popleft()
            st.running = {"info": entry["info"], "started_at": now}
            fut = entry["fut"]
            if not fut.done():
                fut.set_result(None)

    # -------------------------------------------------------------- acquire

    async def acquire(self, user: str, info: Optional[dict] = None) -> None:
        """Enqueue a request for `user` and wait for a slot.

        `info` is an optional observability dict (key, session, rid...) that
        shows up in snapshot() and therefore in the web dashboard.

        Raises QueueFullError when the queue is full, QueueWaitTimeoutError
        after wait_timeout, asyncio.CancelledError when the caller is gone
        (client disconnected while waiting) - in all these cases no slot is
        held.
        """
        if self.max_pending is not None and self._pending >= self.max_pending:
            raise QueueFullError(f"queue is full ({self.max_pending} waiting)")

        st = self._get_or_create(user)
        fut = asyncio.get_running_loop().create_future()
        entry = {"fut": fut, "info": dict(info or {}), "queued_at": time.monotonic()}
        st.waiters.append(entry)
        self._pending += 1
        self._dispatch()

        try:
            if self.wait_timeout is not None:
                await asyncio.wait_for(fut, self.wait_timeout)
            else:
                await fut
        except (asyncio.CancelledError, asyncio.TimeoutError, TimeoutError) as exc:
            granted = fut.done() and not fut.cancelled()
            if not granted:
                try:
                    st.waiters.remove(entry)
                    self._pending -= 1
                except ValueError:
                    pass  # already picked by the dispatcher in this iteration
            self._maybe_drop(user)
            if granted:
                # the slot was granted between cancellation and pickup -
                # release it neutrally, do not count as a success
                self.release(user, ok=False)
            if not isinstance(exc, asyncio.CancelledError):
                raise QueueWaitTimeoutError(
                    f"waited longer than {self.wait_timeout}s"
                ) from exc
            raise

    # -------------------------------------------------------------- release

    def release(self, user: str, ok: bool) -> bool:
        """Release the user's slot when their request finishes.

        ok=True  - success: last_success updated, user moves to the tail.
        ok=False - error/abort: position unchanged.
        A repeated release without an active request is a no-op (returns False).
        """
        st = self._users.get(user)
        if st is None or not st.inflight:
            return False
        st.inflight = False
        st.running = None
        self._inflight -= 1
        if ok:
            st.ever_succeeded = True
            self._move_to_end(user)
        self._maybe_drop(user)
        self._dispatch()
        return True

    # ---------------------------------------------------------------- debug

    def snapshot(self) -> dict:
        """State snapshot for logs, tests and the web dashboard."""
        now = time.monotonic()
        users = []
        for u in self._order:
            st = self._users[u]
            entry = {
                "user": u,
                "succeeded": st.ever_succeeded,
                "inflight": st.inflight,
                "waiting": len(st.waiters),
                "running": None,
                "waiting_detail": [],
            }
            if st.running is not None:
                entry["running"] = {
                    "info": st.running["info"],
                    "elapsed": round(now - st.running["started_at"], 1),
                }
            entry["waiting_detail"] = [
                {"info": w["info"], "waited": round(now - w["queued_at"], 1)}
                for w in st.waiters
                if not w["fut"].cancelled()
            ]
            users.append(entry)
        return {
            "inflight": self._inflight,
            "pending": self._pending,
            "capacity": self.capacity,
            "order": [u["user"] for u in users],
            "users": users,
        }
