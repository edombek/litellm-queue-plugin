"""Fair request queue for a single backend with limited capacity.

Rules (see AGREEMENTS.md):
  * `capacity` slots in total;
  * parallelism follows the activity window and an EXPLICIT tier table:
    every arriving request marks its group inside a sliding window
    (`parallel_window_s`, default 480 s - `QUEUE_PARALLEL_WINDOW_S`).
    `parallel_tiers` maps the number of distinct groups active within
    the window to the slots one group may hold - default
    `{1: all, 2: 2, 3+: 1}` (`QUEUE_PARALLEL_TIERS="1:0,2:2,3:1"`,
    0 = all slots); more active groups than the table lists use its
    last entry, fewer use its first. The table is config, never derived
    from the slot count. Window 0 switches the window and the tier
    check off - parallelism is then never capped. Either way a group's
    own requests still start in arrival order -> strict FIFO order
    inside a user;
  * a free slot goes to a group that holds NO slot before any group that
    already holds one doubles up: doubling is allowed only while no
    slot-less group has a waiting request; a parked position (client
    dropped, awaiting its retry) keeps its place in line but is stepped
    over when a slot is granted - it never blocks the group's other
    live requests (park_ttl);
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
from typing import Deque, Dict, List, Optional, Tuple


class QueueFullError(Exception):
    """The queue reached its pending limit (QUEUE_MAX_PENDING)."""


class QueueWaitTimeoutError(Exception):
    """Waiting for a slot exceeded QUEUE_WAIT_TIMEOUT."""


@dataclass
class _UserState:
    # each waiter: {"fut": Future, "info": dict|None, "queued_at": float,
    #               "key": str|None, "parked_at": float|None,
    #               "granted_at": int}
    waiters: Deque[dict] = field(default_factory=deque)
    inflight: int = 0               # requests of this group holding slots
    running: List[dict] = field(default_factory=list)
    # each running entry: {"info": dict|None, "started_at": float}
    ever_succeeded: bool = False


class FairScheduler:
    # groups-active -> slots one group may hold. 0 = all slots (no cap).
    # The table is explicit config (QUEUE_PARALLEL_TIERS), never derived
    # from the slot count: more active groups than the table lists use its
    # last entry, fewer use its first.
    DEFAULT_TIERS = {1: 0, 2: 2, 3: 1}

    def __init__(
        self,
        capacity: int = 2,
        max_pending: Optional[int] = None,
        wait_timeout: Optional[float] = None,
        park_ttl: Optional[float] = None,
        parallel_window_s: float = 480.0,
        parallel_tiers: Optional[Dict[int, int]] = None,
    ) -> None:
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        if parallel_window_s < 0:
            raise ValueError("parallel_window_s must be >= 0")
        tiers = (dict(self.DEFAULT_TIERS) if parallel_tiers is None
                 else dict(parallel_tiers))
        for groups, cap in tiers.items():
            if groups < 1 or cap < 0:
                raise ValueError(
                    "parallel_tiers: groups >= 1 and cap >= 0 required, "
                    f"got {groups}:{cap}")
        self.capacity = capacity
        self.max_pending = max_pending
        self.wait_timeout = wait_timeout
        # seconds a queue position survives its caller (client disconnect):
        # an identical retry reattaches and continues from the same place.
        # None = never park (positions are dropped on cancel).
        self.park_ttl = park_ttl
        # rule 2: the activity window. Every arrival refreshes its group's
        # place inside it; the number of distinct groups within
        # `parallel_window_s` seconds selects the tier - the slots one
        # group may hold right now (`parallel_tiers`). 0 seconds switches
        # the window and the tier check off - parallelism is never capped.
        self.parallel_window_s = float(parallel_window_s)
        self.parallel_tiers = tiers
        # group -> time.monotonic() of its latest request within the window
        self._last_seen: Dict[str, float] = {}

        # Ordering invariant of self._order:
        #   newcomers (ever_succeeded=False) first, in arrival order,
        #   then served users by ascending last-success time.
        # A success moves the user to the tail; a newcomer is inserted before
        # the first served user - the invariant always holds.
        self._order: List[str] = []
        self._users: Dict[str, _UserState] = {}
        self._inflight = 0
        self._pending = 0
        # every slot grant bumps this counter; a waiter's `passed` is the
        # counter distance between its arrival and its grant - how many
        # requests were accepted into work while it waited (the dashboard's
        # column)
        self._granted = 0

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

    # ------------------------------------------------------- activity window

    def _prune_window(self, now: float) -> None:
        if self.parallel_window_s <= 0:
            self._last_seen.clear()
            return
        cutoff = now - self.parallel_window_s
        for u in [u for u, ts in self._last_seen.items() if ts < cutoff]:
            del self._last_seen[u]

    def _active_groups(self, now: float) -> int:
        """Distinct groups whose latest request is inside the window."""
        if self.parallel_window_s <= 0:
            return 0
        self._prune_window(now)
        return len(self._last_seen)

    def _parallel_cap(self, now: float) -> int:
        """Slots one group may hold right now, per the tier table and the
        activity window: the entry for the number of distinct groups that
        requested within it - more groups than the table lists use its
        last entry, fewer use its first. 0 = no cap. Window 0 switches
        the check off - parallelism is then never capped."""
        if self.parallel_window_s <= 0 or not self.parallel_tiers:
            return 0
        active = self._active_groups(now)
        keys = sorted(self.parallel_tiers)
        cap = self.parallel_tiers[keys[0]]     # fewer groups than listed
        for groups in keys:
            if active >= groups:
                cap = self.parallel_tiers[groups]
        return cap

    # ------------------------------------------------------------- dispatch

    def _purge_dead_head(self, st: _UserState, now: float) -> None:
        """Drop head entries whose park expired or whose caller was
        cancelled along the way. A still-parked head holds its place -
        the purge stops there."""
        while st.waiters:
            w = st.waiters[0]
            parked = w.get("parked_at")
            if parked is not None:
                if (self.park_ttl is not None
                        and now - parked > self.park_ttl):
                    st.waiters.popleft()   # parked too long - drop
                    self._pending -= 1
                    continue
                return
            if w["fut"].cancelled():
                st.waiters.popleft()
                self._pending -= 1
                continue
            return

    def _find_waiter(self, st: _UserState, now: float) -> Optional[int]:
        """Index of the first LIVE waiter of `st`, or None.

        A parked position holds its place in line for its retry, but it
        must not idle the queue behind an absent client: the scan steps
        over parked (and not-yet-removed cancelled) entries and the
        group's first live waiter takes the slot.
        """
        self._purge_dead_head(st, now)
        for i, w in enumerate(st.waiters):
            if w.get("parked_at") is not None:
                continue
            if w["fut"].cancelled():
                continue
            return i
        return None

    def _find_target(self, now: float, holders: bool
                     ) -> Optional[Tuple[str, _UserState, int]]:
        """Next (user, state, waiter index) to grant, in queue order.

        Two passes keep a group that already holds a slot from cutting
        ahead of a group that holds none: `holders=False` looks for
        slot-less groups first; `holders=True` runs only when no slot-less
        group is waiting - then a group may take another slot, but only
        below the tier the activity window allows right now (rule 2):
        the cap comes from `_parallel_cap` (0 = no cap). Parked waiters
        are skipped inside a group - they keep their place for the retry
        but never block its live requests.
        """
        hold_cap: Optional[int] = None
        if holders:
            cap = self._parallel_cap(now)
            hold_cap = cap if cap > 0 else None
        for user in self._order:
            st = self._users[user]
            idx = self._find_waiter(st, now)
            if idx is None:
                continue
            if holders:
                if hold_cap is not None and st.inflight >= hold_cap:
                    continue
            elif st.inflight != 0:
                continue
            return (user, st, idx)
        return None

    def _dispatch(self) -> None:
        now = time.monotonic()
        # purge expired parked positions even when no slot is free to grant
        if self.park_ttl is not None:
            for st in self._users.values():
                while (st.waiters
                       and st.waiters[0].get("parked_at") is not None
                       and now - st.waiters[0]["parked_at"] > self.park_ttl):
                    st.waiters.popleft()
                    self._pending -= 1
        while self._inflight < self.capacity:
            target = (self._find_target(now, holders=False)
                      or self._find_target(now, holders=True))
            if target is None:
                return
            user, st, idx = target
            st.inflight += 1
            self._inflight += 1
            self._pending -= 1
            entry = st.waiters[idx]
            del st.waiters[idx]     # may sit behind parked places
            # requests accepted into work while this one waited (it is not
            # among them: the counter is bumped after this read)
            entry["info"]["passed"] = self._granted - entry["granted_at"]
            self._granted += 1
            st.running.append({"info": entry["info"], "started_at": now})
            fut = entry["fut"]
            if not fut.done():
                fut.set_result(None)

    # -------------------------------------------------------------- acquire

    async def acquire(self, user: str, info: Optional[dict] = None,
                      key: Optional[str] = None) -> None:
        """Enqueue a request for `user` and wait for a slot.

        `info` is an optional observability dict (key, session, rid...) that
        shows up in snapshot() and therefore in the web dashboard.

        `key` identifies the request body (fingerprint). A second acquire
        with the same key for the same group takes over the queued entry
        instead of queueing twice: a parked position is reactivated, a
        still-waiting one replaces its caller (the old caller is cancelled -
        it is a ghost of a dead connection). With park_ttl set, a caller
        cancelled while waiting leaves the entry parked for that long.

        The caller's `info` dict is filled in with `passed` - how many
        requests took a slot while this one waited - when the slot is
        granted, or when the caller gives up without one.

        Raises QueueFullError when the queue is full, QueueWaitTimeoutError
        after wait_timeout, asyncio.CancelledError when the caller is gone
        (client disconnected while waiting) - in all these cases no slot is
        held.
        """
        st = self._get_or_create(user)
        # rule 2: every arrival refreshes its group's place inside the
        # activity window - the parallelism decision is re-taken on each
        # arriving request, not only when a slot frees
        if self.parallel_window_s > 0:
            self._last_seen[user] = time.monotonic()
        entry = None
        fut = None
        if key is not None:
            # the same request arriving again (client retried after a drop):
            # take over the existing entry - parked or still waiting. When it
            # is still waiting, the old caller is cancelled: it was (or is
            # about to become) a ghost of a dead connection.
            entry = next(
                (e for e in st.waiters if e.get("key") == key), None)
            if entry is not None:
                fut = asyncio.get_running_loop().create_future()
                old_fut = entry["fut"]
                entry["fut"] = fut
                entry["parked_at"] = None
                if info:
                    entry["info"] = info   # by reference: `passed` is written into it
                if not old_fut.done():
                    old_fut.cancel()
        if entry is None:
            if self.max_pending is not None and self._pending >= self.max_pending:
                raise QueueFullError(f"queue is full ({self.max_pending} waiting)")
            fut = asyncio.get_running_loop().create_future()
            entry = {"fut": fut, "info": info if info is not None else {},
                     "queued_at": time.monotonic(), "key": key,
                     "parked_at": None, "granted_at": self._granted}
            st.waiters.append(entry)
            self._pending += 1
        self._dispatch()

        try:
            if self.wait_timeout is not None:
                await asyncio.wait_for(fut, self.wait_timeout)
            else:
                await fut
        except (asyncio.CancelledError, asyncio.TimeoutError, TimeoutError) as exc:
            if entry["fut"] is not fut:
                # an identical retry took over this entry: the new caller
                # owns it now - never park or remove it from here
                if not isinstance(exc, asyncio.CancelledError):
                    raise QueueWaitTimeoutError(
                        f"waited longer than {self.wait_timeout}s") from exc
                raise
            granted = fut.done() and not fut.cancelled()
            if not granted:
                # no slot was granted: still record how many requests went
                # ahead while it waited (the disconnect history row shows it)
                entry["info"]["passed"] = self._granted - entry["granted_at"]
                if (isinstance(exc, asyncio.CancelledError) and key is not None
                        and self.park_ttl is not None and entry in st.waiters):
                    entry["parked_at"] = time.monotonic()  # hold the place
                else:
                    try:
                        st.waiters.remove(entry)
                        self._pending -= 1
                    except ValueError:
                        pass  # already picked by the dispatcher in this iteration
            self._maybe_drop(user)
            if granted:
                # the slot was granted between cancellation and pickup -
                # release it neutrally, do not count as a success
                self.release(user, ok=False, info=entry["info"])
            if not isinstance(exc, asyncio.CancelledError):
                raise QueueWaitTimeoutError(
                    f"waited longer than {self.wait_timeout}s"
                ) from exc
            raise

    # ------------------------------------------------- heartbeat & release

    def redispatch(self) -> None:
        """Re-run the dispatch loop on demand.

        Grants also depend on the activity window, which expires on its
        own: without this, a window turning quiet (or a park expiring)
        would refill idle slots only at the next arrival or release -
        which may be minutes away during a long prefill. The plugin
        calls this once a second for every queue.
        """
        self._dispatch()

    def release(self, user: str, ok: bool,
                info: Optional[dict] = None) -> bool:
        """Release one of the user's slots when one of their requests
        finishes.

        ok=True  - success: last_success updated, user moves to the tail.
        ok=False - error/abort: position unchanged.
        `info` says WHICH request finished: the very dict the caller handed
        to acquire(), matched by identity against the running entries.
        Without it the oldest entry is dropped - which is only correct
        while a group holds a single request: with two slots held, a short
        request finishing before a long one would remove the long one's
        row (still working) and leave the finished one's row lingering as
        a phantom `running` row on the dashboard.
        A repeated release without an active request is a no-op (returns False).
        """
        st = self._users.get(user)
        if st is None or not st.inflight:
            return False
        st.inflight -= 1
        idx = 0
        if info is not None:
            for i, r in enumerate(st.running):
                if r["info"] is info:
                    idx = i
                    break
        st.running.pop(idx)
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
                "running": [
                    {"info": r["info"],
                     "elapsed": round(now - r["started_at"], 1)}
                    for r in st.running
                ],
                "waiting_detail": [],
            }
            entry["waiting_detail"] = [
                {"info": w["info"], "waited": round(now - w["queued_at"], 1),
                 "parked": w.get("parked_at") is not None}
                for w in st.waiters
                if w.get("parked_at") is not None or not w["fut"].cancelled()
            ]
            users.append(entry)
        return {
            "inflight": self._inflight,
            "pending": self._pending,
            "capacity": self.capacity,
            "parallel_window_s": self.parallel_window_s,
            "parallel_tiers": {str(g): c
                               for g, c in sorted(self.parallel_tiers.items())},
            "parallel_cap": self._parallel_cap(now),
            "active_groups": self._active_groups(now),
            "order": [u["user"] for u in users],
            "users": users,
        }
