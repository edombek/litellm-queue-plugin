"""Fair request queue plugin for the LiteLLM proxy (tested on litellm 1.112).

One queue per model. Which models are queued is configurable:
  QUEUE_MODELS        comma-separated model_names to queue; "*" = all
                      (default "*")
  QUEUE_SKIP_MODELS   comma-separated model_names to bypass the queue
                      (wins over QUEUE_MODELS)
  QUEUE_MODEL_CAPACITY  per-model slots: "name:4,other:1"
                      (fallback: QUEUE_CAPACITY)

Hooks:
  custom_auth                             - JWT sign-in (sub -> user_id);
                                            sk-* keys delegate to stock auth.
  async_pre_call_hook                     - acquire() on the model's queue
                                            before the request reaches the
                                            backend; bypassed models pass
                                            through untouched.
  async_post_call_success_hook            - release(ok=True) for non-stream.
  async_post_call_failure_hook            - release(ok=False).
  async_post_call_streaming_iterator_hook - streams hold the slot until the
                                            body is fully consumed; an abort
                                            releases with ok=False.

Other configuration (env of the litellm container):
  QUEUE_CAPACITY        default slots per queued model (default 2)
  QUEUE_GROUP_BY        what a queue groups requests by:
                        "user" (default), "key" or "session"
  QUEUE_PARALLEL_WINDOW_S         activity window in seconds (default 480)
  QUEUE_PARALLEL_TIERS            groups-active -> slots one group may
                                  hold (default "1:0,2:2,3:1": one group
                                  -> all slots, two -> 2 each, three or
                                  more -> 1 each; 0 = all slots; entries
                                  above the table use its last entry).
                                  Window 0 switches the check off
  QUEUE_MAX_PENDING     max queued waiters per model (default 64)
  QUEUE_HISTORY_LIMIT   dashboard history size (default 100)
  QUEUE_WAIT_TIMEOUT    max wait for a slot, seconds (default 900)
   QUEUE_PARK_TTL        seconds a waiting request keeps its queue position
                         after the client disconnects (default 120, 0=off)
  QUEUE_UI_PORT         read-only dashboard port (default 4001, 0 = disabled)
  QUEUE_BACKEND_STATS_URL   optional: backend JSON endpoint with per-request
                        numbers (Strata: http://<backend>:8080/metrics); the
                        history then shows the backend's VRAM expert-cache hit
  QUEUE_BACKEND_STATS_TOKEN bearer token for that endpoint (optional)
  QUEUE_BACKEND_STATS_INTERVAL poll seconds (default 2)
  QUEUE_CSV_LOG           optional: path of a CSV file inside the container;
                          every finished request is appended (unbounded by
                          QUEUE_HISTORY_LIMIT, nothing kept in memory)
  JWT_SECRET            HS256 secret (JWT sign-in disabled without it)
  JWT_ALGORITHM         default HS256
  JWT_ISSUER / JWT_AUDIENCE  optional claim checks
"""

from __future__ import annotations

import asyncio
import csv
import hashlib
import json
import logging
import os
import time
import uuid
from collections import deque
from typing import Any, AsyncGenerator, Optional

import jwt
from fastapi import HTTPException, Request
from litellm.integrations.custom_logger import CustomLogger
from litellm.proxy._types import LitellmUserRoles, UserAPIKeyAuth

from .scheduler import (
    FairScheduler,
    QueueFullError,
    QueueWaitTimeoutError,
)
from .ui import create_app

logger = logging.getLogger("fair_queue")

# key in data["metadata"] tagging each queued request with a one-of-a-kind rid
# so a release always lands on the acquire (and the model queue) that granted it
RID_KEY = "fair_queue_rid"

# how long a registry entry may live if no post-hook ever fired (seconds)
_REGISTRY_TTL = float(os.getenv("QUEUE_REGISTRY_TTL", "1900"))

# how often every queue re-runs its dispatch loop (seconds): the activity
# window expires on its own, and idle slots must be refilled without
# waiting for the next arrival or release
_REDISPATCH_EVERY_S = 1.0

# past this age a finished request can no longer be matched to a backend
# sample (the backend stops reporting it, and the poll picks it up within
# seconds), so the join stops looking - keeps the every-tick scan cheap
_JOIN_GRACE_S = 120.0


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


def _env_list(name: str) -> set[str]:
    return {m.strip() for m in os.getenv(name, "").split(",") if m.strip()}


def _env_capacities() -> dict[str, int]:
    """Parse "name:4,other:1" into {name: 4, other: 1}."""
    out: dict[str, int] = {}
    for pair in os.getenv("QUEUE_MODEL_CAPACITY", "").split(","):
        if ":" in pair:
            name, _, cap = pair.partition(":")
            try:
                out[name.strip()] = int(cap.strip())
            except ValueError:
                logger.warning("fair_queue: bad QUEUE_MODEL_CAPACITY entry %r", pair)
    return out


def _env_tiers() -> dict[int, int]:
    """Parse QUEUE_PARALLEL_TIERS "1:0,2:2,3:1" into {1: 0, 2: 2, 3: 1}.

    Groups-active -> slots one group may hold (0 = all slots). Unset or
    empty -> {} (the scheduler's default table applies). Bad entries are
    skipped with a warning.
    """
    out: dict[int, int] = {}
    raw = os.getenv("QUEUE_PARALLEL_TIERS", "").strip()
    if not raw:
        return out
    for part in raw.split(","):
        groups, sep, cap = part.partition(":")
        try:
            g, c = int(groups.strip()), int(cap.strip())
            if not sep or g < 1 or c < 0:
                raise ValueError
        except ValueError:
            logger.warning("fair_queue: bad QUEUE_PARALLEL_TIERS entry %r", part)
            continue
        out[g] = c
    return out


class FairQueueHandler(CustomLogger):
    def __init__(self) -> None:
        super().__init__()
        self.capacity_default = _env_int("QUEUE_CAPACITY", 2)
        self.max_pending = _env_int("QUEUE_MAX_PENDING", 64)
        self.wait_timeout = float(_env_int("QUEUE_WAIT_TIMEOUT", 900))
        self.model_capacity = _env_capacities()
        self.include_models = _env_list("QUEUE_MODELS")      # empty -> "*"
        self.skip_models = _env_list("QUEUE_SKIP_MODELS")
        if not self.include_models:
            self.include_models = {"*"}
        group_by = os.getenv("QUEUE_GROUP_BY", "user").strip().lower()
        if group_by not in ("user", "key", "session"):
            logger.warning(
                "fair_queue: unknown QUEUE_GROUP_BY=%r, falling back to 'user'",
                group_by,
            )
            group_by = "user"
        self.group_by = group_by
        # rule 2: parallelism follows the activity window and an explicit
        # tier table. Every arriving request marks its group inside a
        # sliding window (QUEUE_PARALLEL_WINDOW_S seconds, default 480 =
        # 8 min); the number of distinct groups inside the window selects
        # the tier - the slots one group may hold
        # (QUEUE_PARALLEL_TIERS, default "1:0,2:2,3:1": one group may take
        # all slots, two groups up to 2 each, three or more one each;
        # 0 = all slots). Window 0 switches the check off entirely.
        _win_raw = os.getenv("QUEUE_PARALLEL_WINDOW_S", "480")
        try:
            win_s = float(_win_raw)
            if win_s < 0:
                raise ValueError
        except ValueError:
            logger.warning(
                "fair_queue: bad QUEUE_PARALLEL_WINDOW_S=%r, using 480", _win_raw)
            win_s = 480.0
        self.parallel_window_s = win_s
        self.parallel_tiers = _env_tiers()
        # a slot held this long without completing gets a warning log and a
        # dashboard flag: such a request is usually stuck outside the backend
        # (see the 2026-12-09 incident), and silence made it hard to see
        self.stuck_after = float(_env_int("QUEUE_STUCK_WARN_S", 900))
        self._stuck_warned: set = set()
        self._backend_live: dict = {}
        # seconds a queue position survives its caller (client disconnect);
        # an identical retry reattaches to the parked position. 0 disables.
        park = _env_int("QUEUE_PARK_TTL", 120)
        self.park_ttl = float(park) if park > 0 else None

        # one FairScheduler per queued model_name, created lazily
        self.schedulers: dict[str, FairScheduler] = {}
        # rid -> (group, monotonic ts, model_name, info): requests holding a slot
        self._acquired: dict[str, tuple[str, float, str, dict]] = {}
        # last completed requests (newest first) for the dashboard history
        self.history: deque[dict] = deque(
            maxlen=_env_int("QUEUE_HISTORY_LIMIT", 100))
        self._ui_task: Optional[asyncio.Task] = None
        self._redispatch_task: Optional[asyncio.Task] = None

        # optional: the backend's own per-request numbers (Strata publishes
        # /metrics: expert-cache VRAM hit rate, PCIe share).  History rows are
        # matched to them by prompt/completion tokens and finish time.
        self.stats_url = os.getenv("QUEUE_BACKEND_STATS_URL", "").strip()
        self.stats_token = os.getenv("QUEUE_BACKEND_STATS_TOKEN", "").strip()
        self.stats_every = max(1, _env_int("QUEUE_BACKEND_STATS_INTERVAL", 2))
        self._backend: dict[str, dict] = {}    # backend request id -> numbers
        # optional: append every finished request to a CSV file.  Unlike the
        # dashboard history (capped by QUEUE_HISTORY_LIMIT) the file is not a
        # window: lines are appended and nothing is kept in memory.
        self.csv_path = os.getenv("QUEUE_CSV_LOG", "").strip()
        # rows held briefly so the backend numbers (VRAM hit) can be joined
        # before the line is written; bounded, entries are dicts of the history
        self._csv_pending: deque[dict] = deque(maxlen=2000)
        self._stats_task: Optional[asyncio.Task] = None

    # -------------------------------------------------------------- scoping

    def _should_queue(self, model: str) -> bool:
        if model in self.skip_models:
            return False
        if "*" in self.include_models:
            return True
        return model in self.include_models

    def _scheduler_for(self, model: str) -> FairScheduler:
        sched = self.schedulers.get(model)
        if sched is None:
            sched = FairScheduler(
                capacity=self.model_capacity.get(model, self.capacity_default),
                max_pending=self.max_pending,
                wait_timeout=self.wait_timeout,
                park_ttl=self.park_ttl,
                parallel_window_s=self.parallel_window_s,
                parallel_tiers=self.parallel_tiers or None,
            )
            self.schedulers[model] = sched
        return sched

    def get_schedulers(self) -> dict[str, FairScheduler]:
        """Currently live queues (for the dashboard)."""
        # pre-register explicitly listed models so they show up even when idle
        for model in self.include_models:
            if model != "*":
                self._scheduler_for(model)
        return dict(self.schedulers)

    # -------------------------------------------------------------- helpers

    @staticmethod
    def _user_of(user_api_key_dict: Any) -> Optional[str]:
        if user_api_key_dict is None:
            return None
        uid = getattr(user_api_key_dict, "user_id", None)
        if uid:
            return str(uid)
        alias = getattr(user_api_key_dict, "key_alias", None)
        if alias:
            return f"key:{alias}"
        token = getattr(user_api_key_dict, "token", None) or ""
        if token:
            return "key:" + hashlib.sha256(token.encode()).hexdigest()[:16]
        return None

    @staticmethod
    def _email_of(user_api_key_dict: Any) -> Optional[str]:
        """The caller's email when LiteLLM's user table has one (the proxy
        fills user_email from it during stock auth).  Display only: the
        dashboard's User column shows it instead of the raw user_id, while
        the queue identity and the CSV log keep using user_id."""
        if user_api_key_dict is None:
            return None
        email = getattr(user_api_key_dict, "user_email", None)
        return str(email) if email else None

    @staticmethod
    def _key_label(user_api_key_dict: Any) -> str:
        """Human-readable sign-in label for the dashboard (never a secret)."""
        meta = getattr(user_api_key_dict, "metadata", None) or {}
        if meta.get("auth_method") == "jwt":
            return "jwt"
        alias = getattr(user_api_key_dict, "key_alias", None)
        if alias:
            return f"sk:{alias}"
        return "key"

    @staticmethod
    def _key_of(user_api_key_dict: Any) -> Optional[str]:
        """Stable identity of the credential itself (hash, never the secret)."""
        if user_api_key_dict is None:
            return None
        token = getattr(user_api_key_dict, "token", None) or \
            getattr(user_api_key_dict, "api_key", None)
        if token:
            return "key:" + hashlib.sha256(str(token).encode()).hexdigest()[:16]
        return None

    def _group_of(self, user_api_key_dict: Any, data: dict, rid: str) -> Optional[str]:
        """Queue identity per QUEUE_GROUP_BY: what one FIFO + one running
        request applies to (user / key / session)."""
        if self.group_by == "key":
            return self._key_of(user_api_key_dict) or self._user_of(user_api_key_dict)
        if self.group_by == "session":
            return "sess:" + self._session_of(data, rid)
        return self._user_of(user_api_key_dict)

    @staticmethod
    def _session_of(data: dict, rid: str) -> str:
        """Client-provided session id (metadata.session_id) or proxy call id."""
        for holder in (data.get("metadata"), data.get("litellm_metadata")):
            if isinstance(holder, dict):
                sid = holder.get("session_id")
                if sid:
                    return str(sid)
        return f"call-{rid[:8]}"


    @staticmethod
    def _rid(request_data: Any) -> Optional[str]:
        if not isinstance(request_data, dict):
            return None
        meta = request_data.get("metadata")
        if isinstance(meta, dict) and meta.get(RID_KEY):
            return meta[RID_KEY]
        return request_data.get(RID_KEY)

    def _is_stream(self, request_data: Any, response: Any) -> bool:
        if isinstance(request_data, dict) and request_data.get("stream") is True:
            return True
        return hasattr(response, "__aiter__") or type(response).__name__ in (
            "CustomStreamWrapper",
            "ModelResponseStreamIterator",
        )

    def _record(self, entry: tuple[str, float, str, dict], ok: bool,
                usage: Optional[dict] = None,
                error: Optional[str] = None,
                timings: Optional[dict] = None) -> None:
        """Append a finished request to the dashboard history (newest first)."""
        group, started, model, info = entry
        if not ok:
            # a failed or aborted request has no trustworthy model-work
            # numbers: the backend either never reported them or reported a
            # partial run, so the row stays a plain error record
            usage = timings = None
        self._history_add({
            "ts": time.time(),
            "model": model,
            "user": info.get("user") or group,
            "email": info.get("email", ""),
            "key": info.get("key", ""),
            "session": info.get("session", ""),
            "wait": info.get("wait"),          # seconds waiting for a slot
            "seconds": round(time.monotonic() - started, 1),  # work time
            "passed": info.get("passed"),      # accepted while waiting
            "stream": bool(info.get("stream")),
            "usage": usage,                    # {"p","c","cached"} tokens
            "spd_pre": (timings or {}).get("prompt_per_second"),
            "spd_dec": (timings or {}).get("predicted_per_second"),
            "hit": None,                       # backend VRAM hit rate, filled in later
            "pcie": None,                      # its share read over PCIe
            "match": ({"p": usage["p"], "c": usage["c"]} if usage else None),
            "ok": bool(ok),
            "err": None if ok else (error or "error"),
        }, group)

    @staticmethod
    def _usage_of(response: Any) -> Optional[dict]:
        usage = getattr(response, "usage", None)
        if isinstance(usage, dict):
            get = usage.get
        else:
            get = lambda k, d=None: getattr(usage, k, d)  # noqa: E731
        p, c = get("prompt_tokens"), get("completion_tokens")
        if p is None and c is None:
            return None
        det = get("prompt_tokens_details")
        cached = det.get("cached_tokens") if isinstance(det, dict) \
            else getattr(det, "cached_tokens", None)
        return {"p": p, "c": c, "cached": cached}

    @staticmethod
    def _timings_of(response: Any) -> Optional[dict]:
        """Backend per-request timings.

        Strata/llama.cpp: the 'timings' field (present on non-stream
        responses and on the final stream chunk; LiteLLM keeps the unknown
        field in model_extra).  Fermion serve (Neutrino-2-26B): the
        'fermion_stats' field, converted to the same prompt_per_second /
        predicted_per_second shape so the dashboard shows the same numbers.
        """
        t = getattr(response, "timings", None)
        if t is None:
            extra = getattr(response, "model_extra", None)
            if isinstance(extra, dict):
                t = extra.get("timings")
        if t is None:
            fs = getattr(response, "fermion_stats", None)
            if fs is None and isinstance(getattr(response, "model_extra", None), dict):
                fs = getattr(response, "model_extra", None).get("fermion_stats")
            if isinstance(fs, dict):
                t = _fermion_stats_to_timings(fs)
        return t if isinstance(t, dict) else None


    @staticmethod
    def _fingerprint(data: dict) -> str:
        """Stable identity of the request body (model + messages + tools).

        A client retry of a dropped request sends the same body, so both
        share a fingerprint - that lets the retry reattach to the queue
        position its dead twin left parked.
        """
        h = hashlib.sha256()
        h.update(str(data.get("model", "")).encode())
        try:
            h.update(json.dumps(
                [data.get("messages"), data.get("tools")],
                sort_keys=True, ensure_ascii=False, default=str,
            ).encode("utf-8", "replace"))
        except (TypeError, ValueError):  # pragma: no cover - defensive
            h.update(str(data.get("messages", "")).encode("utf-8", "replace"))
        return h.hexdigest()[:16]

    def _release(self, request_data: Any, user_api_key_dict: Any, ok: bool,
                 usage: Optional[dict] = None, error: Optional[str] = None,
                 timings: Optional[dict] = None) -> None:
        """Release exactly one acquire on the right model queue, by rid."""
        rid = self._rid(request_data)
        if rid is not None:
            entry = self._acquired.pop(rid, None)
            if entry is None:
                return  # this request never held a slot (or was released)
            group, _, model, info = entry
            sched = self.schedulers.get(model)
            if sched is not None:
                # info identifies WHICH of the group's running requests
                # finished - release must not drop another one's row
                sched.release(group, ok=ok, info=info)
            self._record(entry, ok, usage=usage, error=error, timings=timings)
            return
        # fallback (rid lost): release on whichever queue holds this group
        data = request_data if isinstance(request_data, dict) else {}
        group = self._group_of(user_api_key_dict, data, "")
        if not group:
            return
        for sched in self.schedulers.values():
            if sched.release(group, ok=ok):
                break

    def _purge_stale(self) -> None:
        """Safety net for leaked registry entries when no post-hook fired."""
        deadline = time.monotonic() - _REGISTRY_TTL
        for rid in [r for r, (_, ts, _, _) in self._acquired.items() if ts < deadline]:
            entry = self._acquired.pop(rid)
            group, _, model, info = entry
            logger.warning(
                "fair_queue: releasing stale slot for group=%s model=%s rid=%s",
                group, model, rid[:8],
            )
            sched = self.schedulers.get(model)
            if sched is not None:
                sched.release(group, ok=False, info=info)
            self._record(entry, ok=False, error="stale (no post-hook)")

    def _ensure_ui(self) -> None:
        """Lazily start the read-only dashboard (same event loop)."""
        port = _env_int("QUEUE_UI_PORT", 4001)
        if port <= 0 or self._ui_task is not None:
            return
        try:
            import uvicorn

            cfg = uvicorn.Config(
                create_app(self.get_schedulers, group_by=self.group_by,
                           history_provider=self._history_snapshot,
                           limits={"group_by": self.group_by,
                                   "parallel_window_s": self.parallel_window_s,
                                   "parallel_tiers": {
                                       str(g): c for g, c in sorted(
                                           (self.parallel_tiers
                                            or FairScheduler.DEFAULT_TIERS).items())},
                                   "max_pending": self.max_pending,
                                   "wait_timeout": self.wait_timeout,
                                   "park_ttl": self.park_ttl},
                           stuck_after=self.stuck_after),
                host="0.0.0.0",
                port=port,
                log_level="warning",
            )
            server = uvicorn.Server(cfg)
            self._ui_task = asyncio.get_running_loop().create_task(server.serve())
            logger.info("fair_queue: dashboard on http://0.0.0.0:%d/queue", port)
        except Exception:  # the dashboard must never break the proxy
            logger.exception("fair_queue: dashboard failed to start")

    def _ensure_redispatch(self, every: float = _REDISPATCH_EVERY_S) -> None:
        """Lazily start the dispatch heartbeat (same event loop).

        Grants depend on the activity window, which expires on its own:
        without a heartbeat, a window turning quiet - or a parked
        position expiring - would refill idle slots only at the next
        arrival or release, which may be minutes away (a long prefill).
        Once a second every queue re-runs its dispatch loop.
        """
        if self._redispatch_task is not None and not self._redispatch_task.done():
            return
        try:
            loop = asyncio.get_running_loop()

            async def beat() -> None:
                while True:
                    await asyncio.sleep(every)
                    try:
                        for sched in list(self.schedulers.values()):
                            sched.redispatch()
                    except Exception:   # the beat must never die silently
                        logger.exception("fair_queue: redispatch failed")

            self._redispatch_task = loop.create_task(beat())
        except RuntimeError:      # no loop here: the next call will try again
            pass

    # ------------------------------------------------- backend per-request stats

    def _ensure_stats(self) -> None:
        """Lazily start the backend-stats poller (QUEUE_BACKEND_STATS_URL)."""
        if not self.stats_url or (self._stats_task is not None
                                  and not self._stats_task.done()):
            return
        try:
            self._stats_task = asyncio.get_running_loop().create_task(
                self._poll_backend())
            logger.info("fair_queue: reading backend stats from %s", self.stats_url)
        except RuntimeError:      # no loop here: the next call will try again
            pass

    async def _poll_backend(self) -> None:
        """Keep the backend's recent per-request numbers (Strata /metrics)."""
        import httpx

        headers = {"Authorization": f"Bearer {self.stats_token}"} \
            if self.stats_token else {}
        while True:
            try:
                async with httpx.AsyncClient(timeout=3) as client:
                    resp = await client.get(self.stats_url, headers=headers)
                    resp.raise_for_status()
                    payload = resp.json() or {}
                rows = payload.get("requests") or []
                self._backend_live = payload.get("live") or {}
                now = time.time()
                for row in rows:
                    rid = str(row.get("id") or row.get("request_id") or "")
                    if rid:
                        self._backend[rid] = {
                            "end": (row.get("time") or 0)
                                   + (row.get("duration_s") or 0),
                            "p": row.get("prompt_tokens"),
                            "c": row.get("output_tokens"),
                            "hit": row.get("hit_rate"),
                            "pcie": row.get("pcie_share"),
                        }
                # rows older than five minutes can no longer be our requests
                self._backend = {k: v for k, v in self._backend.items()
                                 if now - v["end"] < 300}
            except Exception as exc:   # these numbers are a nice-to-have
                logger.debug("fair_queue: backend stats unavailable: %s", exc)
            self._scan_stuck()
            self._csv_flush()
            await asyncio.sleep(self.stats_every)

    def _scan_stuck(self) -> None:
        """Warn about slots held far longer than real work takes: such a
        request is usually stuck outside the backend, and on 2026-12-09 the
        silence around it was what made it hard to see.  Logs once per
        five-minute step of the held time, with the backend's own state."""
        live = self._backend_live
        desc = ("backend live: " + str(live.get("state", "?"))
                if live else "backend live: unknown")
        for model, sched in self.schedulers.items():
            for u in sched.snapshot()["users"]:
                for r in u["running"]:
                    sec = r.get("elapsed") or 0
                    if sec < self.stuck_after:
                        continue
                    info = r.get("info") or {}
                    key = (model, info.get("session", ""), int(sec // 300))
                    if key in self._stuck_warned:
                        continue
                    self._stuck_warned.add(key)
                    logger.warning(
                        "fair_queue: slot held %.0fs without completing: "
                        "model=%s user=%s session=%s (%s)",
                        sec, model, info.get("user") or u["user"],
                        info.get("session", "?"), desc)

    def _attach_backend_stats(self) -> None:
        """Join history rows to backend numbers: same prompt/completion token
        counts and a finish time within half a minute (nearest row wins, each
        backend row is used once).  Runs on every stats poll, so the numbers do
        not depend on anyone having the dashboard open."""
        if not self._backend:
            return
        now = time.time()
        for h in self.history:            # newest first
            m = h.get("match")
            if m and h.get("hit") is None:
                if now - h["ts"] > _JOIN_GRACE_S:
                    break                 # the backend dropped it already
                best = None
                for rid, b in self._backend.items():
                    if b.get("taken") or b.get("hit") is None:
                        continue
                    if b.get("p") != m["p"] or b.get("c") != m["c"]:
                        continue
                    delta = abs(b["end"] - h["ts"])
                    if delta <= 30 and (best is None or delta < best[1]):
                        best = (rid, delta)
                if best is not None:
                    b = self._backend[best[0]]
                    b["taken"] = True
                    h["hit"], h["pcie"] = b["hit"], b["pcie"]

    def _history_snapshot(self) -> list[dict]:
        self._attach_backend_stats()
        self._csv_flush()
        return list(self.history)

    # ------------------------------------------------------------ csv log

    _CSV_FIELDS = ("time", "ts", "model", "group", "user", "key", "session",
                   "stream", "wait_s", "work_s", "passed",
                   "prompt_tokens", "completion_tokens", "cached_tokens",
                   "prefill_tok_s", "decode_tok_s", "vram_hit", "pcie_share",
                   "ok", "error")

    def _history_add(self, entry: dict, group: str) -> None:
        """One finished request: into the bounded dashboard history, and (when
        QUEUE_CSV_LOG is set) as one appended line of the CSV log."""
        entry["group"] = group
        self.history.appendleft(entry)
        if not self.csv_path:
            return
        if not self.stats_url or entry.get("match") is None:
            self._csv_write(entry)      # nothing to join, write at once
        else:
            self._csv_pending.append(entry)

    def _csv_flush(self) -> None:
        """Write the rows whose backend numbers have arrived; rows older than
        the join window are written as they are (the join found nothing).  The
        stats poller calls this on every tick, so the CSV picks the numbers up
        whether or not anyone is watching the dashboard."""
        if not self.csv_path or not self._csv_pending:
            return
        self._attach_backend_stats()
        now = time.time()
        for entry in [e for e in self._csv_pending
                      if e.get("hit") is not None or now - e["ts"] > 45]:
            self._csv_pending.remove(entry)
            self._csv_write(entry)

    def _csv_write(self, entry: dict) -> None:
        if not self.csv_path:
            return
        session = entry.get("session") or ""
        usage = entry.get("usage") or {}
        row = [
            # UTC, not the container's zone: the file is read on other machines
            time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(entry["ts"])),
            round(entry["ts"], 3),
            entry["model"], entry.get("group", ""), entry.get("user", ""),
            entry.get("key", ""),
            # same privacy rule as the dashboard: the session id is written as
            # a hash, stable for joining, never the client's real id
            hashlib.sha256(session.encode("utf-8")).hexdigest() if session else "",
            int(bool(entry.get("stream"))), entry.get("wait"),
            entry.get("seconds"), entry.get("passed"),
            usage.get("p"), usage.get("c"), usage.get("cached"),
            entry.get("spd_pre"), entry.get("spd_dec"),
            entry.get("hit"), entry.get("pcie"),
            int(bool(entry.get("ok"))), entry.get("err") or "",
        ]
        try:
            fresh = (not os.path.exists(self.csv_path)
                     or os.path.getsize(self.csv_path) == 0)
            with open(self.csv_path, "a", newline="") as fh:
                writer = csv.writer(fh)
                if fresh:
                    writer.writerow(self._CSV_FIELDS)
                writer.writerow(row)
        except OSError as exc:      # logging must never break the proxy
            logger.warning("fair_queue: CSV log %s failed: %s",
                           self.csv_path, exc)

    # ---------------------------------------------------------------- hooks

    @staticmethod
    def _find_request(max_depth: int = 40) -> Optional[Any]:
        """The FastAPI request of the call we are inside, found by walking
        the stack frames.

        LiteLLM invokes the hooks without handing the request over, but the
        endpoint frame holds it (a starlette/fastapi `Request` with
        `is_disconnected()`). Returning None means the walk found nothing -
        the disconnect watch is then skipped and queueing behaves exactly
        as before, so a litellm refactor can only degrade, never break.
        """
        import sys
        frame = sys._getframe(1)
        for _ in range(max_depth):
            if frame is None:
                return None
            for val in frame.f_locals.values():
                if isinstance(val, Request):
                    return val
            frame = frame.f_back
        return None

    @staticmethod
    async def _poll_disconnect(request: Any, task, interval: float = 1.0):
        """True once the client's connection is gone; False when the wait
        ended first or polling broke (both mean: keep waiting as before).

        `is_disconnected()` is a non-blocking peek at the receive channel -
        safe between body parsing and the response, which is exactly the
        window a queued request waits in.
        """
        while not task.done():
            try:
                if await asyncio.wait_for(request.is_disconnected(),
                                          timeout=5):
                    return True
            except Exception:
                return False
            await asyncio.sleep(interval)
        return False

    async def _acquire_watching(self, sched: FairScheduler, group: str,
                                info: dict, fingerprint: Optional[str],
                                request: Any) -> None:
        """acquire() with a client-disconnect watch.

        While the request waits for a slot the poller checks the connection
        every second; when the client is gone the wait is cancelled, so the
        scheduler parks the position (rule 6) exactly as on a task
        cancellation and an identical retry still continues from it - a
        cancelled request no longer waits for a slot nobody will read.
        """
        task = asyncio.ensure_future(
            sched.acquire(group, info=info, key=fingerprint))
        poller = asyncio.ensure_future(self._poll_disconnect(request, task))
        try:
            await asyncio.wait({task, poller},
                               return_when=asyncio.FIRST_COMPLETED)
            if poller.done() and poller.result() and not task.done():
                task.cancel()
            await task          # grant / QueueFull / Timeout / Cancel as-is
        finally:
            for t in (task, poller):
                if not t.done():
                    t.cancel()

    async def async_pre_call_hook(self, user_api_key_dict, cache, data, call_type):
        self._purge_stale()
        self._ensure_ui()
        self._ensure_redispatch()
        self._ensure_stats()

        model = str(data.get("model") or "")
        if not self._should_queue(model):
            return data  # bypass: no rid marker, no slot

        rid = uuid.uuid4().hex
        data.setdefault("metadata", {})[RID_KEY] = rid
        group = self._group_of(user_api_key_dict, data, rid)
        if group is None:
            raise HTTPException(
                status_code=401, detail="fair_queue: unidentified caller"
            )

        sched = self._scheduler_for(model)
        info = {
            "user": self._user_of(user_api_key_dict) or "",
            # email for the dashboard's User column (display only - the CSV
            # log keeps the user_id above); empty when LiteLLM has none
            "email": self._email_of(user_api_key_dict) or "",
            "key": self._key_label(user_api_key_dict),
            "session": self._session_of(data, rid),
            "stream": bool(data.get("stream")),
            # "passed" (how many requests took a slot while this one
            # waited) is written into this dict by the scheduler when the
            # slot is granted, or when the caller gives up without one
            "rid": rid[:8],
        }

        t_enqueue = time.monotonic()
        fingerprint = self._fingerprint(data)
        request = self._find_request()
        try:
            if request is not None:
                # watch the connection while waiting: a cancelled client
                # frees its queue place instead of executing for the void
                await self._acquire_watching(sched, group, info,
                                             fingerprint, request)
            else:
                await sched.acquire(group, info=info, key=fingerprint)
        except QueueFullError as e:
            raise HTTPException(
                status_code=503,
                detail={"error": {"type": "overloaded_error",
                                  "message": f"{model}: {e}"}},
                headers={"Retry-After": "1"},
            ) from e
        except QueueWaitTimeoutError as e:
            raise HTTPException(
                status_code=503,
                detail={
                    "error": {
                        "type": "overloaded_error",
                        "message": f"{model} queue wait timeout: {e}",
                    }
                },
                headers={"Retry-After": "1"},
            ) from e
        except asyncio.CancelledError:
            # the client went away while waiting: the scheduler parks the
            # position (QUEUE_PARK_TTL) so an identical retry continues from
            # the same place; log it so the disconnect is visible on the
            # dashboard history
            self._history_add({
                "ts": time.time(), "model": model,
                "user": info["user"] or group,
                "email": info.get("email", ""),
                "key": info["key"],
                "session": info["session"],
                "wait": round(time.monotonic() - t_enqueue, 1),
                "seconds": None,
                "passed": info.get("passed"),
                "stream": info["stream"], "usage": None, "ok": False,
                "err": "client disconnected while waiting",
            }, group)
            raise

        info["wait"] = round(time.monotonic() - t_enqueue, 1)
        self._acquired[rid] = (group, time.monotonic(), model, info)
        snap = sched.snapshot()
        logger.debug(
            "fair_queue: start model=%s group=%s inflight=%s pending=%s order=%s",
            model, group, snap["inflight"], snap["pending"], snap["order"],
        )
        return data

    async def async_post_call_success_hook(self, data, user_api_key_dict, response):
        if self._is_stream(data, response):
            # the streaming iterator hook releases the slot at stream end
            return
        self._release(data, user_api_key_dict, ok=True,
                      usage=self._usage_of(response),
                      timings=self._timings_of(response))

    async def async_post_call_failure_hook(
        self, request_data, original_exception, user_api_key_dict, traceback_str=None
    ):
        self._release(request_data, user_api_key_dict, ok=False,
                      error=self._err_text(original_exception))

    @staticmethod
    def _err_text(exc: Any) -> str:
        text = str(exc).strip().replace("\n", " ") if exc is not None else ""
        return (text or "error")[:160]

    async def async_post_call_streaming_iterator_hook(
        self, user_api_key_dict, response, request_data
    ) -> AsyncGenerator[Any, None]:
        completed = False
        usage = None
        timings = None
        try:
            async for chunk in response:
                u = self._usage_of(chunk)
                if u:
                    usage = u
                t = self._timings_of(chunk)
                if t:
                    timings = t
                yield chunk
            completed = True
        finally:
            # full stream = success; client abort / mid-stream error = not
            self._release(request_data, user_api_key_dict, ok=completed,
                          usage=usage,
                          error=None if completed else "aborted or stream error",
                          timings=timings)


proxy_handler_instance = FairQueueHandler()


# ------------------------------------------------------------------- auth

def _looks_like_litellm_key(token: str) -> bool:
    return token.startswith("sk-")


async def custom_auth(request: Request, api_key: str):
    """JWT sign-in: a token valid with JWT_SECRET -> UserAPIKeyAuth(user_id=sub).

    Anything that does not verify with our secret (sk-* keys, LiteLLM UI
    session tokens) is silently delegated to stock LiteLLM auth, which
    rejects forgeries on its own.
    """
    if not api_key or _looks_like_litellm_key(api_key):
        return None
    secret = os.getenv("JWT_SECRET")
    if not secret:
        return None  # JWT sign-in not configured - stock auth
    try:
        options: dict[str, Any] = {"verify_aud": bool(os.getenv("JWT_AUDIENCE"))}
        kwargs: dict[str, Any] = {}
        if os.getenv("JWT_ISSUER"):
            kwargs["issuer"] = os.environ["JWT_ISSUER"]
        if os.getenv("JWT_AUDIENCE"):
            kwargs["audience"] = os.environ["JWT_AUDIENCE"]
        claims = jwt.decode(
            api_key,
            secret,
            algorithms=[os.getenv("JWT_ALGORITHM", "HS256")],
            options=options,
            **kwargs,
        )
    except jwt.PyJWTError as e:
        logger.debug("fair_queue: jwt rejected: %s", e)
        return None
    sub = claims.get("sub")
    if not sub:
        logger.debug("fair_queue: jwt without sub")
        return None
    return UserAPIKeyAuth(
        user_id=str(sub),
        api_key="jwt-" + hashlib.sha256(api_key.encode()).hexdigest()[:24],
        token=api_key,
        user_role=LitellmUserRoles.INTERNAL_USER,
        metadata={"auth_method": "jwt"},
    )


def _fermion_stats_to_timings(fs: dict) -> Optional[dict]:
    """Fermion stats -> the same shape as Strata 'timings'.

    prompt_per_second = new prompt tokens / prefill seconds;
    predicted_per_second = decode tok/s (already in the backend's units).
    """
    prompt_tokens = fs.get("prefill_new_tokens") or fs.get("prompt_tokens")
    prefill_s = fs.get("prefill_s")
    decode_tok_s = fs.get("decode_tok_s")
    try:
        prompt_per_second = (prompt_tokens / prefill_s) if prefill_s and prefill_s > 0 else None
    except (TypeError, ZeroDivisionError):
        prompt_per_second = None
    return {
        "prompt_per_second": prompt_per_second,
        "predicted_per_second": decode_tok_s,
    }
