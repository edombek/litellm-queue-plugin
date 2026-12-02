"""Fair request queue plugin for the LiteLLM proxy (tested on litellm 1.112).

Hooks:
  custom_auth                             - JWT sign-in (sub -> user_id);
                                            sk-* keys delegate to stock auth.
  async_pre_call_hook                     - acquire() before the request
                                            reaches the backend.
  async_post_call_success_hook            - release(ok=True) for non-stream.
  async_post_call_failure_hook            - release(ok=False).
  async_post_call_streaming_iterator_hook - streams hold the slot until the
                                            body is fully consumed; an abort
                                            releases with ok=False.

Configuration (env of the litellm container):
  QUEUE_CAPACITY        backend concurrency slots (default 2)
  QUEUE_MAX_PENDING     max queued waiters (default 64)
  QUEUE_WAIT_TIMEOUT    max wait for a slot, seconds (default 900)
  QUEUE_UI_PORT         read-only dashboard port (default 4001, 0 = disabled)
  JWT_SECRET            HS256 secret (JWT sign-in disabled without it)
  JWT_ALGORITHM         default HS256
  JWT_ISSUER / JWT_AUDIENCE  optional claim checks
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import time
import uuid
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

# key in data["metadata"] tagging each request with a one-of-a-kind rid so a
# release always lands on the acquire that granted it
RID_KEY = "fair_queue_rid"

# how long a registry entry may live if no post-hook ever fired (seconds)
_REGISTRY_TTL = float(os.getenv("QUEUE_REGISTRY_TTL", "1900"))


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


class FairQueueHandler(CustomLogger):
    def __init__(self) -> None:
        super().__init__()
        capacity = _env_int("QUEUE_CAPACITY", 2)
        max_pending = _env_int("QUEUE_MAX_PENDING", 64)
        wait_timeout = float(_env_int("QUEUE_WAIT_TIMEOUT", 900))
        self.scheduler = FairScheduler(
            capacity=capacity,
            max_pending=max_pending,
            wait_timeout=wait_timeout,
        )
        # rid -> (user, monotonic ts): requests currently holding a slot
        self._acquired: "dict[str, tuple[str, float]]" = {}
        self._ui_task: Optional[asyncio.Task] = None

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

    def _release(self, request_data: Any, user_api_key_dict: Any, ok: bool) -> None:
        """Release exactly one acquire, matched by rid; user-based fallback."""
        rid = self._rid(request_data)
        if rid is not None:
            entry = self._acquired.pop(rid, None)
            if entry is None:
                return  # this request never held a slot (or was released)
            self.scheduler.release(entry[0], ok=ok)
            return
        user = self._user_of(user_api_key_dict)
        if user:  # scheduler.release is a guarded no-op when nothing is held
            self.scheduler.release(user, ok=ok)

    def _purge_stale(self) -> None:
        """Safety net for leaked registry entries when no post-hook fired."""
        deadline = time.monotonic() - _REGISTRY_TTL
        for rid in [r for r, (_, ts) in self._acquired.items() if ts < deadline]:
            user, _ = self._acquired.pop(rid)
            logger.warning(
                "fair_queue: releasing stale slot for user=%s rid=%s",
                user, rid[:8],
            )
            self.scheduler.release(user, ok=False)

    def _ensure_ui(self) -> None:
        """Lazily start the read-only dashboard (same event loop)."""
        port = _env_int("QUEUE_UI_PORT", 4001)
        if port <= 0 or self._ui_task is not None:
            return
        try:
            import uvicorn

            cfg = uvicorn.Config(
                create_app(self.scheduler),
                host="0.0.0.0",
                port=port,
                log_level="warning",
            )
            server = uvicorn.Server(cfg)
            self._ui_task = asyncio.get_running_loop().create_task(server.serve())
            logger.info("fair_queue: dashboard on http://0.0.0.0:%d/queue", port)
        except Exception:  # the dashboard must never break the proxy
            logger.exception("fair_queue: dashboard failed to start")

    # ---------------------------------------------------------------- hooks

    async def async_pre_call_hook(self, user_api_key_dict, cache, data, call_type):
        self._purge_stale()
        self._ensure_ui()
        user = self._user_of(user_api_key_dict)
        if user is None:
            raise HTTPException(
                status_code=401, detail="fair_queue: unidentified caller"
            )

        rid = uuid.uuid4().hex
        data.setdefault("metadata", {})[RID_KEY] = rid
        info = {
            "key": self._key_label(user_api_key_dict),
            "session": self._session_of(data, rid),
            "rid": rid[:8],
        }

        try:
            await self.scheduler.acquire(user, info=info)
        except QueueFullError as e:
            raise HTTPException(
                status_code=503,
                detail={"error": {"type": "overloaded_error", "message": str(e)}},
                headers={"Retry-After": "1"},
            ) from e
        except QueueWaitTimeoutError as e:
            raise HTTPException(
                status_code=503,
                detail={
                    "error": {
                        "type": "overloaded_error",
                        "message": f"queue wait timeout: {e}",
                    }
                },
                headers={"Retry-After": "1"},
            ) from e

        self._acquired[rid] = (user, time.monotonic())
        snap = self.scheduler.snapshot()
        logger.debug(
            "fair_queue: start user=%s inflight=%s pending=%s order=%s",
            user, snap["inflight"], snap["pending"], snap["order"],
        )
        return data

    async def async_post_call_success_hook(self, data, user_api_key_dict, response):
        if self._is_stream(data, response):
            # the streaming iterator hook releases the slot at stream end
            return
        self._release(data, user_api_key_dict, ok=True)

    async def async_post_call_failure_hook(
        self, request_data, original_exception, user_api_key_dict, traceback_str=None
    ):
        self._release(request_data, user_api_key_dict, ok=False)

    async def async_post_call_streaming_iterator_hook(
        self, user_api_key_dict, response, request_data
    ) -> AsyncGenerator[Any, None]:
        completed = False
        try:
            async for chunk in response:
                yield chunk
            completed = True
        finally:
            # full stream = success; client abort / mid-stream error = not
            self._release(request_data, user_api_key_dict, ok=completed)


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
