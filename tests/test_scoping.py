"""Tests for queue scoping: per-model queues, include/skip lists,
per-model capacity overrides."""

import asyncio
import importlib
import os
import time
import types

import pytest


@pytest.fixture()
def make_handler(monkeypatch):
    """Build a fresh FairQueueHandler with the given env."""

    def _make(**env):
        defaults = {"QUEUE_CAPACITY": "2", "QUEUE_MAX_PENDING": "4",
                    "QUEUE_WAIT_TIMEOUT": "5", "QUEUE_UI_PORT": "0"}
        for k, v in {**defaults, **env}.items():
            monkeypatch.setenv(k, v)
        mod = importlib.import_module("fair_queue.fair_queue_plugin")
        importlib.reload(mod)
        return mod.FairQueueHandler()

    yield _make
    # restore the canonical module state after reloads
    for k in ("QUEUE_MODELS", "QUEUE_SKIP_MODELS", "QUEUE_MODEL_CAPACITY",
              "QUEUE_GROUP_BY", "QUEUE_HISTORY_LIMIT", "QUEUE_PARK_TTL"):
        monkeypatch.delenv(k, raising=False)
    mod = importlib.import_module("fair_queue.fair_queue_plugin")
    importlib.reload(mod)


def test_scope_default_all(make_handler):
    h = make_handler()
    assert h._should_queue("any-model") is True
    assert h._should_queue("other") is True


def test_scope_include_and_skip(make_handler):
    h = make_handler(QUEUE_MODELS="qwen,llama", QUEUE_SKIP_MODELS="llama")
    assert h._should_queue("qwen") is True
    assert h._should_queue("llama") is False     # skip wins
    assert h._should_queue("other") is False     # not in include list


def test_scope_star_with_skip(make_handler):
    h = make_handler(QUEUE_MODELS="*", QUEUE_SKIP_MODELS="fast-model")
    assert h._should_queue("slow-model") is True
    assert h._should_queue("fast-model") is False


def test_capacity_per_model(make_handler):
    h = make_handler(QUEUE_CAPACITY="2", QUEUE_MODEL_CAPACITY="big:4, tiny:1")
    assert h._scheduler_for("big").capacity == 4
    assert h._scheduler_for("tiny").capacity == 1
    assert h._scheduler_for("default").capacity == 2
    # schedulers are per-model and stable
    assert h._scheduler_for("big") is h._scheduler_for("big")
    assert h._scheduler_for("big") is not h._scheduler_for("tiny")


def test_queues_are_independent(make_handler):
    """Slots do not leak between model queues."""

    async def scenario():
        h = make_handler(QUEUE_CAPACITY="1")
        a = h._scheduler_for("model-a")
        b = h._scheduler_for("model-b")
        await a.acquire("u1")
        await b.acquire("u1")  # same user, different queue -> also granted
        assert a.snapshot()["inflight"] == 1
        assert b.snapshot()["inflight"] == 1
        b.release("u1", ok=True)  # model-b goes idle...
        # ...model-a is still full for a second user...
        waiter = asyncio.create_task(a.acquire("u2"))
        await asyncio.sleep(0.01)
        assert waiter.done() is False
        # ...while model-b grants the same user right away
        await asyncio.wait_for(b.acquire("u2"), timeout=0.1)
        b.release("u2", ok=True)
        a.release("u1", ok=True)
        await asyncio.wait_for(waiter, timeout=0.1)
        a.release("u2", ok=True)
        assert a.snapshot()["inflight"] == 0
        assert b.snapshot()["inflight"] == 0

    scenario()
    asyncio.run(scenario())


def test_release_targets_the_model_queue_it_acquired(make_handler):
    """rid registry releases on the right scheduler, others stay untouched."""

    async def scenario():
        h = make_handler(QUEUE_CAPACITY="1")
        a, b = h._scheduler_for("model-a"), h._scheduler_for("model-b")
        await a.acquire("u1", info=None)
        data_a = {"metadata": {}}
        # emulate the pre-hook bookkeeping
        rid = "abc123"
        data_a["metadata"]["fair_queue_rid"] = rid
        h._acquired[rid] = ("u1", 0.0, "model-a", {})  # ts=0 -> purge-safe
        h._release(data_a, None, ok=True)
        assert a.snapshot()["inflight"] == 0
        assert b.snapshot()["inflight"] == 0
        # a stray release for the same user must not touch anything
        h._release({"metadata": {}}, type("K", (), {"user_id": "u1"})(), ok=True)
        assert a.snapshot()["inflight"] == 0

    asyncio.run(scenario())


def _key(uid=None, alias=None, token=None, api_key=None, jwt=False):
    return types.SimpleNamespace(
        user_id=uid, key_alias=alias, token=token, api_key=api_key,
        metadata={"auth_method": "jwt"} if jwt else {},
    )


def test_group_by_default_user(make_handler):
    h = make_handler()
    assert h.group_by == "user"
    k = _key(uid="vasya", token="sk-abc")
    assert h._group_of(k, {"metadata": {"session_id": "s"}}, "r1") == "vasya"
    # unknown mode falls back to user
    assert make_handler(QUEUE_GROUP_BY="banana").group_by == "user"


def test_group_by_key(make_handler):
    h = make_handler(QUEUE_GROUP_BY="key")
    k1 = _key(uid="vasya", token="sk-abc")
    k2 = _key(uid="petya", token="sk-abc")  # same credential, different user
    assert h._group_of(k1, {}, "r1") == h._group_of(k2, {}, "r2")
    assert h._group_of(k1, {}, "r1").startswith("key:")
    other = _key(uid="vasya", token="sk-xyz")
    assert h._group_of(k1, {}, "r1") != h._group_of(other, {}, "r3")
    # JWT: same user but different tokens -> different groups
    j1 = _key(uid="vasya", token="jwt1", jwt=True)
    j2 = _key(uid="vasya", token="jwt2", jwt=True)
    assert h._group_of(j1, {}, "r4") != h._group_of(j2, {}, "r5")


def test_group_by_session(make_handler):
    h = make_handler(QUEUE_GROUP_BY="session")
    data = {"metadata": {"session_id": "chat-7f"}}
    g1 = h._group_of(_key(uid="vasya"), data, "r1")
    g2 = h._group_of(_key(uid="petya"), data, "r2")  # shared session
    assert g1 == g2 == "sess:chat-7f"
    # no session id -> per-call group
    g3 = h._group_of(_key(uid="vasya"), {}, "abcd1234ef")
    assert g3 == "sess:call-abcd1234"



def test_history_records_finished_requests(make_handler):
    h = make_handler()
    h._scheduler_for("model-a")
    rid = "rid1"
    h._acquired[rid] = ("u1", time.monotonic(), "model-a", {
        "user": "vasya", "key": "jwt", "session": "s1", "context": 42,
        "stream": True, "wait": 1.5, "ahead": 2, "busy": "2/2",
    })
    h._release({"metadata": {"fair_queue_rid": rid}}, None, ok=False,
               usage={"p": 10, "c": 5}, error="timeout")
    assert len(h.history) == 1
    e = h.history[0]
    assert (e["model"], e["user"], e["session"], e["ok"]) == (
        "model-a", "vasya", "s1", False)
    assert (e["ahead"], e["busy"], e["stream"], e["usage"]) == (
        2, "2/2", True, {"p": 10, "c": 5})
    assert e["err"] == "timeout" and e["wait"] == 1.5
    assert e["seconds"] >= 0


def test_backend_timings_captured(make_handler):
    """Strata-style 'timings' (also kept by LiteLLM in model_extra) and
    cached_tokens flow into the history row."""
    h = make_handler()

    class Resp:
        usage = {"prompt_tokens": 100, "completion_tokens": 10,
                 "prompt_tokens_details": {"cached_tokens": 80}}
        model_extra = {"timings": {"prompt_per_second": 42.1,
                                   "predicted_per_second": 16.3,
                                   "cache_n": 80}}

    r = Resp()
    assert h._usage_of(r) == {"p": 100, "c": 10, "cached": 80}
    assert h._timings_of(r)["prompt_per_second"] == 42.1

    h._record(("g", time.monotonic(), "model-a", {"user": "g"}), True,
              usage=h._usage_of(r), timings=h._timings_of(r))
    e = h.history[0]
    assert e["spd_pre"] == 42.1 and e["spd_dec"] == 16.3
    assert e["usage"]["cached"] == 80


def test_backend_stats_join(make_handler):
    """History rows pick up the backend's own numbers (VRAM hit rate) by
    matching token counts and finish time; each backend row is used once."""
    import time as _t
    h = make_handler()
    h._record(("g", _t.monotonic(), "m", {"user": "g"}), True,
              usage={"p": 100, "c": 10, "cached": 0})
    h._record(("g", _t.monotonic(), "m", {"user": "g"}), True,
              usage={"p": 200, "c": 20, "cached": 0})
    now = _t.time()
    h._backend = {
        "r1": {"end": now - 1, "p": 200, "c": 20, "hit": 0.815, "pcie": 0.02},
        "r2": {"end": now - 40, "p": 100, "c": 10, "hit": 0.5, "pcie": 0.0},
        "r3": {"end": now, "p": 999, "c": 1, "hit": 0.9, "pcie": 0.0},
    }
    h._attach_backend_stats()
    newest, older = h.history[0], h.history[1]
    assert (newest["hit"], newest["pcie"]) == (0.815, 0.02)   # r2 too old, r3 other tokens
    assert older["hit"] is None                               # only >30 s away
    h._backend["r4"] = {"end": now, "p": 100, "c": 10, "hit": 0.42, "pcie": None}
    h._attach_backend_stats()
    assert older["hit"] == 0.42
    h._attach_backend_stats()                                 # no double take
    assert h.history[0]["hit"] == 0.815
