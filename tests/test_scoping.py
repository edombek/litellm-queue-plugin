"""Tests for queue scoping: per-model queues, include/skip lists,
per-model capacity overrides."""

import asyncio
import importlib
import os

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
    for k in ("QUEUE_MODELS", "QUEUE_SKIP_MODELS", "QUEUE_MODEL_CAPACITY"):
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
        h._acquired[rid] = ("u1", 0.0, "model-a")  # ts=0 -> also tests purge-safety
        h._release(data_a, None, ok=True)
        assert a.snapshot()["inflight"] == 0
        assert b.snapshot()["inflight"] == 0
        # a stray release for the same user must not touch anything
        h._release({"metadata": {}}, type("K", (), {"user_id": "u1"})(), ok=True)
        assert a.snapshot()["inflight"] == 0

    asyncio.run(scenario())
