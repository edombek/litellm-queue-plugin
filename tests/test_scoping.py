"""Tests for queue scoping: per-model queues, include/skip lists,
per-model capacity overrides."""

import asyncio
import importlib
import logging
import os
import hashlib
import re
import time
import types

from collections import deque

import pytest

# every queue-related env the handler reads; the fixture clears them before
# each build so repeated make_handler() calls in one test stay independent
_QUEUE_ENV_KEYS = (
    "QUEUE_MODELS", "QUEUE_SKIP_MODELS", "QUEUE_MODEL_CAPACITY",
    "QUEUE_GROUP_BY", "QUEUE_PARALLEL_WINDOW_S", "QUEUE_HISTORY_LIMIT",
    "QUEUE_PARK_TTL", "QUEUE_CSV_LOG", "QUEUE_BACKEND_STATS_URL",
    "QUEUE_STUCK_WARN_S", "QUEUE_PARALLEL_TIERS",
)


class _FakeSched:
    """A snapshot with a single long-running row, for the stuck warning."""

    def snapshot(self):
        return {"capacity": 2, "inflight": 1, "parallel_cap": 0,
                "order": ["alice"],
                "users": [{"user": "alice", "succeeded": False,
                           "inflight": 1, "waiting": 0,
                           "running": [{"info": {"user": "alice",
                                                 "session": "c1"},
                                        "elapsed": 2000.0}],
                           "waiting_detail": []}]}


def test_parallel_tiers_settings(make_handler):
    """QUEUE_PARALLEL_WINDOW_S / QUEUE_PARALLEL_TIERS reach the scheduler;
    the default table is 1:0, 2:2, 3:1; a parsed table replaces it;
    garbage entries are skipped; the removed
    QUEUE_MAX_PARALLEL_PER_GROUP / QUEUE_MULTI_SLOTS_MAX_OCCUPIED /
    QUEUE_PARALLEL_WINDOW_GROUPS / QUEUE_PARALLEL_MAX_PER_GROUP knobs are
    ignored entirely."""
    from fair_queue.scheduler import FairScheduler

    h = make_handler()
    assert h.parallel_window_s == 480.0
    assert h.parallel_tiers == {}                  # the default lives below
    sched = h._scheduler_for("model-a")
    assert sched.parallel_tiers == FairScheduler.DEFAULT_TIERS
    assert sched.parallel_tiers == {1: 0, 2: 2, 3: 1}

    h = make_handler(QUEUE_PARALLEL_WINDOW_S="60",
                     QUEUE_PARALLEL_TIERS="1:0,2:3,5:1")
    assert h.parallel_window_s == 60.0
    assert h.parallel_tiers == {1: 0, 2: 3, 5: 1}
    sched = h._scheduler_for("model-a")
    assert sched.parallel_tiers == {1: 0, 2: 3, 5: 1}

    # bad values keep the defaults; bad entries are skipped
    h = make_handler(QUEUE_PARALLEL_WINDOW_S="garbage",
                     QUEUE_PARALLEL_TIERS="x:1,2:-1,3")
    assert h.parallel_window_s == 480.0
    assert h.parallel_tiers == {}
    # the old knobs do nothing anymore
    h = make_handler(QUEUE_MAX_PARALLEL_PER_GROUP="0",
                     QUEUE_MULTI_SLOTS_MAX_OCCUPIED="9",
                     QUEUE_PARALLEL_WINDOW_GROUPS="7",
                     QUEUE_PARALLEL_MAX_PER_GROUP="9")
    assert h.parallel_window_s == 480.0 and h.parallel_tiers == {}


@pytest.mark.asyncio
async def test_redispatch_heartbeat_refills_the_queue(make_handler):
    """The plugin's heartbeat re-runs dispatch on every queue: a window
    turning quiet with waiters queued and slots idle refills them within
    one beat - no arrival or release required."""
    from fair_queue.scheduler import FairScheduler

    h = make_handler(QUEUE_PARALLEL_WINDOW_S="0.15",
                     QUEUE_PARALLEL_TIERS="1:2,2:1", QUEUE_CAPACITY="4")
    sched = h._scheduler_for("model-a")
    assert isinstance(sched, FairScheduler)
    holder = asyncio.ensure_future(sched.acquire("U"))
    await asyncio.sleep(0.02)
    other = asyncio.ensure_future(sched.acquire("V"))
    await other                                     # V takes and frees a slot
    blocked = asyncio.ensure_future(sched.acquire("U"))
    await asyncio.sleep(0.02)
    assert sched.snapshot()["pending"] == 1         # U's second waits (cap 1)
    await asyncio.sleep(0.2)                        # window expires
    assert sched.snapshot()["parallel_cap"] == 2    # quiet again: cap 2
    h._ensure_redispatch(every=0.02)
    await asyncio.sleep(0.08)                       # a beat or two
    snap = sched.snapshot()
    u = next(x for x in snap["users"] if x["user"] == "U")
    assert u["inflight"] == 2 and u["waiting"] == 0  # the beat granted it
    assert snap["pending"] == 0
    holder.cancel()
    blocked.cancel()
    await asyncio.gather(holder, blocked, return_exceptions=True)
    h._redispatch_task.cancel()


def test_scan_stuck_warns_once_per_step(make_handler, caplog):
    """A slot held past QUEUE_STUCK_WARN_S is warned about - with the
    backend's own state - and not again within the same five-minute step."""
    h = make_handler(QUEUE_STUCK_WARN_S="900")
    h._backend_live = {"state": "idle"}
    h.schedulers["model-a"] = _FakeSched()
    with caplog.at_level(logging.WARNING):
        h._scan_stuck()
        h._scan_stuck()
    warns = [r.getMessage() for r in caplog.records
             if "slot held" in r.getMessage()]
    assert len(warns) == 1
    assert "backend live: idle" in warns[0]
    assert "session=c1" in warns[0]


@pytest.fixture()
def make_handler(monkeypatch):
    """Build a fresh FairQueueHandler with the given env."""

    def _make(**env):
        defaults = {"QUEUE_CAPACITY": "2", "QUEUE_MAX_PENDING": "4",
                    "QUEUE_WAIT_TIMEOUT": "5", "QUEUE_UI_PORT": "0"}
        for k in _QUEUE_ENV_KEYS:
            monkeypatch.delenv(k, raising=False)
        for k, v in {**defaults, **env}.items():
            monkeypatch.setenv(k, v)
        mod = importlib.import_module("fair_queue.fair_queue_plugin")
        importlib.reload(mod)
        return mod.FairQueueHandler()

    yield _make
    # restore the canonical module state after reloads
    for k in _QUEUE_ENV_KEYS:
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


def test_release_by_rid_removes_the_finished_requests_own_row(make_handler):
    """Two parallel requests of one group (quiet window, no cap): the
    post-hook of the one that FINISHED must release its own row - not the
    oldest.  A short reply must not make a long one's row vanish, nor
    leave its own behind as a phantom `running` row."""

    async def scenario():
        h = make_handler(QUEUE_CAPACITY="2", QUEUE_PARALLEL_WINDOW_S="0")
        sched = h._scheduler_for("model-a")
        long_info = {"user": "u", "session": "s-long", "rid": "aaaa1111"}
        short_info = {"user": "u", "session": "s-short", "rid": "bbbb2222"}
        await sched.acquire("u", info=long_info)
        await sched.acquire("u", info=short_info)
        # the plugin's registry, as async_pre_call_hook fills it
        h._acquired["aaaa1111"] = ("u", time.monotonic(), "model-a", long_info)
        h._acquired["bbbb2222"] = ("u", time.monotonic(), "model-a", short_info)
        # the SHORT request finishes first:
        h._release({"metadata": {"fair_queue_rid": "bbbb2222"}}, None, ok=True)
        snap = sched.snapshot()
        assert [r["info"]["session"] for r in snap["users"][0]["running"]] == \
            ["s-long"]
        assert snap["inflight"] == 1
        # ...and the long one later, by its own rid
        h._release({"metadata": {"fair_queue_rid": "aaaa1111"}}, None, ok=True)
        assert sched.snapshot()["inflight"] == 0
        # both finished requests are in the history, correctly attributed
        assert sorted(e["user"] for e in h.history) == ["u", "u"]

    asyncio.run(scenario())


def _key(uid=None, alias=None, token=None, api_key=None, jwt=False,
         email=None):
    return types.SimpleNamespace(
        user_id=uid, key_alias=alias, token=token, api_key=api_key,
        user_email=email,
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
        "stream": True, "wait": 1.5, "passed": 2,
    })
    h._release({"metadata": {"fair_queue_rid": rid}}, None, ok=False,
               usage={"p": 10, "c": 5}, error="timeout")
    assert len(h.history) == 1
    e = h.history[0]
    assert (e["model"], e["user"], e["session"], e["ok"]) == (
        "model-a", "vasya", "s1", False)
    assert (e["passed"], e["stream"], e["usage"]) == (2, True, None)
    assert e["err"] == "timeout" and e["wait"] == 1.5
    assert e["seconds"] >= 0


def test_email_is_display_only_csv_keeps_the_user_id(make_handler, tmp_path):
    """The caller's email is a dashboard display field: the CSV keeps its
    columns byte-identical and the user_id in the user column, and the
    queue identity (grouping) is untouched by it."""
    import csv
    path = tmp_path / "q.csv"
    h = make_handler(QUEUE_CSV_LOG=str(path))
    k = _key(uid="99a29468-uuid", email="pirogov@ipfran.ru")
    assert h._email_of(k) == "pirogov@ipfran.ru"
    assert h._user_of(k) == "99a29468-uuid"      # grouping keeps the user_id
    assert h._email_of(_key(uid="vasya")) is None  # no email -> None
    assert h._email_of(None) is None
    h._acquired["r1"] = ("99a29468-uuid", time.monotonic(), "model-a", {
        "user": "99a29468-uuid", "email": "pirogov@ipfran.ru",
        "key": "sk:pirogov", "session": "c1",
    })
    h._release({"metadata": {"fair_queue_rid": "r1"}}, None, ok=True)
    # the dashboard history carries the email NEXT TO the user_id...
    assert h.history[0]["email"] == "pirogov@ipfran.ru"
    assert h.history[0]["user"] == "99a29468-uuid"
    # ...while the CSV line is unchanged: same columns, user_id in "user"
    with open(path, newline="") as fh:
        rows = list(csv.reader(fh))
    assert rows[0] == list(h._CSV_FIELDS)
    assert "email" not in h._CSV_FIELDS
    assert rows[1][rows[0].index("user")] == "99a29468-uuid"
    assert "pirogov@ipfran.ru" not in path.read_text()


def test_csv_log_disabled_by_default(make_handler, tmp_path):
    h = make_handler()                      # no QUEUE_CSV_LOG
    assert h.csv_path == ""
    h._history_add({"ts": time.time(), "model": "m", "user": "u",
                    "session": "s", "ok": True, "err": None}, "u")
    assert list(tmp_path.iterdir()) == []   # nothing written anywhere


def test_csv_log_appends_one_line_per_request(make_handler, tmp_path):
    import csv
    path = tmp_path / "queue.csv"
    h = make_handler(QUEUE_CSV_LOG=str(path))
    h._scheduler_for("model-a")
    h._acquired["r1"] = ("u1", time.monotonic(), "model-a", {
        "user": "vasya", "key": "jwt", "session": "chat-7", "stream": True,
        "wait": 2.5, "passed": 3,
    })
    h._release({"metadata": {"fair_queue_rid": "r1"}}, None, ok=True,
               usage={"p": 127540, "c": 1024, "cached": 126880},
               timings={"prompt_per_second": 21.8,
                        "predicted_per_second": 16.9})
    h._record(("u1", time.monotonic(), "model-a", {"user": "pete"}), False,
              error='client disconnected, "why?"')   # comma+quote must escape
    with open(path, newline="") as fh:
        rows = list(csv.reader(fh))
    assert rows[0] == list(h._CSV_FIELDS)
    by_model = {r[rows[0].index("error")]: r for r in rows[1:]}
    done = rows[1]
    assert done[rows[0].index("model")] == "model-a"
    assert done[rows[0].index("user")] == "vasya"
    # full numbers, never shortened to 127K
    assert done[rows[0].index("prompt_tokens")] == "127540"
    assert done[rows[0].index("completion_tokens")] == "1024"
    assert done[rows[0].index("prefill_tok_s")] == "21.8"
    # the session id is a hash, the real one is not in the file
    assert done[rows[0].index("session")] == hashlib.sha256(
        b"chat-7").hexdigest() and "chat-7" not in path.read_text()
    # quotes and commas survive a CSV round trip
    assert rows[2][rows[0].index("error")] == 'client disconnected, "why?"'
    assert '"client disconnected, ""why' in path.read_text()
    # the file is not a window: more requests than QUEUE_HISTORY_LIMIT all land
    for i in range(120):
        h._history_add({"ts": time.time(), "model": "m", "user": f"u{i}",
                        "session": "", "ok": True, "err": None, "match": None},
                       f"u{i}")
    assert len(path.read_text().splitlines()) == 1 + 2 + 120
    assert len(h._csv_pending) == 0 and len(h.history) == h.history.maxlen


def test_csv_numbers_are_machine_readable(make_handler, tmp_path):
    """Numbers in the CSV stay machine-readable: full integers, a DOT as the
    decimal separator, no thousands separators, nothing shortened to 128K."""
    import csv
    path = tmp_path / "q.csv"
    h = make_handler(QUEUE_CSV_LOG=str(path))
    h._history_add({
        "ts": 1796324454.032, "model": "model-a", "user": "vasya",
        "key": "jwt", "session": "chat-7", "wait": 12.5, "seconds": 108.25,
        "passed": 3, "stream": True,
        "usage": {"p": 127540, "c": 1024, "cached": 126880},
        "spd_pre": 21.8, "spd_dec": 16.75, "hit": 0.931, "pcie": 0.003,
        "ok": True, "err": None,
    }, "vasya")
    with open(path, newline="") as fh:
        rows = list(csv.DictReader(fh))
    row = rows[0]
    assert "busy" not in row            # the column is gone, not merely empty
    for field in ("ts", "wait_s", "work_s", "passed", "prompt_tokens",
                  "completion_tokens", "cached_tokens", "prefill_tok_s",
                  "decode_tok_s", "vram_hit", "pcie_share"):
        value = row[field]
        assert value and "," not in value, (field, value)
        assert re.fullmatch(r"-?\d+(\.\d+)?", value), (field, value)
        float(value)
    assert row["prompt_tokens"] == "127540"       # not "128K"
    assert row["ts"] == "1796324454.032"          # dot, not a comma
    assert "\t" not in path.read_text()


def test_csv_log_waits_for_backend_join(make_handler, tmp_path):
    """With backend stats on, the line is written once the VRAM hit number has
    arrived (or after the join window), not before."""
    import csv
    path = tmp_path / "q.csv"
    h = make_handler(QUEUE_CSV_LOG=str(path),
                     QUEUE_BACKEND_STATS_URL="http://backend.invalid/metrics")
    h._record(("g", time.monotonic(), "m", {"user": "g"}), True,
              usage={"p": 500, "c": 20, "cached": 0})
    assert path.exists() is False                  # still pending the join
    h._backend["x"] = {"end": time.time(), "p": 500, "c": 20,
                       "hit": 0.93, "pcie": 0.01}
    h._history_snapshot()
    with open(path, newline="") as fh:
        rows = list(csv.reader(fh))
    assert rows[1][rows[0].index("vram_hit")] == "0.93"
    assert rows[1][rows[0].index("pcie_share")] == "0.01"
    assert h._csv_pending == deque()


def test_csv_join_does_not_need_an_open_dashboard(make_handler, tmp_path):
    """The stats poller joins on its own tick: nobody has to have the
    dashboard open for the CSV to carry the backend's VRAM hit number."""
    import csv
    path = tmp_path / "q.csv"
    h = make_handler(QUEUE_CSV_LOG=str(path),
                     QUEUE_BACKEND_STATS_URL="http://backend.invalid/metrics")
    h._record(("g", time.monotonic(), "m", {"user": "g"}), True,
              usage={"p": 700, "c": 30, "cached": 0})
    assert path.exists() is False                  # still pending the join
    h._backend["x"] = {"end": time.time(), "p": 700, "c": 30,
                       "hit": 0.91, "pcie": 0.02}
    h._csv_flush()                                 # the poller's tick
    with open(path, newline="") as fh:
        rows = list(csv.reader(fh))
    assert rows[1][rows[0].index("vram_hit")] == "0.91"
    assert rows[1][rows[0].index("pcie_share")] == "0.02"
    assert h._csv_pending == deque()


def test_old_rows_stop_rescanning(make_handler):
    """A row the backend no longer reports is left alone instead of being
    matched late: numbers arrive within seconds or not at all."""
    h = make_handler()
    h._record(("g", time.monotonic(), "m", {"user": "g"}), True,
              usage={"p": 100, "c": 10, "cached": 0})
    h.history[0]["ts"] = time.time() - 400         # long finished
    h._backend["r"] = {"end": time.time(), "p": 100, "c": 10,
                       "hit": 0.5, "pcie": 0.0}
    h._attach_backend_stats()
    assert h.history[0]["hit"] is None
    assert h._backend["r"].get("taken") is None    # sample still free


def test_error_rows_carry_no_work_numbers(make_handler):
    """A failed/aborted request must not pretend the model did measured
    work: no token counts, no speeds, no VRAM hit in its history row."""
    h = make_handler()
    h._scheduler_for("model-a")
    h._acquired["r9"] = ("g", time.monotonic(), "model-a", {"user": "g"})
    h._release({"metadata": {"fair_queue_rid": "r9"}}, None, ok=False,
               usage={"p": 900, "c": 40, "cached": 10},
               timings={"prompt_per_second": 30.0,
                        "predicted_per_second": 12.0})
    row = h.history[0]
    assert row["ok"] is False and row["err"]
    assert row["usage"] is None and row["spd_pre"] is None
    assert row["spd_dec"] is None and row["match"] is None
    assert row["hit"] is None
    # the request is still visible: what it was, and that it failed
    assert row["user"] == "g" and row["seconds"] >= 0


def test_fermion_stats_captured(make_handler):
    """Neutrino-2-26B (fermion serve) reports 'fermion_stats' instead of
    'timings'; the plugin converts it to the same shape so the dashboard
    shows the same speed columns."""
    h = make_handler()

    class Resp:
        usage = {"prompt_tokens": 35, "completion_tokens": 2,
                 "prompt_tokens_details": {"cached_tokens": 0}}
        fermion_stats = {
            "prompt_tokens": 35,
            "prefill_new_tokens": 35,
            "cached_tokens": 0,
            "cache_source": "cold",
            "restore_ms": 0.0,
            "completion_tokens": 2,
            "prefill_s": 0.124,
            "spec_active": False,
            "spec_mode": "off",
            "decode_tok_s": 17.16,
        }

    r = Resp()
    assert h._usage_of(r) == {"p": 35, "c": 2, "cached": 0}
    t = h._timings_of(r)
    assert t["prompt_per_second"] == pytest.approx(35 / 0.124)
    assert t["predicted_per_second"] == 17.16

    h._record(("g", time.monotonic(), "model-a", {"user": "g"}), True,
              usage=h._usage_of(r), timings=h._timings_of(r))
    e = h.history[0]
    assert e["spd_pre"] == pytest.approx(35 / 0.124)
    assert e["spd_dec"] == 17.16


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


# ------------------------------------------------- disconnect watch (cancel)

def _fake_request(disconnect_after=0):
    """A real starlette Request whose is_disconnected() flips True after
    `disconnect_after` polls - enough for the plugin's isinstance check."""
    from fastapi import Request

    state = {"calls": 0}

    async def receive():
        return {"type": "http.request", "body": b""}

    req = Request({"type": "http", "headers": [], "method": "POST",
                   "path": "/v1/chat/completions"}, receive=receive)

    async def is_disconnected():
        state["calls"] += 1
        return state["calls"] > disconnect_after

    req.is_disconnected = is_disconnected
    return req


def test_find_request_walks_the_stack(make_handler):
    """The hook finds the endpoint's Request object among the caller frames
    (litellm does not pass it), and finds nothing when the stack holds no
    request - queueing then behaves exactly as before."""
    h = make_handler()

    def with_request():
        from fastapi import Request

        async def receive():
            return {"type": "http.request", "body": b""}

        request = Request({"type": "http", "headers": [], "method": "POST",
                           "path": "/v1/chat/completions"}, receive=receive)
        found = h._find_request()
        return request, found

    def without_request():
        note = "no request object in this frame"
        return h._find_request()

    req, found = with_request()
    assert found is req
    del req, found               # drop every Request from this frame
    assert without_request() is None


@pytest.mark.asyncio
async def test_poll_disconnect_detects_a_gone_client(make_handler):
    """The poller reports True once is_disconnected() flips, while the
    acquire task is still waiting."""
    h = make_handler()
    req = _fake_request(disconnect_after=1)
    task = asyncio.get_running_loop().create_future()   # no slot yet
    got = await asyncio.wait_for(
        h._poll_disconnect(req, task, interval=0.01), timeout=2)
    assert got is True
    task.cancel()


@pytest.mark.asyncio
async def test_poll_disconnect_stops_when_the_wait_ends(make_handler):
    """A granted (or ended) wait stops the poller without further checks:
    a live client is never reported as gone."""
    h = make_handler()
    req = _fake_request(disconnect_after=10**6)         # client stays
    task = asyncio.get_running_loop().create_future()
    task.set_result(None)                               # granted at once
    assert await h._poll_disconnect(req, task, interval=0.01) is False


@pytest.mark.asyncio
async def test_acquire_watching_parks_the_position_on_disconnect(make_handler):
    """The whole mechanism: a client that vanishes while waiting has its
    wait cancelled, the scheduler parks the place (rule 6), the slot is NOT
    taken for the absent client - and an identical retry reattaches and
    runs from the parked place."""
    from fair_queue.scheduler import FairScheduler

    h = make_handler()
    sched = FairScheduler(capacity=1, park_ttl=30)
    holder = asyncio.ensure_future(sched.acquire("holder", info={}))
    await asyncio.sleep(0.02)                    # holder takes the slot
    req = _fake_request(disconnect_after=0)      # client already gone
    with pytest.raises(asyncio.CancelledError):
        await h._acquire_watching(sched, "waiter", {"rid": "w1"},
                                  "fp1", req)
    snap = sched.snapshot()
    w = next(u for u in snap["users"] if u["user"] == "waiter")
    assert w["waiting"] == 1 and w["waiting_detail"][0]["parked"] is True

    sched.release("holder", ok=True)             # a slot frees up...
    await asyncio.sleep(0.02)
    assert sched.snapshot()["inflight"] == 0     # ...stays idle for the ghost

    retry = asyncio.ensure_future(               # identical retry reattaches
        sched.acquire("waiter", info={}, key="fp1"))
    await asyncio.sleep(0.02)
    snap = sched.snapshot()
    w = next(u for u in snap["users"] if u["user"] == "waiter")
    assert w["inflight"] == 1 and w["waiting"] == 0
    sched.release("waiter", ok=True)
