"""Tests for the read-only dashboard (FastAPI app over the scheduler)."""

import asyncio
import contextlib
import time

import httpx
import pytest

from fair_queue.scheduler import FairScheduler
from fair_queue.ui import _PAGE
from fair_queue.ui import _hash_session as _hash
from fair_queue.ui import create_app


@pytest.mark.asyncio
async def test_dashboard_stats_and_rows():
    sched = FairScheduler(capacity=1)
    app = create_app(lambda: {"model-a": sched})

    # one request running, one waiting
    acquired = asyncio_task = None  # noqa - readability
    import asyncio

    async def running():
        await sched.acquire("vasya", info={"key": "jwt", "session": "chat-7f"})
        await asyncio.sleep(0.2)
        sched.release("vasya", ok=True)

    async def waiting():
        await sched.acquire("petya", info={"key": "sk:team", "session": "doc-9"})
        sched.release("petya", ok=True)

    t1 = asyncio.create_task(running())
    await asyncio.sleep(0.01)
    t2 = asyncio.create_task(waiting())
    await asyncio.sleep(0.01)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://ui") as c:
        r = await c.get("/queue/stats")
        assert r.status_code == 200
        data = r.json()
        assert data["models"] == [
            {"model": "model-a", "capacity": 1, "inflight": 1, "pending": 1,
             "parallel_cap": 1, "active_groups": 2}   # floor(1/2) = 0 -> 1
        ]

        by_state = {row["state"] for row in data["rows"]}
        assert by_state == {"running", "waiting"}
        run = next(r_ for r_ in data["rows"] if r_["state"] == "running")
        wait = next(r_ for r_ in data["rows"] if r_["state"] == "waiting")
        assert run["model"] == "model-a"
        assert (run["user"], run["key"], run["session"]) == (
            "vasya", "jwt", _hash("chat-7f"))
        assert (wait["user"], wait["session"], wait["pos"]) == (
            "petya", _hash("doc-9"), 1)

        page = await c.get("/queue")
        assert page.status_code == 200
        assert "LiteLLM request queue" in page.text
        # guard: backslashes inside _PAGE (a python-triple-quoted string) are
        # silently eaten - they once produced invalid JS ("title="" ...)
        assert "\\" not in page.text

    await asyncio.gather(t1, t2)


@pytest.mark.asyncio
async def test_waiting_rows_in_predicted_start_order():
    """One waiting user queued behind a busy user's backlog starts first:
    the dispatcher skips running users, so # is the real start order."""
    import asyncio

    sched = FairScheduler(capacity=1)
    app = create_app(lambda: {"model-a": sched})

    async def req(user, session, dur=0.05):
        await sched.acquire(user, info={"session": session})
        await asyncio.sleep(dur)
        sched.release(user, ok=True)

    # a long first request keeps the slot busy past every spawn below,
    # so the snapshot cannot race its release
    tasks = [asyncio.create_task(req("alice", "a0", dur=0.3))]
    await asyncio.sleep(0.01)
    for user, s in [("bob", "b0"), ("alice", "a1"), ("alice", "a2")]:
        tasks.append(asyncio.create_task(req(user, s)))
        await asyncio.sleep(0.01)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://ui") as c:
        data = (await c.get("/queue/stats")).json()
        waiting = [(r["user"], r["session"], r["pos"])
                   for r in data["rows"] if r["state"] == "waiting"]
        # bob is queued AFTER alice's backlog but starts BEFORE it:
        # alice is busy, so the dispatcher skips her
        assert waiting == [("bob", _hash("b0"), 1), ("alice", _hash("a1"), 2),
                           ("alice", _hash("a2"), 3)]

    await asyncio.gather(*tasks)


@pytest.mark.asyncio
async def test_row_order_slots_by_model_then_queue():
    """One table for all queues, but never mixed across models: first the
    slots grouped by model (running, then free), then the whole waiting
    queue at the bottom, likewise grouped by model, parked last."""
    first = FairScheduler(capacity=1, park_ttl=60)
    second = FairScheduler(capacity=1, park_ttl=60)
    keep = [asyncio.create_task(first.acquire("alice", {"user": "alice"})),
            asyncio.create_task(second.acquire("frank", {"user": "frank"}))]
    await asyncio.sleep(0.05)
    asyncio.create_task(first.acquire("gina", {"user": "gina"}))
    ghost = asyncio.create_task(
        first.acquire("erin", {"user": "erin"}, key="fp-erin"))
    await asyncio.sleep(0.05)
    ghost.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await ghost

    app = create_app(lambda: {"model-a": first, "model-b": second})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://ui") as c:
        rows = (await c.get("/queue/stats")).json()["rows"]
    for task in keep:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    assert [(r["user"], r["state"]) for r in rows] == [
        ("alice", "running"), ("frank", "running"),
        ("gina", "waiting"), ("erin", "parked")]
    # every place in line is numbered, the parked one included
    assert [r["pos"] for r in rows] == [None, None, 1, 2]


@pytest.mark.asyncio
async def test_two_models_draw_free_slots_and_number_separately():
    """Queues stay separate on the page: each model draws its own free-slot
    rows and numbers its own waiters from 1 - one model's state never shifts
    another model's rows."""
    # a second group already served on model-a keeps the window crowded
    # (floor(2/2) = one slot per group), so alice's second chat waits with
    # a free slot next to it
    a = FairScheduler(capacity=2)
    b = FairScheduler(capacity=1)
    await a.acquire("carol", {"user": "carol"})
    a.release("carol", ok=True)
    hold_a = asyncio.create_task(
        a.acquire("alice", {"user": "alice", "session": "chat-1"}))
    await asyncio.sleep(0.05)
    wait_a = asyncio.create_task(
        a.acquire("alice", {"user": "alice", "session": "chat-2"}))
    hold_b = asyncio.create_task(b.acquire("bob", {"user": "bob"}))
    await asyncio.sleep(0.05)
    wait_b = asyncio.create_task(b.acquire("dave", {"user": "dave"}))
    await asyncio.sleep(0.05)

    app = create_app(lambda: {"model-a": a, "model-b": b})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://ui") as c:
        data = (await c.get("/queue/stats")).json()
    for t in (hold_a, wait_a, hold_b, wait_b):
        t.cancel()
    await asyncio.gather(hold_a, wait_a, hold_b, wait_b,
                         return_exceptions=True)

    assert [(m["model"], m["capacity"], m["inflight"], m["pending"])
            for m in data["models"]] == [
        ("model-a", 2, 1, 1), ("model-b", 1, 1, 1)]
    # slots grouped by model first (running, then that model's free
    # slot), then the waiting queue at the bottom, likewise grouped by
    # model - each model's waiters numbered within their own queue
    assert [(r["model"], r["state"], r["user"], r["pos"])
            for r in data["rows"]] == [
        ("model-a", "running", "alice", None),
        ("model-a", "free", "", None),
        ("model-b", "running", "bob", None),
        ("model-a", "waiting", "alice", 1),
        ("model-b", "waiting", "dave", 1),
    ]


@pytest.mark.asyncio
async def test_same_user_in_two_queues_is_predicted_per_queue():
    """Alice holds a slot on model-a and waits on model-b at the same time:
    each queue simulates its own line, so on model-b she starts right after
    bob - her model-a request does not block her there."""
    a = FairScheduler(capacity=1)
    b = FairScheduler(capacity=1)
    hold_a = asyncio.create_task(a.acquire("alice", {"user": "alice"}))
    await asyncio.sleep(0.05)
    wait_a1 = asyncio.create_task(a.acquire("carol", {"user": "carol"}))
    await asyncio.sleep(0.05)
    wait_a2 = asyncio.create_task(a.acquire("erin", {"user": "erin"}))
    hold_b = asyncio.create_task(b.acquire("bob", {"user": "bob"}))
    await asyncio.sleep(0.05)
    wait_b1 = asyncio.create_task(b.acquire("alice", {"user": "alice"}))
    await asyncio.sleep(0.05)
    wait_b2 = asyncio.create_task(b.acquire("dave", {"user": "dave"}))
    await asyncio.sleep(0.05)

    app = create_app(lambda: {"model-a": a, "model-b": b})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://ui") as c:
        data = (await c.get("/queue/stats")).json()
    tasks = (hold_a, wait_a1, wait_a2, hold_b, wait_b1, wait_b2)
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    assert [(r["model"], r["state"], r["user"], r["pos"])
            for r in data["rows"]] == [
        ("model-a", "running", "alice", None),
        ("model-b", "running", "bob", None),
        # model-a is full: its waiters number within model-a only
        ("model-a", "waiting", "carol", 1),
        ("model-a", "waiting", "erin", 2),
        # model-b: alice's model-a slot is invisible here - she is next
        ("model-b", "waiting", "alice", 1),
        ("model-b", "waiting", "dave", 2),
    ]


@pytest.mark.asyncio
async def test_prediction_holds_a_crowded_windows_backlog_back():
    """With three groups in the window floor(4/3) caps every group at
    one slot, so a group's backlog does not take the next free slot while
    a slot-less group waits: the third waiter is predicted behind the
    other groups' waiters - the simulator knows the window state, not
    just the boolean 'is it running at all'."""
    sched = FairScheduler(capacity=4)            # three groups: 1 each
    tasks = []
    # alice alone doubles up while the window is quiet...
    for who, s in (("alice", "c1"), ("alice", "c2"),
                   # ...then bob and carol crowd it out
                   ("bob", "c1"), ("carol", "c1")):
        tasks.append(asyncio.create_task(
            sched.acquire(who, {"user": who, "session": s})))
        await asyncio.sleep(0.05)
    tasks.append(asyncio.create_task(          # queue full: dave waits
        sched.acquire("dave", {"user": "dave"})))
    await asyncio.sleep(0.05)
    tasks.append(asyncio.create_task(          # alice's backlog waits too
        sched.acquire("alice", {"user": "alice", "session": "c3"})))
    await asyncio.sleep(0.05)

    app = create_app(lambda: {"model-a": sched})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://ui") as c:
        data = (await c.get("/queue/stats")).json()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    assert len([r for r in data["rows"] if r["state"] == "running"]) == 4
    waiters = [(r["user"], r["pos"]) for r in data["rows"]
               if r["state"] == "waiting"]
    # dave holds NO slot: he takes a slot the moment any running request
    # finishes; alice's third chat only after one of HER two releases
    assert waiters == [("dave", 1), ("alice", 2)]


@pytest.mark.asyncio
async def test_stats_carry_the_active_limits_for_the_header_line():
    """The limits shown above the live table travel in the stats payload:
    group identity, the activity window, waiting cap, wait timeout and
    park TTL - whatever the app was built with."""
    sched = FairScheduler(capacity=2)
    limits = {"group_by": "user", "parallel_window_s": 480.0,
              "max_pending": 64,
              "wait_timeout": 900.0, "park_ttl": 120.0}
    app = create_app(lambda: {"model-a": sched}, limits=limits)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://ui") as c:
        data = (await c.get("/queue/stats")).json()
    assert data["limits"] == limits
    # without limits the payload says null and the page hides the line
    app2 = create_app(lambda: {"model-a": FairScheduler(capacity=1)})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app2),
                                 base_url="http://ui") as c:
        assert (await c.get("/queue/stats")).json()["limits"] is None


def test_page_draws_the_limits_line_above_the_table():
    """The active limits are written above the queue table itself; the
    summary no longer repeats the queue identity (the limits line does)."""
    page = _PAGE
    assert '<div id="limits"></div>' in page
    assert page.index('<div id="limits"></div>') < page.index('<table id="live">')
    assert "Active limits" in page
    assert "queue by:" not in page          # old summary fragment, gone


@pytest.mark.asyncio
async def test_stats_flag_rows_held_too_long():
    """A running row held past stuck_after is reported in `stuck` so the
    page can warn about it; below the threshold, or with the check off,
    the field stays empty."""
    sched = _FakeSched(2000.0)
    app = create_app(lambda: {"model-a": sched}, stuck_after=900)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://ui") as c:
        data = (await c.get("/queue/stats")).json()
    assert data["stuck"] == [{"model": "model-a", "user": "alice",
                              "session": _hash("c1"), "seconds": 2000.0}]
    app2 = create_app(lambda: {"model-a": sched})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app2),
                                 base_url="http://ui") as c:
        assert (await c.get("/queue/stats")).json()["stuck"] == []


class _FakeSched:
    """A snapshot with a single long-running row, for the stuck warning."""

    def __init__(self, elapsed):
        self._snap = {
            "capacity": 2, "inflight": 1, "pending": 0,
            "parallel_cap": 0, "active_groups": 1,
            "order": ["alice"],
            "users": [{"user": "alice", "succeeded": False, "inflight": 1,
                       "waiting": 0,
                       "running": [{"info": {"user": "alice",
                                             "session": "c1"},
                                    "elapsed": elapsed}],
                       "waiting_detail": []}],
        }

    def snapshot(self):
        return self._snap


@pytest.mark.asyncio
async def test_prediction_closes_the_doubling_pass_on_a_crowded_window():
    """Crowded window (4 groups active, the limit is the default 2): the
    simulator closes the doubling pass exactly like the dispatcher - a
    holder's second request is predicted only as a slot-less grant, after
    the slot-less groups' waiters."""
    sched = FairScheduler(capacity=4)
    tasks = []
    for who in ("alice", "alice", "bob", "dave"):   # queue full: occ 4
        tasks.append(asyncio.create_task(a_who(who, sched)))
        await asyncio.sleep(0.05)
    tasks.append(asyncio.create_task(a_who("bob", sched)))   # waits
    await asyncio.sleep(0.05)
    tasks.append(asyncio.create_task(a_who("carol", sched)))
    await asyncio.sleep(0.05)

    app = create_app(lambda: {"model-a": sched})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://ui") as c:
        data = (await c.get("/queue/stats")).json()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    waiters = [(r["user"], r["pos"]) for r in data["rows"]
               if r["state"] == "waiting"]
    # carol holds NO slot, bob's second does not: carol is predicted first
    assert waiters == [("carol", 1), ("bob", 2)]


def a_who(who, sched):
    return sched.acquire(who, {"user": who})


@pytest.mark.asyncio
async def test_parked_position_keeps_its_number():
    """A waiter whose client dropped keeps its place in line: it shows up as
    parked AND with the number of the position it is holding."""
    sched = FairScheduler(capacity=1, park_ttl=60)
    hold = asyncio.create_task(sched.acquire("alice", {"user": "alice"}))
    await asyncio.sleep(0.05)
    ghost = asyncio.create_task(
        sched.acquire("bob", {"user": "bob", "session": "chat-9"}, key="fp-1"))
    await asyncio.sleep(0.05)
    ghost.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await ghost

    app = create_app(lambda: {"model-a": sched}, group_by="user")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://ui") as c:
        rows = (await c.get("/queue/stats")).json()["rows"]
    hold.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await hold

    parked = [r for r in rows if r["state"] == "parked"]
    assert [r["user"] for r in parked] == ["bob"]
    assert parked[0]["pos"] == 1          # the place it is holding, numbered
    assert parked[0]["session"] == _hash("chat-9")


def test_token_counts_are_short_on_screen_exact_in_the_api():
    """On screen prompt/answer counts are 74K-style above 10000 and plain
    exact digits below; the JSON payload always carries exact integers and the
    cell tooltip repeats them."""
    assert "function fmtTok(" in _PAGE
    # >= 10000 -> whole thousands, no fraction; < 10000 -> exact, and no
    # thousands separators (a comma in a table reads as a column break)
    assert 'if (n >= 1e4) return Math.round(n / 1e3) + "K";' in _PAGE
    assert "return String(n);" in _PAGE
    assert "toLocaleString" not in _PAGE.split("fmtTok")[1].split("}")[0]
    # token cells use the short form, and their tooltip carries the exact one
    assert "tok(r.usage && r.usage.p)" in _PAGE
    assert "tok(r.usage && r.usage.c)" in _PAGE
    assert 'exact(r.usage && r.usage.p)' in _PAGE


@pytest.mark.asyncio
async def test_dashboard_history_and_group_mode():
    sched = FairScheduler(capacity=1)
    hist = [{"ts": time.time() - 5, "model": "model-a", "user": "vasya",
             "key": "jwt", "session": "chat-7f",
             "wait": 2.5, "seconds": 30.0, "passed": 2,
             "stream": True, "usage": {"p": 100, "c": 25, "cached": 40},
             "spd_pre": 42.1, "spd_dec": 16.3,
             "hit": 0.815, "pcie": 0.02,
             "ok": False, "err": "timeout"}]
    app = create_app(lambda: {"model-a": sched}, group_by="session",
                     history_provider=lambda: hist)

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://ui") as c:
        data = (await c.get("/queue/stats")).json()
        assert data["group_by"] == "session"
        h = data["history"][0]
        assert h["session"] == _hash("chat-7f")
        assert h["age"] >= 5
        assert (h["passed"], h["stream"]) == (2, True)
        assert h["usage"] == {"p": 100, "c": 25, "cached": 40}
        assert (h["spd_pre"], h["spd_dec"]) == (42.1, 16.3)
        assert (h["hit"], h["pcie"]) == (0.815, 0.02)
        assert h["ok"] is False and h["err"] == "timeout"


@pytest.mark.asyncio
async def test_user_column_prefers_email_over_the_user_id():
    """The dashboard's User column shows the caller's email when the info
    carries one (LiteLLM fills user_email from the user table), else the
    raw user label - in the live rows AND in the history."""
    sched = FairScheduler(capacity=2)
    hold = asyncio.create_task(sched.acquire(
        "99a29468-uuid", {"user": "99a29468-uuid",
                          "email": "pirogov@ipfran.ru", "session": "c1"}))
    plain = asyncio.create_task(sched.acquire("anon", {"session": "c2"}))
    await asyncio.sleep(0.05)
    hist = [{"ts": time.time() - 5, "model": "model-a",
             "user": "99a29468-uuid", "email": "pirogov@ipfran.ru",
             "key": "sk:pirogov", "session": "c1", "wait": 1.0,
             "seconds": 2.0, "passed": None, "stream": False,
             "usage": None, "spd_pre": None, "spd_dec": None,
             "hit": None, "pcie": None, "ok": True, "err": None},
            {"ts": time.time() - 4, "model": "model-a", "user": "anon",
             "key": "sk:x", "session": "c2", "wait": 0.0, "seconds": 1.0,
             "passed": None, "stream": False, "usage": None,
             "spd_pre": None, "spd_dec": None, "hit": None, "pcie": None,
             "ok": True, "err": None}]
    app = create_app(lambda: {"model-a": sched}, history_provider=lambda: hist)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://ui") as c:
        data = (await c.get("/queue/stats")).json()
    for t in (hold, plain):
        t.cancel()
    await asyncio.gather(hold, plain, return_exceptions=True)

    running = {r["session"]: r["user"] for r in data["rows"]
               if r["state"] == "running"}
    assert running[_hash("c1")] == "pirogov@ipfran.ru"   # email wins
    assert running[_hash("c2")] == "anon"                # fallback intact
    assert [h["user"] for h in data["history"]] == [
        "pirogov@ipfran.ru", "anon"]                     # history too


@pytest.mark.asyncio
async def test_free_slots_are_drawn_between_running_and_queue():
    """Idle slots show up as rows between the running rows and the waiting
    ones, so the free capacity is visible at a glance.  A waiting row next
    to free slots happens when a crowded window blocks a user whose first
    request already runs - her second chat waits with slots idle."""
    # two other groups already served keep the window crowded
    # (floor(3/3) = one slot per group), so alice's second chat waits
    # next to free slots
    sched = FairScheduler(capacity=3)
    await sched.acquire("carol", {"user": "carol"})
    sched.release("carol", ok=True)
    await sched.acquire("dave", {"user": "dave"})
    sched.release("dave", ok=True)
    hold = asyncio.create_task(
        sched.acquire("alice", {"user": "alice", "session": "chat-1"}))
    await asyncio.sleep(0.05)
    wait = asyncio.create_task(
        sched.acquire("alice", {"user": "alice", "session": "chat-2"}))
    await asyncio.sleep(0.05)

    app = create_app(lambda: {"model-a": sched})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://ui") as c:
        rows = (await c.get("/queue/stats")).json()["rows"]
    hold.cancel()
    wait.cancel()
    await asyncio.gather(hold, wait, return_exceptions=True)

    assert [(r["state"], r["user"]) for r in rows] == [
        ("running", "alice"), ("free", ""), ("free", ""),
        ("waiting", "alice")]


@pytest.mark.asyncio
async def test_idle_queue_shows_only_free_slots():
    """An empty queue draws its whole capacity as free-slot rows."""
    sched = FairScheduler(capacity=3)
    app = create_app(lambda: {"model-a": sched})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://ui") as c:
        rows = (await c.get("/queue/stats")).json()["rows"]
    assert [r["state"] for r in rows] == ["free", "free", "free"]


def test_page_marks_columns_and_uses_the_short_passed_header():
    """Every cell carries its column id so render() can hide the columns
    whose values are all blank; the history column is the short "Passed"."""
    for col in ("pos", "model", "user", "key", "session", "state", "time",
                "wait", "work", "passed", "stream", "tokens", "speed",
                "cache", "vram", "result", "prompt", "answer", "prefill",
                "decode"):
        assert f"data-col={col}" in _PAGE
    assert ">Passed</th>" in _PAGE
    assert "Passed ahead" not in _PAGE
