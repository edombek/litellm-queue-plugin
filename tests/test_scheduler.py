"""Unit tests for the FairScheduler core - scenarios from AGREEMENTS.md."""

import asyncio

import pytest

from fair_queue.scheduler import (
    FairScheduler,
    QueueFullError,
    QueueWaitTimeoutError,
)

STEP = 0.01


async def _spawn(sched, log, user, dur, ok=True, info=None, key=None):
    """acquire -> start -> dur -> release(ok)."""

    async def run():
        try:
            await sched.acquire(user, info=info, key=key)
        except Exception as e:  # QueueFull/Timeout
            log.append(("err", user, type(e).__name__))
            raise
        log.append(("start", user))
        await asyncio.sleep(dur)
        sched.release(user, ok=ok)
        log.append(("end", user, ok))
        return user

    task = asyncio.create_task(run())
    await asyncio.sleep(STEP)  # deterministic arrival order
    return task


# ------------------------------------------------------------- scenarios

@pytest.mark.asyncio
async def test_example1_newcomers_fifo():
    """Example 1: A,B,C arrive together as newcomers -> starts A,B,C."""
    sched = FairScheduler(capacity=2)
    log = []
    t = []
    for u in ("A", "B", "C"):
        t.append(await _spawn(sched, log, u, dur=0.05))
    await asyncio.gather(*t)
    starts = [e[1] for e in log if e[0] == "start"]
    assert starts == ["A", "B", "C"]


@pytest.mark.asyncio
async def test_example2_one_user_never_holds_both_slots():
    """Example 2: a B*4 burst never takes both slots; newcomer C overtakes B2.

    The tier table caps every group at one request, whatever the crowd."""
    sched = FairScheduler(capacity=2, parallel_tiers={1: 1})
    log = []
    t = [await _spawn(sched, log, "A", 0.05)]
    for _ in range(4):
        t.append(await _spawn(sched, log, "B", 0.05))
    t.append(await _spawn(sched, log, "C", 0.05))
    await asyncio.gather(*t)
    starts = [e[1] for e in log if e[0] == "start"]
    assert starts == ["A", "B", "C", "B", "B", "B"]
    # at any moment: <= 2 in flight, and never >1 for a single user
    inflight = {"A": 0, "B": 0, "C": 0}
    total = 0
    for e in log:
        if e[0] == "start":
            total += 1
            inflight[e[1]] += 1
            assert total <= 2
            assert inflight[e[1]] <= 1
        else:
            total -= 1
            inflight[e[1]] -= 1


@pytest.mark.asyncio
async def test_example3_rotation_by_last_success():
    """Example 3: a newcomer overtakes busy users; round 2 starts in
    ascending order of last success."""
    sched = FairScheduler(capacity=2)
    log = []
    # round 1: A and B take the slots, newcomer C waits; A finishes first
    ta = await _spawn(sched, log, "A", 0.10)
    tb = await _spawn(sched, log, "B", 0.20)
    tc = await _spawn(sched, log, "C", 0.05)
    await asyncio.gather(ta, tb, tc)
    # successes: A@~0.10, C@~0.16, B@~0.20 -> queue order [A, C, B]
    assert sched.snapshot()["order"] == ["A", "C", "B"]

    # round 2: one request each; both slots free -> A and C start, B waits
    t2 = [
        await _spawn(sched, log, "A", 0.05),
        await _spawn(sched, log, "C", 0.05),
        await _spawn(sched, log, "B", 0.05),
    ]
    await asyncio.gather(*t2)
    starts = [e[1] for e in log if e[0] == "start"]
    assert starts == ["A", "B", "C", "A", "C", "B"]


@pytest.mark.asyncio
async def test_example4_error_does_not_move_user():
    """Example 4: after an error A stays at the head of the queue.

    History: successes A -> B -> C, queue order [A, B, C] (A oldest).
    Round: A fails, C holds the second slot for a long time. B and A2
    arrive. The slot freed by A's failure goes to A2 - A did not move back.
    """
    sched = FairScheduler(capacity=2)
    log = []
    h1 = await _spawn(sched, log, "A", 0.02)
    h2 = await _spawn(sched, log, "B", 0.02)
    h3 = await _spawn(sched, log, "C", 0.04)
    await asyncio.gather(h1, h2, h3)
    assert sched.snapshot()["order"] == ["A", "B", "C"]

    a_fail = await _spawn(sched, log, "A", 0.05, ok=False)  # A -> error
    c_long = await _spawn(sched, log, "C", 0.30, ok=True)   # C holds a slot
    b_new = await _spawn(sched, log, "B", 0.05, ok=True)
    a2 = await _spawn(sched, log, "A", 0.05, ok=True)
    await asyncio.gather(a_fail, c_long, b_new, a2)
    starts = [e[1] for e in log if e[0] == "start"]
    assert starts[-2:] == ["A", "B"]  # A2 before B: the error changed nothing


@pytest.mark.asyncio
async def test_error_position_stable_when_all_served():
    """A failed user keeps its position (last_success) untouched."""
    sched = FairScheduler(capacity=2)
    log = []
    # success history: A older than B (A finishes first)
    a1 = await _spawn(sched, log, "A", 0.05)
    b1 = await _spawn(sched, log, "B", 0.10)
    await asyncio.gather(a1, b1)
    assert sched.snapshot()["order"] == ["A", "B"]  # A is the oldest
    # B fails - position unchanged
    b2 = await _spawn(sched, log, "B", 0.05, ok=False)
    await asyncio.gather(b2)
    assert sched.snapshot()["order"] == ["A", "B"]


@pytest.mark.asyncio
async def test_example5_same_user_serialized():
    """Example 5: two requests of the same user are strictly sequential
    while the tier table caps every group at one request."""
    sched = FairScheduler(capacity=2, parallel_tiers={1: 1})
    log = []
    t1 = await _spawn(sched, log, "A", 0.05)
    t2 = await _spawn(sched, log, "A", 0.05)
    t3 = await _spawn(sched, log, "B", 0.05)
    await asyncio.gather(t1, t2, t3)
    starts = [e[1] for e in log if e[0] == "start"]
    assert starts == ["A", "B", "A"]


# ---------------------------------------------------------------- cancels

@pytest.mark.asyncio
async def test_cancelled_waiter_removed_from_queue():
    sched = FairScheduler(capacity=1)
    log = []
    holder = await _spawn(sched, log, "A", 0.10)
    doomed = await _spawn(sched, log, "B", 0.01)  # will be queued
    assert sched.snapshot()["pending"] == 1
    doomed.cancel()
    with pytest.raises(asyncio.CancelledError):
        await doomed
    assert sched.snapshot()["pending"] == 0
    c = await _spawn(sched, log, "C", 0.01)
    await asyncio.gather(holder, c)
    starts = [e[1] for e in log if e[0] == "start"]
    assert starts == ["A", "C"]


@pytest.mark.asyncio
async def test_wait_timeout_raises_and_slot_free():
    sched = FairScheduler(capacity=1, wait_timeout=0.05)
    log = []
    holder = await _spawn(sched, log, "A", 0.20)
    waiter = await _spawn(sched, log, "B", 0.01)
    with pytest.raises(QueueWaitTimeoutError):
        await waiter
    assert sched.snapshot()["pending"] == 0
    await asyncio.gather(holder)


@pytest.mark.asyncio
async def test_queue_full():
    sched = FairScheduler(capacity=1, max_pending=1)
    log = []
    holder = await _spawn(sched, log, "A", 0.10)
    ok_waiter = await _spawn(sched, log, "B", 0.01)  # fills the limit
    over = await _spawn(sched, log, "C", 0.01)
    with pytest.raises(QueueFullError):
        await over
    await asyncio.gather(holder, ok_waiter)


# ----------------------------------------------------------------- details

@pytest.mark.asyncio
async def test_newcomer_before_served_fifo_among_themselves():
    """Newcomers: before served users; among themselves by arrival, not LIFO."""
    sched = FairScheduler(capacity=1)
    log = []
    a1 = await _spawn(sched, log, "A", 0.05)
    await asyncio.gather(a1)                       # A becomes "served"
    holder = await _spawn(sched, log, "A", 0.08)   # A busy again
    tasks = [holder]
    for u in ("B", "C"):                           # newcomer B before C
        tasks.append(await _spawn(sched, log, u, 0.01))
    assert sched.snapshot()["order"] == ["B", "C", "A"]
    await asyncio.gather(*tasks)


@pytest.mark.asyncio
async def test_release_removes_the_request_that_actually_finished():
    """One group holding two slots, and the SHORT request finishes before
    the long one: its own row must be the one removed.  release() matches
    the info dict the caller handed to acquire (by identity); dropping the
    oldest entry instead would leave the finished request's row lingering
    as `running` (its answer was already delivered) while the still
    working one's row vanishes from the dashboard."""
    sched = FairScheduler(capacity=2, parallel_window_s=0)  # no cap: 2 slots
    long_info = {"session": "s-long"}
    short_info = {"session": "s-short"}
    t1 = asyncio.create_task(sched.acquire("A", info=long_info))
    await asyncio.sleep(STEP)
    t2 = asyncio.create_task(sched.acquire("A", info=short_info))
    await asyncio.sleep(STEP)
    assert [r["info"]["session"]
            for r in sched.snapshot()["users"][0]["running"]] == \
        ["s-long", "s-short"]
    # the SHORT request finishes first - its own row goes, the long one stays
    assert sched.release("A", ok=True, info=short_info) is True
    snap = sched.snapshot()
    assert [r["info"]["session"] for r in snap["users"][0]["running"]] == \
        ["s-long"]
    assert snap["inflight"] == 1
    # ...and the long one later, by its own info
    assert sched.release("A", ok=True, info=long_info) is True
    assert sched.snapshot()["inflight"] == 0
    await asyncio.gather(t1, t2)


@pytest.mark.asyncio
async def test_double_release_is_noop():
    sched = FairScheduler(capacity=2)
    assert sched.release("ghost", ok=True) is False
    await sched.acquire("A")
    assert sched.release("A", ok=True) is True
    assert sched.release("A", ok=True) is False
    assert sched.snapshot()["inflight"] == 0


@pytest.mark.asyncio
async def test_snapshot_carries_observation_info():
    """acquire(info=...) shows up in the snapshot: running + waiting rows."""
    sched = FairScheduler(capacity=1)
    t1 = await _spawn(sched, [], "A", 0.10,
                      info={"key": "jwt", "session": "chat-1"})
    await asyncio.sleep(STEP)
    t2 = await _spawn(sched, [], "B", 0.01,
                      info={"key": "sk:alias", "session": "doc-2"})
    snap = sched.snapshot()
    a = next(u for u in snap["users"] if u["user"] == "A")
    b = next(u for u in snap["users"] if u["user"] == "B")
    assert a["running"][0]["info"]["session"] == "chat-1"
    assert a["running"][0]["elapsed"] >= 0
    assert b["waiting_detail"][0]["info"]["key"] == "sk:alias"
    await asyncio.gather(t1, t2)
    snap = sched.snapshot()
    assert all(not u["running"] for u in snap["users"])


@pytest.mark.asyncio
async def test_passed_counts_requests_accepted_while_waiting():
    """info gains `passed`: how many requests were accepted into work (took
    a slot) while this one waited - 0 when it got a slot at once."""
    sched = FairScheduler(capacity=2)
    long_a, long_b = {"tag": "long-a"}, {"tag": "long-b"}
    a_info, b_info, c_info = {"tag": "a"}, {"tag": "b"}, {"tag": "c"}
    # two long requests fill the slots; A, B, C queue up behind them
    t1 = await _spawn(sched, [], "R1", 0.08, info=long_a)
    t2 = await _spawn(sched, [], "R2", 0.15, info=long_b)
    t3 = await _spawn(sched, [], "A", 0.01, info=a_info)
    t4 = await _spawn(sched, [], "B", 0.01, info=b_info)
    t5 = await _spawn(sched, [], "C", 0.01, info=c_info)
    await asyncio.gather(t1, t2, t3, t4, t5)
    assert long_a["passed"] == 0 and long_b["passed"] == 0
    assert a_info["passed"] == 0     # first to be accepted after arriving
    assert b_info["passed"] == 1     # A was accepted while B waited
    assert c_info["passed"] == 2     # A and B were accepted while C waited


@pytest.mark.asyncio
async def test_window_off_a_group_takes_all_slots():
    """Window off (QUEUE_PARALLEL_WINDOW_S=0): the tier check is off with
    it - one group's pile-up fills the queue no matter who else is
    around, its own requests still starting in arrival order."""
    sched = FairScheduler(capacity=2, parallel_window_s=0)
    log = []
    t = [await _spawn(sched, log, "U", 0.05),    # both slots at once
         await _spawn(sched, log, "U", 0.05),
         await _spawn(sched, log, "U", 0.01)]    # the third waits for a slot
    await asyncio.gather(*t)
    assert [e[1] for e in log if e[0] == "start"] == ["U", "U", "U"]


@pytest.mark.asyncio
async def test_window_off_newcomer_still_takes_the_next_slot():
    """With the check off the order between groups is unchanged: a
    newcomer stands ahead of the served group and takes the slot that
    frees first - even while that group holds every slot."""
    sched = FairScheduler(capacity=2, parallel_window_s=0)
    log = []
    first = await _spawn(sched, log, "U", 0.02)  # U earns its first success
    await asyncio.gather(first)
    t = [await _spawn(sched, log, "U", 0.05),    # U's pile-up takes both
         await _spawn(sched, log, "U", 0.05),
         await _spawn(sched, log, "C", 0.01)]    # newcomer: must wait
    snap = sched.snapshot()
    assert snap["order"] == ["C", "U"]           # newcomers stand ahead
    await asyncio.gather(*t)
    assert [e[1] for e in log if e[0] == "start"] == ["U", "U", "U", "C"]


@pytest.mark.asyncio
async def test_solo_group_takes_all_slots_by_default():
    """Default table (1 group -> all slots): a lone group's pile-up fills
    the whole queue; its own requests still start in arrival order."""
    sched = FairScheduler(capacity=4)
    log = []
    t = [await _spawn(sched, log, "U", 0.3),
         await _spawn(sched, log, "U", 0.3),
         await _spawn(sched, log, "U", 0.3),
         await _spawn(sched, log, "U", 0.3),
         await _spawn(sched, log, "U", 0.05)]    # the fifth waits (capacity)
    await asyncio.sleep(STEP * 3)
    snap = sched.snapshot()
    u = next(x for x in snap["users"] if x["user"] == "U")
    assert u["inflight"] == 4 and u["waiting"] == 1
    assert snap["parallel_cap"] == 0             # 1 group: all slots
    await asyncio.gather(*t)
    assert [e[1] for e in log if e[0] == "start"] == ["U"] * 5


@pytest.mark.asyncio
async def test_two_groups_get_two_slots_each_by_default():
    """Default table (2 groups -> 2 each): with capacity 4 both groups
    fill the queue two by two; each group's third request waits while
    the other's runs."""
    sched = FairScheduler(capacity=4)
    log = []
    t = [await _spawn(sched, log, "U", 0.3),     # U takes a slot (solo: all)
         await _spawn(sched, log, "V", 0.3),     # V takes one (slot-less first)
         await _spawn(sched, log, "U", 0.3),     # U doubles up (cap 2)...
         await _spawn(sched, log, "V", 0.3),     # ...and so does V
         await _spawn(sched, log, "U", 0.05),    # U's third: at the cap
         await _spawn(sched, log, "V", 0.05)]    # V's third: at its cap too
    await asyncio.sleep(STEP * 3)
    snap = sched.snapshot()
    u = next(x for x in snap["users"] if x["user"] == "U")
    v = next(x for x in snap["users"] if x["user"] == "V")
    assert u["inflight"] == 2 and u["waiting"] == 1
    assert v["inflight"] == 2 and v["waiting"] == 1
    assert snap["parallel_cap"] == 2 and snap["active_groups"] == 2
    await asyncio.gather(*t)
    assert len([e for e in log if e[0] == "start"]) == 6


@pytest.mark.asyncio
async def test_tiers_table_is_explicit_not_derived():
    """An explicit table wins over any guess from the slot count: here
    two groups get THREE slots each on an 8-slot queue."""
    sched = FairScheduler(capacity=8, parallel_tiers={1: 0, 2: 3})
    log = []
    t = [await _spawn(sched, log, "U", 0.3),     # U alone: all slots allowed
         await _spawn(sched, log, "V", 0.3),     # V takes a slot
         await _spawn(sched, log, "U", 0.3),     # U: 2 of its 3
         await _spawn(sched, log, "U", 0.3),     # U: 3 of its 3
         await _spawn(sched, log, "U", 0.05)]    # U's fourth: at the cap 3
    await asyncio.sleep(STEP * 3)
    snap = sched.snapshot()
    u = next(x for x in snap["users"] if x["user"] == "U")
    assert u["inflight"] == 3 and u["waiting"] == 1
    assert snap["parallel_cap"] == 3
    await asyncio.gather(*t)
    assert [e[1] for e in log if e[0] == "start"] == ["U", "V", "U", "U", "U"]


@pytest.mark.asyncio
async def test_groups_beyond_the_table_use_its_last_entry():
    """Three or more groups in the window: the table's last entry (1 slot
    each) applies - a second group's arrival holds every group's pile-up
    back at the slots it already holds."""
    sched = FairScheduler(capacity=4)            # default table 1:0, 2:2, 3:1
    log = []
    t = [await _spawn(sched, log, "U", 0.3),     # U alone: all slots
         await _spawn(sched, log, "V", 0.3),     # V takes a slot
         await _spawn(sched, log, "W", 0.3),     # W takes one: 3 groups
         await _spawn(sched, log, "U", 0.05)]    # U's second: cap is 1 now
    await asyncio.sleep(STEP * 3)
    snap = sched.snapshot()
    u = next(x for x in snap["users"] if x["user"] == "U")
    assert u["inflight"] == 1 and u["waiting"] == 1
    assert snap["parallel_cap"] == 1 and snap["active_groups"] == 3
    await asyncio.gather(*t)
    assert [e[1] for e in log if e[0] == "start"] == ["U", "V", "W", "U"]


def test_tiers_validation():
    """The tier table must start at 1 group and hold non-negative caps."""
    with pytest.raises(ValueError):
        FairScheduler(parallel_tiers={0: 1})
    with pytest.raises(ValueError):
        FairScheduler(parallel_tiers={1: -1})


@pytest.mark.asyncio
async def test_redispatch_refills_idle_slots_when_the_window_expires():
    """The heartbeat case: dispatch also runs when nothing arrives and
    nothing finishes - a window turning quiet with waiters queued and
    slots idle must refill them without waiting for the next event."""
    sched = FairScheduler(capacity=4, parallel_window_s=0.15,
                          parallel_tiers={1: 2, 2: 1})
    log = []
    holder = await _spawn(sched, log, "U", 0.5)  # U holds a slot
    other = await _spawn(sched, log, "V", 0.05)  # 2nd group: cap drops to 1
    await asyncio.gather(other)
    blocked = await _spawn(sched, log, "U", 0.05)   # crowded: waits
    await asyncio.sleep(0.2)                        # window expires, V gone
    snap = sched.snapshot()
    assert snap["pending"] == 1 and snap["inflight"] == 1
    assert snap["parallel_cap"] == 2                # quiet again: cap 2
    sched.redispatch()                              # the plugin's heartbeat
    snap = sched.snapshot()
    u = next(x for x in snap["users"] if x["user"] == "U")
    assert u["inflight"] == 2 and u["waiting"] == 0  # granted without events
    await asyncio.gather(holder, blocked)
    assert [e[1] for e in log if e[0] == "start"] == ["U", "V", "U"]


@pytest.mark.asyncio
async def test_freed_slot_goes_to_a_slotless_group_before_a_holder_doubles():
    """The a-b-a-c case: A holds a slot and queues a second request while
    D - holding none - waits. When C's slot frees, D takes it instead of
    A's second one (a holder must not cut ahead of a slot-less group);
    A2 starts afterwards, once a release lets the doubling through.
    Window off (static mode): only the two-pass order is what this test
    exercises - the cap never binds (A holds one, takes one more)."""
    sched = FairScheduler(capacity=3, parallel_window_s=0)
    log = []
    warm = [await _spawn(sched, log, "A", 0.02),   # A served first: ahead
            await _spawn(sched, log, "D", 0.02)]   # D served second: behind
    await asyncio.gather(*warm)
    t = [await _spawn(sched, log, "A", 0.4),      # A holds a slot
         await _spawn(sched, log, "B", 0.4),      # B holds a slot
         await _spawn(sched, log, "C", 0.15),     # C finishes first
         await _spawn(sched, log, "A", 0.05),     # A's second: must NOT cut in
         await _spawn(sched, log, "D", 0.05)]     # D's first: takes the slot
    await asyncio.gather(*t)
    starts = [e[1] for e in log if e[0] == "start"]
    assert starts == ["A", "D", "A", "B", "C", "D", "A"]


@pytest.mark.asyncio
async def test_holder_doubles_up_when_no_other_group_waits():
    """The flip side: B holds a slot but queues nothing, so A's second
    request takes the free slot right away. The window is quiet (two
    groups requested within it, the limit is 2), and the slot-less-first
    rule defers doubling only while OTHER groups wait."""
    sched = FairScheduler(capacity=3)
    log = []
    t = [await _spawn(sched, log, "A", 0.3),     # A holds a slot
         await _spawn(sched, log, "B", 0.3),     # B holds one, no waiters
         await _spawn(sched, log, "A", 0.05)]    # A's second: admitted at once
    await asyncio.sleep(STEP * 3)
    snap = sched.snapshot()
    a = next(u for u in snap["users"] if u["user"] == "A")
    assert a["inflight"] == 2 and a["waiting"] == 0
    await asyncio.gather(*t)
    assert [e[1] for e in log if e[0] == "start"] == ["A", "B", "A"]


@pytest.mark.asyncio
async def test_parked_waiter_does_not_block_doubling_up():
    """Capacity is never idled for an absent client: D's parked position
    stands ahead in line but cannot be granted, so when B releases, the
    free slot goes to A's second request instead of waiting for D.
    Window off: doubling is allowed, so only the park semantics are
    what this test exercises."""
    sched = FairScheduler(capacity=2, parallel_window_s=0, park_ttl=10)
    log = []
    tA = await _spawn(sched, log, "A", 0.3)      # A holds a slot (long)
    tB = await _spawn(sched, log, "B", 0.12)     # B frees FIRST: triggers
    tD = await _spawn(sched, log, "D", 0.05, key="fd")   # D waits
    tA2 = await _spawn(sched, log, "A", 0.05)    # A's second waits too
    await asyncio.sleep(STEP)
    tD.cancel()                                  # D's client drops -> parked
    await asyncio.sleep(STEP)
    snap = sched.snapshot()
    d = next(u for u in snap["users"] if u["user"] == "D")
    assert d["waiting"] == 1 and d["waiting_detail"][0]["parked"] is True
    await asyncio.gather(tA, tB, tA2)
    # B's release lets A DOUBLE UP (A still holds its first slot); the
    # parked D ahead in line does not block it
    assert [e[1] for e in log if e[0] == "start"] == ["A", "B", "A"]


@pytest.mark.asyncio
async def test_crowded_window_holds_a_group_back_below_capacity():
    """A table capping every group at one slot holds a pile-up at ONE
    request even with free capacity: C (a newcomer, ahead in line) takes
    a slot, U holds the other - U's second and third requests wait while
    slots stay free. They start one by one as U's own request finishes
    (slot-less first)."""
    sched = FairScheduler(capacity=4, parallel_tiers={1: 1})
    log = []
    t = [await _spawn(sched, log, "C", 0.3),     # newcomer: takes a slot
         await _spawn(sched, log, "U", 0.2),     # U takes the other slot...
         await _spawn(sched, log, "U", 0.2),     # ...the second WAITS (crowded)
         await _spawn(sched, log, "U", 0.2)]     # ...and so does the third
    await asyncio.sleep(STEP * 4)
    snap = sched.snapshot()
    u = next(x for x in snap["users"] if x["user"] == "U")
    c = next(x for x in snap["users"] if x["user"] == "C")
    assert u["inflight"] == 1 and u["waiting"] == 2  # held back, not 3
    assert c["inflight"] == 1 and snap["parallel_cap"] == 1
    await asyncio.gather(*t)
    assert [e[1] for e in log if e[0] == "start"] == ["C", "U", "U", "U"]


@pytest.mark.asyncio
async def test_parked_head_does_not_block_the_groups_live_waiters():
    """The production case: one user runs several agents, so their
    requests share one queue group. When one agent's client drops while
    waiting, its position parks (rule 6) - and must NOT idle the group:
    the freed slot goes to the group's LIVE waiter while the parked
    place stays put for the retry, and the reattached retry is served
    from its place next."""
    sched = FairScheduler(capacity=1, park_ttl=10)
    log = []
    holder = await _spawn(sched, log, "H", 0.25)          # holds the slot
    ghost = await _spawn(sched, log, "U", 0.05, key="fg")   # U's first: waits
    live = await _spawn(sched, log, "U", 0.05, key="fl")    # U's live second
    await asyncio.sleep(STEP)
    ghost.cancel()                                       # client drops -> park
    with pytest.raises(asyncio.CancelledError):
        await ghost
    snap = sched.snapshot()
    u = next(x for x in snap["users"] if x["user"] == "U")
    assert u["waiting"] == 2                             # parked + live queued
    assert u["waiting_detail"][0]["parked"] is True
    await asyncio.gather(holder, live)
    # the freed slot went to U's LIVE waiter; the ghost never ran
    assert [e[1] for e in log if e[0] == "start"] == ["H", "U"]
    snap = sched.snapshot()
    u = next(x for x in snap["users"] if x["user"] == "U")
    assert u["waiting"] == 1 and u["waiting_detail"][0]["parked"] is True
    # the retry reattaches to the parked place and is served from it
    retry = await _spawn(sched, log, "U", 0.05, key="fg")
    await asyncio.sleep(STEP)
    snap = sched.snapshot()
    u = next(x for x in snap["users"] if x["user"] == "U")
    assert u["inflight"] == 1 and u["waiting"] == 0      # reattached and running
    await asyncio.gather(retry)
    assert [e[1] for e in log if e[0] == "start"] == ["H", "U", "U"]


# --------------------------------------------------- parked positions (reconnect)

@pytest.mark.asyncio
async def test_identical_retry_takes_over_ghost_waiter():
    """The real-world case: the client's connection died but the server did
    not notice (the waiter keeps its place); the client reconnects and sends
    the same request. The retry takes over the old entry - the ghost is
    cancelled, the queue place and order are kept, no double queuing."""
    sched = FairScheduler(capacity=1)
    log = []
    tA = await _spawn(sched, log, "A", 0.25)               # holds the slot
    tB = await _spawn(sched, log, "B", 0.05, key="fb")     # waiter to ghost
    tC = await _spawn(sched, log, "C", 0.05, key="fc")     # queues behind B
    await asyncio.sleep(STEP)
    tB2 = await _spawn(sched, log, "B", 0.05, key="fb")    # identical retry
    await asyncio.sleep(STEP)
    assert tB.cancelled()                                  # ghost cancelled
    b = next(u for u in sched.snapshot()["users"] if u["user"] == "B")
    assert b["waiting"] == 1                               # no double entry
    await asyncio.gather(tA, tB2, tC)
    starts = [e[1] for e in log if e[0] == "start"]
    assert starts == ["A", "B", "C"]                       # B kept its place


@pytest.mark.asyncio
async def test_parked_position_survives_disconnect_and_retry_reattaches():
    """Client vanishes while waiting -> the entry stays parked (place held);
    an identical retry (same key) continues from that place, not the tail."""
    sched = FairScheduler(capacity=1, park_ttl=10)
    log = []
    tA = await _spawn(sched, log, "A", 0.25)              # holds the slot
    tB = await _spawn(sched, log, "B", 0.05, key="fb")    # waiting
    tC = await _spawn(sched, log, "C", 0.05, key="fc")    # waiting behind B
    await asyncio.sleep(STEP)
    tB.cancel()                                           # disconnect
    await asyncio.sleep(STEP)
    snap = sched.snapshot()
    assert snap["pending"] == 2                           # B not dropped
    b = next(u for u in snap["users"] if u["user"] == "B")
    assert b["waiting"] == 1
    assert b["waiting_detail"][0]["parked"] is True

    tB2 = await _spawn(sched, log, "B", 0.05, key="fb")   # identical retry
    await asyncio.sleep(STEP)
    b = next(u for u in sched.snapshot()["users"] if u["user"] == "B")
    assert b["waiting_detail"][0]["parked"] is False      # reattached in place

    await asyncio.gather(tA, tB2, tC)
    starts = [e[1] for e in log if e[0] == "start"]
    assert starts == ["A", "B", "C"]                      # B kept its place


@pytest.mark.asyncio
async def test_parked_position_expires_after_ttl():
    sched = FairScheduler(capacity=1, park_ttl=0.05)
    log = []
    tA = await _spawn(sched, log, "A", 0.25)
    tB = await _spawn(sched, log, "B", 0.05, key="fb")
    await asyncio.sleep(STEP)
    tB.cancel()
    await asyncio.sleep(STEP)
    assert sched.snapshot()["pending"] == 1               # parked
    await asyncio.sleep(0.08)                             # TTL elapses
    tD = await _spawn(sched, log, "D", 0.05, key="fd")    # dispatch purges
    snap = sched.snapshot()
    b = next((u for u in snap["users"] if u["user"] == "B"), None)
    assert b is None or b["waiting"] == 0
    await asyncio.gather(tA, tD)
    starts = [e[1] for e in log if e[0] == "start"]
    assert starts == ["A", "D"]


@pytest.mark.asyncio
async def test_no_park_without_park_ttl_position_dropped_on_cancel():
    """Default scheduler (park_ttl=None): cancelled waiters leave at once."""
    sched = FairScheduler(capacity=1)
    tA = await _spawn(sched, [], "A", 0.10)
    tB = await _spawn(sched, [], "B", 0.01, key="fb")
    await asyncio.sleep(STEP)
    tB.cancel()
    await asyncio.sleep(STEP)
    assert sched.snapshot()["pending"] == 0
    await asyncio.gather(tA)
