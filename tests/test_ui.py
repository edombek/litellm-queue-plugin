"""Tests for the read-only dashboard (FastAPI app over the scheduler)."""

import httpx
import pytest

from fair_queue.scheduler import FairScheduler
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
            {"model": "model-a", "capacity": 1, "inflight": 1, "pending": 1}
        ]

        by_state = {row["state"] for row in data["rows"]}
        assert by_state == {"running", "waiting"}
        run = next(r_ for r_ in data["rows"] if r_["state"] == "running")
        wait = next(r_ for r_ in data["rows"] if r_["state"] == "waiting")
        assert run["model"] == "model-a"
        assert (run["user"], run["key"], run["session"]) == ("vasya", "jwt", "chat-7f")
        assert (wait["user"], wait["session"], wait["pos"]) == ("petya", "doc-9", 1)

        page = await c.get("/queue")
        assert page.status_code == 200
        assert "LiteLLM request queue" in page.text

    await asyncio.gather(t1, t2)
