"""Regenerate docs/dashboard-preview.png for the READMEs.

Runs the real dashboard page against a synthetic queue state that shows
every current feature, and screenshots it with headless chromium:
the active-limits line, two running rows of one group (the per-group cap),
the free-slot row, the capped waiter beside it, a parked place holding its
number, and a history table whose VRAM-hit column stays hidden because the
backend reports none.  Usage (from the repository root):

    PYTHONPATH=. .venv/bin/python tools/make_preview.py

Set SHOT_MODE=serve to keep the page up on :4011 for manual inspection.
"""

import asyncio
import os
import shutil
import tempfile
import time
import urllib.request
from pathlib import Path

import uvicorn

from fair_queue.scheduler import FairScheduler
from fair_queue.ui import create_app

OUT = str(Path(__file__).resolve().parent.parent / "docs" /
          "dashboard-preview.png")


async def main():
    a = FairScheduler(capacity=4, park_ttl=120)
    b = FairScheduler(capacity=2, park_ttl=120)
    held = []
    # the User column shows the caller's email when LiteLLM knows one, so
    # the synthetic rows carry it (.invalid: a reserved, never-routable TLD)
    for info in ({"user": "alice", "email": "alice@example.invalid",
                  "session": "chat-a1"},
                 {"user": "bob", "email": "bob@example.invalid",
                  "session": "chat-a3"},
                 {"user": "carol", "email": "carol@example.invalid",
                  "session": "chat-a5"}):
        held.append(asyncio.create_task(
            a.acquire(info["user"], dict(info))))
        await asyncio.sleep(0.05)
    # three groups requested within the window: it is crowded, so alice's
    # second chat waits while a slot sits idle (parallel off)
    held.append(asyncio.create_task(
        a.acquire("alice", {"user": "alice",
                            "email": "alice@example.invalid",
                            "session": "chat-a2"})))
    await asyncio.sleep(0.05)

    for info in ({"user": "frank", "email": "frank@example.invalid",
                  "session": "chat-b1"},
                 {"user": "gina", "email": "gina@example.invalid",
                  "session": "chat-b2"}):
        held.append(asyncio.create_task(
            b.acquire(info["user"], dict(info))))
        await asyncio.sleep(0.05)
    # erin drops while B is full: the place stays parked for an identical retry
    ghost = asyncio.create_task(
        b.acquire("erin", {"user": "erin",
                           "email": "erin@example.invalid",
                           "session": "chat-b4"},
                  key="fp-erin"))
    await asyncio.sleep(0.05)
    ghost.cancel()
    try:
        await ghost
    except asyncio.CancelledError:
        pass
    held.append(asyncio.create_task(
        b.acquire("hana", {"user": "hana",
                           "email": "hana@example.invalid",
                           "session": "chat-b3"})))
    await asyncio.sleep(0.05)

    now = time.time()

    def row(mins_ago, model, user, key, session, wait, work, passed,
            stream, p, c, cached, pre, dec, ok=True, err=None):
        return {"ts": now - mins_ago * 60, "model": model, "user": user,
                "email": user + "@example.invalid",
                "key": key, "session": session, "wait": wait,
                "seconds": work, "passed": passed, "stream": stream,
                "usage": {"p": p, "c": c, "cached": cached},
                "spd_pre": pre, "spd_dec": dec,
                "hit": None, "pcie": None,          # backend reports none
                "ok": ok, "err": err}

    hist = [
        row(2, "qwen4-35b-a3b", "alice", "sk:alias", "chat-a2", 0.0,
            120.4, 0, 1, 84210, 312, 84000, 478.2, 19.4),
        row(5, "qwen4-35b-a3b", "bob", "sk:alias", "chat-a3", 0.2,
            136.0, 1, 1, 12084, 1024, 3000, 421.0, 110.2),
        row(9, "qwen3.6-mini", "carol", "sk:agent", "chat-b0", 0.0,
            210.3, 2, 0, 4420, 288, 0, 398.5, 92.1),
        row(14, "qwen3.6-mini", "dave", "sk:agent", "chat-b1", 1.4,
            8.9, 0, 0, 410, 128, 410, 352.0, 88.4),
        row(19, "qwen3.6-mini", "gina", "sk:agent", "chat-b2", 0.1,
            24.4, 1, 1, 240, 64, 0, 310.2, 87.9),
        row(23, "qwen4-35b-a3b", "erin", "sk:alias", "chat-a5", 0.3,
            5.2, 0, 1, 1200, 0, 0, None, None, ok=False,
            err="client aborted or stream error"),
    ]

    app = create_app(
        lambda: {"qwen4-35b-a3b": a, "qwen3.6-mini": b},
        group_by="user", history_provider=lambda: hist,
        limits={"group_by": "user", "parallel_window_s": 480.0,
                "parallel_tiers": {"1": 0, "2": 2, "3": 1},
                "max_pending": 64,
                "wait_timeout": 900.0, "park_ttl": 120.0})
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1",
                                           port=4011, log_level="error"))
    serving = asyncio.create_task(server.serve())
    # wait until the port really answers, not just "a second passed"
    for _ in range(60):
        try:
            urllib.request.urlopen("http://127.0.0.1:4011/queue/stats",
                                   timeout=1)
            break
        except Exception:
            await asyncio.sleep(0.5)
    if os.environ.get("SHOT_MODE") == "serve":
        print("serving on :4011", flush=True)
        await asyncio.Event().wait()      # stay up until killed
    # fresh profile dir: a stale lock from a killed chromium blanks shots
    prof = tempfile.mkdtemp(prefix="chrome-prof-")
    shot = ["chromium", "--headless=new", "--no-sandbox", "--disable-gpu",
            "--disable-dev-shm-usage", "--no-first-run",
            "--user-data-dir=" + prof,
            "--hide-scrollbars", "--window-size=1440,1020"]
    for budget in ("6000", "9000", "12000"):
        # async: a blocking subprocess.run would freeze this event loop -
        # and uvicorn, serving the page to chromium, lives in it
        proc = await asyncio.create_subprocess_exec(
            *shot, f"--timeout={budget}", f"--screenshot={OUT}",
            "http://127.0.0.1:4011/queue")
        await proc.wait()
        if os.path.getsize(OUT) > 50_000:   # a rendered page, not a blank
            break
    shutil.rmtree(prof, ignore_errors=True)
    server.should_exit = True
    await serving


asyncio.run(main())
print("preview written to", OUT)