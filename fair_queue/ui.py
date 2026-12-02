"""Read-only realtime dashboard for the fair queue(s).

Runs INSIDE the LiteLLM proxy process (started lazily by the plugin), so it
reads scheduler state directly - no polling of external APIs. One queue exists
per queued model; the page shows them all.

Routes:
  GET /queue        HTML page (auto-refresh via SSE)
  GET /queue/stats  JSON snapshot
  GET /queue/events SSE stream, one snapshot per second

No authentication by design: view-only statistics (model, user, key label,
hashed session id, state, elapsed time). Session ids are shown as a short
SHA-256 hash - enough to recognize a session, impossible to read the client's
original id. Never exposes prompts or tokens.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from collections import deque
from typing import Any, Callable

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse

REFRESH_SECONDS = 1.0


def _hash_session(session: str) -> str:
    """Session ids are shown as a short hash: the dashboard can correlate
    sessions across rows but never reveals the client's real id."""
    if not session:
        return ""
    return hashlib.sha256(session.encode("utf-8")).hexdigest()[:8]

_PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>LiteLLM request queue</title>
<style>
  body { font-family: ui-monospace, Menlo, Consolas, monospace;
         background: #101418; color: #d8dee4; margin: 2rem; }
  h1 { font-size: 1.1rem; font-weight: 600; }
  #summary { color: #8b949e; margin-bottom: 1rem; }
  table { border-collapse: collapse; width: 100%; max-width: 1000px; }
  th, td { text-align: left; padding: .35rem .7rem;
           border-bottom: 1px solid #21262d; }
  th { color: #8b949e; font-weight: 500; }
  .run  { color: #3fb950; }
  .wait { color: #d29922; }
  .pos  { color: #8b949e; }
  #status.disconnected { color: #f85149; }
  footer { color: #484f58; margin-top: 1.5rem; font-size: .8rem; }
</style>
</head>
<body>
<h1>LiteLLM request queue</h1>
<div id="summary">connecting...</div>
<table>
  <thead><tr><th>#</th><th>Model</th><th>User</th><th>Key</th>
             <th>Session (hash)</th><th>State</th><th>Time</th></tr></thead>
  <tbody id="rows"></tbody>
</table>
<div id="status"></div>
<footer>View-only snapshot of the in-proxy request queues
(one queue per queued model; capacity-limited slots, per-user FIFO,
fair rotation by last success). The # column is the predicted order in
which waiting requests will start: the dispatcher skips users that are
already running, so waiting rows are not grouped per user.</footer>
<script>
function fmt(s) {
  s = Math.round(s || 0);
  return Math.floor(s / 60) + ":" + String(s % 60).padStart(2, "0");
}
function render(d) {
  document.getElementById("summary").textContent = d.models.map((m) =>
    m.model + ": " + m.inflight + "/" + m.capacity +
    " busy, waiting " + m.pending).join(" - ");
  const esc = (x) => String(x ?? "").replace(/[&<>"]/g,
    (c) => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]));
  document.getElementById("rows").innerHTML = d.rows.map((r) =>
    "<tr><td class=pos>" + (r.pos ?? "") + "</td><td>" + esc(r.model) +
    "</td><td>" + esc(r.user) +
    "</td><td>" + esc(r.key) + "</td><td>" + esc(r.session) +
    "</td><td class=" + (r.state === "running" ? "run>running" : "wait>waiting") +
    "</td><td>" + fmt(r.seconds) + (r.state === "running" ? " in work" : " waiting") +
    "</td></tr>").join("");
}
function connect() {
  const es = new EventSource("/queue/events");
  es.onmessage = (e) => { render(JSON.parse(e.data));
    document.getElementById("status").textContent = ""; };
  es.onerror = () => {
    document.getElementById("status").className = "disconnected";
    document.getElementById("status").textContent =
      "disconnected - retrying...";
    es.close(); setTimeout(connect, 2000);
  };
}
connect();
</script>
</body>
</html>
"""


def _predict(snap: dict) -> list[tuple[str, int]]:
    """Predict the real start order of the waiting requests.

    The queue is a list of USERS and the dispatcher skips a user that is
    already running (strict one-request-per-user rule), so the waiters of
    a busy user actually start AFTER the waiters of users queued behind
    them. A plain per-user listing hides this. The simulation replays the
    dispatch loop on the snapshot: scan users in queue order, take the
    first one that is idle and has waiters; when no slot is free assume
    the oldest running request finishes successfully - it moves that user
    to the tail (fair rotation) and frees the slot.

    Returns [(user, index-in-that-user's-waiting_detail), ...] in the
    predicted start order.
    """
    users = {u["user"]: u for u in snap["users"]}
    order = [u["user"] for u in snap["users"]]
    waiters = {name: list(range(len(u["waiting_detail"])))
               for name, u in users.items()}
    running = {name: bool(u["running"]) for name, u in users.items()}
    inflight, capacity = snap["inflight"], snap["capacity"]

    # running requests finish oldest-start first; each started request
    # completes after everything already running (FIFO completion guess)
    finishing = deque(
        sorted((n for n in order if running[n]),
               key=lambda n: -(users[n]["running"] or {}).get("elapsed", 0))
    )

    predicted: list[tuple[str, int]] = []
    while any(waiters[n] for n in order):
        while inflight < capacity:
            pick = next((n for n in order if waiters[n] and not running[n]),
                        None)
            if pick is None:
                break
            predicted.append((pick, waiters[pick].pop(0)))
            running[pick] = True
            inflight += 1
            finishing.append(pick)
        if finishing:
            done = finishing.popleft()
            running[done] = False
            inflight -= 1
            order.remove(done)
            order.append(done)      # success -> tail of the user queue
        else:
            break                   # nothing can make progress
    return predicted


def _rows(model: str, scheduler: Any) -> list[dict]:
    """Flatten one snapshot: running first, then waiting in PREDICTED
    start order (global position, not grouped per user)."""
    snap = scheduler.snapshot()
    rows = []
    for u in snap["users"]:
        if u["running"]:
            info = u["running"]["info"] or {}
            rows.append({
                "pos": None,
                "model": model,
                "user": u["user"],
                "key": info.get("key", ""),
                "session": _hash_session(info.get("session", "")),
                "state": "running",
                "seconds": u["running"]["elapsed"],
            })
    users = {u["user"]: u for u in snap["users"]}
    for pos, (user, wi) in enumerate(_predict(snap), start=1):
        w = users[user]["waiting_detail"][wi]
        info = w["info"] or {}
        rows.append({
            "pos": pos,
            "model": model,
            "user": user,
            "key": info.get("key", ""),
            "session": _hash_session(info.get("session", "")),
            "state": "waiting",
            "seconds": w["waited"],
        })
    return rows


def create_app(schedulers_provider: Callable[[], dict[str, Any]]) -> FastAPI:
    """schedulers_provider returns {model_name: FairScheduler} on each call."""
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    def stats() -> dict:
        models, rows = [], []
        for name, sched in sorted(schedulers_provider().items()):
            snap = sched.snapshot()
            models.append({
                "model": name,
                "capacity": snap["capacity"],
                "inflight": snap["inflight"],
                "pending": snap["pending"],
            })
            rows.extend(_rows(name, sched))
        return {"models": models, "rows": rows, "ts": time.time()}

    @app.get("/queue")
    async def page() -> HTMLResponse:
        return HTMLResponse(_PAGE)

    @app.get("/queue/stats")
    async def stats_endpoint() -> JSONResponse:
        return JSONResponse(stats())

    @app.get("/queue/events")
    async def events() -> StreamingResponse:
        async def stream():
            while True:
                yield f"data: {json.dumps(stats())}\n\n"
                await asyncio.sleep(REFRESH_SECONDS)

        return StreamingResponse(
            stream(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    return app
