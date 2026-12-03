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
from typing import Any, Callable, Optional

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
  table { border-collapse: collapse; width: 100%; max-width: 1800px; }
  th, td { text-align: left; padding: .3rem .55rem;
           border-bottom: 1px solid #21262d;
           /* 17 columns must not fold into each other: a cell keeps its
              text on one line, the page scrolls sideways if it must */
           white-space: nowrap; }
  th { color: #b6c2cf; font-weight: 500; vertical-align: top; }
  /* headers keep their own band (apart from the body tints) but alternate
     shade column by column: equal shades made the columns run together.
     The sub-header row sits a tone deeper under its spanning parent. */
  th.ha { background: #1d2836; }
  th.hb { background: #26344a; }
  th.sa { background: #16202c; }
  th.sb { background: #1b2635; }
  thead th { border-bottom: 1px solid #33455c; }
  #hist thead tr.sub th, thead tr:last-child th,
  #hist thead th.rs { border-bottom: 2px solid #33455c; }
  #hist thead tr.sub th { font-size: .72rem; color: #6e7681;
                          font-weight: 400; padding-top: 0;
                          vertical-align: top; }
  .run  { color: #3fb950; }
  .wait { color: #d29922; }
  .err  { color: #f85149; }
  .pos  { color: #8b949e; }
  .ctx  { color: #8b949e; }
  .hl   { background: #1d2a3a !important; border-radius: 3px; }
  /* alternating tints by row AND column: with so many columns the eye
     needs a checkerboard to follow one cell across and down */
  tbody tr:nth-child(odd)  td:nth-child(odd)
                        { background: #11151a; }
  tbody tr:nth-child(odd)  td:nth-child(even)
                        { background: #161c23; }
  tbody tr:nth-child(even) td:nth-child(odd)
                        { background: #161c23; }
  tbody tr:nth-child(even) td:nth-child(even)
                        { background: #1b222b; }
  h2 { font-size: .95rem; font-weight: 600; color: #8b949e;
       margin-top: 1.6rem; }
  #histlegend { color: #6e7681; font-size: .78rem; margin: 0 0 .6rem;
                max-width: 1000px; }
  #status.disconnected { color: #f85149; }
  footer { color: #484f58; margin-top: 1.5rem; font-size: .8rem; }
</style>
</head>
<body>
<h1>LiteLLM request queue</h1>
<div id="summary">connecting...</div>
<table>
  <thead><tr><th class=ha title="predicted start position inside that model's queue (each queued model numbers its own line); a parked row keeps its place, so its number applies once the retry reattaches">#</th>
             <th class=hb>Model</th><th id="th-user" class="ha" title="queue identity (its header cell is marked)">User</th>
             <th id="th-key" class=hb>Key</th><th id="th-session" class=ha title="session id, shown as a SHA-256 hash">Session</th>
             <th class=hb>State</th><th class=ha title="running: time in work; waiting: time in queue">Time</th></tr></thead>
  <tbody id="rows"></tbody>
</table>
<h2>History (last requests)</h2>
<div id="histlegend">Time: when the request finished &middot; Wait: time spent
waiting for a slot &middot; Work: time holding the slot &middot; Queue at
arrival: how many requests were already waiting when this one entered the
queue (ahead) and how many of the slots were busy (busy) &middot;
Strm: streaming request &middot; Tokens: how many tokens the prompt and
the answer took (counted by the backend) &middot; Speed, t/s: how fast the
backend read the prompt (prefill) and wrote the answer (decode) &middot;
Cache: share of the prompt the
backend served from its KV cache &middot; VRAM hit: share of the model's
expert lookups answered from graphics memory (+N% pci = read over the bus,
slower) &middot; Result: done or error (hover for message)</div>
<table id="hist">
  <thead><tr><th rowspan=2 class="ha rs" title="finish time (browser clock)">Time</th>
             <th rowspan=2 class="hb rs">Model</th><th rowspan=2 class="ha rs" id="h-user">User</th>
             <th rowspan=2 class="hb rs" id="h-key">Key</th><th rowspan=2 class="ha rs" id="h-session" title="session id, shown as a SHA-256 hash">Session</th>
             <th rowspan=2 class="hb rs" title="seconds waiting for a slot">Wait</th>
             <th rowspan=2 class="ha rs" title="seconds holding the slot">Work</th>
             <th colspan=2 class=hb title="the queue as it was when this request arrived">Queue at arrival</th>
             <th rowspan=2 class="ha rs" title="streaming request">Strm</th>
             <th colspan=2 class=hb title="tokens counted by the backend: the prompt and the answer">Tokens</th>
             <th colspan=2 class=ha title="tokens per second measured by the backend: reading the prompt (prefill) and writing the answer (decode)">Speed, t/s</th>
             <th rowspan=2 class="hb rs" title="share of the prompt the backend took from its KV cache">Cache</th>
             <th rowspan=2 class="ha rs vram" title="share of the model's expert lookups the backend served straight from VRAM; +N% pci = the rest read over the bus instead (backend-reported, empty without QUEUE_BACKEND_STATS_URL)">VRAM hit</th>
             <th rowspan=2 class="hb rs" title="done, or error with message on hover">Result</th></tr>
        <tr class=sub><th class=sb title="requests already waiting when this one arrived">ahead</th>
            <th class=sa title="how many slots were busy when this request arrived">busy</th>
            <th class=sb title="prompt tokens">prompt</th>
            <th class=sa title="generated (completion) tokens">answer</th>
            <th class=sb title="prefill: how fast the backend read the prompt">prefill</th>
            <th class=sa title="decode: how fast it wrote the answer">decode</th></tr></thead>
  <tbody id="hrows"></tbody>
</table>
<div id="status"></div>
<footer>View-only snapshot of the in-proxy request queues
(one queue per queued model; capacity-limited slots, per-group FIFO,
fair rotation by last success; each model has QUEUE_CAPACITY slots). Rows
are ordered: running first, then
waiting, then parked. The # column is the predicted start position inside
that model's queue, so two models can both show a #1. A parked row (its
client dropped) keeps its place in line and shows its number too: it
becomes a real waiting request the moment the retry reattaches, and
disappears when QUEUE_PARK_TTL expires. The header cell in the other shade
marks the column the queue is built on (QUEUE_GROUP_BY); rows are not tinted
by it. Session ids are shown as SHA-256 hashes.</footer>
<script>
function fmt(s) {
  s = Math.round(s || 0);
  return Math.floor(s / 60) + ":" + String(s % 60).padStart(2, "0");
}
function fmtTime(ts) {
  if (ts == null) return "";
  return new Date(ts * 1000)
    .toLocaleTimeString([], {hour: "2-digit", minute: "2-digit",
                             second: "2-digit"});
}
function fmtNum(n) {
  if (n == null) return "";
  return n.toLocaleString("en-US");   // full digits
}
function fmtTok(n) {
  // token counts are what makes this table wide, so on screen they are short
  // (73,631 -> 74K, 1,240,000 -> 1.2M); under 10K the number is already short
  // enough to keep exact.  The exact count is in the cell tooltip, and the
  // CSV log always stores full integers: shortening happens on screen only.
  if (n == null) return "";
  if (n >= 1e6) return (n / 1e6).toFixed(1) + "M";
  if (n >= 1e4) return Math.round(n / 1e3) + "K";
  return n.toLocaleString("en-US");
}
function render(d) {
  const mode = d.group_by || "user";
  document.getElementById("summary").textContent =
    d.models.map((m) =>
      m.model + ": " + m.inflight + " busy, waiting "
      + m.pending).join(" - ") +
    "  |  queue by: " + mode;
  // the queue identity is marked in the live table's header cell only: no
  // tint over the rows, and none at all in the history (a log, not a queue)
  for (const col of ["user", "key", "session"]) {
    // toggle, not className =: the header cells keep their shade classes
    document.getElementById("th-" + col)
      .classList.toggle("hl", col === mode);
  }
  const esc = (x) => String(x ?? "").replace(/[&<>"]/g,
    (c) => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]));
  document.getElementById("rows").innerHTML = d.rows.map((r) =>
    "<tr><td class=pos>" + (r.pos ?? "") + "</td><td>" + esc(r.model) +
    "</td><td>" + esc(r.user) +
    "</td><td>" + esc(r.key) +
    "</td><td>" + esc(r.session) +
    "</td><td class=" + (r.state === "running" ? "run>running"
      : r.state === "parked" ? "wait>parked" : "wait>waiting") +
    "</td><td>" + fmt(r.seconds) +
    "</td></tr>").join("");
  document.getElementById("hrows").innerHTML = (d.history || []).map((r) => {
    const tok = (v) => (v == null ? "" : fmtTok(v));
    // hovering the shortened number reveals the exact count
    const exact = (v) => (v == null ? "" : ": " + fmtNum(v));
    const ch = (r.usage && r.usage.cached != null && r.usage.p) ?
      Math.round(100 * r.usage.cached / r.usage.p) + "%" : "";
    const rpref = r.spd_pre == null ? "" : Math.round(r.spd_pre);
    const rdec = r.spd_dec == null ? "" : Math.round(r.spd_dec);
    const vram = r.hit == null ? "" :
      (100 * r.hit).toFixed(1) + "%" +
      (r.pcie > 0 ? " +" + (100 * r.pcie).toFixed(1) + "% pci" : "");
    return "<tr><td class=pos>" + fmtTime(r.ts) + "</td><td>" + esc(r.model) +
      "</td><td>" + esc(r.user) +
      "</td><td>" + esc(r.key) +
      "</td><td>" + esc(r.session) +
      "</td><td class=ctx>" + fmt(r.wait) +
      "</td><td class=ctx>" + fmt(r.work) +
      "</td><td class=ctx title='requests already waiting at arrival'>" +
        (r.ahead == null ? "" : r.ahead) +
      "</td><td class=ctx title='busy slots when this request arrived'>" +
        (r.busy == null ? "" : r.busy) +
      "</td><td>" + (r.stream ? "yes" : "") +
      "</td><td class=ctx title='prompt tokens" +
        exact(r.usage && r.usage.p) + "'>" + tok(r.usage && r.usage.p) +
      "</td><td class=ctx title='completion tokens" +
        exact(r.usage && r.usage.c) + "'>" + tok(r.usage && r.usage.c) +
      "</td><td class=ctx title='prompt tokens per second'>" + rpref +
      "</td><td class=ctx title='completion tokens per second'>" + rdec +
      "</td><td class=ctx title='prompt tokens served from KV cache'>" + ch +
      "</td><td class='ctx vram' title='expert lookups answered from VRAM'>" + vram +
      "</td><td class=" + (r.ok ? "run" : "err") +
        (r.ok ? "" : " title='" + esc(r.err || "") + "'") + ">" +
        (r.ok ? "done" : esc(String(r.err || "").slice(0, 30))) +
      "</td></tr>";
  }).join("");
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


def _predict(snap: dict, include_parked: bool = False) -> list[tuple[str, int]]:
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
    predicted start order.  include_parked also lines up parked positions:
    they hold their place in line, so the # column shows where they stand
    even while they wait for their retry.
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
    parked = {name: [w.get("parked") for w in u["waiting_detail"]]
              for name, u in users.items()}
    while any(waiters[n] for n in order):
        while inflight < capacity:
            pick, wi = None, None
            for n in order:
                if running[n]:
                    continue
                # parked positions cannot start until reattached/expired,
                # but they do keep their place in line
                idx = next((i for i in waiters[n]
                            if include_parked or not parked[n][i]), None)
                if idx is not None:
                    pick, wi = n, idx
                    break
            if pick is None:
                break
            waiters[pick].remove(wi)
            predicted.append((pick, wi))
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
    start order (global position, not grouped per user).

    The scheduler is keyed by the queue identity (user/key/session per
    QUEUE_GROUP_BY); the row shows the human-readable user label from
    info when present, never a raw session id.
    """
    snap = scheduler.snapshot()
    rows = []
    for u in snap["users"]:
        if u["running"]:
            info = u["running"]["info"] or {}
            rows.append({
                "pos": None,
                "model": model,
                "user": info.get("user") or u["user"],
                "key": info.get("key", ""),
                "session": _hash_session(info.get("session", "")),
                "state": "running",
                "seconds": u["running"]["elapsed"],
            })
    users = {u["user"]: u for u in snap["users"]}
    listed = set()
    for pos, (user, wi) in enumerate(_predict(snap, include_parked=True),
                                     start=1):
        w = users[user]["waiting_detail"][wi]
        listed.add((user, wi))
        info = w["info"] or {}
        rows.append({
            "pos": pos,
            "model": model,
            "user": info.get("user") or user,
            "key": info.get("key", ""),
            "session": _hash_session(info.get("session", "")),
            "state": "parked" if w.get("parked") else "waiting",
            "seconds": w["waited"],
        })
    # anything the simulator could not place (should not happen): no #,
    # bottom of the table
    for u in snap["users"]:
        for wi, w in enumerate(u["waiting_detail"]):
            if (u["user"], wi) in listed:
                continue
            info = w["info"] or {}
            rows.append({
                "pos": None,
                "model": model,
                "user": info.get("user") or u["user"],
                "key": info.get("key", ""),
                "session": _hash_session(info.get("session", "")),
                "state": "parked" if w.get("parked") else "waiting",
                "seconds": w["waited"],
            })
    return rows


def create_app(schedulers_provider: Callable[[], dict[str, Any]],
               group_by: str = "user",
               history_provider: Optional[Callable[[], list[dict]]] = None
               ) -> FastAPI:
    """schedulers_provider returns {model_name: FairScheduler} on each call;
    group_by is the active QUEUE_GROUP_BY mode (shown/highlighted);
    history_provider returns completed requests, newest first."""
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
        # one table for all queues: running first (whatever their model), then
        # the waiters in their predicted start order (every queued model
        # numbers its own line), parked positions at the very bottom
        rank = {"running": 0, "waiting": 1, "parked": 2}
        rows.sort(key=lambda r: (
            rank.get(r["state"], 9),
            r["model"],
            -r["seconds"] if r["state"] == "running"
            else (r["pos"] if r["pos"] is not None else 9999),
        ))
        now = time.time()
        history = []
        if history_provider is not None:
            for h in history_provider():
                history.append({
                    "ts": h.get("ts"),
                    "model": h.get("model", ""),
                    "user": h.get("user", ""),
                    "key": h.get("key", ""),
                    "session": _hash_session(h.get("session", "")),
                    "wait": h.get("wait"),
                    "work": h.get("seconds"),
                    "ahead": h.get("ahead"),
                    "busy": h.get("busy"),
                    "stream": bool(h.get("stream")),
                    "usage": h.get("usage"),
                    "spd_pre": h.get("spd_pre"),
                    "spd_dec": h.get("spd_dec"),
                    "hit": h.get("hit"),
                    "pcie": h.get("pcie"),
                    "ok": bool(h.get("ok")),
                    "err": h.get("err"),
                    "age": round(now - h.get("ts", now), 1),
                })
        return {"models": models, "rows": rows, "history": history,
                "group_by": group_by, "ts": now}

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
