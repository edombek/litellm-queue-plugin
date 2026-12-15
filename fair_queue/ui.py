"""Read-only realtime dashboard for the fair queue(s).

Runs INSIDE the LiteLLM proxy process (started lazily by the plugin), so it
reads scheduler state directly - no polling of external APIs. One queue exists
per queued model; the page shows them all.

Routes:
  GET /queue        HTML page (auto-refresh via SSE)
  GET /queue/stats  JSON snapshot
  GET /queue/events SSE stream, one snapshot per second

No authentication by design: view-only statistics (model, user - the caller's
email when LiteLLM knows it, else the user id - key label, hashed session id,
state, elapsed time). Session ids are shown as a short SHA-256 hash - enough
to recognize a session, impossible to read the client's original id. Never
exposes prompts or tokens.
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
  #summary { color: #8b949e; margin-bottom: .35rem; }
  #limits { color: #8b949e; margin-bottom: 1rem; font-size: .85rem; }
  #stuck { color: #d29922; margin-bottom: .6rem; display: none; }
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
  .free { color: #6e7681; font-style: italic; }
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
<div id="limits"></div>
<div id="stuck"></div>
<table id="live">
  <thead><tr><th data-col=pos class=ha title="predicted start position inside that model's queue (each queued model numbers its own line); a parked row keeps its place, so its number applies once the retry reattaches">#</th>
             <th data-col=model class=hb>Model</th><th data-col=user id="th-user" class="ha" title="who sent the request: the caller's email when known, else the queue identity (its header cell is marked)">User</th>
             <th data-col=key id="th-key" class=hb>Key</th><th data-col=session id="th-session" class=ha title="session id, shown as a SHA-256 hash">Session</th>
             <th data-col=state class=hb>State</th><th data-col=time class=ha title="running: time in work; waiting: time in queue">Time</th></tr></thead>
  <tbody id="rows"></tbody>
</table>
<h2>History (last requests)</h2>
<div id="histlegend">Time: when the request finished &middot; Wait: time spent
waiting for a slot &middot; Work: time holding the slot &middot; Passed: how
many requests took a slot while this one waited for it &middot;
Strm: streaming request &middot; Tokens: how many tokens the prompt and
the answer took (counted by the backend) &middot; Speed, t/s: how fast the
backend read the prompt (prefill) and wrote the answer (decode) &middot;
Cache: share of the prompt the
backend served from its KV cache &middot; VRAM hit: share of the model's
expert lookups answered from graphics memory (+N% pci = read over the bus,
slower) &middot; Result: done or error (hover for message)</div>
<table id="hist">
  <thead><tr><th data-col=time rowspan=2 class="ha rs" title="finish time (browser clock)">Time</th>
             <th data-col=model rowspan=2 class="hb rs">Model</th><th data-col=user rowspan=2 class="ha rs" id="h-user">User</th>
             <th data-col=key rowspan=2 class="hb rs" id="h-key">Key</th><th data-col=session rowspan=2 class="ha rs" id="h-session" title="session id, shown as a SHA-256 hash">Session</th>
             <th data-col=wait rowspan=2 class="hb rs" title="seconds waiting for a slot">Wait</th>
             <th data-col=work rowspan=2 class="ha rs" title="seconds holding the slot">Work</th>
             <th data-col=passed rowspan=2 class="hb rs" title="how many requests took a slot while this one waited for it">Passed</th>
             <th data-col=stream rowspan=2 class="ha rs" title="streaming request">Strm</th>
             <th data-col=tokens colspan=2 class=hb title="tokens counted by the backend: the prompt and the answer">Tokens</th>
             <th data-col=speed colspan=2 class=ha title="tokens per second measured by the backend: reading the prompt (prefill) and writing the answer (decode)">Speed, t/s</th>
             <th data-col=cache rowspan=2 class="hb rs" title="share of the prompt the backend took from its KV cache">Cache</th>
             <th data-col=vram rowspan=2 class="ha rs vram" title="share of the model's expert lookups the backend served straight from VRAM; +N% pci = the rest read over the bus instead. Backend-reported; empty when the request failed, when the backend no longer reports it, or without QUEUE_BACKEND_STATS_URL">VRAM hit</th>
             <th data-col=result rowspan=2 class="hb rs" title="done, or error with message on hover">Result</th></tr>
         <tr class=sub><th data-col=prompt class=sb title="prompt tokens">prompt</th>
            <th data-col=answer class=sa title="generated (completion) tokens">answer</th>
            <th data-col=prefill class=sb title="prefill: how fast the backend read the prompt">prefill</th>
            <th data-col=decode class=sa title="decode: how fast it wrote the answer">decode</th></tr></thead>
  <tbody id="hrows"></tbody>
</table>
<div id="status"></div>
<footer>View-only snapshot of the in-proxy request queues
(one queue per queued model; capacity-limited slots, per-group FIFO,
fair rotation by last success; each model has QUEUE_CAPACITY slots). Rows
are ordered: running first, then free slots, then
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
function fmtTok(n) {
  // Token counts are what makes this table wide, so on screen: 10000 and
  // above become whole thousands (73631 -> 74K), below 10000 they stay exact
  // and bare - no thousands separators, a comma next to a number in a table
  // is always read as a column break.  The exact count is the cell's tooltip,
  // and the CSV log always keeps full integers: this is a display rule only.
  if (n == null) return "";
  if (n >= 1e4) return Math.round(n / 1e3) + "K";
  return String(n);
}
function fmtWin(s) {
  // window lengths read better as minutes than as raw seconds
  s = Math.round(s || 0);
  if (s >= 3600 && s % 3600 === 0) return (s / 3600) + "h";
  if (s >= 60 && s % 60 === 0) return (s / 60) + "m";
  return s + "s";
}
function tiersTxt(t) {
  // the explicit table, compact: "1->all, 2->2, 3+->1"
  const ks = Object.keys(t || {}).map(Number).sort((a, b) => a - b);
  return ks.map((g, i) => {
    const last = i === ks.length - 1;
    return g + (last ? "+" : "") + "->" + (t[g] === 0 ? "all" : t[g]);
  }).join(", ");
}
function render(d) {
  const mode = d.group_by || "user";
  document.getElementById("summary").textContent =
    d.models.length
      ? d.models.map((m) =>
          m.model + ": " + m.inflight + " busy, waiting "
          + m.pending
          // the activity window is live state: show when it caps a queue
          // at one request per group (and how many groups it counted)
          + (m.parallel_cap === 1 ? " - parallel off ("
             + m.active_groups + " groups in window)" : "")).join(" - ")
      : "no live queues yet";
  // the active queue limits, right above the table: what the scheduler
  // enforces, so a row never has to be decoded from the config files
  const lim = d.limits;
  const limEl = document.getElementById("limits");
  if (!lim) {
    limEl.style.display = "none";
  } else {
    const parts = [
      "group by " + lim.group_by,
      lim.parallel_window_s > 0
        ? "slots per group by groups in " + fmtWin(lim.parallel_window_s)
          + ": " + tiersTxt(lim.parallel_tiers)
        : "parallelism: no cap (window off)",
    ];
    if (d.models.length)
      parts.push("slots per model: " + d.models
        .map((m) => m.model + " " + m.capacity).join(", "));
    parts.push(lim.max_pending != null
      ? "max " + lim.max_pending + " waiting per queue"
      : "no waiting limit");
    parts.push(lim.wait_timeout != null
      ? "wait timeout " + lim.wait_timeout + " s"
      : "no wait timeout");
    parts.push(lim.park_ttl != null
      ? "a dropped client keeps its place " + lim.park_ttl + " s"
      : "dropped clients lose their place");
    limEl.textContent = "Active limits · " + parts.join(" · ");
  }
  // slots held far longer than real work takes: probably stuck outside the
  // backend - say so instead of letting a row age in silence
  const stuck = d.stuck || [];
  const stEl = document.getElementById("stuck");
  if (stuck.length) {
    stEl.style.display = "";
    stEl.textContent = "⚠ held too long: " + stuck
      .map((s) => s.user + " (" + s.model + ") " + fmt(s.seconds))
      .join(", ") + " - check the backend is working on them";
  } else {
    stEl.style.display = "none";
  }
  // the queue identity is marked in the live table's header cell only: no
  // tint over the rows, and none at all in the history (a log, not a queue)
  for (const col of ["user", "key", "session"]) {
    // toggle, not className =: the header cells keep their shade classes
    document.getElementById("th-" + col)
      .classList.toggle("hl", col === mode);
  }
  const esc = (x) => String(x ?? "").replace(/[&<>"]/g,
    (c) => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;"}[c]));
  document.getElementById("rows").innerHTML = d.rows.map((r) => {
    if (r.state === "free")          // an idle slot, drawn for visibility
      return "<tr><td data-col=pos class=pos></td><td data-col=model>" +
        esc(r.model) + "</td><td data-col=user></td><td data-col=key></td>" +
        "<td data-col=session></td><td data-col=state class=free>free</td>" +
        "<td data-col=time></td></tr>";
    return "<tr><td data-col=pos class=pos>" + (r.pos ?? "") +
      "</td><td data-col=model>" + esc(r.model) +
      "</td><td data-col=user>" + esc(r.user) +
      "</td><td data-col=key>" + esc(r.key) +
      "</td><td data-col=session>" + esc(r.session) +
      "</td><td data-col=state class=" + (r.state === "running" ? "run>running"
        : r.state === "parked" ? "wait>parked" : "wait>waiting") +
      "</td><td data-col=time>" + fmt(r.seconds) +
      "</td></tr>";
  }).join("");
  const hist = d.history || [];
  document.getElementById("hrows").innerHTML = hist.map((r) => {
    const tok = (v) => (v == null ? "" : fmtTok(v));
    // hovering the shortened number reveals the exact count
    const exact = (v) => (v == null ? "" : ": " + v);
    const ch = (r.usage && r.usage.cached != null && r.usage.p) ?
      Math.round(100 * r.usage.cached / r.usage.p) + "%" : "";
    const rpref = r.spd_pre == null ? "" : Math.round(r.spd_pre);
    const rdec = r.spd_dec == null ? "" : Math.round(r.spd_dec);
    const vram = r.hit == null ? "" :
      (100 * r.hit).toFixed(1) + "%" +
      (r.pcie > 0 ? " +" + (100 * r.pcie).toFixed(1) + "% pci" : "");
    return "<tr><td data-col=time class=pos>" + fmtTime(r.ts) +
      "</td><td data-col=model>" + esc(r.model) +
      "</td><td data-col=user>" + esc(r.user) +
      "</td><td data-col=key>" + esc(r.key) +
      "</td><td data-col=session>" + esc(r.session) +
      "</td><td data-col=wait class=ctx>" + fmt(r.wait) +
      "</td><td data-col=work class=ctx>" + fmt(r.work) +
      "</td><td data-col=passed class=ctx title='requests that took a slot while this one waited'>" +
        (r.passed == null ? "" : r.passed) +
      "</td><td data-col=stream>" + (r.stream ? "yes" : "") +
      "</td><td data-col=prompt class=ctx title='prompt tokens" +
        exact(r.usage && r.usage.p) + "'>" + tok(r.usage && r.usage.p) +
      "</td><td data-col=answer class=ctx title='completion tokens" +
        exact(r.usage && r.usage.c) + "'>" + tok(r.usage && r.usage.c) +
      "</td><td data-col=prefill class=ctx title='prompt tokens per second'>" + rpref +
      "</td><td data-col=decode class=ctx title='completion tokens per second'>" + rdec +
      "</td><td data-col=cache class=ctx title='prompt tokens served from KV cache'>" + ch +
      "</td><td data-col=vram class='ctx vram' title='expert lookups answered from VRAM'>" + vram +
      "</td><td data-col=result class=" + (r.ok ? "run" : "err") +
        (r.ok ? "" : " title='" + esc(r.err || "") + "'") + ">" +
        (r.ok ? "done" : esc(String(r.err || "").slice(0, 30))) +
      "</td></tr>";
  }).join("");
  // a column whose every value is blank is not drawn at all: blanks say
  // nothing and cost width.  The token and speed sub-columns sit under
  // spanning headers, so each group hides as a whole, never half of it.
  const hideBlanks = (rows, cols) => {
    const hide = {};
    if (!rows.length) return hide;   // no rows: the headers stay as they are
    for (const [id, has] of cols) if (!rows.some(has)) hide[id] = true;
    return hide;
  };
  const apply = (table, hide) => table
    .querySelectorAll("[data-col]")
    .forEach((el) => { el.style.display = hide[el.dataset.col] ? "none" : ""; });
  apply(document.getElementById("live"), hideBlanks(d.rows, [
    ["pos", (r) => r.pos != null],
    ["model", (r) => r.model],
    ["user", (r) => r.user],
    ["key", (r) => r.key],
    ["session", (r) => r.session],
    ["state", (r) => r.state],
    ["time", (r) => r.seconds != null],
  ]));
  const histHide = hideBlanks(hist, [
    ["time", (r) => r.ts != null],
    ["model", (r) => r.model],
    ["user", (r) => r.user],
    ["key", (r) => r.key],
    ["session", (r) => r.session],
    ["wait", (r) => r.wait != null],
    ["work", (r) => r.work != null],
    ["passed", (r) => r.passed != null],
    ["stream", (r) => r.stream],
    ["cache", (r) => r.usage && r.usage.cached != null && r.usage.p],
    ["vram", (r) => r.hit != null],
    ["result", () => true],
  ]);
  if (hist.length) {
    const noTok = !hist.some((r) => (r.usage && r.usage.p != null) ||
                                    (r.usage && r.usage.c != null));
    const noSpd = !hist.some((r) => r.spd_pre != null || r.spd_dec != null);
    if (noTok) histHide.tokens = histHide.prompt = histHide.answer = true;
    if (noSpd) histHide.speed = histHide.prefill = histHide.decode = true;
  }
  apply(document.getElementById("hist"), histHide);
  // the sub-header row holds nothing once both groups are hidden
  document.querySelector("#hist thead tr.sub").style.display =
    (histHide.tokens && histHide.speed) ? "none" : "";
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

    The queue is a list of USERS and the activity window (rule 2) decides
    how many slots one group may hold: an explicit tier table maps the
    number of distinct groups that requested within the window to the
    slots one group may take (the snapshot carries the cap that is in
    effect right now). A group at its cap keeps its waiters queued, so
    they actually start AFTER the waiters of users queued behind them.
    The simulation replays the dispatch loop on the snapshot in two
    passes - like the dispatcher: first the groups that hold NO slot (in
    queue order), and only when none of them waits the doubling pass,
    under the snapshot's CURRENT cap (the window moves on its own; future
    arrivals unknowable); when no slot is free assume the oldest running
    request finishes successfully - it moves that user to the tail (fair
    rotation) and frees the slot.

    Returns [(user, index-in-that-user's-waiting_detail), ...] in the
    predicted start order.  include_parked also lines up parked positions:
    they hold their place in line, so the # column shows where they stand
    even while they wait for their retry.
    """
    users = {u["user"]: u for u in snap["users"]}
    order = [u["user"] for u in snap["users"]]
    waiters = {name: list(range(len(u["waiting_detail"])))
               for name, u in users.items()}
    running = {name: len(u["running"]) for name, u in users.items()}
    parallel_cap = snap.get("parallel_cap", 0)   # 0/None = no cap
    inflight, capacity = snap["inflight"], snap["capacity"]

    # running requests finish oldest-start first; each started request
    # completes after everything already running (FIFO completion guess)
    events = [(name, users[name]["running"][i].get("elapsed") or 0)
              for name in order for i in range(running[name])]
    events.sort(key=lambda e: -e[1])
    finishing = deque(name for name, _ in events)

    predicted: list[tuple[str, int]] = []
    parked = {name: [w.get("parked") for w in u["waiting_detail"]]
              for name, u in users.items()}
    while any(waiters[n] for n in order):
        while inflight < capacity:
            pick, wi = None, None
            for holders_pass in (False, True):
                # rule 2: the snapshot's current cap - one slot per group
                # while the window is crowded, more in a quiet one
                # (None = no cap)
                hold_cap = (parallel_cap or None) if holders_pass else None
                for n in order:
                    if holders_pass:
                        if hold_cap is not None and running[n] >= hold_cap:
                            continue
                    elif running[n]:
                        continue   # slot-less groups go first
                    # parked positions cannot start until reattached/expired,
                    # but they do keep their place in line
                    idx = next((i for i in waiters[n]
                                if include_parked or not parked[n][i]), None)
                    if idx is not None:
                        pick, wi = n, idx
                        break
                if pick is not None:
                    break
            if pick is None:
                break
            waiters[pick].remove(wi)
            predicted.append((pick, wi))
            running[pick] += 1
            inflight += 1
            finishing.append(pick)
        if finishing:
            done = finishing.popleft()
            running[done] -= 1
            inflight -= 1
            order.remove(done)
            order.append(done)      # success -> tail of the user queue
        else:
            break                   # nothing can make progress
    return predicted


def _rows(model: str, scheduler: Any) -> list[dict]:
    """Flatten one snapshot: running first, then the model's free slots,
    then waiting in PREDICTED start order (global position, not grouped per
    user).

    The scheduler is keyed by the queue identity (user/key/session per
    QUEUE_GROUP_BY); the row shows the caller's email when the info carries
    one, else the human-readable user label - never a raw session id.  The
    email is display only: the queue and the CSV log keep the user id.
    """
    snap = scheduler.snapshot()
    rows = []
    for u in snap["users"]:
        for r in u["running"]:
            info = r["info"] or {}
            rows.append({
                "pos": None,
                "model": model,
                "user": info.get("email") or info.get("user") or u["user"],
                "key": info.get("key", ""),
                "session": _hash_session(info.get("session", "")),
                "state": "running",
                "seconds": r["elapsed"],
            })
    # free slots, drawn between the running rows and the queue: the idle
    # capacity is visible at a glance, not only as the absence of rows
    for _ in range(max(0, snap["capacity"] - snap["inflight"])):
        rows.append({
            "pos": None,
            "model": model,
            "user": "",
            "key": "",
            "session": "",
            "state": "free",
            "seconds": None,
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
            "user": info.get("email") or info.get("user") or user,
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
                "user": info.get("email") or info.get("user") or u["user"],
                "key": info.get("key", ""),
                "session": _hash_session(info.get("session", "")),
                "state": "parked" if w.get("parked") else "waiting",
                "seconds": w["waited"],
            })
    return rows


def create_app(schedulers_provider: Callable[[], dict[str, Any]],
               group_by: str = "user",
               history_provider: Optional[Callable[[], list[dict]]] = None,
               limits: Optional[dict] = None,
               stuck_after: float = 0.0
               ) -> FastAPI:
    """schedulers_provider returns {model_name: FairScheduler} on each call;
    group_by is the active QUEUE_GROUP_BY mode (shown/highlighted);
    history_provider returns completed requests, newest first; limits is the
    active queue settings dict shown above the live table (group identity,
    activity window, waiting cap, wait timeout, park TTL);
    stuck_after flags running rows held longer than that many seconds."""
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
                "parallel_cap": snap.get("parallel_cap", 0),
                "active_groups": snap.get("active_groups", 0),
            })
            rows.extend(_rows(name, sched))
        # one table for all queues: running first (whatever their model),
        # then the models' free slots, then the waiters in their predicted
        # start order (every queued model numbers its own line), parked
        # positions at the very bottom
        rank = {"running": 0, "free": 1, "waiting": 2, "parked": 3}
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
                    # the email is display only: the CSV log keeps "user"
                    "user": h.get("email") or h.get("user", ""),
                    "key": h.get("key", ""),
                    "session": _hash_session(h.get("session", "")),
                    "wait": h.get("wait"),
                    "work": h.get("seconds"),
                    "passed": h.get("passed"),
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
        stuck = []
        if stuck_after > 0:
            for r in rows:
                if (r["state"] == "running"
                        and (r["seconds"] or 0) > stuck_after):
                    stuck.append({"model": r["model"], "user": r["user"],
                                  "session": r["session"],
                                  "seconds": r["seconds"]})
        return {"models": models, "rows": rows, "history": history,
                "group_by": group_by, "limits": limits, "stuck": stuck,
                "ts": now}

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
