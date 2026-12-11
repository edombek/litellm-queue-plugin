"""E2E: real LiteLLM proxy + mock backend + the queue plugin.

Run:  PYTHONPATH=. python -m pytest -m e2e -s tests/test_e2e.py
(excluded from the default run because of its duration).

Checks what core unit tests cannot:
  * JWT sign-in (custom_auth) and rejection of forged tokens;
  * the plugin hooks are actually invoked by the proxy in the right order;
  * rid in metadata survives until post/streaming hooks (release is tied to
    the exact acquire);
  * concurrency to the backend never exceeds QUEUE_CAPACITY;
  * a stream holds the slot until the body is fully consumed;
  * a newcomer rotates between active users (round-robin);
  * the read-only dashboard runs inside the proxy and reports live state.
"""

import hashlib
import json
import os
import subprocess
import threading
import time

import httpx
import jwt as pyjwt
import pytest

pytestmark = pytest.mark.e2e

HERE = os.path.dirname(os.path.abspath(__file__))
PKG_PARENT = os.path.dirname(HERE)          # .../queue-plugin

# .venv is found by walking up the directory tree
VENV_BIN = None
_d = PKG_PARENT
while _d != os.path.dirname(_d):
    if os.path.isdir(os.path.join(_d, ".venv")):
        VENV_BIN = os.path.join(_d, ".venv", "bin")
        break
    _d = os.path.dirname(_d)
if VENV_BIN is None:
    VENV_BIN = os.path.join(os.path.dirname(PKG_PARENT), ".venv", "bin")

MOCK_PORT = 8399
PROXY_PORT = 4100
UI_PORT = 4101
JWT_SECRET = "e2e-secret-0123456789abcdef"
MASTER_KEY = "sk-e2e-master"


def _jwt(sub: str) -> str:
    return pyjwt.encode({"sub": sub, "exp": int(time.time()) + 300},
                        JWT_SECRET, algorithm="HS256")


class Stack:
    def __init__(self, tmp_path):
        self.log_path = str(tmp_path / "mock.jsonl")
        env = {**os.environ, "PYTHONPATH": PKG_PARENT,
               "JWT_SECRET": JWT_SECRET, "LITELLM_MASTER_KEY": MASTER_KEY,
               "MOCK_LOG": self.log_path, "QUEUE_UI_PORT": str(UI_PORT),
               "QUEUE_SKIP_MODELS": "skip-model"}
        self.mock = subprocess.Popen(
            [os.path.join(VENV_BIN, "python"),
             os.path.join(HERE, "mock_backend.py")],
            env={**env, "MOCK_PORT": str(MOCK_PORT)},
        )
        self.proxy = subprocess.Popen(
            [os.path.join(VENV_BIN, "litellm"), "--config",
             os.path.join(HERE, "e2e_config.yaml"), "--port", str(PROXY_PORT),
             "--num_workers", "1"],
            env=env,
        )
        self._wait_ready()

    def _wait_ready(self):
        deadline = time.time() + 90
        while time.time() < deadline:
            try:
                if (httpx.get(f"http://127.0.0.1:{MOCK_PORT}/health",
                              timeout=2).status_code == 200
                        and httpx.get(
                            f"http://127.0.0.1:{PROXY_PORT}/health/liveliness",
                            timeout=2).status_code == 200):
                    return
            except Exception:
                pass
            if self.proxy.poll() is not None or self.mock.poll() is not None:
                raise RuntimeError("subprocess died during startup")
            time.sleep(0.5)
        raise RuntimeError("stack not ready in 90s")

    def __enter__(self):
        return self

    def __exit__(self, *a):
        for p in (self.proxy, self.mock):
            p.terminate()
        for p in (self.proxy, self.mock):
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()

    def events(self, prefix=""):
        out = []
        with open(self.log_path) as f:
            for line in f:
                if line.strip():
                    e = json.loads(line)
                    if e["id"].startswith(prefix):
                        out.append(e)
        return out


def _post(rid, user, *, model="queue-test-model", dur=0.3, token=None, key=None,
          stream=False, fail=False, results=None, session=None):
    content = f"u={user}&id={rid}&d={dur}" + ("&fail=1" if fail else "")
    body = {"model": model,
            "messages": [{"role": "user", "content": content}],
            "stream": stream}
    if session:
        body["metadata"] = {"session_id": session}
    headers = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    elif key:
        headers["Authorization"] = f"Bearer {key}"
    resp = httpx.post(
        f"http://127.0.0.1:{PROXY_PORT}/v1/chat/completions",
        json=body, headers=headers, timeout=60,
    )
    if results is not None:
        results[rid] = (resp.status_code, time.monotonic())
    return resp


@pytest.fixture(scope="module")
def stack(tmp_path_factory):
    with Stack(tmp_path_factory.mktemp("e2e")) as s:
        yield s


def test_auth(stack):
    # valid JWT
    assert _post("a0", "A", token=_jwt("A")).status_code == 200
    # forged token -> 401
    assert _post("a1", "A", token="garbage.token.here").status_code == 401
    # LiteLLM master key still works via stock auth
    assert _post("a2", "M", key=MASTER_KEY).status_code == 200


def test_capacity_and_fairness(stack):
    results = {}
    threads = []

    def chain(user, n, delay_first=0.0):
        def run():
            time.sleep(delay_first)
            for i in range(n):
                _post(f"{user}{i}", user, dur=0.3, token=_jwt(user),
                      results=results)
        t = threading.Thread(target=run)
        t.start()
        threads.append(t)

    chain("A", 3)
    chain("B", 3)
    chain("C", 1, delay_first=0.15)   # newcomer joins mid-flight
    for t in threads:
        t.join()

    ev = stack.events()
    mine = {"A0", "A1", "A2", "B0", "B1", "B2", "C0"}
    starts = {e["id"]: e["t"] for e in ev if e["ev"] == "start" and e["id"] in mine}
    # 1) never more than 2 at once
    assert max(e["active"] for e in ev) <= 2
    # 2) all 7 requests served
    assert len(starts) == 7
    # 3) newcomer C squeezed between the veterans' rounds
    assert starts["C0"] < min(starts["A2"], starts["B2"])
    # 4) all responses 200
    assert all(rc == 200 for rc, _ in results.values())


def test_stream_holds_slot(stack):
    # capacity=2: X streams for 0.6s, Y is quick (0.2s) - both slots busy;
    # Z arrives at +0.05s and must wait for the END OF STREAM X, not its headers
    th = []
    th.append(threading.Thread(
        target=lambda: _post("X0", "X", dur=0.6, stream=True, token=_jwt("X"))))
    th.append(threading.Thread(
        target=lambda: _post("Y0", "Y", dur=0.2, token=_jwt("Y"))))
    for t in th:
        t.start()
    time.sleep(0.05)
    z = _post("Z0", "Z", dur=0.2, token=_jwt("Z"))
    for t in th:
        t.join()
    assert z.status_code == 200

    ev = stack.events()
    mine = {"X0", "Y0", "Z0"}
    starts = {e["id"]: e["t"] for e in ev if e["ev"] == "start" and e["id"] in mine}
    ends = {e["id"]: e["t"] for e in ev if e["ev"] == "end" and e["id"] in mine}
    assert starts["Z0"] > starts["Y0"] + 0.15
    assert starts["Z0"] >= ends["Y0"] - 0.02
    assert ends["Y0"] < ends["X0"]


def test_error_response_passes_through(stack):
    r = _post("E0", "E", fail=True, token=_jwt("E"))
    assert r.status_code == 500
    # the queue must not leak a slot: the next request goes through right away
    r2 = _post("E1", "E", dur=0.05, token=_jwt("E"))
    assert r2.status_code == 200


def test_model_queues_are_independent_and_skip_bypasses(stack):
    # (a) two models run concurrently: capacity is per model queue
    th = [
        threading.Thread(target=lambda: _post("N0", "n0", dur=0.6, token=_jwt("n0"))),
        threading.Thread(target=lambda: _post("N1", "n1", model="second-model",
                                              dur=0.6, token=_jwt("n1"))),
    ]
    for t in th:
        t.start()
    time.sleep(0.1)
    for t in th:
        t.join()

    ev = stack.events()
    starts = {e["id"]: e for e in ev if e["ev"] == "start"}
    ends = {e["id"]: e["t"] for e in ev if e["ev"] == "end"}
    # N0 and N1 overlap in time (order of arrival is not guaranteed, they
    # are independent queues) -> one of the two starts sees 2 active
    assert starts["N1"]["t"] < ends["N0"] and starts["N0"]["t"] < ends["N1"]
    assert max(starts["N0"]["active"], starts["N1"]["active"]) >= 2

    # (b) skip-model bypasses the queue: with queue-test-model saturated
    # (2 busy, 3rd waiting), the skipped model goes through immediately
    th = [
        threading.Thread(target=lambda: _post("P0", "p0", dur=0.6, token=_jwt("p0"))),
        threading.Thread(target=lambda: _post("P1", "p1", dur=0.6, token=_jwt("p1"))),
    ]
    for t in th:
        t.start()
    time.sleep(0.1)
    th.append(threading.Thread(
        target=lambda: _post("P2", "p2", dur=0.2, token=_jwt("p2"))))  # waits in queue
    th[-1].start()
    time.sleep(0.1)
    r = _post("P3", "p3", model="skip-model", dur=0.1, token=_jwt("p3"))
    for t in th:
        t.join()
    assert r.status_code == 200

    ev = stack.events()
    starts = {e["id"]: e["t"] for e in ev if e["ev"] == "start"}
    ends = {e["id"]: e["t"] for e in ev if e["ev"] == "end"}
    # the skipped request finished while the queued one had not even started
    assert ends["P3"] < starts["P2"]
    # and the dashboard shows only queued models (skip-model has no queue)
    data = httpx.get(f"http://127.0.0.1:{UI_PORT}/queue/stats", timeout=5).json()
    queued = {m["model"] for m in data["models"]}
    assert "skip-model" not in queued
    assert {"queue-test-model", "second-model"} <= queued


def test_dashboard_serves_live_stats(stack):
    # fire a slow request in the background, then read the dashboard
    th = threading.Thread(
        target=lambda: _post("D0", "dash", dur=1.0, token=_jwt("dash"),
                             session="sess-42"))
    th.start()
    time.sleep(0.2)
    r = httpx.get(f"http://127.0.0.1:{UI_PORT}/queue/stats", timeout=5)
    th.join()
    assert r.status_code == 200
    data = r.json()
    models = {m["model"] for m in data["models"]}
    assert "queue-test-model" in models
    row = next(r_ for r_ in data["rows"] if r_["user"] == "dash")
    assert row["state"] == "running"
    assert row["key"] == "jwt"
    assert row["session"] == hashlib.sha256(b"sess-42").hexdigest()[:8]
    assert data["group_by"] == "user"
    assert "context" not in row      # the byte-guess column is gone

    # after completion the request appears in the history table
    time.sleep(0.5)
    data = httpx.get(f"http://127.0.0.1:{UI_PORT}/queue/stats", timeout=5).json()
    h = next(x for x in data["history"] if x["user"] == "dash")
    assert h["ok"] is True and h["err"] is None
    assert h["session"] == hashlib.sha256(b"sess-42").hexdigest()[:8]
    assert h["wait"] is not None and h["work"] > 0
    assert h["passed"] is not None
    assert "busy" not in h           # the column is gone, not merely empty
    assert h["usage"] and h["usage"]["c"] >= 1
    # no QUEUE_BACKEND_STATS_URL in this test: the backend columns stay empty
    assert h["hit"] is None and h["pcie"] is None


def test_cancelled_waiter_never_executes(stack):
    """A client that goes away while its request WAITS in the queue: the
    disconnect watch parks the place (rule 6), the history shows the
    cancellation - and the backend never sees the cancelled request, so no
    slot is ever spent on a dead client."""
    tok = _jwt("D")
    # D1 holds the group's single in-flight place for a while
    th = threading.Thread(target=lambda: _post("D1", "D", dur=4.0, token=tok))
    th.start()
    time.sleep(0.3)

    body = json.dumps({
        "model": "queue-test-model",
        "messages": [{"role": "user", "content": "u=D&id=ghost&d=0.2"}],
    })
    proc = subprocess.Popen(
        ["curl", "-s", "-m", "30", "-X", "POST",
         f"http://127.0.0.1:{PROXY_PORT}/v1/chat/completions",
         "-H", f"Authorization: Bearer {tok}",
         "-H", "Content-Type: application/json", "-d", body],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def stats():
        return httpx.get(f"http://127.0.0.1:{UI_PORT}/queue/stats",
                         timeout=5).json()

    # the ghost queues behind D1 (same user -> the group cap makes it wait)
    deadline = time.time() + 10
    queued = False
    while time.time() < deadline:
        if any(r["user"] == "D" and r["state"] == "waiting"
               for r in stats()["rows"]):
            queued = True
            break
        time.sleep(0.2)
    assert queued, "ghost never reached the waiting state"

    proc.kill()                       # <- the client cancels
    proc.wait()

    # within a couple of seconds the place flips to parked, it does not
    # stay a live waiter
    deadline = time.time() + 10
    parked = False
    while time.time() < deadline:
        if any(r["user"] == "D" and r["state"] == "parked"
               for r in stats()["rows"]):
            parked = True
            break
        time.sleep(0.2)
    assert parked, "cancelled waiter did not park"

    th.join()
    time.sleep(0.5)

    # the backend never saw the cancelled request...
    assert stack.events("ghost") == []
    # ...and the dashboard history shows the cancellation
    d = stats()
    errs = [h for h in d["history"]
            if "client disconnected" in (h.get("err") or "")]
    assert errs and errs[0]["user"] == "D"
