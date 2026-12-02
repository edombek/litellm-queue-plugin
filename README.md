# litellm-queue-plugin

A fair request queue inside the LiteLLM proxy for backends with limited
concurrency. Requests wait in one in-proxy queue instead of overloading the
backend, and the waiting order is fair between users.

Rules (full spec in [AGREEMENTS.md](AGREEMENTS.md), Russian):

- **N slots total** (`QUEUE_CAPACITY`) — never more than N simultaneous
  backend requests;
- **strict FIFO inside a user** — at most one in-flight request per user, so a
  user's requests always start and finish in the order they were sent;
- **fair rotation between users** — the global queue is ordered by each user's
  last *success* time (oldest success closest to the head); a success moves a
  user to the tail, an error leaves the position unchanged;
- **newcomers first** — users without any success are treated as having an
  infinitely old success and stand before all served users (among themselves in
  arrival order);
- **streams hold their slot** until the body is fully consumed; a client abort
  mid-stream releases the slot but is not counted as a success;
- queue overflow or wait longer than `QUEUE_WAIT_TIMEOUT` -> `503`
  `overloaded_error` with `Retry-After: 1`.

State lives in the memory of one proxy process — run with `--num_workers 1`.

## Layout

```
litellm-queue-plugin/
├── AGREEMENTS.md          queue rules (spec; Russian: AGREEMENTS.ru.md)
├── fair_queue/
│   ├── scheduler.py       core FairScheduler (no litellm dependency)
│   ├── fair_queue_plugin.py  LiteLLM hooks: auth, pre/post-call, streaming
│   └── ui.py              read-only realtime dashboard
└── tests/
    ├── test_scheduler.py  core unit tests (scenario coverage)
    ├── test_ui.py         dashboard tests
    ├── test_e2e.py        live proxy + mock backend (opt-in)
    ├── mock_backend.py    mock /v1/chat/completions (latency/error/stream)
    └── e2e_config.yaml    proxy config used by the E2E run
```

## Installation

Mandatory items for the plugin to work:

1. **LiteLLM proxy >= 1.112** (uses `custom_auth`, post-call and streaming
   iterator hooks) **running with `--num_workers 1`** — queue state lives in
   process memory; N workers would multiply the slots N times.
2. **The `fair_queue/` package on the proxy's import path** — e.g. mount it to
   `/app/fair_queue` in the container, or copy it in. There is nothing to
   build; the only external dependency is `pyjwt`, and `fastapi`/`uvicorn`
   already come with `litellm[proxy]` (standalone: `pip install pyjwt`).
3. **Both `config.yaml` entries wired up** (see below): `litellm_settings.callbacks`
   — without it the queue simply is not active; `general_settings.custom_auth` —
   without it only JWT sign-in is unavailable (the queue still works for
   `sk-*` identities).
4. **Consistent capacity numbers everywhere**:
   `QUEUE_CAPACITY` == deployment `max_parallel_requests` == real backend
   concurrency; the proxy admission gate (`max_in_flight_requests_per_worker`)
   must be GREATER than `QUEUE_CAPACITY + QUEUE_MAX_PENDING`.
5. **`JWT_SECRET`** set — if clients sign in with JWT tokens (HS256). Client
   tokens must be signed with this exact secret, otherwise they fall through
   to stock auth and get rejected.

Optional: expose `QUEUE_UI_PORT` for the read-only dashboard.

## Wiring into LiteLLM

Mount the `fair_queue` package so the proxy can import it (e.g. into
`/app/fair_queue`) and reference it from `config.yaml`:

```yaml
litellm_settings:
  callbacks: fair_queue.fair_queue_plugin.proxy_handler_instance

general_settings:
  custom_auth: fair_queue.fair_queue_plugin.custom_auth
```

Proxy env:

| Variable | Default | Meaning |
|---|---|---|
| `QUEUE_CAPACITY` | 2 | backend concurrency slots |
| `QUEUE_MAX_PENDING` | 64 | max queued waiters |
| `QUEUE_WAIT_TIMEOUT` | 900 | max wait for a slot, seconds |
| `QUEUE_UI_PORT` | 4001 | dashboard port (`0` disables it) |
| `JWT_SECRET` | — | HS256 secret for client JWT sign-in |
| `JWT_ALGORITHM` | HS256 | JWT algorithm |
| `JWT_ISSUER` / `JWT_AUDIENCE` | — | optional claim checks |

Keep the deployment's `max_parallel_requests` equal to `QUEUE_CAPACITY` as a
router-level safety net. The proxy's admission gate
(`max_in_flight_requests_per_worker`, ...) must be *larger* than the plugin
queue — it is a fuse, not a scheduler.

## Sign-in and identity

- `Authorization: Bearer <JWT>` (HS256, claim `sub` = user id):

  ```python
  import jwt, time
  token = jwt.encode({"sub": "user-42", "exp": int(time.time()) + 3600},
                     JWT_SECRET, algorithm="HS256")
  ```

- LiteLLM keys (`sk-*`) keep working via stock proxy auth; such users are
  identified in the queue by their key `user_id`/alias.
- Optional session id (shown on the dashboard): send
  `"metadata": {"session_id": "..."}` in the request body; otherwise a short
  proxy call id is shown.

While a request waits for a slot the client just sees a pending response (no
bytes yet). `503` + `Retry-After: 1` means "queue full / waited too long".

## Dashboard

`http://<proxy>:QUEUE_UI_PORT/queue` — realtime (SSE, ~1 s refresh), no
authentication, strictly view-only:

- summary: slots busy, waiting count;
- table: running requests first, then waiters **in actual queue order** —
  position, user, sign-in label (`jwt` / `sk:alias`), session id, state,
  elapsed time.

No prompts, no tokens, no controls.

## Tests

```bash
python -m venv .venv && . .venv/bin/activate
pip install "litellm[proxy]" pyjwt pytest pytest-asyncio httpx

cd litellm-queue-plugin
PYTHONPATH=. python -m pytest -q          # core + dashboard
PYTHONPATH=. python -m pytest -m e2e -q   # live proxy + mock backend (~20 s)
```

The E2E run asserts: 401 on forged JWTs, concurrency never above capacity,
newcomers rotate between active users, streams hold slots to the end, backend
errors do not leak slots, and the dashboard reports live state.

## Known limits

- one proxy instance; a restart clears the queue and success history;
- scaling to multiple proxies needs the state moved to Redis
  (the `acquire`/`release` interface stays the same).
