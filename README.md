# litellm-queue-plugin

A fair request queue inside the LiteLLM proxy for backends with limited
concurrency. Requests wait in one in-proxy queue instead of overloading the
backend, and the waiting order is fair between users.

Rules (full spec in [docs/AGREEMENTS.md](docs/AGREEMENTS.md), Russian:
[docs/AGREEMENTS.ru.md](docs/AGREEMENTS.ru.md)):

- **one queue per model** — scope is configurable (`QUEUE_MODELS` /
  `QUEUE_SKIP_MODELS`); skipped models pass straight through;
- **the queue groups by user** — or by key / session
  (`QUEUE_GROUP_BY`, default `user`);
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
- **reconnects keep their place** — if the client drops while waiting, the
  position is parked (`QUEUE_PARK_TTL`); an identical retry continues from
  that place, not from the tail;
- **streams hold their slot** until the body is fully consumed; a client abort
  mid-stream releases the slot but is not counted as a success;
- queue overflow or wait longer than `QUEUE_WAIT_TIMEOUT` -> `503`
  `overloaded_error` with `Retry-After: 1`.

State lives in the memory of one proxy process — run with `--num_workers 1`.

## Layout

```
litellm-queue-plugin/
├── docs/
│   ├── AGREEMENTS.md         queue rules (spec; RU: AGREEMENTS.ru.md)
│   ├── INSTALLATION.md       mandatory setup steps (RU: INSTALLATION.ru.md)
│   └── CONFIG.md             full settings reference (RU: CONFIG.ru.md)
├── fair_queue/
│   ├── scheduler.py          core FairScheduler (no litellm dependency)
│   ├── fair_queue_plugin.py  LiteLLM hooks: auth, pre/post-call, streaming
│   └── ui.py                 read-only realtime dashboard
└── tests/
    ├── test_scheduler.py     core unit tests (scenario coverage)
    ├── test_ui.py            dashboard tests
    ├── test_e2e.py           live proxy + mock backend (opt-in)
    ├── mock_backend.py       mock /v1/chat/completions (latency/error/stream)
    └── e2e_config.yaml       proxy config used by the E2E run
```

Installation — mandatory prerequisites: [docs/INSTALLATION.md](docs/INSTALLATION.md)
(Russian: [docs/INSTALLATION.ru.md](docs/INSTALLATION.ru.md)).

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
| `QUEUE_CAPACITY` | 2 | backend concurrency slots per queued model |
| `QUEUE_MODEL_CAPACITY` | — | per-model override, `"name:4,other:1"` |
| `QUEUE_MODELS` | `*` | model_names to queue (comma-separated) |
| `QUEUE_SKIP_MODELS` | — | model_names that bypass the queue |
| `QUEUE_GROUP_BY` | user | queue identity: `user`, `key` or `session` |
| `QUEUE_MAX_PENDING` | 64 | max queued waiters (per model) |
| `QUEUE_WAIT_TIMEOUT` | 900 | max wait for a slot, seconds |
| `QUEUE_PARK_TTL` | 120 | seconds a queue position survives the client disconnecting while waiting (0 = off) |
| `QUEUE_UI_PORT` | 4001 | dashboard port (`0` disables it) |
| `QUEUE_BACKEND_STATS_URL` | - | backend endpoint with per-request numbers (Strata: `http://<backend>:8080/metrics`); enables the History `VRAM hit` column |
| `QUEUE_BACKEND_STATS_TOKEN` | - | bearer token for that endpoint |
| `QUEUE_BACKEND_STATS_INTERVAL` | 2 | seconds between polls of that endpoint |
| `QUEUE_CSV_LOG` | - | path of a CSV file that gets one appended line per finished request (off by default) |
| `QUEUE_HISTORY_LIMIT` | 100 | dashboard history table size |
| `JWT_SECRET` | — | HS256 secret for client JWT sign-in |
| `JWT_ALGORITHM` | HS256 | JWT algorithm |
| `JWT_ISSUER` / `JWT_AUDIENCE` | — | optional claim checks |

Keep the deployment's `max_parallel_requests` equal to `QUEUE_CAPACITY` as a
router-level safety net. The proxy's admission gate
(`max_in_flight_requests_per_worker`, ...) must be *larger* than the plugin
queue — it is a fuse, not a scheduler.

Full settings reference (every variable, defaults, interaction with proxy
config, worked example): [docs/CONFIG.md](docs/CONFIG.md).

## Sign-in and identity

- `Authorization: Bearer <JWT>` (HS256, claim `sub` = user id):

  ```python
  import jwt, time
  token = jwt.encode({"sub": "user-42", "exp": int(time.time()) + 3600},
                     JWT_SECRET, algorithm="HS256")
  ```

- LiteLLM keys (`sk-*`) keep working via stock proxy auth; such users are
  identified in the queue by their key `user_id`/alias.
- Optional session id (shown on the dashboard as its SHA-256 hash): send
  `"metadata": {"session_id": "..."}` in the request body; otherwise a short
  proxy call id is shown.

While a request waits for a slot the client just sees a pending response (no
bytes yet). `503` + `Retry-After: 1` means "queue full / waited too long".

## Dashboard

`http://<proxy>:QUEUE_UI_PORT/queue` — realtime (SSE, ~1 s refresh), no
authentication, strictly view-only.

![Dashboard preview](docs/dashboard-preview.png)

*Rendered from the real page with synthetic data: the users, sessions and
requests in this picture are made up.*

**Live table** — current requests in one list across all queues: every
running request first, then waiters **in predicted start order** (the
simulator matches the dispatcher), then parked positions at the bottom:

| Column | Meaning |
|---|---|
| `#` | predicted start position inside that model's queue (two models can each show a `#1`); running rows have none, a parked row keeps the number of the place it holds |
| `Model` | queue this request belongs to |
| `User` / `Key` / `Session` | who the request is from; in this table only, the column matching `QUEUE_GROUP_BY` is highlighted (session ids as SHA-256 hash) |
| `State` | `running` (holds a slot) / `waiting` / `parked` (client dropped; the numbered place is held for a retry until `QUEUE_PARK_TTL` expires) |
| `Time` | running: time in work; waiting: time in queue |

**History table** — the last `QUEUE_HISTORY_LIMIT` completed requests. It is
a log, so nothing is highlighted there: its columns are not queue positions:

| Column | Meaning |
|---|---|
| `Time` | when the request finished |
| `Wait` | seconds waiting for a slot (0 = got one right away) |
| `Work` | seconds holding the slot (stream: until the last chunk) |
| `Queue at arrival`: `ahead` / `busy` | the queue as this request found it: how many requests were already waiting (`ahead`) and how many slots were busy then (`busy`, a plain count like `2`) |
| `Strm` | streaming request (`stream: true`) |
| `Tokens`: `prompt` / `answer` | tokens counted by the backend: the size of the prompt and the length of the answer. On screen: below 10 000 the exact digits, no separators (`6420`); from 10 000 up whole thousands (`74K`, no fraction) - hover the cell for the exact count. The CSV log always keeps full integers |
| `Speed, t/s`: `prefill` / `decode` | tokens per second measured by the backend: how fast it read the prompt (prefill) and how fast it wrote the answer (decode); empty for backends that don't report it (Strata `timings`) |
| `Cache` | % of the prompt the backend served from its KV cache (context reuse; low % = full re-prefill, slower) |
| `VRAM hit` | % of the model's expert lookups the backend answered straight from graphics memory (`+N% pci` = the rest read over the bus, slower); needs `QUEUE_BACKEND_STATS_URL` |
| `Result` | `done` or the error message (hover for the full text). A row that ended with an error or an abort carries no token counts, speeds or hit rate: the numbers of a half-finished run would be meaningless |

No prompts, no request text, no controls.

### CSV log (optional)

`QUEUE_CSV_LOG=/data/queue_logs/queue-history.csv` — a path inside the
proxy container; mount a host folder so the file survives restarts.  Every
finished request is appended as one line: the file is **not** the last-N
window of the dashboard, it keeps everything, and the plugin writes it line
by line without holding the table in memory.  With
`QUEUE_BACKEND_STATS_URL` set, a line is written once the backend numbers
have been joined (within ~45 s), so `vram_hit` is filled there too.

Columns: `time` (UTC) / `ts` (epoch), then model, group, user, key, session, stream, wait_s,
work_s, ahead, busy, prompt_tokens, completion_tokens, cached_tokens,
prefill_tok_s, decode_tok_s, vram_hit, pcie_share, ok, error`.  A row that
ended with an error or an abort leaves the work columns empty on purpose.
Token counts
are full integers (no rounding, no `K` — shortening is a dashboard-only
affair), `session` is a SHA-256 hash — the client's real id never reaches the
file.  Numbers are machine-readable: `.` separates the fractional part and there
are no thousands separators, so `127540` and `21.8` parse anywhere.  A Russian
locale Excel opens such a file with comma-separated columns and dot decimals —
if it insists on comma decimals, use the import wizard rather than a double click.  Rotation is yours (logrotate or a
cron trim); the plugin only ever appends.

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
