# litellm-queue-plugin

[English](README.md) · [Русский](README.ru.md)

A fair request queue inside the LiteLLM proxy, for backends that cannot serve
many requests at once - one GPU box, a llama.cpp server with two slots.
Requests wait in a single in-proxy queue instead of overloading the backend,
and the waiting order is fair between users: nobody hogs the model, newcomers
are not stuck behind heavy users, and a dropped connection does not lose its
place in line.

State lives in the memory of one proxy process, so the proxy runs with
`--num_workers 1`.

## What it does

**Fair queue per model** — the full spec is
[docs/AGREEMENTS.md](docs/AGREEMENTS.md):

- one queue per queued model (`QUEUE_MODELS` / `QUEUE_SKIP_MODELS`),
  `QUEUE_CAPACITY` slots - never more than N requests at the backend;
- the queue groups by **user** (or key / session, `QUEUE_GROUP_BY`), so a
  user's own requests start in the order they were sent; parallelism follows
  an activity window: while more than `QUEUE_PARALLEL_WINDOW_GROUPS` groups
  (default 2) requested within `QUEUE_PARALLEL_WINDOW_S` seconds
  (default 480), every group holds a single request; a quiet window lets a
  group hold up to `QUEUE_PARALLEL_MAX_PER_GROUP` (default 2);
- between groups the order rotates by **last success**: a success moves a group
  to the tail, an error leaves the position unchanged, and groups without any
  success yet stand before all the served ones;
- a client that drops while waiting **keeps its position** for
  `QUEUE_PARK_TTL`; an identical retry continues from there, not from the tail;
- a stream holds its slot until the body is fully consumed; an abort mid-stream
  frees the slot but does not count as a success;
- queue overflow or waiting longer than `QUEUE_WAIT_TIMEOUT` -> `503
  overloaded_error` with `Retry-After: 1`.

**Realtime dashboard** — `http://<proxy>:4001/queue`: SSE, ~1 s updates, no
authentication, view-only. It shows the live queue (who holds a slot, who is
waiting, and in which predicted order they will start) plus a history of recent
requests: wait and work times, token counts, backend prefill and decode speeds,
prompt-cache reuse and VRAM hit rate. No prompts, no request text, no
controls.

![Dashboard preview](docs/dashboard-preview.png)

*Rendered from the real page with synthetic data: the users, sessions and
requests in this picture are made up.*

**CSV request log** — with `QUEUE_CSV_LOG` set, each finished request appends
one line: an unbounded append-only file, not a last-N window, never held in
memory, and it survives container recreations when its folder is mounted from
the host.

**JWT sign-in** — a client token signed with `JWT_SECRET` (HS256) makes the
claim `sub` the queue identity; LiteLLM `sk-*` keys keep working through stock
proxy auth. Session ids come from `metadata.session_id` and are displayed as
their SHA-256 hash.

## Quick start

Three things: the package on the proxy's import path, two lines in
`config.yaml`, and matching capacity numbers.

```yaml
# 1. make the package importable, e.g. as a compose volume:
#    ./queue-plugin/fair_queue:/app/fair_queue:ro

# 2. config.yaml
litellm_settings:
  callbacks: fair_queue.fair_queue_plugin.proxy_handler_instance

general_settings:
  custom_auth: fair_queue.fair_queue_plugin.custom_auth
```

```bash
# 3. proxy environment
QUEUE_CAPACITY=2              # = the backend's real concurrency
QUEUE_CSV_LOG=/data/queue_logs/queue-history.csv
JWT_SECRET=<shared secret>    # only if clients sign in with JWT
```

The mandatory prerequisites (proxy version, `--num_workers 1`, capacity
alignment with the router, log-folder permissions, dependencies) are listed in
[docs/INSTALLATION.md](docs/INSTALLATION.md).

## Documentation

| Document | What is inside |
|---|---|
| [INSTALLATION.md](docs/INSTALLATION.md) · [RU](docs/INSTALLATION.ru.md) | mandatory prerequisites, mounting the package, dependencies and derived images, folder permissions, running the tests |
| [CONFIG.md](docs/CONFIG.md) · [RU](docs/CONFIG.ru.md) | every environment variable with its default, how the queue interacts with LiteLLM's own limits, worked example |
| [AGREEMENTS.md](docs/AGREEMENTS.md) · [RU](docs/AGREEMENTS.ru.md) | the queue spec: scheduling rules, when a slot is released, parking and retries, identification, consistency with other layers |
| [DASHBOARD.md](docs/DASHBOARD.md) · [RU](docs/DASHBOARD.ru.md) | the web page and the CSV log: every column, number formatting, backend metrics join, privacy |

## Layout

```
litellm-queue-plugin/
├── docs/
│   ├── AGREEMENTS.md         queue rules (spec; RU: AGREEMENTS.ru.md)
│   ├── INSTALLATION.md       mandatory setup steps (RU: INSTALLATION.ru.md)
│   ├── CONFIG.md             full settings reference (RU: CONFIG.ru.md)
│   ├── DASHBOARD.md          dashboard columns and the CSV log (RU: DASHBOARD.ru.md)
│   └── dashboard-preview.png anonymized screenshot of the page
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

## Known limits

- one proxy instance: queue state and success history are in-process, so a
  restart clears them (the CSV log keeps its history);
- scaling to several proxies needs the scheduler state moved to Redis - the
  `acquire`/`release` interface of `FairScheduler` stays the same.
