# Configuration reference

All plugin settings are environment variables of the LiteLLM proxy process
(container), plus two required lines in the proxy `config.yaml`.

## config.yaml (proxy side)

```yaml
litellm_settings:
  callbacks: fair_queue.fair_queue_plugin.proxy_handler_instance

general_settings:
  custom_auth: fair_queue.fair_queue_plugin.custom_auth
```

| Entry | Required | Effect if missing |
|---|---|---|
| `litellm_settings.callbacks` | yes | the queue is completely inactive |
| `general_settings.custom_auth` | for JWT sign-in | JWT sign-in disabled; the queue still works for `sk-*` identities |

Related proxy settings the plugin depends on (not owned by the plugin):

- **`--num_workers 1`** — queue state is per-process;
- deployment **`max_parallel_requests`** — keep equal to that model's
  `QUEUE_CAPACITY`/`QUEUE_MODEL_CAPACITY` (router safety net);
- admission gate (**`general_settings.max_in_flight_requests_per_worker`**
  etc.) — must be GREATER than `QUEUE_CAPACITY + QUEUE_MAX_PENDING`; its
  `admission_queue_timeout_seconds` should exceed `QUEUE_WAIT_TIMEOUT` so the
  "waited too long" 503 comes from the plugin;
- **`request_timeout`** should stay below the backend's own timeout.

## Environment variables

### Queue behavior

| Variable | Default | Meaning |
|---|---|---|
| `QUEUE_CAPACITY` | `2` | slots for each queued model (unless overridden) |
| `QUEUE_MODEL_CAPACITY` | *(empty)* | per-model slots override, format `"name:4,other:1"` |
| `QUEUE_MODELS` | `*` | comma-separated model_names to queue; `*` = every model |
| `QUEUE_SKIP_MODELS` | *(empty)* | comma-separated model_names that bypass the queue (wins over `QUEUE_MODELS`) |
| `QUEUE_GROUP_BY` | `user` | queue identity: `user` (auth user_id / key identity), `key` (the exact credential, hashed), `session` (`metadata.session_id`; falls back to per-call id) |
| `QUEUE_MAX_PENDING` | `64` | max waiters per model queue; beyond it - instant 503 |
| `QUEUE_WAIT_TIMEOUT` | `900` | max seconds a request waits for a slot; then 503 |
| `QUEUE_PARK_TTL` | `120` | seconds a waiting request keeps its queue position after the client disconnects; an identical retry reattaches to it (0 = off) |
| `QUEUE_HISTORY_LIMIT` | `100` | completed requests kept in the dashboard history table |
| `QUEUE_REGISTRY_TTL` | `1900` | internal safety net: how long a lost slot record may live before being force-released (seconds); keep >= `QUEUE_WAIT_TIMEOUT` + max generation time |

Notes:
- model names are matched against the **proxy `model_name`** as it appears in
  the client request;
- overflow/timeout responses: `503 overloaded_error` with
  `Retry-After: 1`.

### JWT sign-in

| Variable | Default | Meaning |
|---|---|---|
| `JWT_SECRET` | *(unset)* | HS256 secret; JWT sign-in is disabled when unset (`sk-*` auth unaffected) |
| `JWT_ALGORITHM` | `HS256` | accepted JWT algorithm |
| `JWT_ISSUER` | *(unset)* | when set, verifies the `iss` claim |
| `JWT_AUDIENCE` | *(unset)* | when set, verifies the `aud` claim |

Behavior:
- valid JWT -> `user_id` = claim `sub` (queue identity, dashboard label);
- anything not signed with `JWT_SECRET` (including `sk-*` keys and LiteLLM UI
  sessions) is delegated to stock LiteLLM auth;
- a JWT without `sub` is rejected (falls through to stock auth -> 401).

### Dashboard

| Variable | Default | Meaning |
|---|---|---|
| `QUEUE_UI_PORT` | `4001` | port of the read-only dashboard inside the proxy process; `0` disables the dashboard |
| `QUEUE_BACKEND_STATS_URL` | - | JSON endpoint of the backend with per-request numbers (Strata publishes `/metrics`: recent requests with `hit_rate`); when set, the History table shows the backend's `VRAM hit` column, joined by prompt/completion tokens and finish time |
| `QUEUE_BACKEND_STATS_TOKEN` | - | bearer token for that endpoint |
| `QUEUE_BACKEND_STATS_INTERVAL` | `2` | seconds between polls of the endpoint |
| `QUEUE_CSV_LOG` | - | path of a CSV file appended with one line per finished request; unlike the dashboard history it is not a window and is never held in memory. Mount a host folder for it; rotation is external |

The dashboard listens on `0.0.0.0:<port>` with no authentication (view-only:
model, user, sign-in label, session id (SHA-256 hash), state, times).
The live table's `#` column is the predicted start order; the column
matching `QUEUE_GROUP_BY` is highlighted; `Context` is the approximate
prompt size in tokens (byte-based, self-calibrated from backend usage).
A second table lists the last
`QUEUE_HISTORY_LIMIT` completed requests: absolute time, wait time, work
time, queue situation at arrival (waiters ahead / busy slots), stream
flag, backend token usage, result (done / error with message).
Bypassed models
(`QUEUE_SKIP_MODELS`) never appear there.

## Worked example

Two backends - one 2-slot llama box and one 4-slot GPU node; a hosted
model must not be queued at all:

```yaml
# docker-compose environment of the litellm service
- QUEUE_CAPACITY=4                    # default for anything queued
- QUEUE_MODEL_CAPACITY=llama-box:2
- QUEUE_SKIP_MODELS=hosted-embeddings
- QUEUE_MAX_PENDING=64
- QUEUE_WAIT_TIMEOUT=900
- QUEUE_UI_PORT=4001
- QUEUE_BACKEND_STATS_URL=http://gpu-node:8080/metrics   # optional: backend's
- QUEUE_BACKEND_STATS_TOKEN=<key>                     # VRAM hit column
- QUEUE_CSV_LOG=/data/queue_logs/queue-history.csv    # full request log
- JWT_SECRET=<64-hex>
```

and in `config.yaml` the deployments keep
`max_parallel_requests: 2` (llama-box) and `max_parallel_requests: 4`
(the GPU node).
