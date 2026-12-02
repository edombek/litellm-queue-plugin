# Installation

Mandatory items for the plugin to work:

1. **LiteLLM proxy >= 1.112** (uses `custom_auth`, post-call and streaming
   iterator hooks) **running with `--num_workers 1`** — queue state lives in
   process memory; N workers would multiply the slots N times.
2. **The `fair_queue/` package on the proxy's import path** — e.g. mount it to
   `/app/fair_queue` in the container, or copy it in. There is nothing to
   build; the only external dependency is `pyjwt`, and `fastapi`/`uvicorn`
   already come with `litellm[proxy]` (standalone: `pip install pyjwt`).
3. **Both `config.yaml` entries wired up**:

   ```yaml
   litellm_settings:
     callbacks: fair_queue.fair_queue_plugin.proxy_handler_instance

   general_settings:
     custom_auth: fair_queue.fair_queue_plugin.custom_auth
   ```

   Without `callbacks` the queue simply is not active; without `custom_auth`
   only JWT sign-in is unavailable (the queue still works for `sk-*`
   identities).
4. **Consistent capacity numbers everywhere**:
   `QUEUE_CAPACITY` == deployment `max_parallel_requests` == real backend
   concurrency; the proxy admission gate (`max_in_flight_requests_per_worker`)
   must be GREATER than `QUEUE_CAPACITY + QUEUE_MAX_PENDING`.
5. **`JWT_SECRET` set** — if clients sign in with JWT tokens (HS256). Client
   tokens must be signed with this exact secret, otherwise they fall through
   to stock auth and get rejected.

Optional: expose `QUEUE_UI_PORT` for the read-only dashboard
(no authentication, view-only).

Environment variables, JWT examples and queue rules: see the
[README](../README.md) and [AGREEMENTS.md](AGREEMENTS.md).
