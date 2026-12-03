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

Optional: `QUEUE_CSV_LOG=/data/queue_logs/queue-history.csv` appends every
finished request to a file.  Mount a host folder for it and make it writable
by the **container's** user, not the host's: the official proxy image runs as
uid 65532, so after creating the folder do

```bash
docker exec -u root litellm chown 65532:65532 /data/queue_logs
```

If the directory is not writable, the plugin logs one warning per write and
the queue itself keeps working - only the file stays empty.

### Dependencies under Docker Compose

The plugin imports only `jwt` (PyJWT), `fastapi` and `uvicorn`. All three are
dependencies of `litellm[proxy]`, which the official proxy image already
ships. So with the standard setup
**nothing needs to be installed** - mounting `fair_queue/` into the container
is enough:

```yaml
services:
  litellm:
    image: ghcr.io/berriai/litellm:main-stable   # pin a concrete tag in prod
    volumes:
      - ./config.yaml:/app/config.yaml:ro
      - ./queue-plugin/fair_queue:/app/fair_queue:ro
```

If the plugin ever grows a dependency that is NOT in the image, do not
`pip install` at container start (non-reproducible, lost on restart) - build a
thin derived image instead:

```dockerfile
# litellm-ext/Dockerfile
FROM ghcr.io/berriai/litellm:main-stable
RUN pip install --no-cache-dir <the-new-package>
```

```yaml
services:
  litellm:
    build: ./litellm-ext      # replaces "image:"
    volumes:
      - ./queue-plugin/fair_queue:/app/fair_queue:ro
```

Notes:
- pin the base image to a concrete version tag in production; `main-stable`
  moves and changes the dependency set under you;
- the same applies to local/venv runs: `pip install "litellm[proxy]"` already
  provides everything the plugin needs.

Environment variables, JWT examples and queue rules: see the
[README](../README.md) and [AGREEMENTS.md](AGREEMENTS.md).
