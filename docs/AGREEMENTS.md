# LiteLLM request queue — agreements

Implementation: a plugin inside the LiteLLM proxy
(`fair_queue/fair_queue_plugin.py`), scheduler — `fair_queue/scheduler.py`,
dashboard — `fair_queue/ui.py`. Queue state lives in the memory of a single
proxy process, so `--num_workers 1` is mandatory.

## Parameters

| What | Value | Where |
|---|---|---|
| Default capacity (slots per model) | `QUEUE_CAPACITY` (default 2) | litellm container env |
| Per-model capacity | `QUEUE_MODEL_CAPACITY="name:4,other:1"` | env |
| Models to queue | `QUEUE_MODELS` (default `*` = all) | env |
| Models bypassing the queue | `QUEUE_SKIP_MODELS` (wins over `*`) | env |
| Queue identity (what one FIFO + one running request applies to) | `QUEUE_GROUP_BY`: `user` (default) / `key` / `session` | env |
| Max waiters in the queue | `QUEUE_MAX_PENDING` (default 64) | env |
| Max wait for a slot, seconds | `QUEUE_WAIT_TIMEOUT` (default 900) | env |
| Queue position survives client disconnect, seconds | `QUEUE_PARK_TTL` (default 120, 0 = off) | env |
| Dashboard history size | `QUEUE_HISTORY_LIMIT` (default 100) | env |
| Read-only dashboard port | `QUEUE_UI_PORT` (default 4001, 0 = off) | env |
| JWT signing secret (HS256) | `JWT_SECRET` (JWT sign-in off without it) | env |
| Extras: issuer / audience | `JWT_ISSUER`, `JWT_AUDIENCE` (optional) | env |

## Scheduler rules

0. **One queue per model** (keyed by the proxy config `model_name`). Scope:
   `QUEUE_MODELS` (models to queue, default `*`) and `QUEUE_SKIP_MODELS`
   (models that bypass the queue; wins over the include list). Bypassed
   models pass through untouched and are absent from the dashboard. Queue
   capacity per model: `QUEUE_MODEL_CAPACITY`, falling back to
   `QUEUE_CAPACITY`. All rules below apply within a single model queue.
   "User" in the rules means the queue group set by `QUEUE_GROUP_BY`:
   the auth user (default), one credential (`key`), or one client session
   (`session_id` from request metadata; per-call id when absent).
1. **Capacity = the model's slots.** Never more than N requests to that
   model's backend at once.
2. **One user holds at most one in-flight request.** Hence strict FIFO inside
   a user: their second request does not start until the first finishes.
   Otherwise, with N>1 slots, per-user request order cannot be guaranteed.
3. **The queue between users** is ordered by last SUCCESS time (oldest ->
   closer to the head):
   - success (`✓`) — the user moves to the tail of the queue;
   - error (`✗`) — `last_success` is not updated, position unchanged;
   - client aborts a stream mid-body — the slot is released, not counted as
     a success.
4. **Newcomers** (no success yet, "last_success = -inf") stand before all
   served users; among themselves **in first-request arrival order**.
5. When a slot frees, the dispatcher takes the head of the queue among users
   that have a waiting request and nothing in flight.
6. **A client disconnect does not throw the request to the tail, and a
   retry never queues twice.** The same request (body fingerprint: model
   + messages + tools) arriving again **takes over** the queued entry of
   its predecessor instead of queueing a second time:
   - if the predecessor is still queued but its caller is a ghost of a
     dead connection (the server did not notice the drop), the ghost is
     cancelled and the retry continues from the same place;
   - if the position was parked (caller cancelled while waiting; held
     for `QUEUE_PARK_TTL` seconds, default 120, `0` disables), the retry
     reattaches to it. Capacity is never idled for an absent client -
     later live waiters are served meanwhile; after the TTL the park is
     dropped;
   - *mid-request* disconnect: the slot is released immediately, and
     since an abort is not a success (rule 3) the group keeps its place
     in the global rotation - its retry is served in the old turn.

## Request completion (when the slot is released)

- **Non-stream**: response fully received (`post_call_success` -> `ok=True`)
  or error/timeout (`post_call_failure` -> `ok=False`).
- **Stream**: the slot is held until the body is fully consumed
  (`post_call_streaming_iterator_hook`); a mid-stream error -> `ok=False`,
  client abort -> `ok=False`. `post_call_success` with `stream=true` does NOT
  release the slot.
- Repeated releases of the same request are no-ops (protection against double
  hooks). Release is bound to its acquire by the rid stored in request
  `metadata`.

## Queue dashboard

`http://<proxy>:QUEUE_UI_PORT/queue` — realtime page (SSE, ~1 s refresh):
summary (slots/waiters) plus a table: queue position, user, sign-in label
(`jwt` / `sk:alias`), session id (SHA-256 hash, the original id is never
shown), state (running/waiting), elapsed time.
**No authentication**, view-only: prompts and tokens are never shown. Data
comes from `scheduler.snapshot()` in the same process.

## Sign-in errors

- Invalid/expired JWT -> `401` (before the queue).
- Queue full or wait longer than `QUEUE_WAIT_TIMEOUT` -> `503 overloaded_error`
  with `Retry-After: 1`.

## User identification

- `Authorization: Bearer <JWT>` (HS256, claim `sub` = user id);
- LiteLLM `sk-*` keys — stock proxy auth; in the queue such a user is
  identified by the key's `user_id`/alias;
- session id for the dashboard: `metadata.session_id` in the request body,
  fallback — proxy call id; the dashboard shows only its SHA-256 hash
  (first 8 chars).

## Consistency with other layers

- deployment `max_parallel_requests` = `QUEUE_CAPACITY` (router safety net);
- the proxy's admission gate (`max_in_flight_requests_per_worker`, etc.) must
  be larger than the plugin queue — it is a fuse, not a scheduler;
- router retries do not change queue rules: an error after retries is one
  unsuccessful request; the user's position does not change.

## Limitations

- single proxy instance; a restart clears the queue and success history;
- scaling to several proxies requires moving state to Redis
  (the `acquire/release` interface stays the same).
