# LiteLLM request queue — agreements

[English](AGREEMENTS.md) · [Русский](AGREEMENTS.ru.md) ·
[← README](../README.md)

Implementation: the plugin lives inside the LiteLLM proxy
(`fair_queue/fair_queue_plugin.py`); the scheduler is `fair_queue/scheduler.py`
and the dashboard is `fair_queue/ui.py`. Queue state lives in the memory of a
single proxy process, so `--num_workers 1` is mandatory.

## Parameters

| What | Value | Where |
|---|---|---|
| Default capacity (slots per model) | `QUEUE_CAPACITY` (default 2) | litellm container env |
| Per-model capacity | `QUEUE_MODEL_CAPACITY="name:4,other:1"` | env |
| Models to queue | `QUEUE_MODELS` (default `*` = all) | env |
| Models bypassing the queue | `QUEUE_SKIP_MODELS` (wins over `*`) | env |
| Queue identity (what the FIFO and the parallelism rule apply to) | `QUEUE_GROUP_BY`: `user` (default) / `key` / `session` | env |
| Parallelism window | `QUEUE_PARALLEL_WINDOW_S` (seconds, default 480): the activity window every request marks its group in; `0` = off | env |
| Slots per group by active groups | `QUEUE_PARALLEL_TIERS="1:0,2:2,3:1"` (default): groups active within the window -> slots one group may hold; `0` = all slots; more groups than listed use the last entry | env |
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
2. **Parallelism follows the activity window and an explicit tier
   table.** Every arriving request marks its group inside a sliding
   window of `QUEUE_PARALLEL_WINDOW_S` seconds (default 480 = 8 min).
   The number of distinct groups active within the window selects the
   tier - the slots one group may hold right now:
   `QUEUE_PARALLEL_TIERS` (default `"1:0,2:2,3:1"`: one group may take
   **all** the slots, two groups up to 2 each, three or more one each;
   `0` = all slots; more groups than the table lists use its last
   entry, fewer use its first). The table is config, never derived from
   the slot count. `QUEUE_PARALLEL_WINDOW_S=0` switches the window and
   the tier check off - parallelism is then never capped. Either way a
   group's own requests still start in arrival order (strict FIFO
   inside a group), and rules 3-5 are unchanged: newcomers still stand
   ahead of served users, so other requests keep finding places in the
   queue in front of a busy group.
   Doubling never cuts ahead of the line either: a group that already
   holds a request may take another only while no group that holds NO
   slot is waiting - a free slot goes to a group without any first
   (rule 5). The dispatcher also re-runs once a second, so a window
   turning quiet refills idle slots at once - it does not wait for the
   next arrival or completion (which, during a long prefill, may be
   minutes away).
3. **The queue between groups** is ordered by the last SUCCESS time (the
   oldest success sits closest to the head):
   - success (`✓`) — the user moves to the tail of the queue;
   - error (`✗`) — `last_success` is not updated, position unchanged;
   - client aborts a stream mid-body — the slot is released, not counted as
     a success.
4. **Newcomers** (no success yet, "last_success = -inf") stand before all
   served users; among themselves **in first-request arrival order**.
5. When a slot frees, the dispatcher offers it in two passes. First pass:
   the head of the queue among the groups that hold NO slot and have a
   waiting request. Second pass - only when no slot-less group is waiting:
   groups that already hold a request may take another, but only below
   the tier the activity window allows right now (rule 2). A parked
   waiter (client dropped, rule 6) blocks neither pass - not even its
   own group's later requests: the parked place is kept for the retry,
   while the group's live waiters are served meanwhile. Capacity is
   never idled for an absent client.
6. **A client disconnect does not throw the request to the tail, and a
   retry never queues twice.** While a request waits for a slot the proxy
   watches its connection (once a second): when the client goes away the
   wait is cancelled at once and the position parks as below - the
   "not noticed yet" window is about a second, not forever, and a
   cancelled request never executes for the void afterwards. The same
   request (body fingerprint: model + messages + tools) arriving again
   **takes over** the queued entry of its predecessor instead of queueing
   a second time:
   - if the predecessor is still queued but its caller has already gone away
     and the proxy has not noticed the drop yet, that ghost is cancelled and
     the retry continues from the same place;
   - if the position was parked (caller cancelled while waiting; held
     for `QUEUE_PARK_TTL` seconds, default 120, `0` disables), the retry
     reattaches to it. The parked place is kept in line, but it blocks
     nothing: later live waiters - of the same group or of others - are
     served meanwhile, so capacity is never idled for an absent client;
     after the TTL the park is dropped;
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

`http://<proxy>:QUEUE_UI_PORT/queue` — realtime page (SSE, ~1 s refresh) with
the slots/waiters summary, the live queue and the history of finished requests.
**No authentication**, view-only: prompts and request bodies are never shown,
session ids appear as their SHA-256 hash. The data comes from
`scheduler.snapshot()` in the same process, which is why the page reflects
exactly what the dispatcher is doing. Column by column, plus the optional CSV
log: [DASHBOARD.md](DASHBOARD.md).

## Sign-in errors

- Invalid/expired JWT -> `401` (before the queue).
- Queue full or wait longer than `QUEUE_WAIT_TIMEOUT` -> `503 overloaded_error`
  with `Retry-After: 1`.

## User identification

- `Authorization: Bearer <JWT>` (HS256, claim `sub` = user id);
- LiteLLM `sk-*` keys are checked by stock proxy auth; in the queue their
  identity is the key's `user_id`/alias;
- session id for the dashboard: `metadata.session_id` in the request body,
  otherwise the proxy call id; outward only its SHA-256 hash is shown - the
  first 8 characters on the dashboard, the full hash in the CSV log.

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
