# Dashboard and request log

[English](DASHBOARD.md) · [Русский](DASHBOARD.ru.md) ·
[← README](../README.md)

Everything the operator sees: the realtime web page, the CSV request log, and
how numbers are formatted in both.

## Opening the page

`http://<proxy>:QUEUE_UI_PORT/queue` (default port `4001`, `0` disables the
dashboard). The page pushes updates over SSE about once a second - no reload
needed - and is **strictly view-only**: there is no way to cancel, reprioritise
or configure anything from it, and it needs **no authentication**, so expose it
on an internal interface only.

![Dashboard preview](dashboard-preview.png)

*Rendered from the real page with synthetic data: the users, sessions and
requests in this picture are made up.*

Above the tables there is a one-line summary: busy slots and waiting requests
per queued model - plus a `parallel off (N groups in window)` marker on any
model currently capped at a single slot per group (N groups are active
within the window). Right below it, above the live table, a line spells
out the **active queue limits**: the identity the queue is built on
(`QUEUE_GROUP_BY`), the activity window (`QUEUE_PARALLEL_WINDOW_S`) and
the slots-per-group rule (shown as `floor(model slots / groups in 4m)`),
the slots per model (`QUEUE_CAPACITY` /
`QUEUE_MODEL_CAPACITY`), the waiting cap (`QUEUE_MAX_PENDING`), the wait
timeout (`QUEUE_WAIT_TIMEOUT`) and how long a dropped client keeps its place
(`QUEUE_PARK_TTL`).

If a running row is held longer than `QUEUE_STUCK_WARN_S` (default 900 s),
a warning appears above the table naming the rows and their hold time: a
slot that old is usually stuck outside the backend rather than slowly
working. The plugin also logs it once per five-minute step, together with
the backend's own live state.

## Live table

Current requests, one list across all queues, but never mixed across
models: first the **slots grouped by model** - every running request of
one model (in a quiet activity window one user can hold several slots
and show several running rows), then that model's **free slots** - then
the whole **waiting queue at the bottom**, likewise grouped by model:
the waiters **in predicted start order** (the page runs the same
ordering logic as the dispatcher, so the prediction is not a guess),
parked positions last within their model. A column whose every value is
blank is not drawn at all.

| Column | Meaning |
|---|---|
| `#` | predicted start position inside that model's queue - two models can each show a `#1`; running and free rows have none, a parked row keeps the number of the place it holds |
| `Model` | which queue (model) the request belongs to |
| `User` / `Key` / `Session` | who sent it; the `User` column shows the caller's email when LiteLLM's user table has one, the raw user id otherwise (display only - the CSV log keeps the id); the header cell of the column matching `QUEUE_GROUP_BY` is shaded differently - rows are not tinted; session ids are shown as a SHA-256 hash |
| `State` | `running` (holds a slot) / `free` (an idle slot of that model, drawn so the free capacity is visible at a glance) / `waiting` / `parked` (the client dropped, the numbered place is held for an identical retry until `QUEUE_PARK_TTL` expires) |
| `Time` | running: how long it has been in work; waiting: how long it has been in the queue (`m:ss`); free rows have none |

Models in `QUEUE_SKIP_MODELS` bypass the queue and never appear on the page.

## History table

The last `QUEUE_HISTORY_LIMIT` completed requests. This table is a log, so
nothing is highlighted in it: its columns are not queue positions.
A column whose every value is blank is not drawn at all.

| Column | Meaning |
|---|---|
| `Time` | when the request finished (browser clock) |
| `Wait` | seconds waiting for a slot (`0` = got one immediately) |
| `Work` | seconds holding the slot (stream: until the last chunk was delivered) |
| `Passed`: `passed` | how many requests took a slot while this one waited for it |
| `Strm` | streaming request (`stream: true`) |
| `Tokens`: `prompt` / `answer` | prompt size and answer length as counted by the backend |
| `Speed, t/s`: `prefill` / `decode` | how fast the backend read the prompt and wrote the answer; empty for backends that do not report timings (Strata `timings` and Fermion `fermion_stats` both do) |
| `Cache` | % of the prompt the backend took from its own KV cache (a low % means the prompt was re-read in full, which is slower) |
| `VRAM hit` | % of the model's expert lookups the backend answered straight from graphics memory; `+N% pci` is the share read over the bus instead. Needs `QUEUE_BACKEND_STATS_URL` |
| `Result` | `done`, or the error text (full text on hover) |

## How numbers are shown

- **Token counts** (prompt, answer): below 10 000 the exact digits with **no
  thousands separators** (`6420` - a comma inside a table cell reads as a
  column break); from 10 000 up, whole thousands (`73631 -> 74K`, `176555 ->
  177K`). Hover the cell for the exact count. This rule is screen-only: the
  JSON endpoint and the CSV log always carry full integers.
- **Busy slots** (the one-line summary above the tables): a plain count, never
  `busy/total`. The total is `QUEUE_CAPACITY` and does not change per request;
  it is named in the page footer.
- **Durations** (`Wait`, `Work`, `Time`) are `m:ss`.
- **Speeds** are rounded to whole tokens/second, percentages to one decimal.
- **A row that ended in an error or an abort carries no token counts, speeds
  or hit rate**: the numbers of a half-finished run are not measurements. The
  row still shows who, when, the queue situation at arrival and the error.

## Backend numbers on the page

The OpenAI API carries no VRAM/cache counters, so with
`QUEUE_BACKEND_STATS_URL` (Strata: `http://<backend>:8080/metrics`, plus
`QUEUE_BACKEND_STATS_TOKEN` and `QUEUE_BACKEND_STATS_INTERVAL`) the plugin
polls the backend and joins its per-request numbers to the finished ones: equal
prompt and completion token counts, nearest finish time within 30 seconds, each
backend record used once. The join runs on the poll's own tick, so the numbers
arrive a couple of seconds after the answer - dashboard open or not. A cell
stays empty when the request failed (its token counts are not recorded), when
the backend no longer reports that request, or when `QUEUE_BACKEND_STATS_URL` is
not set; the rest of the page is unaffected.

## Privacy

The page shows queue facts and measurements, never content: no prompts, no
responses, no request bodies. Session ids are rendered as their SHA-256 hash
(long enough to correlate a dialog across rows, short of revealing the client's
own id). The dashboard has no authentication, so treat the port as internal.

## CSV request log (`QUEUE_CSV_LOG`)

`QUEUE_CSV_LOG=/data/queue_logs/queue-history.csv` - a path **inside the proxy
container**; mount a host folder so the file survives container recreations.
Every finished request becomes one appended line.

Unlike the history table this log is **not** a last-N window and has no size
limit, and the plugin never keeps the table in memory: each line is written
with its own `open(path, "a")`. Consequences worth knowing:

- restarting the container does not restart the log - the file is appended to,
  and the header line is written only when the file is missing or empty;
- with `QUEUE_BACKEND_STATS_URL` set, a line waits in a short in-memory buffer
  until the backend numbers arrive (or 45 seconds pass), so `vram_hit` is
  filled in the file too; the stats poll drives that buffer, not an open
  dashboard page. A container that dies inside the window loses those few
  lines, not the file;
- file size growth is yours to manage (logrotate or a cron trim) - the plugin
  only ever appends;
- the folder must be writable by the **container's** user (the official image
  runs as uid 65532), see [INSTALLATION.md](INSTALLATION.md).

Columns: `time` (UTC, `...Z`) and `ts` (epoch seconds), then `model`, `group`,
`user`, `key`, `session`, `stream`, `wait_s`, `work_s`, `passed`,
`prompt_tokens`, `completion_tokens`, `cached_tokens`, `prefill_tok_s`,
`decode_tok_s`, `vram_hit`, `pcie_share`, `ok`, `error`.

The `user` column keeps the queue identity (the user id), not the email the
dashboard shows - the email is a display-only field, the file's columns and
values are unchanged by it.

The file is machine-readable on purpose:

- token counts are full integers - no rounding, no `K`;
- the fractional part is separated by a **dot**, and there are no thousands
  separators, so `127540` and `21.8` parse in any locale-aware reader;
- `passed` is an integer, `stream` and `ok` are `0`/`1`, `time` is UTC;
- a row with an error or an abort leaves the work columns empty;
- `session` is the SHA-256 hash of the session id - the client's real id never
  reaches the file.

A Russian-locale Excel opens this file with commas as column separators and
dots inside decimals; if it expects comma decimals, use its import wizard
instead of a double click.

## See also

- scheduling rules behind the numbers: [AGREEMENTS.md](AGREEMENTS.md)
- the variables mentioned here: [CONFIG.md](CONFIG.md)
- folder permissions and mounting: [INSTALLATION.md](INSTALLATION.md)
