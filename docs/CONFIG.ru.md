# Справочник настроек

[English](CONFIG.md) · [Русский](CONFIG.ru.md) ·
[← README](../README.ru.md)

Все настройки плагина — переменные окружения процесса LiteLLM proxy
(контейнера) плюс две обязательные строки в `config.yaml` прокси.

## config.yaml (сторона прокси)

```yaml
litellm_settings:
  callbacks: fair_queue.fair_queue_plugin.proxy_handler_instance

general_settings:
  custom_auth: fair_queue.fair_queue_plugin.custom_auth
```

| Запись | Обязательна | Эффект без неё |
|---|---|---|
| `litellm_settings.callbacks` | да | очередь полностью неактивна |
| `general_settings.custom_auth` | для JWT-входа | JWT-вход выключен; очередь продолжает работать по идентичностям `sk-*` |

Связанные настройки прокси, от которых зависит плагин (но не принадлежат ему):

- **`--num_workers 1`** — состояние очереди живёт в процессе;
- **`max_parallel_requests`** деплоя — держать равным `QUEUE_CAPACITY` /
  `QUEUE_MODEL_CAPACITY` этой модели (страховка роутера);
- admission-гейт (**`general_settings.max_in_flight_requests_per_worker`**
  и др.) — обязан быть БОЛЬШЕ `QUEUE_CAPACITY + QUEUE_MAX_PENDING`; его
  `admission_queue_timeout_seconds` должен превышать `QUEUE_WAIT_TIMEOUT`,
  чтобы 503 «ждали слишком долго» отдавал плагин;
- **`request_timeout`** — меньше собственного таймаута бэкенда.

## Переменные окружения

### Поведение очереди

| Переменная | Default | Значение |
|---|---|---|
| `QUEUE_CAPACITY` | `2` | слотов для каждой модели в очереди (если нет override) |
| `QUEUE_MODEL_CAPACITY` | *(пусто)* | override по моделям, формат `"name:4,other:1"` |
| `QUEUE_MODELS` | `*` | model_names через запятую, которые ставятся в очередь; `*` = все |
| `QUEUE_SKIP_MODELS` | *(пусто)* | model_names через запятую, идущие мимо очереди (побеждает `QUEUE_MODELS`) |
| `QUEUE_GROUP_BY` | `user` | признак очереди: `user` (user_id авторизации / идентичность ключа), `key` (конкретный ключ, хэш), `session` (`metadata.session_id`; иначе — id вызова) |
| `QUEUE_MAX_PENDING` | `64` | максимум ожидающих в очереди модели; дальше — мгновенный 503 |
| `QUEUE_WAIT_TIMEOUT` | `900` | максимум секунд ожидания слота; затем 503 |
| `QUEUE_PARK_TTL` | `120` | секунд ожидающий запрос держит место в очереди после обрыва клиента; такой же повтор пристыковывается к нему (0 = выкл) |
| `QUEUE_HISTORY_LIMIT` | `100` | число завершённых запросов в таблице истории дашборда |
| `QUEUE_REGISTRY_TTL` | `1900` | внутренняя страховка: сколько живёт потерянная запись о слоте до принудительного освобождения (сек); держать >= `QUEUE_WAIT_TIMEOUT` + максимум времени генерации |

Замечания:
- имена моделей сопоставляются с **`model_name` прокси** так, как они приходят
  в запросе клиента;
- переполнение/таймаут ожидания: `503 overloaded_error` с `Retry-After: 1`.

### JWT-вход

| Переменная | Default | Значение |
|---|---|---|
| `JWT_SECRET` | *(не задана)* | секрет HS256; без неё JWT-вход выключен (`sk-*` не затрагивается) |
| `JWT_ALGORITHM` | `HS256` | принимаемый алгоритм JWT |
| `JWT_ISSUER` | *(не задан)* | если задан — проверяет claim `iss` |
| `JWT_AUDIENCE` | *(не задан)* | если задан — проверяет claim `aud` |

Поведение:
- валидный JWT → `user_id` = claim `sub`: он и признаком очереди, и подписью
  строки на дашборде;
- всё, что подписано не секретом `JWT_SECRET` (в том числе ключи `sk-*` и
  сессии UI LiteLLM), передаётся штатной авторизации LiteLLM;
- JWT без `sub` отвергается (уходит в штатную авторизацию -> 401).

Вход клиента: токен выпускается тем же секретом и отправляется как bearer:

```python
import jwt, time
token = jwt.encode({"sub": "user-42", "exp": int(time.time()) + 3600},
                   JWT_SECRET, algorithm="HS256")
# Authorization: Bearer <token>
```

Ключам `sk-*` здесь ничего не нужно: их проверяет штатная авторизация LiteLLM,
а их признаком в очереди служит `user_id`/alias ключа.

### Id сессии

`"metadata": {"session_id": "..."}` в теле запроса. При
`QUEUE_GROUP_BY=session` это и есть признак очереди; дашборд и CSV-журнал всегда
показывают его как хэш SHA-256. Если id сессии не передан, плагин подставляет
короткий id вызова прокси, поэтому каждый вызов выглядит отдельной сессией.

### Что замечает клиент

Пока запрос ждёт слот, клиент видит обычный незавершённый ответ: байт ещё не
идут, а позиции в очереди в ответе нет вовсе. `503` с `Retry-After: 1` означает, что
очередь полна или запрос ждал дольше `QUEUE_WAIT_TIMEOUT`.

### Дашборд

| Переменная | Default | Значение |
|---|---|---|
| `QUEUE_UI_PORT` | `4001` | порт read-only дашборда внутри процесса прокси; `0` — выключен |
| `QUEUE_BACKEND_STATS_URL` | - | JSON-эндпоинт бэкенда с показателями каждого запроса (у Strata это `/metrics`: последние запросы с `hit_rate`); если задан, в Истории появляется колонка `VRAM hit` от бэкенда, сопоставляемая по числу токенов и времени завершения |
| `QUEUE_BACKEND_STATS_TOKEN` | - | bearer-токен для этого эндпоинта |
| `QUEUE_BACKEND_STATS_INTERVAL` | `2` | секунд между опросами эндпоинта |
| `QUEUE_CSV_LOG` | - | путь к CSV-файлу, куда дописывается строка на каждый завершённый запрос; в отличие от истории дашборда это не окно, и в памяти таблица не держится. Примонтируйте под него папку с хоста, ротация внешняя |

Дашборд слушает `0.0.0.0:<port>` без авторизации и работает только на просмотр.
На нём видна живая очередь (колонка `#` — предсказанный порядок старта) и
последние `QUEUE_HISTORY_LIMIT` завершённых запросов; модели из
`QUEUE_SKIP_MODELS` не появляются никогда. Каждая колонка, формат чисел и
CSV-журнал описаны в [DASHBOARD.ru.md](DASHBOARD.ru.md).

## Пример целиком

Два бэкенда — llama.cpp-сервер с 2 слотами и GPU-нода с 4 слотами; хостед-
модель вообще не идёт в очередь:

```yaml
# environment сервиса litellm в docker-compose
- QUEUE_CAPACITY=4                    # по умолчанию для всех моделей в очереди
- QUEUE_MODEL_CAPACITY=llama-box:2
- QUEUE_SKIP_MODELS=hosted-embeddings
- QUEUE_MAX_PENDING=64
- QUEUE_WAIT_TIMEOUT=900
- QUEUE_UI_PORT=4001
- QUEUE_BACKEND_STATS_URL=http://gpu-node:8080/metrics   # опционально: колонка
- QUEUE_BACKEND_STATS_TOKEN=<key>                     # VRAM hit от бэкенда
- QUEUE_CSV_LOG=/data/queue_logs/queue-history.csv    # полный журнал запросов
- JWT_SECRET=<64-hex>
```

а в `config.yaml` у деплоев держим `max_parallel_requests: 2` (llama-box)
и `max_parallel_requests: 4` (GPU-нода).
