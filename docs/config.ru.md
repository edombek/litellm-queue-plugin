# Справочник настроек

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
| `QUEUE_MAX_PENDING` | `64` | максимум ожидающих в очереди модели; дальше — мгновенный 503 |
| `QUEUE_WAIT_TIMEOUT` | `900` | максимум секунд ожидания слота; затем 503 |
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
- валидный JWT -> `user_id` = claim `sub` (идентичность в очереди, подпись в
  дашборде);
- всё, что не подписано `JWT_SECRET` (включая ключи `sk-*` и сессии UI
  LiteLLM), передаётся штатной авторизации LiteLLM;
- JWT без `sub` отвергается (уходит в штатную авторизацию -> 401).

### Дашборд

| Переменная | Default | Значение |
|---|---|---|
| `QUEUE_UI_PORT` | `4001` | порт read-only дашборда внутри процесса прокси; `0` — выключен |

Дашборд слушает `0.0.0.0:<port>` без авторизации (только просмотр: модель,
пользователь, способ входа, id сессии (хэш SHA-256, настоящий id не
показывается), состояние, времена). Пропускаемые
модели (`QUEUE_SKIP_MODELS`) на нём не появляются никогда.

## Пример целиком

Два бэкенда — сервер llama с 2 слотами и GPU-нода с 4 слотами; хостед-модель
в очередь ставить нельзя:

```yaml
# environment сервиса litellm в docker-compose
- QUEUE_CAPACITY=4                    # по умолчанию для всех моделей в очереди
- QUEUE_MODEL_CAPACITY=llama-box:2
- QUEUE_SKIP_MODELS=hosted-embeddings
- QUEUE_MAX_PENDING=64
- QUEUE_WAIT_TIMEOUT=900
- QUEUE_UI_PORT=4001
- JWT_SECRET=<64-hex>
```

а в `config.yaml` у деплоев держим `max_parallel_requests: 2` (llama-box)
и `max_parallel_requests: 4` (GPU-нода).
