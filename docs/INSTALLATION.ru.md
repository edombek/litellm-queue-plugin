# Установка

[English](INSTALLATION.md) · [Русский](INSTALLATION.ru.md) ·
[← README](../README.ru.md)

Обязательные пункты для работы плагина:

1. **LiteLLM proxy >= 1.112** (используются `custom_auth`, post-call и
   streaming iterator хуки) **с `--num_workers 1`** — состояние очереди живёт
   в памяти процесса; N воркеров умножат число слотов в N раз.
2. **Пакет `fair_queue/` должен быть доступен импорту прокси** — например,
   смонтируйте его в `/app/fair_queue` в контейнере или скопируйте. Строить нечего;
   из внешних зависимостей только `pyjwt`, а `fastapi`/`uvicorn` уже есть в
   `litellm[proxy]` (отдельно: `pip install pyjwt`).
3. **Обе обязательные строки в `config.yaml`**:

   ```yaml
   litellm_settings:
     callbacks: fair_queue.fair_queue_plugin.proxy_handler_instance

   general_settings:
     custom_auth: fair_queue.fair_queue_plugin.custom_auth
   ```

   Без `callbacks` очереди просто нет; без `custom_auth` недоступен только
   JWT-вход (очередь продолжает работать по идентичностям `sk-*`).
4. **Согласованные числа ёмкости везде**:
   `QUEUE_CAPACITY` == `max_parallel_requests` деплоя == реальная
   конкурентность бэкенда; admission-гейт прокси
   (`max_in_flight_requests_per_worker`) обязан быть БОЛЬШЕ
   `QUEUE_CAPACITY + QUEUE_MAX_PENDING`.
5. **`JWT_SECRET` задан** — если клиенты входят по JWT (HS256). Токены клиентов
   должны быть подписаны именно этим секретом, иначе они уйдут в штатную
   авторизацию и будут отвергнуты.

Опционально: `QUEUE_CSV_LOG=/data/queue_logs/queue-history.csv` — тогда на
каждый завершённый запрос в файл дописывается строка. Под него примонтируйте папку с хоста и
сделайте её доступной для записи **пользователю контейнера**, а не хоста:
официальный образ прокси работает под uid 65532, поэтому сразу после создания
папки выполните

```bash
docker exec -u root litellm chown 65532:65532 /data/queue_logs
```

Если папка недоступна для записи, плагин пишет предупреждение на каждую
запись, но очередь продолжает работать — просто файл остаётся пустым.

### Зависимости при работе через Docker Compose

Плагин импортирует только `jwt` (PyJWT), `fastapi` и `uvicorn`. Все три входят
в `litellm[proxy]`, а значит уже есть в официальном образе прокси. При
стандартной установке **ничего дополнительно ставить не нужно** — достаточно
смонтировать `fair_queue/` в контейнер:

```yaml
services:
  litellm:
    image: ghcr.io/berriai/litellm:main-stable   # в проде фиксируйте точный тег
    volumes:
      - ./config.yaml:/app/config.yaml:ro
      - ./queue-plugin/fair_queue:/app/fair_queue:ro
```

Если у плагина появится зависимость, которой в образе нет, — не `pip install`
на старте контейнера (невоспроизводимо и теряется при рестарте), а тонкий
производный образ:

```dockerfile
# litellm-ext/Dockerfile
FROM ghcr.io/berriai/litellm:main-stable
RUN pip install --no-cache-dir <новая-зависимость>
```

```yaml
services:
  litellm:
    build: ./litellm-ext      # вместо "image:"
    volumes:
      - ./queue-plugin/fair_queue:/app/fair_queue:ro
```

Замечания:
- в production фиксируйте базовый образ конкретным тегом версии: `main-stable`
  смещается и меняет набор зависимостей под вами;
- то же для локального запуска через venv: `pip install "litellm[proxy]"` уже
  даёт всё, что нужно плагину.

## Проверка после установки

После рестарта прокси проводку проверяют три дешёвых шага:

```bash
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:4001/queue  # 200: страница живая
curl -s http://127.0.0.1:4001/queue/stats   # модели в очереди и их слоты
# затем отправьте один chat-запрос: он появится на странице как running, потом в Истории
```

Если дашборд отвечает `404` — в `config.yaml` не хватает строки `callbacks`;
если модель не появляется в `/queue/stats` — она не в очереди
(`QUEUE_MODELS` / `QUEUE_SKIP_MODELS`).

## Запуск тестов

```bash
python -m venv .venv && . .venv/bin/activate
pip install "litellm[proxy]" pyjwt pytest pytest-asyncio httpx

cd litellm-queue-plugin
PYTHONPATH=. python -m pytest -q          # планировщик + дашборд, без сети
PYTHONPATH=. python -m pytest -m e2e -q   # живой прокси + мок-бэкенд (~20 с)
```

E2E-прогон поднимает настоящий прокси с мок-бэкендом и проверяет: `401` на
подделанных JWT, конкурентность не выше ёмкости, вращение новичков между
активными пользователями, стримы держат слот до конца, ошибки бэкенда не
оставляют занятых слотов, дашборд показывает живое состояние.

## См. также

- все переменные и их defaults: [CONFIG.ru.md](CONFIG.ru.md)
- спецификация очереди (правила, освобождение слота, парковка): [AGREEMENTS.ru.md](AGREEMENTS.ru.md)
- дашборд и CSV-журнал: [DASHBOARD.ru.md](DASHBOARD.ru.md)
