# Установка

Обязательные пункты для работы плагина:

1. **LiteLLM proxy >= 1.112** (используются `custom_auth`, post-call и
   streaming iterator хуки) **с `--num_workers 1`** — состояние очереди живёт
   в памяти процесса; N воркеров умножат число слотов в N раз.
2. **Пакет `fair_queue/` должен быть импортируем прокси** — например,
   смонтируйте его в `/app/fair_queue` в контейнере или скопируйте. Строить нечего;
   из внешних зависимостей только `pyjwt`, а `fastapi`/`uvicorn` уже есть в
   `litellm[proxy]` (отдельно: `pip install pyjwt`).
3. **Обе строки в `config.yaml`**:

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

Опционально: `QUEUE_CSV_LOG=/data/queue_logs/queue-history.csv` дописывает
каждый завершённый запрос в файл. Под него примонтируйте папку с хоста и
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

Переменные окружения, примеры JWT и правила очереди — в
[README.ru.md](../README.ru.md) и [AGREEMENTS.ru.md](AGREEMENTS.ru.md).
