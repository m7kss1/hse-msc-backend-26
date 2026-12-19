# Сервис модерации объявлений

Итоговый проект курса «Основы backend-разработки». Сервис проверяет объявления на нарушения
синхронно через HTTP и асинхронно через Kafka. Внутри FastAPI, PostgreSQL, Redpanda, Redis,
Prometheus и Grafana, Python 3.12 и uv

Короткий скринкаст с демонстрацией лежит в [docs/screencast.webm](docs/screencast.webm).
В нём HTTP API, сообщение в Kafka с заголовком `trace_id`, обработка воркером, результат
модерации, кэш в Redis, метрики Prometheus и дашборд Grafana

## Архитектура

```text
src/moderation/
├── app.py                 фабрика FastAPI, lifespan, middleware
├── container.py           сборка клиентов, репозиториев и сервисов
├── settings.py            настройки из переменных окружения
├── routes/                HTTP обработчики, зависимости, обработчики ошибок
├── services/              бизнес-логика, модель, bulkhead, задачи, аудит
├── repositories/          работа с данными PostgreSQL и Redis
├── models/                доменные модели, схемы API, события Kafka
├── clients/
│   ├── postgres/          пул asyncpg с таймаутом ожидания соединения
│   ├── redis/             клиент Redis с таймаутами
│   └── kafka/             producer, consumer и заголовки trace_id
├── workers/               воркер модерации и outbox relay
├── jobs/                  cron задачи мониторинга и очистки
└── observability/         метрики, middleware, JSON логи, trace_id
db/migrations/             миграции pgmigrate
observability/             конфиги Prometheus и Grafana, дашборд
load/                      сценарий k6
scripts/seed.py            наполнение базы для нагрузки
tests/unit/                unit-тесты без PostgreSQL и Redis
tests/integration/         интеграционные тесты
```

Обработчики в `routes` только разбирают запрос и вызывают сервис. Сервисы `PredictionService`
и `TaskService` управляют транзакциями и кэшем, а SQL лежит в репозиториях, по одному на
таблицу. Redis закрыт за `PredictionCache`, сам клиент лежит в `clients/redis`. Все внешние
зависимости создаются в `Container` из `Settings`, API получает их через `app.state`, а
воркер и relay собирают свои экземпляры при старте

Асинхронный сценарий выглядит так. `POST /async_predict` в одной транзакции создаёт строку
в `moderation_results` и событие в `outbox` вместе с `trace_id`. Relay забирает событие через
`FOR UPDATE SKIP LOCKED`, публикует в `moderation.requests` с заголовком `trace_id` и отмечает
строку отправленной. Воркер читает сообщение, по `processed_events` отсекает дубликаты,
вызывает модель без занятого соединения с базой и в одной транзакции отмечает событие
обработанным и сохраняет результат. Временные ошибки повторяются три раза с exponential
backoff и jitter, остальное уходит в `moderation.requests.dlq`

## Запуск окружения

```bash
uv sync --locked
docker compose up -d --wait
docker/redpanda/create_topics.sh
uv run pgmigrate -d db -t latest migrate
uv run python -m scripts.seed
```

`docker compose` поднимает PostgreSQL на `5435`, Redpanda на `9092`, Redpanda Console на
http://localhost:8080, Redis на `6379`, Prometheus на http://localhost:9090 и Grafana на
http://localhost:3000. Скрипт `scripts.seed` создаёт 1000 объявлений и пишет их идентификаторы
в `load/items.json` для k6. Те же команды есть в `Makefile`

## Запуск сервиса, relay и воркеров

Каждый процесс в отдельном терминале из корня проекта

```bash
uv run fastapi dev --host 0.0.0.0
uv run python -m moderation.workers.outbox_relay
uv run python -m moderation.workers.moderation_worker
```

API слушает `0.0.0.0`, потому что Prometheus в контейнере ходит к процессам через
`host.docker.internal`. Метрики API на `:8000/metrics`, воркера на `:8001`, relay на `:8002`.
Документация API на http://127.0.0.1:8000/docs

Воркеров можно запустить несколько, они делят партиции топика внутри одной consumer group
`moderation-worker`. У топика три партиции, так что полезно до трёх воркеров. Второму воркеру
нужен свой порт метрик, Prometheus уже собирает `:8003`

```bash
METRICS_PORT=8003 uv run python -m moderation.workers.moderation_worker
```

При старте каждый воркер пишет в лог назначенные ему партиции. Воркер и relay
останавливаются по `SIGINT` и `SIGTERM` без потери работы. Воркер перестаёт брать новые
сообщения, дорабатывает текущее вместе с ретраями, коммитит offset и закрывает consumer,
producer и пул. Сообщения, которые были прочитаны, но не начаты, остаются без коммита и
придут снова. Пример из [docs/graceful_shutdown.jsonl](docs/graceful_shutdown.jsonl), модель
думала 3 секунды, сигнал пришёл через полсекунды после начала

```text
22:04:34.872 Сообщение получено
22:04:35.567 Получен сигнал остановки, дорабатываем текущее сообщение
22:04:37.907 Результат модерации сохранён
22:04:37.908 Сообщение обработано
22:04:37.919 Воркер остановлен
```

## Cron задачи

```bash
uv run python -m moderation.jobs.moderation_monitor
uv run python -m moderation.jobs.outbox_cleanup
```

Мониторинг раз в пять минут пишет в `logs/moderation_monitor.log` число задач в `pending`,
возраст самой старой из них, число упавших за час, размер и возраст outbox. Если задача висит
дольше 10 минут, в записи `alert: true`. Параллельный запуск блокирует `flock`

Очистка раз в сутки удаляет опубликованные события outbox старше суток и записи
`processed_events` старше семи дней. Защита от параллельного запуска сделана через
`pg_try_advisory_lock`, второй экземпляр сразу выходит. Для установки замените
`/opt/moderation` в `src/moderation/jobs/crontab.example` путём к проекту и добавьте обе
строки в `crontab -e`

## API

| Ручка | Что делает |
| --- | --- |
| `POST /predict` | проверяет объявление из тела запроса |
| `GET /simple_predict?item_id=` | проверяет объявление из PostgreSQL с кэшем в Redis |
| `POST /async_predict` | создаёт задачу модерации, возвращает `task_id` |
| `GET /moderation_result/{task_id}` | статус задачи `pending`, `completed` или `failed` |
| `POST /close?item_id=` | закрывает объявление и удаляет его результаты |
| `GET /health/live`, `GET /health/ready` | проверки живости и готовности |
| `GET /metrics` | метрики Prometheus |

Пример тела для `POST /predict`

```json
{
  "seller_id": 42,
  "is_verified_seller": false,
  "item_id": 101,
  "name": "Велосипед",
  "description": "Городской велосипед в хорошем состоянии",
  "category": 3,
  "images_qty": 0
}
```

Все поля обязательны, типы проверяются строго, лишние поля и `null` не принимаются. Ответ это
JSON `true`, если есть нарушения, иначе `false`. Подтверждённый продавец всегда проходит
проверку, неподтверждённому нужно хотя бы одно изображение. Ошибки возвращаются с полями
`code`, `message`, `details`. Некорректный запрос даёт `400`, отсутствующее объявление или
задача `404`, внутренняя ошибка `500`, таймаут модели, перегрузка модели или нехватка
соединений `503`

```bash
curl 'http://127.0.0.1:8000/simple_predict?item_id=1'
curl -X POST http://127.0.0.1:8000/async_predict -H 'Content-Type: application/json' -d '{"item_id":1}'
curl http://127.0.0.1:8000/moderation_result/1
curl -i -X POST 'http://127.0.0.1:8000/close?item_id=1'
```

Каждый ответ содержит заголовок `X-Trace-Id`. Если клиент прислал свой `X-Trace-Id`
из 8-64 символов латиницы, цифр и дефиса, сервис использует его

## Данные

Миграции создают таблицы `users`, `advertisements`, `moderation_results`, `outbox` и
`processed_events`. `advertisements.seller_id` ссылается на `users.id`. Для `/simple_predict`
объявление и данные продавца читаются одним запросом с `JOIN`. В ранних ДЗ таблица
называлась `items`, миграция `V004` переименовала её, а `V005` добавила `trace_id` в outbox

## Кэш

Результат `/simple_predict` хранится в Redis под ключом `moderation:item:{item_id}`, задача
`/moderation_result` под `moderation:task:{task_id}`. TTL 15 минут, этого хватает на повторные
запросы и не держит редко читаемые результаты долго. Перед базой всегда проверяется кэш, при
промахе результат записывается. Воркер удаляет ключ задачи при смене статуса, `/close` удаляет
ключ объявления и ключи всех его задач в той же транзакции, что и закрытие

Соединение с PostgreSQL не держится, пока думает модель. Поэтому после записи в кэш сервис
ещё раз проверяет, что объявление не закрыли за это время, и при закрытии удаляет ключ.
По закону Литтла число занятых соединений равно RPS умноженному на время удержания.
Если держать соединение 175 мс модели, пул из 10 соединений выдержит около 57 промахов
в секунду, а при занятости на пару миллисекунд тысячи

## Настройки

| Переменная | По умолчанию | Что делает |
| --- | --- | --- |
| `DATABASE_URL` | `postgresql://postgres:postgres@localhost:5435/hw` | адрес PostgreSQL |
| `DB_POOL_MAX_SIZE` | `10` | размер пула соединений |
| `DB_ACQUIRE_TIMEOUT_S` | `0.5` | ожидание свободного соединения |
| `REDIS_URL` | `redis://localhost:6379/0` | адрес Redis |
| `REDIS_TIMEOUT_S` | `0.2` | таймаут подключения и операций Redis |
| `CACHE_TTL_S` | `900` | TTL кэша |
| `KAFKA_BROKERS` | `localhost:9092` | адрес брокера |
| `KAFKA_GROUP_ID` | `moderation-worker` | consumer group воркеров |
| `MODEL_DELAY_MIN_S`, `MODEL_DELAY_MAX_S` | `0.1`, `6` | границы задержки модели |
| `MODEL_FAILURE_RATE` | `0` | доля вызовов модели, которые падают с `ModelError` |
| `MODEL_TIMEOUT_S` | `3` | сколько ждём модель |
| `MODEL_MAX_CONCURRENCY` | `50` | одновременные вызовы модели в процессе |
| `MODEL_QUEUE_TIMEOUT_S` | `0.1` | ожидание свободного места для модели |
| `MODEL_RETRY_AFTER_S` | `1` | значение заголовка `Retry-After` |
| `LOG_LEVEL` | `INFO` | уровень логов |
| `METRICS_PORT` | `8001`, `8002` | порт метрик воркера и relay |

## Таймауты, деградация и bulkhead

Вызов модели ограничен `MODEL_TIMEOUT_S`. При таймауте `/predict` и `/simple_predict`
отвечают `503` с кодом `model_timeout` и подсказкой про `/async_predict`. В воркере таймаут,
`ModelError` и ошибки соединений считаются временными и повторяются

Одновременных вызовов модели не больше `MODEL_MAX_CONCURRENCY`, это `asyncio.Semaphore`
в `ModelRunner`. Если место не освободилось за `MODEL_QUEUE_TIMEOUT_S`, клиент сразу получает
`503` с кодом `model_overloaded` и заголовком `Retry-After`. Число вызовов в работе видно
в `model_in_flight`, отказы в `model_rejected_total`

Redis используется как ускорение. У клиента таймауты по 200 мс и выключены встроенные ретраи
redis-py, которые по умолчанию ждут до нескольких секунд. Ошибка чтения или записи кэша
пишется в лог, увеличивает `cache_requests_total{result="error"}`, и запрос идёт в PostgreSQL.
Удаление ключей ошибку не глотает, иначе в кэше останется устаревший результат.
Ожидание соединения из пула PostgreSQL ограничено `DB_ACQUIRE_TIMEOUT_S`, после него
клиент быстро получает `503` с кодом `database_unavailable`

```bash
docker compose stop redis
curl -i 'http://127.0.0.1:8000/simple_predict?item_id=1'
curl http://127.0.0.1:8000/health/ready
docker compose start redis
```

Пока Redis остановлен, ручка отвечает `200`, а ready показывает `degraded`. После старта
первый же запрос снова попадает в кэш без перезапуска сервиса

`GET /health/live` никуда не ходит и всегда отвечает `200`. `GET /health/ready` проверяет
PostgreSQL через `SELECT 1` и Redis через `PING` с таймаутом в секунду. Без PostgreSQL ответ
`503`, без Redis `200` со статусом `degraded`. Health и `/metrics` не попадают в метрики `http_*`

```json
{"status": "degraded", "checks": {"postgres": "ok", "redis": "unavailable"}}
```

## Наблюдаемость

API считает RED метрики `http_requests_total`, `http_request_duration_seconds` и
`http_in_flight_requests`. В лейбле `path` шаблон маршрута вроде
`/moderation_result/{task_id}`, запросы мимо маршрутов пишутся как `unmatched`, упавший
обработчик считается как `500`. Модель описывают `model_predictions_total{result}`,
`model_prediction_duration_seconds`, `model_in_flight` и `model_rejected_total`, кэш
`cache_requests_total{result}`. Для разбора насыщения есть `db_pool_connections{state}`,
`db_pool_acquire_seconds` и `moderation_process_cpu_seconds_total`

Воркер отдаёт `moderation_messages_total{status}`, `moderation_retries_total`,
`moderation_dlq_total` и `moderation_task_e2e_seconds`. Relay отдаёт `outbox_unpublished`,
`outbox_oldest_unpublished_age_seconds` и `outbox_published_total`. Идентификаторов в лейблах нет

Все процессы пишут структурированные JSON логи в stdout с полями `time`, `level`, `service`,
`logger`, `trace_id`, `message` и дополнительными полями события. Логи uvicorn тоже в JSON

### Сквозной trace_id

Middleware берёт `X-Trace-Id` из запроса или создаёт новый и кладёт его в `ContextVar`.
`TaskService` сохраняет его в колонку `outbox.trace_id`, relay передаёт его в заголовке
сообщения Kafka `trace_id`, воркер достаёт заголовок и ставит тот же контекст на время
обработки, включая DLQ. Один запрос из [docs/trace_demo.jsonl](docs/trace_demo.jsonl)

```bash
curl -X POST http://127.0.0.1:8000/async_predict -H 'Content-Type: application/json' \
  -H 'X-Trace-Id: demo-trace-0001' -d '{"item_id":127}'
```

```json
{"time": "2026-12-19T22:04:07.696673+00:00", "level": "INFO", "service": "api", "logger": "moderation.services.tasks", "trace_id": "demo-trace-0001", "message": "Задача модерации создана", "task_id": 5608, "item_id": 127, "event_id": "264aed1f-ae8f-41af-a0bf-562bc10ed6f1"}
{"time": "2026-12-19T22:04:07.696836+00:00", "level": "INFO", "service": "api", "logger": "uvicorn.access", "trace_id": "demo-trace-0001", "message": "127.0.0.1:51215 - \"POST /async_predict HTTP/1.1\" 200"}
{"time": "2026-12-19T22:04:07.756701+00:00", "level": "INFO", "service": "worker", "logger": "moderation.workers.moderation_worker", "trace_id": "demo-trace-0001", "message": "Сообщение получено", "partition": 1, "offset": 1868}
{"time": "2026-12-19T22:04:07.757219+00:00", "level": "INFO", "service": "relay", "logger": "moderation.workers.outbox_relay", "trace_id": "demo-trace-0001", "message": "Событие опубликовано", "event_id": "264aed1f-ae8f-41af-a0bf-562bc10ed6f1", "topic": "moderation.requests"}
{"time": "2026-12-19T22:04:07.975572+00:00", "level": "INFO", "service": "worker", "logger": "moderation.workers.moderation_worker", "trace_id": "demo-trace-0001", "message": "Результат модерации сохранён", "task_id": 5608, "item_id": 127, "is_violation": false}
{"time": "2026-12-19T22:04:07.975855+00:00", "level": "INFO", "service": "worker", "logger": "moderation.workers.moderation_worker", "trace_id": "demo-trace-0001", "message": "Сообщение обработано", "partition": 1, "offset": 1868, "status": "completed"}
```

Relay пишет строку после подтверждения от брокера, поэтому она может оказаться на миллисекунду
позже, чем воркер уже получил сообщение. Заголовок `trace_id` видно и в Redpanda Console
в карточке сообщения на вкладке Headers

### Проверка мониторинга

После запуска всех процессов на http://localhost:9090/targets должны быть `up` цели `api`,
`relay` и `worker`. Цель `worker` на `:8003` будет `down`, пока не запущен второй воркер.
Дашборд `Moderation service` в Grafana открывается сразу после `docker compose up`, его JSON
лежит в `observability/grafana/provisioning/dashboards/json/moderation.json`. На нём блоки SLO,
RED по API, насыщение по CPU и пулу, модель с кэшем и bulkhead, фоновая обработка с
сообщениями воркера, ретраями, DLQ, e2e задач и outbox. Перцентили считаются через
`histogram_quantile`

## SLO и алерт

SLO для `/simple_predict` описаны в [SLO.md](SLO.md). Доступность 99.5% ответов без `5xx`
за 30 дней, задержка 99% ответов быстрее 300 мс. Алерт `SimplePredictErrorBudgetBurn` в
`observability/prometheus/alerts.yml` срабатывает, когда бюджет сгорает в 14.4 раза быстрее
нормы одновременно за 1 час и за 5 минут

Для проверки API запускался с `MODEL_FAILURE_RATE=0.2`, а k6 ходил по 50 тысячам объявлений,
чтобы кэш не прятал ошибки модели. Данные Prometheus перед этим очищены через
`docker compose rm -sfv prometheus`, иначе в часовое окно попадают миллионы успешных запросов
из нагрузочных прогонов

```bash
uv run python -m scripts.seed --items 50000 --output load/items_50k.json
MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3 MODEL_FAILURE_RATE=0.2 uv run fastapi dev --host 0.0.0.0
docker compose run --rm k6 run -e RATE=50 -e DURATION=7m -e ITEMS=items_50k.json /scripts/k6.js
```

Доля `5xx` держалась около 17%, алерт перешёл в `pending` через полминуты и в `firing` ещё
через минуту

![Алерт в firing](docs/images/alert_firing.png)

![Дашборд при MODEL_FAILURE_RATE=0.2](docs/images/dashboard_failures.png)

## Нагрузочное тестирование

Сценарий `load/k6.js` использует открытую модель `constant-arrival-rate`. Частота и
длительность задаются через `RATE` и `DURATION`, файл с объявлениями через `ITEMS`,
необязательный `ASYNC_RATE` добавляет поток `POST /async_predict`. В `thresholds` записаны
оба SLO, доля `5xx` меньше 0.5% и p99 меньше 300 мс

```bash
docker compose run --rm k6 run -e RATE=1000 -e DURATION=2m /scripts/k6.js
```

Прогоны по 2 минуты на ноутбуке с Apple Silicon, k6 в Docker на той же машине,
`MODEL_DELAY_MIN_S=0.05 MODEL_DELAY_MAX_S=0.3`, 1000 объявлений, два воркера. Задержки
из k6, доля попаданий в кэш и CPU процесса API с дашборда. CPU больше 100% значит, что кроме
event loop работают потоки, в которых пишется аудит-лог

| RATE | Фактический RPS | p50, мс | p95, мс | p99, мс | 5xx | Cache hit | CPU API |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 100, холодный | 100 | 2.4 | 162.0 | 281.4 | 0% | 92.8% | 21% |
| 100 | 100 | 2.3 | 3.4 | 4.2 | 0% | 100% | 21% |
| 500 | 500 | 1.1 | 2.0 | 2.8 | 0% | 100% | 45% |
| 1000 | 1000 | 0.9 | 1.5 | 2.4 | 0% | 100% | 56% |
| 1500 | 1500 | 0.8 | 1.7 | 6.3 | 0% | 100% | 65% |
| 2000 | 2000 | 0.9 | 2.5 | 17.5 | 0% | 100% | 85% |
| 2500 | 2500 | 1.5 | 23.4 | 38.3 | 0% | 100% | 109% |
| 3000 | 1898 | 6077 | 8278 | 8859 | 0% | 99.2% | 118% |

### Предел и узкое место

До 2500 RPS сервис укладывается в оба SLO. На 3000 RPS он разваливается, пропускная
способность падает до 1900 RPS, k6 не успевает запускать итерации, в обработке до 18 тысяч
запросов, p50 растёт до 6 секунд

Насыщается CPU единственного процесса API. CPU выходит на плато около 120% одновременно
с плато RPS, при этом cache hit 100%, модель почти не вызывается, а пул PostgreSQL в рабочих
прогонах свободен. Пул заполняется только после развала, потому что голодающий event loop
медленно возвращает соединения. По сравнению с ДЗ6 предел снизился примерно на 500 RPS,
потому что теперь каждая строка access log форматируется в JSON. Следующий шаг масштабирования
это несколько воркеров uvicorn или несколько экземпляров API

![Серия прогонов от 100 до 3000 RPS](docs/images/load_series.png)

Скриншот снят во время самого тяжёлого прогона, минута на 2500 RPS и затем 3000 RPS вместе
с 20 RPS `/async_predict`. Видно плато CPU, рост in-flight и задержек. Два воркера обрабатывают
около 11 сообщений в секунду, по 5-6 на воркер, потому что каждый обрабатывает сообщения
по одному, а модель думает в среднем 175 мс. При 20 задачах в секунду очередь растёт, и p99
`moderation_task_e2e_seconds` уходит в минуты. Для такого потока нужно три воркера по числу
партиций или больше партиций

![Дашборд во время самого тяжёлого прогона](docs/images/dashboard_heavy.png)

### Холодный и тёплый кэш

Перед холодным прогоном выполнялся `docker compose exec redis redis-cli FLUSHALL`. На 100 RPS
холодный прогон дал p95 162 мс и p99 281 мс, потому что промахи ждут модель от 50 до 300 мс.
Тёплый на той же частоте дал p95 3.4 мс и p99 4.2 мс. Тысяча объявлений набирается в кэш за
первые полминуты, поэтому за весь холодный прогон hit ratio 93%

### Bulkhead под нагрузкой

Отдельный прогон на 600 RPS по 50 тысячам объявлений с пустым кэшем, где почти все запросы
промахи. Модель при 50 одновременных вызовах по 175 мс успевает около 285 вызовов в секунду,
остальное bulkhead отклоняет за 100 мс с `503` и `Retry-After: 1`. Отклонено 20% запросов,
`model_in_flight` держится на 50, p99 успешных ответов 391 мс вместо роста очереди.
По мере заполнения кэша отказов становится меньше

```bash
uv run python -m scripts.seed --items 50000 --output load/items_50k.json
docker compose exec redis redis-cli FLUSHALL
docker compose run --rm k6 run -e RATE=600 -e DURATION=2m -e ITEMS=items_50k.json /scripts/k6.js
```

![Bulkhead на холодном кэше](docs/images/bulkhead.png)

## Тесты

Unit-тесты не требуют PostgreSQL и Redis. Репозитории, клиенты, Kafka producer и consumer
в них заменены моками. Они проверяют API, бизнес-логику, репозитории и кэш, ретраи и DLQ,
graceful shutdown по настоящему `SIGTERM`, relay, cron задачи, метрики, таймауты, bulkhead,
trace_id и JSON логи. Интеграционные тесты помечены `@pytest.mark.integration` и работают
с PostgreSQL и Redis. Каждый из них накатывает миграции в отдельную схему и удаляет её после
себя, ключи Redis пишутся с уникальным префиксом, поэтому повторный запуск не спотыкается
об оставшиеся данные

```bash
uv run pytest -m "not integration"
uv run pytest -m integration
```

Интеграционным тестам нужны `docker compose up -d --wait` и применённые миграции. Все
проверки вместе с Ruff, mypy и покрытием 100% запускаются через `make check`
