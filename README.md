# Homework 5

Сервис модерации объявлений на FastAPI, PostgreSQL и Redis, Python 3.12 и uv

## Запуск

```bash
uv sync --locked
docker compose up -d --wait
uv run pgmigrate -d db -t latest migrate
docker/redpanda/create_topics.sh
mkdir -p logs
```

Из корня проекта запустите в трёх терминалах по одному процессу.

```bash
uv run fastapi dev
uv run python -m jobs.outbox_relay
uv run python -m jobs.moderation_worker
```

Relay и воркер подключаются к брокеру по адресу `localhost:9092`. Его можно изменить
через `KAFKA_BROKERS`. Redpanda Console доступна по адресу http://localhost:8080.

После активации `.venv` можно запускать `pgmigrate` и `fastapi dev` напрямую.
Сервис подключается к локальной базе `hw` на порту `5435`. Адрес подключения можно
переопределить переменной `DATABASE_URL`

Документация API: http://127.0.0.1:8000/docs

## API

`GET /` возвращает `{"message": "Hello World"}`

Пример JSON для `POST /predict`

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

Все поля обязательны. Идентификаторы и категория принимают положительные целые числа,
количество изображений должно быть целым числом от нуля. Название и описание не могут
быть пустыми после удаления пробелов по краям. Типы проверяются строго,
лишние поля и `null` не принимаются

В ответе возвращается `true`, если есть нарушения, иначе `false`.
Подтверждённый продавец всегда проходит проверку. Неподтверждённому
нужно хотя бы одно изображение. Для примера выше вернётся `true`

При успешной проверке возвращается статус `200`, при некорректном запросе `400`,
при внутренней ошибке `500`. Тело ошибки содержит поля `code`, `message`, `details`

`GET /simple_predict` принимает параметр `item_id` в строке запроса. При промахе кэша
объявление и данные его продавца загружаются одним запросом к PostgreSQL. Результат проверки
возвращается тем же JSON-значением `true` или `false`, что и в `POST /predict`.
Некорректный идентификатор даёт `400`, отсутствующее объявление даёт `404`

```bash
curl 'http://127.0.0.1:8000/simple_predict?item_id=1'
```

## Данные

Миграция создаёт таблицы `users` и `items`. Поле `items.seller_id` ссылается
на `users.id`. `UserRepository.create` и `ItemRepository.create` возвращают
идентификаторы созданных записей. Для ручной проверки можно создать пару записей
через `docker compose exec postgres psql -U postgres -d hw`

```sql
WITH seller AS (
    INSERT INTO users (first_name, last_name, is_verified, violations_qty)
    VALUES ('Иван', 'Петров', FALSE, 0)
    RETURNING id
)
INSERT INTO items (seller_id, name, description, category, images_qty)
SELECT id, 'Велосипед', 'Городской велосипед', 3, 0 FROM seller
RETURNING id;
```

Подставьте возвращённый `id` в запрос к `/simple_predict`. Для такого объявления
ручка вернёт `true`

## Фоновая модерация

```bash
curl -X POST http://127.0.0.1:8000/async_predict -H 'Content-Type: application/json' -d '{"item_id":1}'
curl http://127.0.0.1:8000/moderation_result/1
```

В первом запросе укажите идентификатор существующего объявления. Для второго возьмите
`task_id` из ответа. Задача и событие outbox создаются одной транзакцией. Relay публикует
событие в `moderation.requests`, воркер сохраняет решение и подтверждает offset.
Статус меняется с `pending` на `completed` с результатом в `is_violation` или на
`failed` с причиной в `error_message`. Необработанные сообщения доступны в
`moderation.requests.dlq`.

Аудит-запись в `logs/predictions.jsonl` может потеряться при перезапуске сразу после
ответа, поскольку BackgroundTasks выполняется в процессе API. Для модерации задача
и событие сохраняются в PostgreSQL до ответа, поэтому обработка продолжится после перезапуска.

Для запуска задач по расписанию замените `/opt/moderation` в `jobs/crontab.example` абсолютным путём
к проекту и добавьте обе строки в `crontab -e`. Каждые пять минут скрипт пишет метрики
в `logs/moderation_monitor.log`. Для разового запуска выполните
`uv run python -m jobs.moderation_monitor`.

Ежедневно в 03:00 по времени cron запускается `jobs.outbox_cleanup`. Скрипт удаляет
опубликованные события outbox через сутки после публикации и записи `processed_events`
старше семи дней. Если другой экземпляр уже держит замок PostgreSQL, скрипт сразу выходит.

## Кэш предсказаний и закрытие объявления

Redis доступен по `redis://localhost:6379/0`. Адрес задаёт переменная `REDIS_URL`.
При первом запросе `GET /simple_predict` сервис загружает открытое объявление из PostgreSQL
и вызывает модель с задержкой от 100 мс до 6 с. Повторный запрос берёт решение из Redis.
Для `GET /moderation_result/{task_id}` кэшируется сохранённая в PostgreSQL задача
целиком, включая статус. TTL обоих ключей — 15 минут. При смене статуса воркер удаляет
ключ задачи. Ручка `POST /predict` оценивает переданные в запросе данные.

```bash
curl -i -X POST 'http://127.0.0.1:8000/close?item_id=1'
```

Закрытие возвращает `204`, отмечает объявление закрытым и удаляет все его результаты
из PostgreSQL и Redis. Повторное закрытие также возвращает `204`. Для неизвестного
идентификатора ответ — `404`. После закрытия запросы модерации по этому `item_id`
и запросы прежних результатов по `task_id` возвращают `404`.

## Тесты

Интеграционным тестам нужны Redis и PostgreSQL с применёнными миграциями. Фикстуры создают записи
со сгенерированными идентификаторами и удаляют их после каждого теста

```bash
uv run pytest -m "not integration"
uv run pytest -m integration
```

Все проверки (Ruff, mypy, pytest): `make check`
