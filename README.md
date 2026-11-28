# Homework 3

Сервис модерации объявлений на FastAPI и PostgreSQL, Python 3.12 и uv

## Запуск

```bash
uv sync --locked
docker compose up -d --wait
uv run pgmigrate -d db -t latest migrate
uv run fastapi dev
```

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

`GET /simple_predict` принимает параметр `item_id` в строке запроса. Объявление
и данные его продавца загружаются одним запросом к PostgreSQL. Результат проверки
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

## Тесты

Тестам нужна запущенная база с применённой миграцией. Фикстуры создают записи
со сгенерированными идентификаторами и удаляют их после каждого теста

```bash
uv run pytest
```

Все проверки (Ruff, mypy, pytest): `make check`
