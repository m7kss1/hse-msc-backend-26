import argparse
import asyncio
import json
import random
from pathlib import Path

from moderation.clients.postgres.client import connect
from moderation.settings import Settings


async def seed(count: int, output: Path) -> list[int]:
    async with connect(Settings.from_env().database_url) as db, db.transaction():
        sellers = await db.fetch(
            """INSERT INTO users (first_name, last_name, is_verified, violations_qty)
               SELECT 'Продавец', 'Тестовый', random() < 0.3, 0 FROM generate_series(1, $1)
               RETURNING id""",
            max(1, count // 10),
        )
        seller_ids = [row["id"] for row in sellers]
        rows = await db.fetch(
            """INSERT INTO advertisements (seller_id, name, description, category, images_qty)
               SELECT seller, 'Объявление ' || n, 'Описание объявления ' || n,
                      1 + n % 20, images
               FROM unnest($1::int[], $2::int[]) WITH ORDINALITY AS t(seller, images, n)
               RETURNING id""",
            [random.choice(seller_ids) for _ in range(count)],
            [random.choice((0, 0, 1, 3, 5)) for _ in range(count)],
        )
    item_ids = [row["id"] for row in rows]
    output.write_text(json.dumps(item_ids))
    return item_ids


def main() -> None:
    parser = argparse.ArgumentParser(description="Наполняет базу объявлениями для нагрузки")
    parser.add_argument("--items", type=int, default=1000)
    parser.add_argument("--output", type=Path, default=Path("load/items.json"))
    args = parser.parse_args()
    item_ids = asyncio.run(seed(args.items, args.output))
    print(f"Создано {len(item_ids)} объявлений, идентификаторы в {args.output}")


if __name__ == "__main__":
    main()
