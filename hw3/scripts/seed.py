"""Create isolated benchmark listings and write their generated IDs for k6."""
import argparse
import asyncio
import json
from pathlib import Path

from clients.postgres import open_pool


async def main(count: int, output: Path):
    if count < 1:
        raise ValueError("count must be positive")
    async with open_pool() as pool, pool.acquire() as connection, connection.transaction():
        seller_id = await connection.fetchval(
            """INSERT INTO users (first_name, last_name, is_verified, violations_qty)
               VALUES ('Load', 'Test', false, 0) RETURNING id"""
        )
        items = await connection.fetch(
            """INSERT INTO items (seller_id, name, description, category, images_qty)
               SELECT $1, 'Benchmark ' || n, 'Generated benchmark listing', 1, n % 3
               FROM generate_series(1, $2::int) AS n RETURNING id""",
            seller_id, count,
        )
    output.write_text(json.dumps([row["id"] for row in items]) + "\n")
    print(f"Wrote {len(items)} listing IDs to {output}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--output", type=Path, default=Path("load/item_ids.json"))
    args = parser.parse_args()
    asyncio.run(main(args.count, args.output))
