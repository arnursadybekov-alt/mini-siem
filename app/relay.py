"""Outbox relay: publishes committed outbox rows to Kafka (at-least-once)."""
import asyncio, json

from common import ensure_topics, get_pool, make_producer


async def main():
    await ensure_topics()
    pool = await get_pool()
    prod = await make_producer()
    print("relay started", flush=True)
    while True:
        async with pool.acquire() as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    """SELECT id, topic, key, payload FROM outbox
                       WHERE NOT published ORDER BY id LIMIT 100
                       FOR UPDATE SKIP LOCKED"""
                )
                for r in rows:
                    await prod.send_and_wait(r["topic"], json.loads(r["payload"]), key=r["key"])
                if rows:
                    await conn.execute("UPDATE outbox SET published=TRUE WHERE id = ANY($1::bigint[])",
                                       [r["id"] for r in rows])
                    print(f"relayed {len(rows)} events", flush=True)
        await asyncio.sleep(1)


asyncio.run(main())
