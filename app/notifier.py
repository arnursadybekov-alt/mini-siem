"""Notifier: consumes incidents.events and 'sends' notifications (prints)."""
import asyncio

from common import ensure_topics, make_consumer


async def main():
    await ensure_topics()
    consumer = await make_consumer("incidents.events", "notifier")
    print("notifier started", flush=True)
    async for msg in consumer:
        e = msg.value
        print(f"[ALERT] partition={msg.partition} offset={msg.offset} {e}", flush=True)
        await consumer.commit()


asyncio.run(main())
