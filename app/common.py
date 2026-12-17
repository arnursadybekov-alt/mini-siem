import asyncio, json, os
import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError

KAFKA = os.getenv("KAFKA", "kafka:9092")
DSN = os.getenv("DATABASE_URL", "postgresql://siem:siem@postgres:5432/siem")
TOPICS = ["logs.raw", "incidents.events"]
PARTITIONS = 3


async def retry(fn, what, tries=60):
    for _ in range(tries):
        try:
            return await fn()
        except Exception as e:  # service not ready yet
            print(f"waiting for {what}: {e}", flush=True)
            await asyncio.sleep(2)
    raise RuntimeError(f"{what} unavailable")


async def get_pool():
    return await retry(lambda: asyncpg.create_pool(DSN), "postgres")


async def ensure_topics():
    async def go():
        admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA)
        await admin.start()
        try:
            await admin.create_topics(
                [NewTopic(t, num_partitions=PARTITIONS, replication_factor=1) for t in TOPICS]
            )
        except TopicAlreadyExistsError:
            pass
        finally:
            await admin.close()
    await retry(go, "kafka admin")


async def make_producer():
    async def go():
        p = AIOKafkaProducer(
            bootstrap_servers=KAFKA,
            acks="all",
            enable_idempotence=True,
            value_serializer=lambda v: json.dumps(v).encode(),
            key_serializer=lambda k: k.encode(),
        )
        await p.start()
        return p
    return await retry(go, "kafka producer")


async def make_consumer(topic, group):
    async def go():
        c = AIOKafkaConsumer(
            topic,
            bootstrap_servers=KAFKA,
            group_id=group,
            enable_auto_commit=False,      # commit only after successful processing
            auto_offset_reset="earliest",
            value_deserializer=lambda v: json.loads(v),
        )
        await c.start()
        return c
    return await retry(go, "kafka consumer")
