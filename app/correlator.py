"""Correlator: logs.raw -> events table (+ rules) -> incidents + outbox (one transaction)."""
import asyncio, json
from datetime import datetime

from common import ensure_topics, get_pool, make_consumer

BRUTE_THRESHOLD = 5
BRUTE_WINDOW_SEC = 60
PORT_SCAN_THRESHOLD = 3
PORT_SCAN_WINDOW_SEC = 60
BUCKET_SEC = 300


async def create_incident(conn, dedup_key, rule, ip, severity, details):
    # UNIQUE(dedup_key) + ON CONFLICT => idempotent: replays never create duplicates
    inc_id = await conn.fetchval(
        """INSERT INTO incidents(dedup_key, rule, source_ip, severity, details)
           VALUES($1,$2,$3,$4,$5::jsonb)
           ON CONFLICT (dedup_key) DO NOTHING RETURNING id""",
        dedup_key, rule, ip, severity, json.dumps(details),
    )
    if inc_id:
        payload = {"type": "incident.created", "incident_id": inc_id, "rule": rule,
                   "source_ip": ip, "severity": severity, "details": details}
        await conn.execute(
            "INSERT INTO outbox(topic, key, payload) VALUES('incidents.events',$1,$2::jsonb)",
            ip, json.dumps(payload),
        )
    return inc_id


async def handle(conn, msg):
    e = msg.value
    ts = datetime.fromisoformat(e["ts"])
    ip, etype = e["source_ip"], e["event_type"]
    async with conn.transaction():
        await conn.execute(
            """INSERT INTO events(kafka_partition, koffset, ts, source_ip, host, event_type, username, message)
               VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING""",
            msg.partition, msg.offset, ts, ip, e.get("host"), etype, e.get("username"), e.get("message"),
        )
        # Rule 1: brute force = >=5 failed logins from one IP within 60s
        if etype == "login_failed":
            n = await conn.fetchval(
                """SELECT count(*) FROM events
                   WHERE source_ip=$1 AND event_type='login_failed'
                     AND ts <= $2 AND ts > $2::timestamptz - $3::int * interval '1 second'""",
                ip, ts, BRUTE_WINDOW_SEC,
            )
            if n >= BRUTE_THRESHOLD:
                bucket = int(ts.timestamp() // BUCKET_SEC)
                await create_incident(conn, f"brute_force:{ip}:{bucket}", "brute_force", ip, "high",
                                      {"failed_logins": n, "window_sec": BRUTE_WINDOW_SEC})
        # Rule 2: any suspicious command is critical immediately
        elif etype == "suspicious_command":
            await create_incident(conn, f"suspicious_command:{ip}:{msg.partition}:{msg.offset}",
                                  "suspicious_command", ip, "critical", {"message": e.get("message")})
        # Rule 3: port scan = >=3 port_scan events from one IP within 60s
        elif etype == "port_scan":
            n = await conn.fetchval(
                """SELECT count(*) FROM events
                   WHERE source_ip=$1 AND event_type='port_scan'
                     AND ts <= $2 AND ts > $2::timestamptz - $3::int * interval '1 second'""",
                ip, ts, PORT_SCAN_WINDOW_SEC,
            )
            if n >= PORT_SCAN_THRESHOLD:
                bucket = int(ts.timestamp() // BUCKET_SEC)
                await create_incident(conn, f"port_scan:{ip}:{bucket}", "port_scan", ip, "medium",
                                      {"scan_events": n, "window_sec": PORT_SCAN_WINDOW_SEC})


async def main():
    await ensure_topics()
    pool = await get_pool()
    consumer = await make_consumer("logs.raw", "correlator")
    print("correlator started", flush=True)
    async with pool.acquire() as conn:
        async for msg in consumer:
            await handle(conn, msg)
            await consumer.commit()   # at-least-once: commit after DB transaction succeeded


asyncio.run(main())