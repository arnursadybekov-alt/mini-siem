# Mini-SIEM: distributed security event monitoring

Event-driven pipeline: Collector -> Kafka -> Correlator -> PostgreSQL -> Outbox relay -> Kafka -> Notifier, plus an Incident API for analysts.

## Run
```
docker compose up --build
./scripts/demo.sh                 # brute force + suspicious command -> incidents + alerts
python3 scripts/race_test.py 1    # 20 concurrent claims of incident 1: exactly one wins
docker compose logs -f notifier   # see alerts arrive via Kafka
```
Ports: collector 8000 (`/docs`), incident API 8001 (`/docs`), Postgres 5432.

## Concepts and where they are implemented
| Topic | Implementation |
|---|---|
| Data models | Relational `incidents`/`outbox` (ACID), append-only `events` (time-series style) |
| Storage & retrieval | `events` range-partitioned by `ts`, composite index `(source_ip, event_type, ts)`; Kafka log on disk |
| Encoding | JSON events validated by Pydantic schema (trade-off vs Avro/Protobuf discussed in defense) |
| Partitioning | Kafka topics: 3 partitions, key = `source_ip`; Postgres partitioned table |
| Replication | Kafka replication factor / ISR and Postgres streaming replication: single node in demo, see notes |
| Transactions | `SELECT ... FOR UPDATE` on claim; event + incident + outbox in one transaction |
| Consistency | Strong inside Postgres; eventual between services; idempotent incidents via `UNIQUE(dedup_key)` |
| EDA | Kafka topics `logs.raw`, `incidents.events`; consumer groups; manual offset commit |
| Failures | At-least-once + idempotency; outbox survives Kafka downtime; services restart and resume from offsets |

## Notes / limitations (be honest in the defense)
- Demo uses one Kafka broker, so replication factor is 1. In production: 3 brokers, RF=3, `min.insync.replicas=2`, `acks=all` (already set on producers).
- Postgres: one node. Production: streaming replication (primary + standby, reads from standby may lag) or Patroni for failover.
- Encoding is JSON; Avro + Schema Registry would add compact binary and enforced schema evolution.
