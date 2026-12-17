-- Incidents: relational model, ACID, UNIQUE dedup_key gives idempotency
CREATE TABLE incidents (
  id         BIGSERIAL PRIMARY KEY,
  dedup_key  TEXT NOT NULL UNIQUE,
  rule       TEXT NOT NULL,
  source_ip  TEXT NOT NULL,
  severity   TEXT NOT NULL,
  status     TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open','assigned','resolved')),
  assignee   TEXT,
  version    INT  NOT NULL DEFAULT 0,
  details    JSONB NOT NULL DEFAULT '{}',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_incidents_status_created ON incidents(status, created_at);

-- Transactional outbox: written in the same transaction as the incident
CREATE TABLE outbox (
  id         BIGSERIAL PRIMARY KEY,
  topic      TEXT NOT NULL,
  key        TEXT NOT NULL,
  payload    JSONB NOT NULL,
  published  BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_outbox_unpublished ON outbox(id) WHERE NOT published;

-- Normalized log events: append-only, range-partitioned by time
CREATE TABLE events (
  kafka_partition INT NOT NULL,
  koffset         BIGINT NOT NULL,
  ts              TIMESTAMPTZ NOT NULL,
  source_ip       TEXT NOT NULL,
  host            TEXT,
  event_type      TEXT NOT NULL,
  username        TEXT,
  message         TEXT,
  PRIMARY KEY (kafka_partition, koffset, ts)
) PARTITION BY RANGE (ts);

CREATE TABLE events_2026_12 PARTITION OF events FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');
CREATE TABLE events_2027_01 PARTITION OF events FOR VALUES FROM ('2027-01-01') TO ('2027-02-01');
CREATE TABLE events_default PARTITION OF events DEFAULT;
CREATE INDEX idx_events_ip_type_ts ON events(source_ip, event_type, ts);
