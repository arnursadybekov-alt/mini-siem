"""Collector: HTTP ingest -> Kafka topic logs.raw (key = source_ip)."""
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Optional

from fastapi import FastAPI
from pydantic import BaseModel

from common import ensure_topics, make_producer

state = {}


@asynccontextmanager
async def lifespan(app):
    await ensure_topics()
    state["producer"] = await make_producer()
    yield
    await state["producer"].stop()


app = FastAPI(title="SIEM Collector", lifespan=lifespan)


class LogEvent(BaseModel):
    source_ip: str
    event_type: str            # login_failed | login_success | port_scan | suspicious_command
    host: Optional[str] = None
    username: Optional[str] = None
    message: Optional[str] = None
    ts: Optional[datetime] = None  # invalid dates get HTTP 422 and never reach Kafka


@app.post("/logs")
async def ingest(e: LogEvent):
    data = e.model_dump(mode="json")
    data["ts"] = data["ts"] or datetime.now(timezone.utc).isoformat()
    # Same key -> same partition -> per-source ordering is preserved
    md = await state["producer"].send_and_wait("logs.raw", data, key=e.source_ip)
    return {"status": "accepted", "partition": md.partition, "offset": md.offset}
