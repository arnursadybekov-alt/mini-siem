"""Incident API: list incidents, claim (pessimistic lock), resolve, stats."""
import json
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from common import get_pool

state = {}


@asynccontextmanager
async def lifespan(app):
    state["pool"] = await get_pool()
    yield
    await state["pool"].close()


app = FastAPI(title="SIEM Incident API", lifespan=lifespan)


class Analyst(BaseModel):
    analyst: str


async def emit(conn, etype, row, analyst):
    payload = {"type": etype, "incident_id": row["id"], "source_ip": row["source_ip"], "analyst": analyst}
    await conn.execute("INSERT INTO outbox(topic,key,payload) VALUES('incidents.events',$1,$2::jsonb)",
                       row["source_ip"], json.dumps(payload))


@app.get("/incidents")
async def list_incidents(status: str = "open"):
    rows = await state["pool"].fetch(
        "SELECT id, rule, source_ip, severity, status, assignee, version, created_at "
        "FROM incidents WHERE status=$1 ORDER BY created_at DESC LIMIT 100", status)
    return [dict(r) for r in rows]


@app.post("/incidents/{iid}/claim")
async def claim(iid: int, body: Analyst):
    async with state["pool"].acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow("SELECT id, source_ip, status FROM incidents WHERE id=$1 FOR UPDATE", iid)
            if not row:
                raise HTTPException(404, "not found")
            if row["status"] != "open":
                raise HTTPException(409, "already taken")
            await conn.execute("UPDATE incidents SET status='assigned', assignee=$2, version=version+1 WHERE id=$1",
                               iid, body.analyst)
            await emit(conn, "incident.assigned", row, body.analyst)
    return {"id": iid, "status": "assigned", "assignee": body.analyst}


@app.post("/incidents/{iid}/resolve")
async def resolve(iid: int, body: Analyst):
    async with state["pool"].acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                "SELECT id, source_ip, status, assignee FROM incidents WHERE id=$1 FOR UPDATE", iid)
            if not row:
                raise HTTPException(404, "not found")
            if row["status"] != "assigned" or row["assignee"] != body.analyst:
                raise HTTPException(409, "only the assignee can resolve an assigned incident")
            await conn.execute("UPDATE incidents SET status='resolved', version=version+1 WHERE id=$1", iid)
            await emit(conn, "incident.resolved", row, body.analyst)
    return {"id": iid, "status": "resolved"}


@app.get("/stats")
async def stats():
    rows = await state["pool"].fetch(
        "SELECT event_type, count(*) AS n FROM events WHERE ts > now() - interval '1 hour' GROUP BY 1 ORDER BY 2 DESC")
    return [dict(r) for r in rows]
