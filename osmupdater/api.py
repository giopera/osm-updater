"""Control API: programs on the network ask the updater which features to track.

The data itself is not served over HTTP: clients read the view
`osm_feeds.<name>` straight from PostGIS, with a login made by
`osm-updater add-client <name>`.
"""

from __future__ import annotations

import hmac
import logging
from contextlib import asynccontextmanager
from typing import Annotated

import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from psycopg_pool import ConnectionPool, PoolTimeout
from pydantic import BaseModel, Field

from . import __version__, db, subscriptions
from .config import load

log = logging.getLogger(__name__)
cfg = load()


@asynccontextmanager
async def lifespan(app: FastAPI):
    conn = db.connect(cfg.database_url, retries=10**6)
    db.migrate(conn)
    conn.close()
    pool = ConnectionPool(cfg.database_url, min_size=1, max_size=4, open=False, timeout=5,
                          kwargs={"connect_timeout": 5}, check=ConnectionPool.check_connection)
    pool.open()
    app.state.pool = pool
    yield
    pool.close()


app = FastAPI(title="OSM updater", version=__version__, lifespan=lifespan,
              description="Ask the updater to keep a set of OpenStreetMap features up to date in PostGIS. "
                          "Read them from the view `osm_feeds.<name>`.")


def auth(authorization: Annotated[str | None, Header()] = None) -> None:
    if not cfg.control_token:
        return
    given = (authorization or "").removeprefix("Bearer ").strip()
    if not hmac.compare_digest(given.encode(), cfg.control_token.encode()):
        raise HTTPException(401, "missing or wrong bearer token", headers={"WWW-Authenticate": "Bearer"})


class SubscriptionIn(BaseModel):
    filters: list[str] = Field(min_length=1, max_length=50,
                               examples=[["nwr/amenity=charging_station", "nwr/man_made=charge_point"]],
                               description="osmium tags-filter expressions: [nwr/]key[=value[,value...]]")
    description: str | None = Field(None, max_length=500)


@app.exception_handler(PoolTimeout)
@app.exception_handler(psycopg.OperationalError)
def db_unavailable(request, exc):
    return JSONResponse({"detail": "database temporarily unavailable"}, status_code=503, headers={"Retry-After": "30"})


@app.get("/", include_in_schema=False)
def root():
    return {"name": "OSM updater", "version": __version__, "docs": "/docs"}


@app.get("/v1/subscriptions", dependencies=[Depends(auth)])
def list_subscriptions():
    with app.state.pool.connection() as conn:
        return [s.as_dict() for s in subscriptions.list_all(conn)]


@app.get("/v1/subscriptions/{name}", dependencies=[Depends(auth)])
def get_subscription(name: str):
    with app.state.pool.connection() as conn:
        s = subscriptions.get(conn, name)
    if not s:
        raise HTTPException(404, "no such subscription")
    return s.as_dict()


@app.put("/v1/subscriptions/{name}", dependencies=[Depends(auth)])
def put_subscription(name: str, body: SubscriptionIn):
    """Create or change a subscription. Idempotent: clients call it at every start."""
    with app.state.pool.connection() as conn:
        try:
            return subscriptions.upsert(conn, name, body.filters, body.description).as_dict()
        except ValueError as exc:
            raise HTTPException(422, str(exc))


@app.delete("/v1/subscriptions/{name}", dependencies=[Depends(auth)], status_code=204)
def delete_subscription(name: str):
    with app.state.pool.connection() as conn:
        if not subscriptions.delete(conn, name):
            raise HTTPException(404, "no such subscription")


@app.get("/v1/status")
def status():
    """Replication position and pipeline health."""
    with app.state.pool.connection() as conn:
        kv = {k: v for k, v in conn.execute("SELECT key, value FROM osmu.state")}
        subs = {n: {"status": st, "data_version": v} for n, st, v in
                conn.execute("SELECT name, status, data_version FROM osmu.subscription ORDER BY name")}
        objects = conn.execute("SELECT count(*) FROM osmu.object").fetchone()[0]
    rep = kv.get("replication") or {}
    errors = {k[6:]: v for k, v in kv.items() if k.startswith("error.")}
    return {"version": __version__, "ok": not errors and bool(rep),
            "replication": {k: rep.get(k) for k in ("timestamp", "granularity", "sequence", "source", "imported_at")},
            "region": kv.get("region"), "heartbeat": kv.get("heartbeat"), "objects": objects,
            "subscriptions": subs, "errors": errors}


@app.get("/healthz", include_in_schema=False)
def healthz():
    with app.state.pool.connection() as conn:
        conn.execute("SELECT 1")
    return {"ok": True}
