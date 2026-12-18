"""Long-running update loop, and the command line.

There is no cron: every job's last run lives in the database, so after a
reboot or a long offline period the loop sees what is overdue and catches up
immediately. Each job commits its data and its checkpoint in one transaction,
so it can be killed at any moment and simply runs again.
"""

from __future__ import annotations

import argparse
import json
import logging
import secrets
import signal
import threading
import time
from datetime import datetime, timedelta, timezone

import psycopg
from psycopg import sql

from . import db, osm, subscriptions
from .config import Config, load

log = logging.getLogger("osmupdater.updater")
stop = threading.Event()


class Backoff:
    def __init__(self) -> None:
        self.until: dict[str, float] = {}
        self.delay: dict[str, float] = {}

    def ready(self, job: str) -> bool:
        return time.time() >= self.until.get(job, 0)

    def fail(self, job: str) -> None:
        d = min(self.delay.get(job, 30) * 2, 3600)
        self.delay[job] = d
        self.until[job] = time.time() + d
        log.info("%s: retry in %.0fs", job, d)

    def ok(self, job: str) -> None:
        self.delay.pop(job, None)
        self.until.pop(job, None)


def _age(iso: str | None) -> timedelta:
    if not iso:
        return timedelta.max
    return datetime.now(timezone.utc) - datetime.fromisoformat(iso)


def _record_error(conn: psycopg.Connection, job: str, exc: BaseException) -> None:
    try:
        conn.rollback()
        with conn.transaction():
            db.set_state(conn, f"error.{job}", {"error": f"{type(exc).__name__}: {exc}",
                                                "at": datetime.now(timezone.utc).isoformat()})
        conn.commit()
    except Exception:  # the DB itself may be the problem
        pass


def _clear_error(conn: psycopg.Connection, job: str) -> None:
    db.del_state(conn, f"error.{job}")
    conn.commit()


def step(cfg: Config, conn: psycopg.Connection, backoff: Backoff) -> bool:
    """Run whatever is due. Returns True if more work is immediately pending."""
    busy = False

    def run_job(name: str, fn):
        if not backoff.ready(name) or stop.is_set():
            return None
        try:
            res = fn()
            backoff.ok(name)
            _clear_error(conn, name)
            return res
        except Exception as exc:
            log.exception("%s failed", name)
            _record_error(conn, name, exc)
            backoff.fail(name)
            return None

    subs = subscriptions.list_all(conn)
    rep = db.get_state(conn, "replication")
    conn.commit()
    if subs:
        # The border first: imports keep only objects inside it.
        run_job("region", lambda: osm.ensure_region(cfg, conn))

        full = rep is None or not rep.get("imported_at")
        if rep and cfg.osm_resync_days and _age(rep.get("imported_at")) > timedelta(days=cfg.osm_resync_days):
            log.info("periodic resync due")
            full = True
        if rep and _age(rep.get("timestamp")) > timedelta(days=cfg.osm_max_lag_days):
            log.info("data too old for diffs, re-importing")
            full = True
        if full:
            run_job("import", lambda: osm.import_extract(cfg, conn, full=True))
        elif any(s.status == "backfill" for s in subs):
            run_job("import", lambda: osm.import_extract(cfg, conn, full=False))

        rep = db.get_state(conn, "replication")
        last = db.get_state(conn, "replication.checked_at")
        conn.commit()
        if rep and (last is None or time.time() - float(last) >= cfg.osm_replication_interval):
            res = run_job("replication", lambda: osm.replicate_once(cfg, conn))
            if res is not None:
                with conn.transaction():
                    caught_up = res.get("caught_up", True)
                    db.set_state(conn, "replication.checked_at", time.time() if caught_up else 0)
                    if caught_up:
                        subscriptions.mark_caught_up(conn)
                busy = not caught_up

    with conn.transaction():
        db.set_state(conn, "heartbeat", datetime.now(timezone.utc).isoformat())
    return busy


def add_client(cfg: Config, conn: psycopg.Connection, name: str, password: str | None) -> str:
    """Create a database login for a client program: its own schema (default
    for its tables, as it is named like the role) and read access to the feeds."""
    if not subscriptions.NAME_RE.match(name) or name in ("osmu", "osm_feeds", "osm_reader", "public"):
        raise SystemExit("client name must match ^[a-z][a-z0-9_]{0,47}$ and not be a reserved name")
    password = password or secrets.token_urlsafe(24)
    conn.autocommit = True
    exists = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (name,)).fetchone()
    stmt = "ALTER ROLE {} WITH LOGIN PASSWORD {}" if exists else "CREATE ROLE {} WITH LOGIN PASSWORD {}"
    conn.execute(sql.SQL(stmt).format(sql.Identifier(name), sql.Literal(password)))
    conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {0} AUTHORIZATION {0}").format(sql.Identifier(name)))
    conn.execute(sql.SQL("GRANT osm_reader TO {}").format(sql.Identifier(name)))
    dbname = conn.info.dbname
    return f"postgresql://{name}:{password}@postgis:5432/{dbname}"


def main() -> None:
    parser = argparse.ArgumentParser(description="OSM updater")
    sub = parser.add_subparsers(dest="command")
    sub.add_parser("loop", help="run the update loop (default)").add_argument("--once", action="store_true")
    sub.add_parser("import", help="re-import every subscription from a fresh extract now")
    sub.add_parser("replicate", help="apply one batch of diffs now")
    sub.add_parser("list", help="list subscriptions")
    p = sub.add_parser("subscribe", help="create or change a subscription")
    p.add_argument("name")
    p.add_argument("filters", nargs="+", help="osmium tags-filter expressions, e.g. nwr/amenity=charging_station")
    p.add_argument("--description")
    sub.add_parser("unsubscribe", help="delete a subscription").add_argument("name")
    p = sub.add_parser("add-client", help="create a database login for a client program")
    p.add_argument("name")
    p.add_argument("--password", help="default: a random one")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load()
    cfg.data_dir.mkdir(parents=True, exist_ok=True)

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())

    conn = db.connect(cfg.database_url)
    db.migrate(conn)
    cmd = args.command or "loop"
    if cmd == "import":
        print(osm.import_extract(cfg, conn, full=True))
        return
    if cmd == "replicate":
        print(osm.replicate_once(cfg, conn))
        return
    if cmd == "list":
        print(json.dumps([s.as_dict() for s in subscriptions.list_all(conn)], default=str, indent=2))
        return
    if cmd == "subscribe":
        print(json.dumps(subscriptions.upsert(conn, args.name, args.filters, args.description).as_dict(),
                         default=str, indent=2))
        return
    if cmd == "unsubscribe":
        print("deleted" if subscriptions.delete(conn, args.name) else "not found")
        return
    if cmd == "add-client":
        print(add_client(cfg, conn, args.name, args.password))
        return

    backoff = Backoff()
    log.info("updater started")
    while not stop.is_set():
        try:
            busy = step(cfg, conn, backoff)
        except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
            log.warning("database connection lost (%s), reconnecting", exc)
            try:
                conn.close()
            except Exception:
                pass
            conn = db.connect(cfg.database_url, retries=10**6)
            continue
        if getattr(args, "once", False):
            break
        stop.wait(1 if busy else 15)
    log.info("updater stopped")


if __name__ == "__main__":
    main()
