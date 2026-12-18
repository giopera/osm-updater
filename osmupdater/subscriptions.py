"""Subscriptions: the feature sets client programs ask the updater to track.

Each subscription gets a view `osm_feeds.<name>` over the shared object table,
restricted to its filters. A subscription is `ready` once its objects have been
imported and replication has caught up; before that the view may be partial.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from . import db, filters as flt

log = logging.getLogger(__name__)

NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,47}$")
NOTIFY_CHANNEL = "osm_updater"


@dataclass
class Subscription:
    name: str
    filters: list[str]
    description: str | None
    status: str
    created_at: datetime
    updated_at: datetime
    ready_at: datetime | None
    data_version: int
    changed_at: datetime | None

    @property
    def parsed(self) -> list[flt.Filter]:
        return [flt.parse(f) for f in self.filters]

    def as_dict(self) -> dict:
        return {"name": self.name, "view": f"osm_feeds.{self.name}", "filters": self.filters,
                "description": self.description, "status": self.status, "created_at": self.created_at,
                "updated_at": self.updated_at, "ready_at": self.ready_at, "data_version": self.data_version,
                "changed_at": self.changed_at}


_COLS = "name, filters, description, status, created_at, updated_at, ready_at, data_version, changed_at"


def list_all(conn: psycopg.Connection) -> list[Subscription]:
    return [Subscription(*r) for r in conn.execute(f"SELECT {_COLS} FROM osmu.subscription ORDER BY name")]


def get(conn: psycopg.Connection, name: str) -> Subscription | None:
    r = conn.execute(f"SELECT {_COLS} FROM osmu.subscription WHERE name = %s", (name,)).fetchone()
    return Subscription(*r) if r else None


def all_filters(subs: Iterable[Subscription]) -> list[flt.Filter]:
    return flt.union(s.parsed for s in subs)


def _create_view(conn: psycopg.Connection, name: str, fs: list[flt.Filter]) -> None:
    view = sql.Identifier("osm_feeds", name)
    conn.execute(sql.SQL("DROP VIEW IF EXISTS {}").format(view))
    conn.execute(sql.SQL("""CREATE VIEW {} AS
        SELECT osm_type, osm_id, version, timestamp, tags, geom, point, updated_at
        FROM osmu.object WHERE {}""").format(view, flt.where(fs)))
    conn.execute(sql.SQL("GRANT SELECT ON {} TO osm_reader").format(view))


def prune(conn: psycopg.Connection) -> int:
    """Delete objects no subscription asks for any more (inside the caller's transaction)."""
    fs = all_filters(list_all(conn))
    return conn.execute(sql.SQL("DELETE FROM osmu.object WHERE NOT COALESCE({}, false)").format(flt.where(fs))).rowcount


def upsert(conn: psycopg.Connection, name: str, filter_exprs: list[str], description: str | None = None) -> Subscription:
    """Create or change a subscription. Its data is ready at once when other
    ready subscriptions already cover its filters; otherwise it is imported."""
    if not NAME_RE.match(name):
        raise ValueError("name must match ^[a-z][a-z0-9_]{0,47}$")
    parsed = flt.parse_all(filter_exprs)
    canon = sorted({f.canonical() for f in parsed})
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(4244)")
        old = get(conn, name)
        if old and sorted(old.filters) == canon:
            if description is not None and description != old.description:
                conn.execute("UPDATE osmu.subscription SET description = %s, updated_at = now() WHERE name = %s",
                             (description, name))
            _create_view(conn, name, parsed)  # cheap; repairs a dropped view
        else:
            # Objects already tracked for other subscriptions need no import.
            have = [s for s in list_all(conn) if s.name != name] + ([old] if old else [])
            imported = db.get_state(conn, "replication") is not None
            if imported and flt.covered(parsed, all_filters(s for s in have if s.status == "ready")):
                status = "ready"
            elif imported and flt.covered(parsed, all_filters(s for s in have if s.status != "backfill")):
                status = "catching_up"
            else:
                status = "backfill"
            conn.execute("""
                INSERT INTO osmu.subscription (name, filters, description, status, ready_at)
                VALUES (%(n)s, %(f)s, %(d)s, %(s)s, CASE WHEN %(s)s = 'ready' THEN now() END)
                ON CONFLICT (name) DO UPDATE SET filters = EXCLUDED.filters,
                    description = COALESCE(EXCLUDED.description, osmu.subscription.description),
                    status = EXCLUDED.status, ready_at = EXCLUDED.ready_at, updated_at = now(),
                    data_version = osmu.subscription.data_version + 1, changed_at = now()
            """, {"n": name, "f": Jsonb(canon), "d": description, "s": status})
            _create_view(conn, name, parsed)
            removed = prune(conn)
            log.info("subscription %s %s: %s (%s); %d objects no longer needed", name,
                     "changed" if old else "created", ", ".join(canon), status, removed)
    conn.commit()
    return get(conn, name)


def delete(conn: psycopg.Connection, name: str) -> bool:
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(4244)")
        found = conn.execute("DELETE FROM osmu.subscription WHERE name = %s", (name,)).rowcount > 0
        conn.execute(sql.SQL("DROP VIEW IF EXISTS {}").format(sql.Identifier("osm_feeds", name)))
        if found:
            removed = prune(conn)
            log.info("subscription %s deleted; %d objects no longer needed", name, removed)
    conn.commit()
    return found


def bump(conn: psycopg.Connection, changed: list[tuple[str, dict]]) -> list[str]:
    """Advance `data_version` of the subscriptions touched by these (type, tags)
    changes and notify listeners. Runs inside the caller's transaction."""
    if not changed:
        return []
    names = [s.name for s in list_all(conn) if any(flt.matches_any(s.parsed, t, tags) for t, tags in changed)]
    if names:
        conn.execute("""UPDATE osmu.subscription SET data_version = data_version + 1, changed_at = now()
                        WHERE name = ANY(%s)""", (names,))
        for n in names:
            conn.execute("SELECT pg_notify(%s, %s)", (NOTIFY_CHANNEL, n))
    return names


def mark_caught_up(conn: psycopg.Connection) -> None:
    """Called when replication reached the newest diff: imported feeds are ready."""
    names = [r[0] for r in conn.execute("""UPDATE osmu.subscription SET status = 'ready', ready_at = now()
                                           WHERE status = 'catching_up' RETURNING name""")]
    for n in names:
        conn.execute("SELECT pg_notify(%s, %s)", (NOTIFY_CHANNEL, n))
        log.info("subscription %s is ready", n)
