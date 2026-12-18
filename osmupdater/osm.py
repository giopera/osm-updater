"""OpenStreetMap ingest: imports from the region extract, then minutely diffs.

Import: download the regional extract (openstreetmap.fr Italy), keep only the
objects the subscriptions ask for with `osmium tags-filter`, load them into
PostGIS. It runs once at the start, again every OSM_RESYNC_DAYS to correct any
drift, and for each new subscription whose filters are not covered yet.

Replication: apply minutely diffs cropped to the region (openstreetmap.fr).
When the mirror lags, planet minutely diffs; when far behind, planet hour/day
diffs, so a box offline for weeks catches up in a few large steps. Every batch
is written in one transaction with the new replication position, and upserts
are version-guarded, so an interrupted batch is simply replayed.
"""

from __future__ import annotations

import logging
import subprocess
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

import httpx
import osmium
import psycopg
from osmium.replication.server import ReplicationServer
from osmium.replication.utils import get_replication_header

from . import db, net, subscriptions
from . import filters as flt
from .config import Config

log = logging.getLogger(__name__)


def _tags(o) -> dict:
    return {t.k: t.v for t in o.tags}


def _ts(o) -> datetime | None:
    try:
        t = o.timestamp
        return t if t and t.year > 1970 else None
    except Exception:
        return None


@dataclass
class Obj:
    osm_type: str
    osm_id: int
    version: int
    lon: float
    lat: float
    tags: dict
    nodes: list[int] | None = None
    coords: list[tuple[float, float]] | None = None  # way geometry, in node order
    timestamp: datetime | None = None

    def wkt(self) -> str:
        c = self.coords
        if self.osm_type == "w" and c and len(c) >= 2:
            pts = ",".join(f"{x} {y}" for x, y in c)
            if len(c) >= 4 and c[0] == c[-1]:
                return f"POLYGON(({pts}))"
            return f"LINESTRING({pts})"
        return f"POINT({self.lon} {self.lat})"


def _mean(points: Iterable[tuple[float, float]]) -> tuple[float, float] | None:
    pts = list(dict.fromkeys(points))  # unique, keeps order (closed rings repeat the first node)
    if not pts:
        return None
    return sum(p[0] for p in pts) / len(pts), sum(p[1] for p in pts) / len(pts)


# ---------------------------------------------------------------- database


def write_objects(conn: psycopg.Connection, cfg: Config, upserts: list[Obj], deletes: list[tuple[str, int, int]],
                  keep_since: datetime | None = None) -> int:
    """Apply upserts and deletes (type, id, version) inside the caller's transaction.

    With keep_since (a full import), objects missing from `upserts` are deleted
    unless they changed after that time. The subscriptions whose data changed
    get their data_version advanced. Returns the number of changed rows.
    """
    bbox = cfg.region_bbox_tuple
    changed: list[tuple[str, dict]] = []
    if deletes:
        conn.execute("CREATE TEMP TABLE IF NOT EXISTS osm_del (osm_type char(1), osm_id bigint, version int) ON COMMIT DROP")
        with conn.cursor().copy("COPY osm_del FROM STDIN") as cp:
            for row in deletes:
                cp.write_row(row)
        changed += conn.execute("""DELETE FROM osmu.object s USING osm_del d
                                   WHERE s.osm_type = d.osm_type AND s.osm_id = d.osm_id AND s.version <= d.version
                                   RETURNING s.osm_type, s.tags""").fetchall()
        conn.execute("TRUNCATE osm_del")
    conn.execute("""CREATE TEMP TABLE IF NOT EXISTS osm_in (osm_type char(1), osm_id bigint, version int, ts timestamptz,
                    lon float8, lat float8, wkt text, tags jsonb, nodes bigint[]) ON COMMIT DROP""")
    if upserts:
        with conn.cursor().copy("COPY osm_in FROM STDIN") as cp:
            for o in upserts:
                cp.write_row((o.osm_type, o.osm_id, o.version, o.timestamp, o.lon, o.lat, o.wkt(), db.dumps(o.tags),
                              "{" + ",".join(map(str, o.nodes)) + "}" if o.nodes else None))
        # Newest version wins. An equal version is re-applied only if its
        # geometry changed (a way whose nodes moved).
        conn.execute("""CREATE TEMP TABLE IF NOT EXISTS osm_new ON COMMIT DROP AS
                        SELECT DISTINCT ON (osm_type, osm_id) osm_type, osm_id, version, ts, tags, nodes,
                               ST_SetSRID(ST_MakePoint(lon, lat), 4326) AS point, ST_GeomFromText(wkt, 4326) AS geom
                        FROM osm_in ORDER BY osm_type, osm_id, version DESC""")
        stale = conn.execute("""
            DELETE FROM osmu.object s USING osm_new i
            WHERE s.osm_type = i.osm_type AND s.osm_id = i.osm_id
              AND (s.version < i.version OR (s.version = i.version AND NOT (
                   ST_AsBinary(s.geom) = ST_AsBinary(i.geom) AND s.tags = i.tags AND s.nodes IS NOT DISTINCT FROM i.nodes)))
            RETURNING s.osm_type, s.osm_id, s.tags""").fetchall()
        inserted = conn.execute("""
            INSERT INTO osmu.object (osm_type, osm_id, version, timestamp, tags, geom, point, nodes, updated_at)
            SELECT osm_type, osm_id, version, ts, tags, geom, point, nodes, now() FROM osm_new i
            WHERE osmu.in_region(point, %s, %s, %s, %s)
              AND NOT EXISTS (SELECT 1 FROM osmu.object s WHERE s.osm_type = i.osm_type AND s.osm_id = i.osm_id)
            RETURNING osm_type, osm_id, tags""", bbox).fetchall()
        changed += [(t, g) for t, _, g in stale] + [(t, g) for t, _, g in inserted]
    if keep_since is not None:
        changed += conn.execute("""
            DELETE FROM osmu.object s
            WHERE (s.timestamp IS NULL OR s.timestamp <= %s)
              AND NOT EXISTS (SELECT 1 FROM osm_in i WHERE i.osm_type = s.osm_type AND i.osm_id = s.osm_id)
            RETURNING s.osm_type, s.tags""", (keep_since,)).fetchall()
    conn.execute("TRUNCATE osm_in")
    conn.execute("DROP TABLE IF EXISTS osm_new")
    subscriptions.bump(conn, changed)
    return len(changed)


def load_region_poly(conn: psycopg.Connection, text: str, name: str) -> None:
    """Parse an Osmosis .poly file into the region table (inside caller's tx)."""
    lines = [ln.strip() for ln in text.splitlines()]
    polys: list[list[list[tuple[float, float]]]] = []  # polygons -> rings
    i = 1
    while i < len(lines):
        head = lines[i]
        i += 1
        if head == "END" or head == "":
            continue
        ring = []
        while i < len(lines) and lines[i] != "END":
            parts = lines[i].split()
            if len(parts) >= 2:
                ring.append((float(parts[0]), float(parts[1])))
            i += 1
        i += 1
        if len(ring) < 3:
            continue
        if ring[0] != ring[-1]:
            ring.append(ring[0])
        if head.startswith("!") and polys:
            polys[-1].append(ring)  # hole
        else:
            polys.append([ring])
    if not polys:
        raise ValueError("empty .poly file")
    wkt = "MULTIPOLYGON(" + ",".join(
        "(" + ",".join("(" + ",".join(f"{x} {y}" for x, y in r) + ")" for r in p) + ")" for p in polys) + ")"
    conn.execute("DELETE FROM osmu.region")
    conn.execute("INSERT INTO osmu.region (id, name, geom) VALUES (1, %s, ST_Multi(ST_MakeValid(ST_GeomFromText(%s, 4326))))",
                 (name, wkt))


def region_from_relation(cfg: Config, rel_id: int) -> str:
    """Download a boundary relation from the OSM API and assemble it (hex WKB)."""
    path = cfg.data_dir / "osm" / f"boundary-{rel_id}.osm"
    path.parent.mkdir(parents=True, exist_ok=True)
    with net.client(cfg.user_agent, timeout=300) as http:
        net.download(http, f"{cfg.osm_api_url}/relation/{rel_id}/full", path)
    fab = osmium.geom.WKBFactory()
    for o in osmium.FileProcessor(str(path)).with_areas():
        if o.is_area() and not o.from_way() and o.orig_id() == rel_id:
            return fab.create_multipolygon(o)
    raise RuntimeError(f"relation {rel_id} could not be assembled into a polygon")


def ensure_region(cfg: Config, conn: psycopg.Connection) -> bool:
    """Use the real border as region (refreshed every few weeks). Objects
    outside it are removed. Returns True if the region changed."""
    if not cfg.region_relation:
        return False
    source = f"relation/{cfg.region_relation}"
    st = db.get_state(conn, "region") or {}
    conn.commit()
    fresh = st.get("source") == source and st.get("loaded_at") and \
        datetime.now(timezone.utc) - datetime.fromisoformat(st["loaded_at"]) < timedelta(days=cfg.region_refresh_days)
    if fresh:
        return False
    wkb = region_from_relation(cfg, cfg.region_relation)
    with conn.transaction():
        conn.execute("DELETE FROM osmu.region")
        conn.execute("""INSERT INTO osmu.region (id, name, geom)
                        VALUES (1, %s, ST_Multi(ST_CollectionExtract(ST_MakeValid(ST_GeomFromWKB(decode(%s, 'hex'), 4326)), 3)))""",
                     (source, wkb))
        removed = conn.execute("""DELETE FROM osmu.object s WHERE NOT EXISTS
                                  (SELECT 1 FROM osmu.region r WHERE ST_Intersects(r.geom, s.point))
                                  RETURNING s.osm_type, s.tags""").fetchall()
        subscriptions.bump(conn, removed)
        db.set_state(conn, "region", {"source": source, "loaded_at": datetime.now(timezone.utc).isoformat()})
    conn.commit()
    log.info("region set to OSM %s; removed %d objects outside it", source, len(removed))
    return True


# ------------------------------------------------------------------ import


def read_extract(path: Path, fs: list[flt.Filter]) -> list[Obj]:
    """Read the objects matching the filters (with geometry) from a filtered PBF."""
    node_loc: dict[int, tuple[float, float]] = {}
    way_pts: dict[int, tuple[float, float]] = {}
    out: list[Obj] = []
    for o in osmium.FileProcessor(str(path)).with_locations():
        if o.is_node():
            if not o.location.valid():
                continue
            pt = (o.location.lon, o.location.lat)
            node_loc[o.id] = pt
            if flt.matches_any(fs, "n", o.tags):
                out.append(Obj("n", o.id, o.version, pt[0], pt[1], _tags(o), timestamp=_ts(o)))
        elif o.is_way():
            coords = [(n.lon, n.lat) for n in o.nodes if n.location.valid()]
            c = _mean(coords)
            if c is None:
                continue
            way_pts[o.id] = c
            if flt.matches_any(fs, "w", o.tags):
                out.append(Obj("w", o.id, o.version, c[0], c[1], _tags(o), [n.ref for n in o.nodes], coords, _ts(o)))
        elif o.is_relation():
            if not flt.matches_any(fs, "r", o.tags):
                continue
            pts = []
            for m in o.members:
                if m.type == "w" and m.ref in way_pts:
                    pts.append(way_pts[m.ref])
                elif m.type == "n" and m.ref in node_loc:
                    pts.append(node_loc[m.ref])
            c = _mean(pts)
            if c:
                out.append(Obj("r", o.id, o.version, c[0], c[1], _tags(o), timestamp=_ts(o)))
    return out


def _extract_timestamp(cfg: Config, pbf: Path) -> datetime:
    _, _, ts = get_replication_header(str(pbf))
    if ts is None:
        # openstreetmap.fr publishes the extract position next to the file.
        try:
            with net.client(cfg.user_agent) as http:
                txt = http.get(cfg.osm_extract_url.removesuffix(".osm.pbf") + ".state.txt").raise_for_status().text
            for line in txt.splitlines():
                if line.startswith("timestamp="):
                    ts = datetime.fromisoformat(line.split("=", 1)[1].replace("\\", "").replace("Z", "+00:00"))
        except Exception as exc:
            log.warning("no extract state file: %s", exc)
    if ts is None:
        ts = datetime.fromtimestamp(pbf.stat().st_mtime, timezone.utc) - timedelta(days=1)
        log.warning("extract has no replication timestamp, assuming %s", ts.isoformat())
    return ts


def _get_extract(cfg: Config, fresh: bool) -> tuple[Path, datetime]:
    """The extract on disk (downloaded again when `fresh` or older than a week)."""
    osm_dir = cfg.data_dir / "osm"
    osm_dir.mkdir(parents=True, exist_ok=True)
    pbf = osm_dir / "extract.osm.pbf"
    if pbf.exists() and (fresh or time.time() - pbf.stat().st_mtime > 7 * 86400):
        pbf.unlink()
    with net.client(cfg.user_agent) as http:
        if not pbf.exists():
            md5 = None
            try:
                md5 = http.get(cfg.osm_extract_url + ".md5").raise_for_status().text.split()[0]
            except Exception as exc:  # checksum is optional
                log.warning("no checksum for extract: %s", exc)
            log.info("downloading %s", cfg.osm_extract_url)
            net.download(http, cfg.osm_extract_url, pbf, md5=md5)
    return pbf, _extract_timestamp(cfg, pbf)


def import_extract(cfg: Config, conn: psycopg.Connection, full: bool) -> dict:
    """Import objects from the extract.

    full=True (first start, periodic resync): every subscription, and objects
    missing from the extract are removed. full=False: only the subscriptions
    waiting for their data (status 'backfill'). Either way the replication
    position moves back to the extract time if it was ahead, so the imported
    objects are brought up to date by the diffs (replaying is harmless).
    """
    subs = subscriptions.list_all(conn)
    conn.commit()
    targets = subs if full else [s for s in subs if s.status == "backfill"]
    if not targets:
        return {"imported": 0}
    fs = subscriptions.all_filters(targets)
    pbf, ts = _get_extract(cfg, fresh=full)
    osm_dir = pbf.parent

    if not db.get_state(conn, "region"):
        try:
            with net.client(cfg.user_agent) as http:
                poly_text = http.get(cfg.osm_region_poly_url).raise_for_status().text
            with conn.transaction():
                load_region_poly(conn, poly_text, cfg.osm_region_poly_url.rsplit("/", 1)[-1])
                db.set_state(conn, "region", {"source": cfg.osm_region_poly_url,
                                              "loaded_at": datetime.now(timezone.utc).isoformat()})
        except Exception as exc:
            log.warning("region polygon unavailable, using bbox %s: %s", cfg.region_bbox, exc)
    conn.commit()

    filtered = osm_dir / "filtered.osm.pbf"
    subprocess.run(["osmium", "tags-filter", "--overwrite", "-o", str(filtered), str(pbf),
                    *[f.canonical() for f in fs]], check=True)
    objs = read_extract(filtered, fs)
    filtered.unlink(missing_ok=True)
    log.info("extract (data up to %s): %d objects for %s", ts.isoformat(), len(objs), ", ".join(s.name for s in targets))

    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(4244)")  # no subscription changes meanwhile
        changed = write_objects(conn, cfg, objs, [], keep_since=ts if full else None)
        rep = db.get_state(conn, "replication")
        if rep is None or datetime.fromisoformat(rep["timestamp"]) > ts:
            rep = {**(rep or {}), "timestamp": ts.isoformat(), "granularity": None, "sequence": None}
        if full:
            rep["imported_at"] = datetime.now(timezone.utc).isoformat()
            rep["import_source"] = cfg.osm_extract_url
        db.set_state(conn, "replication", rep)
        names = [s.name for s in targets if s.status == "backfill"]
        conn.execute("UPDATE osmu.subscription SET status = 'catching_up' WHERE name = ANY(%s) AND status = 'backfill'",
                     (names,))
    conn.commit()
    if not cfg.keep_extract:
        pbf.unlink(missing_ok=True)
    return {"imported": len(objs), "changed": changed, "extract_timestamp": ts.isoformat()}


# -------------------------------------------------------------- replication


class DiffCollector(osmium.SimpleHandler):
    """Collects relevant changes from a (simplified) replication diff."""

    def __init__(self, fs: list[flt.Filter], known: set[tuple[str, int]], way_nodes: set[int],
                 bbox: tuple[float, float, float, float]):
        super().__init__()
        self.fs = fs
        self.known = known
        self.way_nodes = way_nodes
        self.bbox = bbox
        self.upserts: list[Obj] = []
        self.deletes: list[tuple[str, int, int]] = []
        self.fetch: dict[tuple[str, int], int] = {}  # objects needing geometry from the API
        self.region_nodes: set[int] = set()
        self.moved_nodes: set[int] = set()
        self.candidate_ways: list[tuple[int, int, list[int]]] = []
        self.candidate_rels: list[tuple[int, int, list[tuple[str, int]]]] = []

    def _in_bbox(self, lon, lat) -> bool:
        b = self.bbox
        return b[0] <= lon <= b[2] and b[1] <= lat <= b[3]

    def node(self, n):
        key = ("n", n.id)
        if n.deleted:
            if key in self.known:
                self.deletes.append(("n", n.id, n.version))
            return
        loc_ok = n.location.valid()
        if loc_ok and self._in_bbox(n.location.lon, n.location.lat):
            self.region_nodes.add(n.id)
            if n.id in self.way_nodes:
                self.moved_nodes.add(n.id)
        if flt.matches_any(self.fs, "n", n.tags) and loc_ok:
            if self._in_bbox(n.location.lon, n.location.lat) or key in self.known:
                self.upserts.append(Obj("n", n.id, n.version, n.location.lon, n.location.lat, _tags(n),
                                        timestamp=_ts(n)))
        elif key in self.known:
            self.deletes.append(("n", n.id, n.version))  # no longer matches

    def way(self, w):
        key = ("w", w.id)
        if w.deleted:
            if key in self.known:
                self.deletes.append(("w", w.id, w.version))
            return
        if flt.matches_any(self.fs, "w", w.tags):
            # Location check happens after the whole diff is read (nodes first).
            self.candidate_ways.append((w.id, w.version, [n.ref for n in w.nodes]))
        elif key in self.known:
            self.deletes.append(("w", w.id, w.version))

    def relation(self, r):
        key = ("r", r.id)
        if r.deleted:
            if key in self.known:
                self.deletes.append(("r", r.id, r.version))
            return
        if flt.matches_any(self.fs, "r", r.tags):
            self.candidate_rels.append((r.id, r.version, [(m.type, m.ref) for m in r.members]))
        elif key in self.known:
            self.deletes.append(("r", r.id, r.version))

    def finish(self) -> None:
        fetch_ways = set()
        for wid, ver, nodes in self.candidate_ways:
            if ("w", wid) in self.known or any(n in self.region_nodes for n in nodes):
                self.fetch[("w", wid)] = ver
                fetch_ways.add(wid)
        for rid, ver, members in self.candidate_rels:
            if ("r", rid) in self.known or any(
                    (t == "w" and ref in fetch_ways) or (t == "n" and ref in self.region_nodes) for t, ref in members):
                self.fetch[("r", rid)] = ver


def fetch_full(http: httpx.Client, cfg: Config, fs: list[flt.Filter], osm_type: str, osm_id: int) -> Obj | None | str:
    """Fetch a way or relation with its geometry from the OSM API. 'gone' if deleted or no longer matching."""
    name = {"w": "way", "r": "relation"}[osm_type]
    resp = http.get(f"{cfg.osm_api_url}/{name}/{osm_id}/full.json")
    if resp.status_code in (404, 410):
        return "gone"
    resp.raise_for_status()
    elements = resp.json()["elements"]
    nodes = {e["id"]: (e["lon"], e["lat"]) for e in elements if e["type"] == "node" and "lon" in e}
    ways = {e["id"]: e for e in elements if e["type"] == "way"}
    me = next(e for e in elements if e["type"] == name and e["id"] == osm_id)
    tags = me.get("tags", {})
    if not flt.matches_any(fs, osm_type, tags):
        return "gone"
    ts = datetime.fromisoformat(me["timestamp"].replace("Z", "+00:00")) if me.get("timestamp") else None
    coords = node_ids = None
    if osm_type == "w":
        coords = [nodes[n] for n in me["nodes"] if n in nodes]
        c = _mean(coords)
        node_ids = me["nodes"]
    else:
        pts = []
        for m in me.get("members", []):
            if m["type"] == "node" and m["ref"] in nodes:
                pts.append(nodes[m["ref"]])
            elif m["type"] == "way" and m["ref"] in ways:
                wc = _mean(nodes[n] for n in ways[m["ref"]]["nodes"] if n in nodes)
                if wc:
                    pts.append(wc)
        c = _mean(pts)
    if c is None:
        return None
    return Obj(osm_type, osm_id, me["version"], c[0], c[1], tags, node_ids, coords, ts)


GRANULARITY_PERIOD = {"minute": timedelta(minutes=1), "hour": timedelta(hours=1), "day": timedelta(days=1)}


def _server(cfg: Config, url: str) -> ReplicationServer:
    server = ReplicationServer(url)
    server.set_request_parameter("headers", {"User-Agent": cfg.user_agent})
    server.set_request_parameter("timeout", 60)  # never hang on a stalled mirror
    return server


def pick_granularity(lag: timedelta) -> str:
    if lag > timedelta(days=2):
        return "day"
    if lag > timedelta(hours=6):
        return "hour"
    return "minute"


def replicate_once(cfg: Config, conn: psycopg.Connection) -> dict:
    """Apply one batch of diffs. Returns a small status dict."""
    state = db.get_state(conn, "replication")
    subs = subscriptions.list_all(conn)
    conn.commit()
    if not state:
        raise RuntimeError("nothing imported yet")
    fs = subscriptions.all_filters(subs)
    ts = datetime.fromisoformat(state["timestamp"])
    now = datetime.now(timezone.utc)
    lag = now - ts
    gran = pick_granularity(lag)
    url = cfg.osm_minute_url if gran == "minute" else f"{cfg.osm_replication_base}/{gran}/"
    server = _server(cfg, url)

    if state.get("granularity") == gran and state.get("sequence") is not None:
        start = int(state["sequence"]) + 1
    else:
        # Switching granularity: step back one period so nothing is skipped.
        start = server.timestamp_to_sequence(ts - GRANULARITY_PERIOD[gran])
        if start is None:
            raise RuntimeError(f"cannot map {ts} to a {gran} sequence")
        log.info("replication: switching to %s diffs from sequence %d (lag %s)", gran, start, lag)

    latest = server.get_state_info()
    source = "region" if gran == "minute" else "planet"
    if gran == "minute" and cfg.osm_mirror_max_lag_min > 0:
        # The regional mirror publishes in bursts and can fall behind the
        # planet. Its sequence numbers are the planet's, so while it lags we
        # continue from the planet minutely diffs and switch back later.
        mirror_lag = now - latest.timestamp if latest is not None else None
        if mirror_lag is None or mirror_lag > timedelta(minutes=cfg.osm_mirror_max_lag_min):
            planet = _server(cfg, f"{cfg.osm_replication_base}/minute/")
            planet_latest = planet.get_state_info()
            if planet_latest is not None and (latest is None or planet_latest.sequence > latest.sequence):
                if state.get("source") != "planet":
                    log.info("regional mirror is %s behind, using planet minutely diffs",
                             str(mirror_lag).split(".")[0] if mirror_lag else "unreachable and")
                server, latest, source = planet, planet_latest, "planet"
    if latest is None:
        raise RuntimeError("replication server unreachable")
    if start > latest.sequence:
        return {"granularity": gran, "applied": 0, "lag_s": lag.total_seconds(), "caught_up": True}

    known = {(t, i) for t, i in conn.execute("SELECT osm_type, osm_id FROM osmu.object")}
    way_nodes = {r[0] for r in conn.execute("SELECT DISTINCT unnest(nodes) FROM osmu.object WHERE nodes IS NOT NULL")}
    conn.commit()

    collector = DiffCollector(fs, known, way_nodes, cfg.region_bbox_tuple)
    end_seq = server.apply_diffs(collector, start, max_size=cfg.osm_max_batch_mb * 1024)
    if end_seq is None:
        raise RuntimeError(f"no diffs applied from sequence {start}")
    collector.finish()

    # Ways whose nodes moved: refresh their geometry too.
    if collector.moved_nodes:
        rows = conn.execute("SELECT osm_id, version FROM osmu.object WHERE osm_type = 'w' AND nodes && %s::bigint[]",
                            (list(collector.moved_nodes),)).fetchall()
        conn.commit()
        for wid, ver in rows:
            collector.fetch.setdefault(("w", wid), ver)

    if len(collector.fetch) > cfg.osm_api_max_fetch:
        raise RuntimeError(f"{len(collector.fetch)} ways/relations to fetch from the OSM API in one batch "
                           f"(limit OSM_API_MAX_FETCH={cfg.osm_api_max_fetch}): a subscription is too broad")
    upserts = list(collector.upserts)
    deletes = list(collector.deletes)
    if collector.fetch:
        with net.client(cfg.user_agent, timeout=60) as http:
            for (t, i), ver in collector.fetch.items():
                obj = fetch_full(http, cfg, fs, t, i)
                if obj == "gone":
                    deletes.append((t, i, 2**31 - 1))
                elif obj is not None:
                    upserts.append(obj)
                time.sleep(0.2)  # be gentle with the OSM API

    info = server.get_state_info(end_seq)
    new_ts = info.timestamp if info else ts
    caught_up = end_seq >= latest.sequence
    with conn.transaction():
        changed = write_objects(conn, cfg, upserts, deletes)
        db.set_state(conn, "replication", {**state, "timestamp": new_ts.isoformat(), "granularity": gran,
                                           "sequence": end_seq, "source": source})
        if caught_up:
            subscriptions.mark_caught_up(conn)
    conn.commit()
    log.info("replication %s (%s) %d..%d: +%d -%d changes=%d, data up to %s", gran, source, start, end_seq,
             len(upserts), len(deletes), changed, new_ts.isoformat())
    return {"granularity": gran, "applied": end_seq - start + 1, "changed": changed,
            "lag_s": (now - new_ts).total_seconds(), "caught_up": caught_up}
