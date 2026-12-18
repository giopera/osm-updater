"""End-to-end tests against a real PostGIS (set DATABASE_URL to a superuser login)."""

import os

import pytest

pytestmark = pytest.mark.skipif(not os.environ.get("DATABASE_URL"), reason="needs DATABASE_URL")


@pytest.fixture()
def conn(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    from osmupdater import db
    from osmupdater.config import load

    c = db.connect(load().database_url)
    c.execute("DROP SCHEMA IF EXISTS osm_feeds CASCADE")
    c.execute("DROP SCHEMA IF EXISTS osmu CASCADE")
    c.commit()
    db.migrate(c)
    yield c
    c.close()


def _ready(conn):
    from osmupdater import db

    with conn.transaction():
        db.set_state(conn, "replication", {"timestamp": "2026-01-01T00:00:00+00:00", "imported_at": "2026-01-01T00:00:00+00:00"})


def test_subscriptions_feeds_and_versions(conn):
    from osmupdater import subscriptions as subs
    from osmupdater.config import load
    from osmupdater.osm import Obj, write_objects

    cfg = load()
    s = subs.upsert(conn, "charging", ["nwr/amenity=charging_station", "man_made=charge_point"], "EV charging")
    assert s.status == "backfill"  # nothing imported yet
    _ready(conn)
    conn.execute("UPDATE osmu.subscription SET status = 'ready'")
    conn.commit()

    # Covered by an existing ready subscription: ready at once.
    assert subs.upsert(conn, "fast", ["n/amenity=charging_station"]).status == "ready"
    # Not covered: must be imported.
    assert subs.upsert(conn, "fuel", ["amenity=fuel"]).status == "backfill"

    v0 = {x.name: x.data_version for x in subs.list_all(conn)}
    with conn.transaction():
        write_objects(conn, cfg, [
            Obj("n", 1, 1, 9.19, 45.46, {"amenity": "charging_station"}),
            Obj("w", 2, 1, 9.2, 45.47, {"amenity": "charging_station"}, [10, 11, 12, 10],
                [(9.19, 45.46), (9.21, 45.46), (9.2, 45.48), (9.19, 45.46)]),
            Obj("n", 3, 1, 9.3, 45.5, {"amenity": "fuel"}),
            Obj("n", 4, 1, 2.35, 48.85, {"amenity": "fuel"}),  # Paris: outside the region
        ], [])
    conn.commit()
    v1 = {x.name: x.data_version for x in subs.list_all(conn)}
    assert all(v1[n] == v0[n] + 1 for n in v0)

    rows = conn.execute("SELECT osm_type, osm_id, GeometryType(geom) FROM osm_feeds.charging ORDER BY 1, 2").fetchall()
    assert rows == [("n", 1, "POINT"), ("w", 2, "POLYGON")]
    assert conn.execute("SELECT count(*) FROM osm_feeds.fast").fetchone()[0] == 1
    assert conn.execute("SELECT osm_id FROM osm_feeds.fuel").fetchall() == [(3,)]

    # Same version, same data: nothing changes. Older versions never win.
    with conn.transaction():
        assert write_objects(conn, cfg, [Obj("n", 1, 1, 9.19, 45.46, {"amenity": "charging_station"}),
                                         Obj("n", 3, 0, 0, 0, {"amenity": "fuel"})], []) == 0
    # A delete touches only the subscriptions that contained the object.
    with conn.transaction():
        write_objects(conn, cfg, [], [("n", 3, 2)])
    conn.commit()
    v2 = {x.name: x.data_version for x in subs.list_all(conn)}
    assert v2["fuel"] == v1["fuel"] + 1 and v2["charging"] == v1["charging"]

    # Deleting a subscription removes the objects nobody asks for any more.
    with conn.transaction():
        write_objects(conn, cfg, [Obj("n", 5, 1, 9.3, 45.5, {"amenity": "fuel"})], [])
    conn.commit()
    assert subs.delete(conn, "fuel")
    assert conn.execute("SELECT count(*) FROM osmu.object WHERE tags->>'amenity' = 'fuel'").fetchone()[0] == 0
    assert conn.execute("SELECT to_regclass('osm_feeds.fuel')").fetchone()[0] is None

    # Full import: objects absent from the extract and not changed since are removed.
    from datetime import datetime, timezone
    with conn.transaction():
        write_objects(conn, cfg, [Obj("n", 1, 1, 9.19, 45.46, {"amenity": "charging_station"})], [],
                      keep_since=datetime(2026, 1, 1, tzinfo=timezone.utc))
    conn.commit()
    assert conn.execute("SELECT count(*) FROM osmu.object").fetchone()[0] == 1


def test_client_login_and_control_api(conn):
    import psycopg
    from fastapi.testclient import TestClient

    from osmupdater import updater
    from osmupdater.config import load

    cfg = load()
    url = updater.add_client(cfg, conn, "testclient", "secret")
    assert url.startswith("postgresql://testclient:secret@postgis:5432/")
    conn.autocommit = False

    from osmupdater.api import app

    with TestClient(app) as client:
        r = client.put("/v1/subscriptions/shops", json={"filters": ["shop=bakery"]})
        assert r.status_code == 200 and r.json()["view"] == "osm_feeds.shops"
        assert client.put("/v1/subscriptions/Bad-Name", json={"filters": ["shop"]}).status_code == 422
        assert client.put("/v1/subscriptions/x", json={"filters": ["=bad"]}).status_code == 422
        assert [s["name"] for s in client.get("/v1/subscriptions").json()] == ["shops"]
        st = client.get("/v1/status").json()
        assert st["subscriptions"]["shops"]["status"] == "backfill"

    # The client reads the feed and writes only in its own schema.
    info = conn.info
    with psycopg.connect(host=info.host, port=info.port, dbname=info.dbname, user="testclient", password="secret") as c:
        assert c.execute("SELECT count(*) FROM osm_feeds.shops").fetchone()[0] == 0
        c.execute("CREATE TABLE mine (x int)")
        assert c.execute("SELECT to_regclass('testclient.mine')").fetchone()[0] is not None
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            c.execute("DELETE FROM osmu.object")
    conn.execute("DROP SCHEMA testclient CASCADE")
    conn.execute("DROP ROLE testclient")
    conn.commit()
