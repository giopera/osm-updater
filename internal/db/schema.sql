-- OSM updater schema. Idempotent: run at every start.
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE SCHEMA IF NOT EXISTS osmu;       -- the updater's own tables
CREATE SCHEMA IF NOT EXISTS osm_feeds;  -- one view per subscription, read by client programs

-- Checkpoints (replication position, last runs, errors). Written in the same
-- transaction as the data they describe.
CREATE TABLE IF NOT EXISTS osmu.state (
    key        text PRIMARY KEY,
    value      jsonb NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- What client programs asked to track. `filters` are osmium tags-filter
-- expressions. `data_version` grows every time an object of the feed changes,
-- so a client only has to compare it with the last value it has seen.
CREATE TABLE IF NOT EXISTS osmu.subscription (
    name         text PRIMARY KEY CHECK (name ~ '^[a-z][a-z0-9_]{0,47}$'),
    filters      jsonb NOT NULL,
    description  text,
    status       text NOT NULL DEFAULT 'backfill' CHECK (status IN ('backfill', 'catching_up', 'ready')),
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    ready_at     timestamptz,
    data_version bigint NOT NULL DEFAULT 0,
    changed_at   timestamptz
);

-- Every OSM object matched by at least one subscription, inside the region.
-- geom: point for nodes, LineString (or Polygon when closed) for ways, a
-- representative point for relations. point: representative point of any
-- object (mean of the unique node positions for ways).
CREATE TABLE IF NOT EXISTS osmu.object (
    osm_type   char(1) NOT NULL CHECK (osm_type IN ('n', 'w', 'r')),
    osm_id     bigint  NOT NULL,
    version    integer NOT NULL,
    timestamp  timestamptz,
    tags       jsonb   NOT NULL,
    geom       geometry(Geometry, 4326) NOT NULL,
    point      geometry(Point, 4326) NOT NULL,
    nodes      bigint[],
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (osm_type, osm_id)
);
CREATE INDEX IF NOT EXISTS object_point_idx ON osmu.object USING gist (point);
CREATE INDEX IF NOT EXISTS object_geom_idx ON osmu.object USING gist (geom);
CREATE INDEX IF NOT EXISTS object_tags_idx ON osmu.object USING gin (tags);
CREATE INDEX IF NOT EXISTS object_nodes_idx ON osmu.object USING gin (nodes);

-- Subscriptions with `areas` also want the polygon of multipolygon and boundary
-- relations. area: that polygon, NULL when the boundary is not closed.
-- members: the ways of the boundary, to notice when one of them changes.
ALTER TABLE osmu.subscription ADD COLUMN IF NOT EXISTS areas boolean NOT NULL DEFAULT false;
ALTER TABLE osmu.object ADD COLUMN IF NOT EXISTS area geometry(MultiPolygon, 4326);
ALTER TABLE osmu.object ADD COLUMN IF NOT EXISTS members bigint[];
CREATE INDEX IF NOT EXISTS object_members_idx ON osmu.object USING gin (members) WHERE members IS NOT NULL;

-- The polygon enclosed by the ways of a boundary (a MultiLineString). Rings
-- inside others are holes, whatever their role. NULL without a closed ring.
CREATE OR REPLACE FUNCTION osmu.build_area(wkt text) RETURNS geometry LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE g geometry;
BEGIN
    g := ST_Multi(ST_CollectionExtract(ST_MakeValid(ST_BuildArea(ST_GeomFromText(wkt, 4326))), 3));
    RETURN CASE WHEN g IS NULL OR ST_IsEmpty(g) THEN NULL ELSE g END;
EXCEPTION WHEN internal_error THEN -- broken geometry must not stop an import
    RETURN NULL;
END $$;

-- Subscriptions with `members` (public transport routes) also want what their
-- relations are made of. rel_members: the members in order, [[type, id, role], ...].
-- member_way and member_node: the member ways and nodes of those relations, each
-- stored once however many relations share it, whether or not a filter matches it.
ALTER TABLE osmu.subscription ADD COLUMN IF NOT EXISTS members boolean NOT NULL DEFAULT false;
ALTER TABLE osmu.object ADD COLUMN IF NOT EXISTS rel_members jsonb;
CREATE TABLE IF NOT EXISTS osmu.member_way (
    osm_id  bigint PRIMARY KEY,
    version integer NOT NULL,
    tags    jsonb NOT NULL,
    nodes   bigint[] NOT NULL,
    geom    geometry(LineString, 4326) -- NULL with fewer than two known nodes
);
CREATE INDEX IF NOT EXISTS member_way_nodes_idx ON osmu.member_way USING gin (nodes);
CREATE TABLE IF NOT EXISTS osmu.member_node (
    osm_id  bigint PRIMARY KEY,
    version integer NOT NULL,
    tags    jsonb NOT NULL,
    geom    geometry(Point, 4326) NOT NULL
);

-- Region polygon: objects outside it are not kept.
CREATE TABLE IF NOT EXISTS osmu.region (
    id   integer PRIMARY KEY,
    name text NOT NULL,
    geom geometry(MultiPolygon, 4326) NOT NULL
);
CREATE INDEX IF NOT EXISTS region_geom_idx ON osmu.region USING gist (geom);

-- The region cut into small pieces: testing a point against the whole border
-- (tens of thousands of vertices) takes milliseconds, against a piece found by
-- the index microseconds. Kept in step with osmu.region by a trigger.
CREATE TABLE IF NOT EXISTS osmu.region_part (
    geom geometry(Polygon, 4326) NOT NULL
);
CREATE INDEX IF NOT EXISTS region_part_geom_idx ON osmu.region_part USING gist (geom);

CREATE OR REPLACE FUNCTION osmu.split_region() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM osmu.region_part;
    INSERT INTO osmu.region_part (geom)
        SELECT (ST_Dump(ST_CollectionExtract(p, 3))).geom
        FROM osmu.region r, LATERAL ST_Subdivide(r.geom, 128) AS p;
    RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER region_split AFTER INSERT OR UPDATE OR DELETE ON osmu.region
    FOR EACH STATEMENT EXECUTE FUNCTION osmu.split_region();
-- A region loaded by an earlier version has no pieces yet.
UPDATE osmu.region SET id = id WHERE NOT EXISTS (SELECT 1 FROM osmu.region_part);

CREATE OR REPLACE FUNCTION osmu.in_region(g geometry, minx float8, miny float8, maxx float8, maxy float8)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT CASE
        WHEN EXISTS (SELECT 1 FROM osmu.region_part) THEN EXISTS (SELECT 1 FROM osmu.region_part r WHERE ST_Intersects(r.geom, g))
        ELSE g && ST_MakeEnvelope(minx, miny, maxx, maxy, 4326)
    END
$$;

-- Read access for client programs: role osm_reader (granted to each client role).
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'osm_reader') THEN
        CREATE ROLE osm_reader NOLOGIN;
    END IF;
END $$;
GRANT USAGE ON SCHEMA osmu, osm_feeds TO osm_reader;
GRANT SELECT ON osmu.subscription, osmu.state, osmu.region, osmu.member_way, osmu.member_node TO osm_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA osm_feeds TO osm_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA osm_feeds GRANT SELECT ON TABLES TO osm_reader;
