# OSM updater

Keeps a PostGIS copy of the OpenStreetMap features that other programs ask for,
up to date within minutes. Programs on the same network **subscribe** to a set
of tags through a small HTTP control API, then read the objects straight from
PostGIS, through a view made for them.

This stack owns the database: PostGIS, the updater and the control API run
together, and client programs (such as [CSCS](https://github.com/giopera/PUN-Viewer))
run in their own stacks.

```
 openstreetmap.fr Italy extract ─┐                          ┌─► osm_feeds.cscs_charging ─► CSCS
 minutely diffs (planet fallback)├─► updater ─► osmu.object ┼─► osm_feeds.<name>       ─► other programs
 OSM API (way/relation geometry) ┘      ▲                    └─  (one view per subscription)
                                        │
          control API (http://osm-updater:8000): PUT /v1/subscriptions/<name>
```

## How it works

- **Subscriptions.** A subscription is a name and a list of tag filters in the
  syntax of `osmium tags-filter`: `[nwr/]key[=value[,value...]]`, for example
  `nwr/amenity=charging_station` or `n/shop=bakery,pastry`. The updater keeps
  every object matched by at least one subscription, inside the region, in one
  table (`osmu.object`), and makes a view per subscription,
  `osm_feeds.<name>`, with only its objects.
- **Areas.** By default a relation is only a point, which is enough for shops
  and stations. A subscription with `"areas": true` (parks, protected areas,
  municipalities) also gets the polygon of its `multipolygon` and `boundary`
  relations, in the column `area` of its view.
- **Members.** A subscription with `"members": true` (public transport routes)
  also gets the ordered members of its relations, in the column `members` of its
  view, and the ways and nodes they refer to (see below).
- **Import.** A new subscription whose filters are not already covered by
  another one is imported from the regional extract (kept on disk, refreshed
  weekly), then brought up to date by the diffs. The extract is read in three
  passes (relations, ways, nodes), keeping in memory only the matching objects
  and the nodes and member ways their geometry needs. Its `status` goes
  `backfill` → `catching_up` → `ready`. Read the view only when `ready`:
  before that it can be incomplete or behind.
- **Replication.** Minutely diffs cropped to Italy from openstreetmap.fr; the
  planet minutely diffs while the mirror lags more than `OSM_MIRROR_MAX_LAG_MIN`;
  planet hourly or daily diffs to catch up after long outages; a full re-import
  beyond `OSM_MAX_LAG_DAYS` and every `OSM_RESYNC_DAYS` to correct any drift.
  Ways and relations changed by a diff are fetched from the OSM API to get
  their geometry (ways 100 per request, with their nodes in bulk). A batch
  needing more than `OSM_API_MAX_FETCH` (20,000) of them is split into smaller
  ones. Dense features are fine (all parkings, street lamps, lit streets:
  about a million objects in Italy), because each batch looks up only the
  objects it contains; all buildings or all roads would still be too much for
  the OSM API.
- **Change tracking.** Each subscription has a `data_version` that grows every
  time one of its objects is added, changed or removed, and a `pg_notify` on
  the channel `osm_updater` with its name. Clients compare `data_version` with
  the last value they processed, or `LISTEN osm_updater`.
- **Region.** The real border from the OSM relation `REGION_RELATION`
  (Italy, 365331), refreshed monthly; the mirror's `.poly` until it is loaded.

### Feed views

`osm_feeds.<name>` has these columns:

| Column | |
| --- | --- |
| `osm_type`, `osm_id`, `version`, `timestamp` | The OSM object (`n`, `w` or `r`) and its last edit |
| `tags` | `jsonb` |
| `geom` | Point for nodes; LineString for ways, or Polygon when closed; a representative point for relations |
| `point` | A representative point for every object (mean of the unique nodes for ways), with a GiST index |
| `updated_at` | When the updater last wrote the row |
| `area` | Only with `areas`: MultiPolygon of closed ways and of `multipolygon` and `boundary` relations; NULL for anything else and for boundaries that are not closed. Polygons of ways are as mapped, so they can be invalid (`ST_MakeValid`) |
| `members` | Only with `members`: the members of a relation in order, `[["w", 123, "forward"], ["n", 456, "platform"], ...]`; NULL for nodes and ways |

With `members`, the member ways and nodes of those relations are in two tables
that every client can read, each object once however many relations share it:
`osmu.member_way` (`osm_id`, `version`, `tags`, `nodes`, `geom` as a LineString,
also when closed) and `osmu.member_node` (`osm_id`, `version`, `tags`, `geom`).
They follow the diffs, moved nodes included, and `data_version` grows when one of
them changes. A member missing from them is outside the extract or deleted.
Members that are relations are only listed. A relation made only of relations (a
route master) is placed in the middle of those.

The polygon of a relation is refreshed when the relation or one of its member
ways gets a new version. When only nodes of a member way are moved, it is
corrected by the next full import (`OSM_RESYNC_DAYS`). Members that are
relations themselves are not followed.

Subscriptions and the replication position are readable too:
`osmu.subscription` (name, filters, status, data_version, changed_at) and
`osmu.state` (key `replication`: `timestamp` of the OSM data, `sequence`, `source`).

## Control API

Reachable on the Docker network `osm` at `http://osm-updater:8000`, not
published on the host. When `CONTROL_TOKEN` is set, requests need
`Authorization: Bearer <token>`.

| Endpoint | |
| --- | --- |
| `PUT /v1/subscriptions/{name}` | Create or change a subscription. Body: `{"filters": [...], "description": "...", "areas": false, "members": false}` (only `filters` is required). Idempotent: clients can call it at every start. Returns the view name and the status. |
| `GET /v1/subscriptions`, `GET /v1/subscriptions/{name}` | Status, `data_version`, filters |
| `DELETE /v1/subscriptions/{name}` | Drop the subscription and its view; objects no other subscription needs are removed |
| `POST /v1/nearby` | Objects near some points, read from the extract on disk (see below) |
| `GET /v1/status` | Replication position, number of objects, errors (no token needed) |
| `GET /openapi.json` | OpenAPI description |
| `GET /healthz` | 200 when the database answers |

```sh
curl -X PUT http://osm-updater:8000/v1/subscriptions/cscs_charging \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"filters": ["nwr/amenity=charging_station", "nwr/man_made=charge_point"]}'
```

### Nearby lookups

Some features are too dense to subscribe to (all streets, all buildings), but
a client may need them only around a few places: for example the names of the
streets around each charging station. `POST /v1/nearby` answers that from the
extract the updater keeps on disk, without storing anything:

```sh
curl -X POST http://osm-updater:8000/v1/nearby \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"points": [{"id": "a", "lon": 8.9339, "lat": 44.4075}], "radius_m": 150,
       "filters": ["w/highway", "w/place=square"], "require": ["name"], "tags": ["name"],
       "distinct": "name", "limit": 20}'
# {"extract_timestamp": "...", "results": {"a": [{"osm_type": "w", "osm_id": 684309917,
#   "distance_m": 1.9, "tags": {"name": "Piazza De Ferrari"}}, ...]}}
```

- Nodes and ways only; distances go to the nearest node or segment of a way.
  `distinct` keeps the nearest object per value of a tag (a street is often
  many ways), `limit` the nearest N per point.
- Up to 200,000 points, radius up to 1 km. The whole extract is read (three
  passes, about a minute for Italy, a few hundred MB of memory), one request at a
  time, so ask for all points at once and cache the answers.
- The data is as old as the extract (at most a week: the updater downloads it
  again in the background when older, and when missing, for example on a
  database imported by an earlier version). 503 while the extract is not on
  disk (first download, or `KEEP_EXTRACT=false`).

## Running (Docker)

Requirements: Docker with the Compose plugin, about 6 GB of free disk (the
Italy extract is about 2.5 GB and stays on disk with `KEEP_EXTRACT=true`), and
4 GB of RAM (importing dense features, such as all parkings or street lamps, or
a long catch-up takes the updater to 1-2 GB for a few minutes).

```sh
git clone https://github.com/giopera/osm-updater.git && cd osm-updater
cp .env.example .env        # set POSTGRES_PASSWORD and CONTROL_TOKEN
docker compose up -d        # pulls ghcr.io/giopera/osm-updater (or: docker compose up -d --build)
docker compose logs -f updater
```

The compose file creates the Docker network `osm`. A client stack joins it
with:

```yaml
services:
  myapp:
    networks: [osm]
networks:
  osm:
    external: true
```

Each client program gets its own database login. Its tables go in a schema
with its name (the default schema of that login), and it can read every feed:

```sh
docker compose exec updater osm-updater add-client cscs
# postgresql://cscs:<random password>@postgis:5432/geo
```

PostGIS is also published on the host at `127.0.0.1:5433` (`POSTGIS_PORT`),
for psql or QGIS.

Useful commands:

```sh
docker compose exec updater osm-updater list                      # subscriptions
docker compose exec updater osm-updater subscribe fuel nwr/amenity=fuel
docker compose exec updater osm-updater unsubscribe fuel
docker compose exec updater osm-updater import                    # full re-import now
docker compose exec updater osm-updater replicate                 # one batch of diffs now
docker compose exec control osm-updater healthcheck http://127.0.0.1:8000/v1/status
```

To update: `docker compose pull && docker compose up -d`.

### Resilience

- **No in-memory schedule.** Checkpoints live in PostgreSQL; after a reboot
  the updater sees what is overdue and catches up.
- **Atomic, idempotent writes.** Each import and each batch of diffs is
  written in one transaction with its replication position. Older versions
  never overwrite newer ones, so replaying diffs after a crash is harmless.
- **Crash-safe downloads**: `*.part` files resumed with HTTP Range requests,
  checked against the published MD5, fsynced, then renamed.
- **PostgreSQL durability** settings (`fsync`, `full_page_writes`,
  `synchronous_commit`) are on.

## Development

The updater is one static Go binary, `osm-updater` (Go 1.25): `loop` runs the
updater, `serve` the control API, and the other commands (`osm-updater help`)
are for maintenance.

| Package | |
| --- | --- |
| `cmd/osm-updater` | Command line |
| `internal/filters` | Tag filters: parsing, matching, covering, SQL |
| `internal/subs` | Subscriptions and their views |
| `internal/osmdata` | Extract import, replication diffs, OSM API geometry, region border |
| `internal/updater` | Update loop, client logins |
| `internal/api` | Control API |
| `internal/db` | Pool, schema (`schema.sql`), checkpoints |

```sh
docker run -d --name osm-db -e POSTGRES_USER=osm -e POSTGRES_PASSWORD=osm -e POSTGRES_DB=geo -p 5432:5432 postgis/postgis:16-3.5
DATABASE_URL=postgresql://osm:osm@localhost:5432/geo go test ./...   # without DATABASE_URL only the unit tests run
go build ./cmd/osm-updater
```

## Licences

Code: MIT. OpenStreetMap data © OpenStreetMap contributors,
[ODbL](https://www.openstreetmap.org/copyright).
