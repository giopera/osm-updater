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
  their geometry, so subscriptions should be about sparse features (POIs,
  charging stations, shops), not all roads or buildings: a batch needing more
  than `OSM_API_MAX_FETCH` fetches is refused.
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

Subscriptions and the replication position are readable too:
`osmu.subscription` (name, filters, status, data_version, changed_at) and
`osmu.state` (key `replication`: `timestamp` of the OSM data, `sequence`, `source`).

## Control API

Reachable on the Docker network `osm` at `http://osm-updater:8000`, not
published on the host. When `CONTROL_TOKEN` is set, requests need
`Authorization: Bearer <token>`.

| Endpoint | |
| --- | --- |
| `PUT /v1/subscriptions/{name}` | Create or change a subscription. Body: `{"filters": [...], "description": "..."}`. Idempotent: clients can call it at every start. Returns the view name and the status. |
| `GET /v1/subscriptions`, `GET /v1/subscriptions/{name}` | Status, `data_version`, filters |
| `DELETE /v1/subscriptions/{name}` | Drop the subscription and its view; objects no other subscription needs are removed |
| `GET /v1/status` | Replication position, number of objects, errors (no token needed) |
| `GET /openapi.json` | OpenAPI description |
| `GET /healthz` | 200 when the database answers |

```sh
curl -X PUT http://osm-updater:8000/v1/subscriptions/cscs_charging \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"filters": ["nwr/amenity=charging_station", "nwr/man_made=charge_point"]}'
```

## Running (Docker)

Requirements: Docker with the Compose plugin, about 6 GB of free disk (the
Italy extract is about 2 GB and stays on disk with `KEEP_EXTRACT=true`), 2 GB of RAM.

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
