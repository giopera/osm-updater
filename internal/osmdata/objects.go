// Package osmdata ingests OpenStreetMap data: imports from the region extract,
// then minutely diffs.
//
// Import: download the regional extract (openstreetmap.fr Italy), keep only
// the objects the subscriptions ask for, load them into PostGIS. It runs once
// at the start, again every OSM_RESYNC_DAYS to correct any drift, and for each
// new subscription whose filters are not covered yet.
//
// Replication: apply minutely diffs cropped to the region (openstreetmap.fr).
// When the mirror lags, planet minutely diffs; when far behind, planet
// hour/day diffs, so a box offline for weeks catches up in a few large steps.
// Every batch is written in one transaction with the new replication
// position, and upserts are version-guarded, so an interrupted batch is simply
// replayed.
package osmdata

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/paulmach/osm"

	"github.com/giopera/osm-updater/internal/config"
	"github.com/giopera/osm-updater/internal/subs"
)

// Point is a longitude, latitude pair.
type Point [2]float64

// Obj is an OSM object as stored in osmu.object.
type Obj struct {
	Type      byte // 'n', 'w' or 'r'
	ID        int64
	Version   int
	Lon, Lat  float64 // representative point
	Tags      map[string]string
	Nodes     []int64 // ways: node ids
	Coords    []Point // ways: geometry, in node order
	Timestamp *time.Time
}

// Deletion removes an object up to a version.
type Deletion struct {
	Type    byte
	ID      int64
	Version int
}

// Gone is the version of a deletion that removes any version.
const Gone = 1<<31 - 1

func ff(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }

// WKT is the object's geometry: a point for nodes and relations, a
// LineString (or Polygon when closed) for ways.
func (o *Obj) WKT() string {
	c := o.Coords
	if o.Type == 'w' && len(c) >= 2 {
		var b strings.Builder
		for i, p := range c {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(ff(p[0]) + " " + ff(p[1]))
		}
		if len(c) >= 4 && c[0] == c[len(c)-1] {
			return "POLYGON((" + b.String() + "))"
		}
		return "LINESTRING(" + b.String() + ")"
	}
	return "POINT(" + ff(o.Lon) + " " + ff(o.Lat) + ")"
}

// mean of the unique points (closed rings repeat the first node).
func mean(points []Point) (Point, bool) {
	seen := make(map[Point]bool, len(points))
	var sx, sy float64
	n := 0
	for _, p := range points {
		if seen[p] {
			continue
		}
		seen[p] = true
		sx += p[0]
		sy += p[1]
		n++
	}
	if n == 0 {
		return Point{}, false
	}
	return Point{sx / float64(n), sy / float64(n)}, true
}

func tagMap(t osm.Tags) map[string]string {
	m := make(map[string]string, len(t))
	for _, x := range t {
		m[x.Key] = x.Value
	}
	return m
}

func timestamp(t time.Time) *time.Time {
	if t.IsZero() || t.Year() <= 1970 {
		return nil
	}
	u := t.UTC()
	return &u
}

func collectChanges(rows pgx.Rows, err error, withID bool) ([]subs.Change, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []subs.Change
	for rows.Next() {
		var t string
		var id int64
		var c subs.Change
		if withID {
			err = rows.Scan(&t, &id, &c.Tags)
		} else {
			err = rows.Scan(&t, &c.Tags)
		}
		if err != nil {
			return nil, err
		}
		c.Type = t[0]
		out = append(out, c)
	}
	return out, rows.Err()
}

// WriteObjects applies upserts and deletes inside the caller's transaction.
//
// With keepSince (a full import), objects missing from upserts are deleted
// unless they changed after that time. The subscriptions whose data changed
// get their data_version advanced. Returns the number of changed rows.
func WriteObjects(ctx context.Context, tx pgx.Tx, cfg *config.Config, upserts []*Obj, deletes []Deletion, keepSince *time.Time) (int, error) {
	var changed []subs.Change
	if len(deletes) > 0 {
		if _, err := tx.Exec(ctx, "CREATE TEMP TABLE IF NOT EXISTS osm_del (osm_type char(1), osm_id bigint, version int) ON COMMIT DROP"); err != nil {
			return 0, err
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"osm_del"}, []string{"osm_type", "osm_id", "version"},
			pgx.CopyFromSlice(len(deletes), func(i int) ([]any, error) {
				d := deletes[i]
				return []any{string(d.Type), d.ID, d.Version}, nil
			})); err != nil {
			return 0, err
		}
		rows, err := tx.Query(ctx, `DELETE FROM osmu.object s USING osm_del d
			WHERE s.osm_type = d.osm_type AND s.osm_id = d.osm_id AND s.version <= d.version
			RETURNING s.osm_type, s.tags`)
		ch, err := collectChanges(rows, err, false)
		if err != nil {
			return 0, err
		}
		changed = append(changed, ch...)
		if _, err := tx.Exec(ctx, "TRUNCATE osm_del"); err != nil {
			return 0, err
		}
	}
	if _, err := tx.Exec(ctx, `CREATE TEMP TABLE IF NOT EXISTS osm_in (osm_type char(1), osm_id bigint, version int,
		ts timestamptz, lon float8, lat float8, wkt text, tags jsonb, nodes bigint[]) ON COMMIT DROP`); err != nil {
		return 0, err
	}
	if len(upserts) > 0 {
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"osm_in"},
			[]string{"osm_type", "osm_id", "version", "ts", "lon", "lat", "wkt", "tags", "nodes"},
			pgx.CopyFromSlice(len(upserts), func(i int) ([]any, error) {
				o := upserts[i]
				var nodes []int64
				if len(o.Nodes) > 0 {
					nodes = o.Nodes
				}
				tags := o.Tags
				if tags == nil {
					tags = map[string]string{}
				}
				return []any{string(o.Type), o.ID, o.Version, o.Timestamp, o.Lon, o.Lat, o.WKT(), tags, nodes}, nil
			})); err != nil {
			return 0, err
		}
		// Newest version wins. An equal version is re-applied only if its
		// geometry changed (a way whose nodes moved).
		if _, err := tx.Exec(ctx, `CREATE TEMP TABLE IF NOT EXISTS osm_new ON COMMIT DROP AS
			SELECT DISTINCT ON (osm_type, osm_id) osm_type, osm_id, version, ts, tags, nodes,
			       ST_SetSRID(ST_MakePoint(lon, lat), 4326) AS point, ST_GeomFromText(wkt, 4326) AS geom
			FROM osm_in ORDER BY osm_type, osm_id, version DESC`); err != nil {
			return 0, err
		}
		// Without statistics the planner expects few rows, and an import of a
		// dense feature would scan a whole table once per row.
		if _, err := tx.Exec(ctx, "ANALYZE osm_in, osm_new"); err != nil {
			return 0, err
		}
		rows, err := tx.Query(ctx, `
			DELETE FROM osmu.object s USING osm_new i
			WHERE s.osm_type = i.osm_type AND s.osm_id = i.osm_id
			  AND (s.version < i.version OR (s.version = i.version AND NOT (
			       ST_AsBinary(s.geom) = ST_AsBinary(i.geom) AND s.tags = i.tags AND s.nodes IS NOT DISTINCT FROM i.nodes)))
			RETURNING s.osm_type, s.osm_id, s.tags`)
		stale, err := collectChanges(rows, err, true)
		if err != nil {
			return 0, err
		}
		b := cfg.RegionBBox
		// ON CONFLICT, not NOT EXISTS: it always goes through the primary key,
		// also while the statistics still say that the table is empty.
		rows, err = tx.Query(ctx, `
			INSERT INTO osmu.object (osm_type, osm_id, version, timestamp, tags, geom, point, nodes, updated_at)
			SELECT osm_type, osm_id, version, ts, tags, geom, point, nodes, now() FROM osm_new i
			WHERE osmu.in_region(point, $1, $2, $3, $4)
			ON CONFLICT (osm_type, osm_id) DO NOTHING
			RETURNING osm_type, osm_id, tags`, b[0], b[1], b[2], b[3])
		inserted, err := collectChanges(rows, err, true)
		if err != nil {
			return 0, err
		}
		changed = append(changed, stale...)
		changed = append(changed, inserted...)
	}
	if keepSince != nil {
		rows, err := tx.Query(ctx, `
			DELETE FROM osmu.object s
			WHERE (s.timestamp IS NULL OR s.timestamp <= $1)
			  AND NOT EXISTS (SELECT 1 FROM osm_in i WHERE i.osm_type = s.osm_type AND i.osm_id = s.osm_id)
			RETURNING s.osm_type, s.tags`, *keepSince)
		ch, err := collectChanges(rows, err, false)
		if err != nil {
			return 0, err
		}
		changed = append(changed, ch...)
	}
	for _, stmt := range []string{"TRUNCATE osm_in", "DROP TABLE IF EXISTS osm_new"} {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return 0, err
		}
	}
	if _, err := subs.Bump(ctx, tx, changed); err != nil {
		return 0, err
	}
	return len(changed), nil
}
