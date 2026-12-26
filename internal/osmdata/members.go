package osmdata

import (
	"context"
	"maps"
	"net/http"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/giopera/osm-updater/internal/config"
	"github.com/giopera/osm-updater/internal/netx"
	"github.com/giopera/osm-updater/internal/subs"
)

// Members of relations, for the subscriptions that want them (public transport
// routes). The relation keeps the ordered list of its members; the member ways
// and nodes ("parts") are stored once each in osmu.member_way and
// osmu.member_node, because the same road is part of many routes.

// placeAmong puts a relation made only of relations (a route master) in the
// middle of those whose position is known. It returns false if none is.
func (o *Obj) placeAmong(points map[int64]Point) bool {
	var pts []Point
	for _, m := range o.Refs {
		if p, ok := points[m.ID]; ok && m.Type == 'r' {
			pts = append(pts, p)
		}
	}
	c, ok := mean(pts)
	if ok {
		o.Lon, o.Lat = c[0], c[1]
	}
	return ok
}

// placeParents gives a position to the fetched relations that have none of
// their own, from their member relations, fetched as well or stored already.
// Those that cannot be placed are left out.
func placeParents(ctx context.Context, pool *pgxpool.Pool, objs []*Obj) ([]*Obj, error) {
	points := map[int64]Point{}
	var parents []*Obj
	var children []int64
	out := make([]*Obj, 0, len(objs))
	for _, o := range objs {
		if o.Type != 'r' {
			out = append(out, o)
		} else if o.Lon != 0 || o.Lat != 0 {
			points[o.ID] = Point{o.Lon, o.Lat}
			out = append(out, o)
		} else {
			parents = append(parents, o)
			for _, m := range o.Refs {
				if m.Type == 'r' {
					children = append(children, m.ID)
				}
			}
		}
	}
	if len(parents) == 0 {
		return out, nil
	}
	rows, err := pool.Query(ctx, `SELECT osm_id, ST_X(point), ST_Y(point) FROM osmu.object
		WHERE osm_type = 'r' AND osm_id = ANY($1::bigint[])`, children)
	if err != nil {
		return nil, err
	}
	var id int64
	var p Point
	if _, err := pgx.ForEachRow(rows, []any{&id, &p[0], &p[1]}, func() error {
		if _, ok := points[id]; !ok {
			points[id] = p
		}
		return nil
	}); err != nil {
		return nil, err
	}
	for _, o := range parents {
		if o.placeAmong(points) {
			out = append(out, o)
		}
	}
	return out, nil
}

// collectParts finds the stored member ways and nodes that a diff touches, and
// the new relations made of members that are known already: a new route over
// existing roads and stops changes nothing else that tells where it is.
// movedNodes: the nodes of the diff inside the bounding box.
func collectParts(ctx context.Context, pool *pgxpool.Pool, col *Collector, merged Merged, movedNodes []int64) error {
	var ways, nodes []int64
	for _, e := range merged {
		switch {
		case e.Way != nil:
			ways = append(ways, int64(e.Way.ID))
		case e.Node != nil:
			nodes = append(nodes, int64(e.Node.ID))
		}
	}
	lookup := func(sql string, ids []int64, found map[int64]bool) error {
		slices.Sort(ids)
		for chunk := range slices.Chunk(ids, lookupChunk) {
			rows, err := pool.Query(ctx, sql, chunk)
			if err != nil {
				return err
			}
			var id int64
			if _, err := pgx.ForEachRow(rows, []any{&id}, func() error { found[id] = true; return nil }); err != nil {
				return err
			}
		}
		return nil
	}
	if err := lookup("SELECT osm_id FROM osmu.member_way WHERE osm_id = ANY($1::bigint[])", ways, col.PartWays); err != nil {
		return err
	}
	if err := lookup("SELECT osm_id FROM osmu.member_node WHERE osm_id = ANY($1::bigint[])", nodes, col.PartNodes); err != nil {
		return err
	}
	if err := lookup(`SELECT DISTINCT w.osm_id FROM unnest($1::bigint[]) AS n,
		LATERAL (SELECT osm_id FROM osmu.member_way WHERE nodes && ARRAY[n] OFFSET 0) w`, slices.Clone(movedNodes), col.PartWays); err != nil {
		return err
	}

	refs := map[byte][]int64{}
	for _, r := range col.rels {
		if _, ok := col.Fetch[Key{'r', r.id}]; !ok {
			for _, k := range r.refs {
				refs[k.Type] = append(refs[k.Type], k.ID)
			}
		}
	}
	known := map[byte]map[int64]bool{'n': {}, 'w': {}, 'r': {}}
	for t, sqls := range map[byte][]string{
		'n': {"SELECT osm_id FROM osmu.member_node WHERE osm_id = ANY($1::bigint[])",
			"SELECT osm_id FROM osmu.object WHERE osm_type = 'n' AND osm_id = ANY($1::bigint[])"},
		'w': {"SELECT osm_id FROM osmu.member_way WHERE osm_id = ANY($1::bigint[])",
			"SELECT osm_id FROM osmu.object WHERE osm_type = 'w' AND osm_id = ANY($1::bigint[])"},
		'r': {"SELECT osm_id FROM osmu.object WHERE osm_type = 'r' AND osm_id = ANY($1::bigint[])"},
	} {
		for _, sql := range sqls {
			if err := lookup(sql, refs[t], known[t]); err != nil {
				return err
			}
		}
	}
	// Twice: a new route master of routes that are new themselves.
	for range 2 {
		for _, r := range col.rels {
			if slices.ContainsFunc(r.refs, func(k Key) bool { return known[k.Type][k.ID] }) {
				col.Fetch[Key{'r', r.id}] = r.version()
				known['r'][r.id] = true
			}
		}
	}
	return nil
}

func (c candidate) version() int { return int(c.ver) }

// part is a way or node as stored among the parts; nil without a position.
// nodes: the positions of the nodes of ways.
func (e *apiElement) part(nodes map[int64]Point) *Obj {
	o := &Obj{Type: e.Type[0], ID: e.ID, Version: e.Version, Tags: e.tags()}
	if o.Type == 'n' {
		if e.Lon == nil || e.Lat == nil {
			return nil
		}
		o.Lon, o.Lat = *e.Lon, *e.Lat
		return o
	}
	o.Nodes = e.Nodes
	for _, n := range e.Nodes {
		if p, ok := nodes[n]; ok {
			o.Coords = append(o.Coords, p)
		}
	}
	return o
}

// FetchParts fetches the current state of member ways and nodes from the OSM API.
func FetchParts(ctx context.Context, cl *netx.Client, cfg *config.Config, ways, nodes map[int64]bool) (parts []*Obj, gone []Deletion, err error) {
	get := func(t byte, kind string, want map[int64]bool, size int) ([]*Obj, error) {
		var out []*Obj
		ids := slices.Sorted(maps.Keys(want))
		for len(ids) > 0 {
			n := min(size, len(ids))
			elems, err := multiFetch(ctx, cl, cfg, kind, ids[:n])
			if netx.IsStatus(err, http.StatusNotFound) {
				// One unknown id fails the whole request: halve until it is alone.
				if n == 1 {
					gone = append(gone, Deletion{t, ids[0], Gone})
					ids = ids[1:]
				} else {
					size = (n + 1) / 2
				}
				continue
			}
			if err != nil {
				return nil, err
			}
			for i := range elems {
				if elems[i].deleted() {
					gone = append(gone, Deletion{t, elems[i].ID, Gone})
				} else if p := elems[i].part(nil); p != nil {
					out = append(out, p)
				}
			}
			ids = ids[n:]
		}
		return out, nil
	}
	w, err := get('w', "ways", ways, waysPerRequest)
	if err != nil {
		return nil, nil, err
	}
	if err := fetchCoords(ctx, cl, cfg, w); err != nil {
		return nil, nil, err
	}
	n, err := get('n', "nodes", nodes, nodesPerRequest)
	if err != nil {
		return nil, nil, err
	}
	return append(w, n...), gone, nil
}

// WriteParts stores member ways and nodes, and advances the subscriptions with
// members if any changed. With replace (a full import) those not in parts are
// removed. It returns the number of changed rows.
func WriteParts(ctx context.Context, tx pgx.Tx, parts []*Obj, gone []Deletion, replace bool) (int, error) {
	var changed int64
	run := func(sql string, args ...any) error {
		tag, err := tx.Exec(ctx, sql, args...)
		changed += tag.RowsAffected()
		return err
	}
	for _, d := range gone {
		table := map[byte]string{'w': "member_way", 'n': "member_node"}[d.Type]
		if err := run("DELETE FROM osmu."+table+" WHERE osm_id = $1", d.ID); err != nil {
			return 0, err
		}
	}
	if len(parts) > 0 || replace {
		if _, err := tx.Exec(ctx, `CREATE TEMP TABLE osm_part (osm_type char(1), osm_id bigint, version int, tags jsonb,
			nodes bigint[], wkt text) ON COMMIT DROP`); err != nil {
			return 0, err
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"osm_part"}, []string{"osm_type", "osm_id", "version", "tags", "nodes", "wkt"},
			pgx.CopyFromSlice(len(parts), func(i int) ([]any, error) {
				o := parts[i]
				nodes := o.Nodes
				if nodes == nil {
					nodes = []int64{}
				}
				return []any{string(o.Type), o.ID, o.Version, o.Tags, nodes, o.lineWKT()}, nil
			})); err != nil {
			return 0, err
		}
		if _, err := tx.Exec(ctx, "ANALYZE osm_part"); err != nil {
			return 0, err
		}
		// An equal version is applied again if the geometry changed (moved nodes).
		if err := run(`INSERT INTO osmu.member_way AS m (osm_id, version, tags, nodes, geom)
			SELECT DISTINCT ON (osm_id) osm_id, version, tags, nodes, ST_GeomFromText(wkt, 4326)
			FROM osm_part WHERE osm_type = 'w' ORDER BY osm_id, version DESC
			ON CONFLICT (osm_id) DO UPDATE SET version = EXCLUDED.version, tags = EXCLUDED.tags, nodes = EXCLUDED.nodes, geom = EXCLUDED.geom
			WHERE m.version < EXCLUDED.version
			   OR (m.version = EXCLUDED.version AND ST_AsBinary(m.geom) IS DISTINCT FROM ST_AsBinary(EXCLUDED.geom))`); err != nil {
			return 0, err
		}
		if err := run(`INSERT INTO osmu.member_node AS m (osm_id, version, tags, geom)
			SELECT DISTINCT ON (osm_id) osm_id, version, tags, ST_GeomFromText(wkt, 4326)
			FROM osm_part WHERE osm_type = 'n' ORDER BY osm_id, version DESC
			ON CONFLICT (osm_id) DO UPDATE SET version = EXCLUDED.version, tags = EXCLUDED.tags, geom = EXCLUDED.geom
			WHERE m.version < EXCLUDED.version`); err != nil {
			return 0, err
		}
		if replace {
			// Also removes a member added after the extract: the diffs that
			// follow bring its relation, and the member with it.
			for t, table := range map[string]string{"w": "member_way", "n": "member_node"} {
				if err := run("DELETE FROM osmu."+table+` m WHERE NOT EXISTS
					(SELECT 1 FROM osm_part p WHERE p.osm_type = $1 AND p.osm_id = m.osm_id)`, t); err != nil {
					return 0, err
				}
			}
		}
		if _, err := tx.Exec(ctx, "DROP TABLE osm_part"); err != nil {
			return 0, err
		}
	}
	if changed == 0 {
		return 0, nil
	}
	return int(changed), subs.BumpMembers(ctx, tx)
}

// lineWKT is the geometry of a part: unlike WKT, closed ways stay lines,
// because a route follows them. Nil for a way with fewer than two positions.
func (o *Obj) lineWKT() *string {
	if o.Type == 'w' && len(o.Coords) < 2 {
		return nil
	}
	s := o.WKT()
	if o.Type == 'w' {
		s = lineString(o.Coords)
	}
	return &s
}
