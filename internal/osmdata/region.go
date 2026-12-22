package osmdata

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulmach/osm"

	"github.com/giopera/osm-updater/internal/config"
	"github.com/giopera/osm-updater/internal/db"
	"github.com/giopera/osm-updater/internal/netx"
	"github.com/giopera/osm-updater/internal/subs"
)

type regionState struct {
	Source   string `json:"source"`
	LoadedAt string `json:"loaded_at"`
}

func ringWKT(r []Point) string {
	parts := make([]string, len(r))
	for i, p := range r {
		parts[i] = ff(p[0]) + " " + ff(p[1])
	}
	return "(" + strings.Join(parts, ",") + ")"
}

// PolyToWKT turns an Osmosis .poly file into a MULTIPOLYGON.
func PolyToWKT(text string) (string, error) {
	var lines []string
	for _, l := range strings.Split(text, "\n") {
		lines = append(lines, strings.TrimSpace(l))
	}
	var polys [][][]Point // polygons -> rings
	for i := 1; i < len(lines); {
		head := lines[i]
		i++
		if head == "END" || head == "" {
			continue
		}
		var ring []Point
		for ; i < len(lines) && lines[i] != "END"; i++ {
			f := strings.Fields(lines[i])
			if len(f) < 2 {
				continue
			}
			x, err1 := strconv.ParseFloat(f[0], 64)
			y, err2 := strconv.ParseFloat(f[1], 64)
			if err1 != nil || err2 != nil {
				return "", fmt.Errorf(".poly: bad line %q", lines[i])
			}
			ring = append(ring, Point{x, y})
		}
		i++
		if len(ring) < 3 {
			continue
		}
		if ring[0] != ring[len(ring)-1] {
			ring = append(ring, ring[0])
		}
		if strings.HasPrefix(head, "!") && len(polys) > 0 {
			polys[len(polys)-1] = append(polys[len(polys)-1], ring) // hole
		} else {
			polys = append(polys, [][]Point{ring})
		}
	}
	if len(polys) == 0 {
		return "", fmt.Errorf("empty .poly file")
	}
	ps := make([]string, len(polys))
	for i, p := range polys {
		rs := make([]string, len(p))
		for j, r := range p {
			rs[j] = ringWKT(r)
		}
		ps[i] = "(" + strings.Join(rs, ",") + ")"
	}
	return "MULTIPOLYGON(" + strings.Join(ps, ",") + ")", nil
}

// loadPolyRegion uses the mirror's .poly (buffered) as region, before the
// first import, when there is no region yet.
func loadPolyRegion(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool, http *netx.Client) error {
	b, err := http.Bytes(ctx, cfg.OSMRegionPolyURL, 2*time.Minute)
	if err != nil {
		return err
	}
	wkt, err := PolyToWKT(string(b))
	if err != nil {
		return err
	}
	name := cfg.OSMRegionPolyURL[strings.LastIndex(cfg.OSMRegionPolyURL, "/")+1:]
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "DELETE FROM osmu.region"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO osmu.region (id, name, geom)
			VALUES (1, $1, ST_Multi(ST_MakeValid(ST_GeomFromText($2, 4326))))`, name, wkt); err != nil {
			return err
		}
		return db.SetState(ctx, tx, "region", regionState{cfg.OSMRegionPolyURL, db.ISO(time.Now())})
	})
}

// RelationLines returns the outer and inner ways of a boundary relation, from
// the OSM API's relation/<id>/full, as a MULTILINESTRING. PostGIS assembles
// them into polygons (ST_BuildArea turns rings inside rings into holes).
func RelationLines(data []byte, relID int64) (string, error) {
	var o osm.OSM
	if err := xml.NewDecoder(bytes.NewReader(data)).Decode(&o); err != nil {
		return "", err
	}
	nodes := map[osm.NodeID]Point{}
	for _, n := range o.Nodes {
		nodes[n.ID] = Point{n.Lon, n.Lat}
	}
	ways := map[osm.WayID]*osm.Way{}
	for _, w := range o.Ways {
		ways[w.ID] = w
	}
	var rel *osm.Relation
	for _, r := range o.Relations {
		if int64(r.ID) == relID {
			rel = r
		}
	}
	if rel == nil {
		return "", fmt.Errorf("relation %d not in the API answer", relID)
	}
	var lines []string
	for _, m := range rel.Members {
		if m.Type != osm.TypeWay || (m.Role != "outer" && m.Role != "inner" && m.Role != "") {
			continue
		}
		w := ways[osm.WayID(m.Ref)]
		if w == nil {
			return "", fmt.Errorf("way %d of relation %d missing", m.Ref, relID)
		}
		var pts []Point
		for _, wn := range w.Nodes {
			p, ok := nodes[wn.ID]
			if !ok {
				return "", fmt.Errorf("node %d of way %d missing", wn.ID, w.ID)
			}
			pts = append(pts, p)
		}
		if len(pts) >= 2 {
			lines = append(lines, ringWKT(pts))
		}
	}
	if len(lines) == 0 {
		return "", fmt.Errorf("relation %d has no outer ways", relID)
	}
	return "MULTILINESTRING(" + strings.Join(lines, ",") + ")", nil
}

// EnsureRegion uses the real border as region (refreshed every few weeks).
// Objects outside it are removed. Returns true if the region changed.
func EnsureRegion(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool) (bool, error) {
	if cfg.RegionRelation == 0 {
		return false, nil
	}
	source := fmt.Sprintf("relation/%d", cfg.RegionRelation)
	var st regionState
	if _, err := db.GetState(ctx, pool, "region", &st); err != nil {
		return false, err
	}
	if loaded, err := db.ParseISO(st.LoadedAt); err == nil && st.Source == source &&
		time.Since(loaded) < time.Duration(cfg.RegionRefreshDays)*24*time.Hour {
		return false, nil
	}
	http := netx.New(cfg.UserAgent)
	data, err := http.Bytes(ctx, fmt.Sprintf("%s/relation/%d/full", cfg.OSMAPIURL, cfg.RegionRelation), 5*time.Minute)
	if err != nil {
		return false, err
	}
	lines, err := RelationLines(data, cfg.RegionRelation)
	if err != nil {
		return false, err
	}
	var removed []subs.Change
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "DELETE FROM osmu.region"); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO osmu.region (id, name, geom)
			SELECT 1, $1, ST_Multi(ST_CollectionExtract(ST_MakeValid(a), 3))
			FROM ST_BuildArea(ST_GeomFromText($2, 4326)) a WHERE a IS NOT NULL AND NOT ST_IsEmpty(a)`, source, lines)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("relation %d could not be assembled into a polygon", cfg.RegionRelation)
		}
		rows, err := tx.Query(ctx, `DELETE FROM osmu.object s WHERE NOT EXISTS
			(SELECT 1 FROM osmu.region_part r WHERE ST_Intersects(r.geom, s.point))
			RETURNING s.osm_type, s.tags`)
		if removed, err = collectChanges(rows, err, false); err != nil {
			return err
		}
		if _, err := subs.Bump(ctx, tx, removed); err != nil {
			return err
		}
		return db.SetState(ctx, tx, "region", regionState{source, db.ISO(time.Now())})
	})
	if err != nil {
		return false, err
	}
	slog.Info("region set to the OSM border", "source", source, "removed_outside", len(removed))
	return true, nil
}
