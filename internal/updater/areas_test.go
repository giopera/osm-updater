package updater_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/giopera/osm-updater/internal/db"
	"github.com/giopera/osm-updater/internal/osmdata"
	"github.com/giopera/osm-updater/internal/subs"
)

func TestAreaSubscriptions(t *testing.T) {
	ctx, cfg, pool := setup(t)
	yes, no := true, false
	parks := []string{"nwr/boundary=protected_area"}
	tags := map[string]string{"boundary": "protected_area", "type": "boundary"}

	// Without areas the view has no such column, as before.
	must(subs.Upsert(ctx, pool, "points", parks, nil))
	if n := count(t, ctx, pool, "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'osm_feeds' AND column_name = 'area'"); n != 0 {
		t.Fatal("area column in a plain feed")
	}
	markImported(t, ctx, pool)
	exec(t, ctx, pool, "UPDATE osmu.subscription SET status = 'ready'")
	// A ready feed without polygons does not cover one that wants them.
	if s := must(subs.Put(ctx, pool, "parks", subs.Spec{Filters: parks, Areas: &yes})); s.Status != "backfill" || !s.Areas {
		t.Fatalf("%+v", s)
	}
	// Areas left out: unchanged.
	if s := must(subs.Upsert(ctx, pool, "parks", parks, nil)); !s.Areas {
		t.Fatalf("%+v", s)
	}

	// Two half boundaries and a hole; a closed way; a boundary that is not closed.
	square := [][]osmdata.Point{{{9, 45}, {10, 45}, {10, 46}}, {{10, 46}, {9, 46}, {9, 45}}, {{9.4, 45.4}, {9.6, 45.4}, {9.6, 45.6}, {9.4, 45.4}}}
	rel := func() []*osmdata.Obj {
		return []*osmdata.Obj{
			{Type: 'r', ID: 30, Version: 1, Lon: 9.5, Lat: 45.45, Tags: tags, Members: []int64{20, 21, 22}, Lines: square},
			{Type: 'r', ID: 31, Version: 1, Lon: 9.5, Lat: 45.5, Tags: tags, Members: []int64{99}, Lines: square[:1]},
			{Type: 'w', ID: 40, Version: 1, Lon: 9.1, Lat: 45.1, Tags: tags, Nodes: []int64{1, 2, 3, 1}, Coords: square[2]},
		}
	}
	write(t, ctx, cfg, pool, rel(), nil, nil)
	if n := write(t, ctx, cfg, pool, rel(), nil, nil); n != 0 {
		t.Fatal("the same data again changed", n)
	}
	areas := func() string {
		var s string
		if err := pool.QueryRow(ctx, `SELECT string_agg(osm_type || osm_id || '=' || COALESCE(round(ST_Area(area)::numeric, 2)::text, '-'), ' ' ORDER BY osm_type, osm_id)
			FROM osm_feeds.parks`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	if got := areas(); got != "r30=0.98 r31=- w40=0.02" {
		t.Fatal(got)
	}
	if n := count(t, ctx, pool, "SELECT count(*) FROM osm_feeds.parks WHERE osm_id = 30 AND ST_Intersects(point, area) AND GeometryType(geom) = 'POINT'"); n != 1 {
		t.Fatal("the point is not inside the area")
	}

	// A member way is edited, the relation is not: its polygon follows.
	now := time.Now().UTC().Truncate(time.Minute)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var seq int64
		var ext string
		switch p := r.URL.Path; {
		case p == "/api/relation/30/full.json":
			w.Write([]byte(`{"elements":[{"type":"node","id":1,"lat":45,"lon":9},{"type":"node","id":2,"lat":45,"lon":10},{"type":"node","id":3,"lat":46,"lon":10},
				{"type":"way","id":20,"version":2,"nodes":[1,2,3]},{"type":"way","id":21,"version":1,"nodes":[3,1]},
				{"type":"relation","id":30,"version":1,"tags":{"boundary":"protected_area","type":"boundary"},
				 "members":[{"type":"way","ref":20,"role":"outer"},{"type":"way","ref":21,"role":"outer"}]}]}`))
		case p == "/minute/state.txt":
			w.Write([]byte(state(101, now)))
		default:
			if _, err := fmt.Sscanf(strings.ReplaceAll(strings.TrimPrefix(p, "/minute/"), "/", ""), "%09d.%s", &seq, &ext); err != nil || seq < 90 || seq > 101 {
				http.NotFound(w, r)
			} else if ext == "state.txt" {
				w.Write([]byte(state(seq, now.Add(time.Duration(seq-101)*2*time.Minute))))
			} else if seq == 101 {
				w.Write(gz(`<osmChange><modify><way id="20" version="2"><nd ref="1"/><nd ref="2"/><nd ref="3"/><tag k="highway" v="track"/></way></modify></osmChange>`))
			} else {
				w.Write(gz(`<osmChange></osmChange>`))
			}
		}
	}))
	defer srv.Close()
	cfg.OSMMinuteURL, cfg.OSMReplicationBase, cfg.OSMAPIURL, cfg.OSMMirrorMaxLagMin = srv.URL+"/minute/", srv.URL, srv.URL+"/api", 0
	if err := db.SetState(ctx, pool, "replication", db.Replication{Timestamp: db.ISO(now.Add(-3 * time.Minute))}); err != nil {
		t.Fatal(err)
	}
	if res := must(osmdata.ReplicateOnce(ctx, cfg, pool)); !res.CaughtUp || res.Changed == 0 {
		t.Fatalf("%+v", res)
	}
	if got := areas(); got != "r30=0.50 r31=- w40=0.02" {
		t.Fatal(got)
	}

	// Off again: the polygons go, the view keeps working.
	must(subs.Put(ctx, pool, "parks", subs.Spec{Filters: parks, Areas: &no}))
	if got := areas(); got != "r30=- r31=- w40=0.02" {
		t.Fatal(got)
	}
}
