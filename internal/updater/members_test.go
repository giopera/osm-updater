package updater_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/giopera/osm-updater/internal/db"
	"github.com/giopera/osm-updater/internal/osmdata"
	"github.com/giopera/osm-updater/internal/subs"
)

func TestMemberSubscriptions(t *testing.T) {
	ctx, cfg, pool := setup(t)
	yes, no := true, false
	routes := []string{"r/route=bus", "r/route_master=bus"}
	tags := map[string]string{"type": "route", "route": "bus"}

	must(subs.Upsert(ctx, pool, "plain", routes, nil))
	markImported(t, ctx, pool)
	exec(t, ctx, pool, "UPDATE osmu.subscription SET status = 'ready'")
	if s := must(subs.Put(ctx, pool, "transit", subs.Spec{Filters: routes, Members: &yes})); s.Status != "backfill" || !s.Members {
		t.Fatalf("%+v", s)
	}
	// Areas added later: the view keeps the order of its columns.
	must(subs.Put(ctx, pool, "transit", subs.Spec{Filters: routes, Areas: &yes}))
	must(subs.Put(ctx, pool, "transit", subs.Spec{Filters: routes, Areas: &no}))

	write(t, ctx, cfg, pool, []*osmdata.Obj{{Type: 'r', ID: 50, Version: 1, Lon: 9.05, Lat: 45, Tags: tags,
		Refs: []osmdata.Ref{{Type: 'n', ID: 4, Role: "platform"}, {Type: 'w', ID: 20}}}}, nil, nil)
	parts := []*osmdata.Obj{
		{Type: 'w', ID: 20, Version: 1, Tags: map[string]string{"highway": "primary"}, Nodes: []int64{1, 2}, Coords: []osmdata.Point{{9, 45}, {9.1, 45}}},
		{Type: 'n', ID: 4, Version: 1, Lon: 9.05, Lat: 45, Tags: map[string]string{"name": "Duomo"}},
	}
	store := func(replace bool) (n int) {
		if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) (err error) {
			n, err = osmdata.WriteParts(ctx, tx, parts, nil, replace)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if a, b := store(false), store(true); a != 2 || b != 0 {
		t.Fatal("changed rows", a, b)
	}
	text := func(sql string) (s string) {
		t.Helper()
		if err := pool.QueryRow(ctx, sql).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	if got := text("SELECT members::text FROM osm_feeds.transit WHERE osm_id = 50"); got != `[["n", 4, "platform"], ["w", 20, ""]]` {
		t.Fatal(got)
	}

	// Way 20 only has a node moved, stop 4 is renamed, and a new route (with its
	// master) uses the same road: nothing in the diff but its members tells where.
	now := time.Now().UTC().Truncate(time.Minute)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var seq int64
		var ext string
		nodes := `{"type":"node","id":1,"version":1,"lat":45,"lon":9},{"type":"node","id":2,"version":2,"lat":45,"lon":9.2}`
		switch p := r.URL.Path; {
		case p == "/api/relation/60/full.json":
			w.Write([]byte(`{"elements":[` + nodes + `,{"type":"way","id":20,"version":1,"nodes":[1,2]},
				{"type":"relation","id":60,"version":1,"tags":{"type":"route","route":"bus"},"members":[{"type":"way","ref":20,"role":""}]}]}`))
		case p == "/api/relation/61/full.json":
			w.Write([]byte(`{"elements":[{"type":"relation","id":61,"version":1,"tags":{"type":"route_master","route_master":"bus"},
				"members":[{"type":"relation","ref":60,"role":""}]}]}`))
		case p == "/api/ways.json":
			w.Write([]byte(`{"elements":[{"type":"way","id":20,"version":1,"visible":true,"tags":{"highway":"primary"},"nodes":[1,2]}]}`))
		case p == "/api/nodes.json" && strings.Contains(r.URL.RawQuery, "nodes=4"):
			w.Write([]byte(`{"elements":[{"type":"node","id":4,"version":2,"visible":true,"lat":45,"lon":9.05,"tags":{"name":"Piazza Duomo"}}]}`))
		case p == "/api/nodes.json":
			w.Write([]byte(`{"elements":[` + nodes + `]}`))
		case p == "/minute/state.txt":
			w.Write([]byte(state(101, now)))
		default:
			if _, err := fmt.Sscanf(strings.ReplaceAll(strings.TrimPrefix(p, "/minute/"), "/", ""), "%09d.%s", &seq, &ext); err != nil || seq < 90 || seq > 101 {
				http.NotFound(w, r)
			} else if ext == "state.txt" {
				w.Write([]byte(state(seq, now.Add(time.Duration(seq-101)*2*time.Minute))))
			} else if seq == 101 {
				w.Write(gz(`<osmChange><modify><node id="2" version="2" lat="45" lon="9.2"/><node id="4" version="2" lat="45" lon="9.05"><tag k="name" v="Piazza Duomo"/></node></modify>
					<create><relation id="60" version="1"><member type="way" ref="20" role=""/><tag k="type" v="route"/><tag k="route" v="bus"/></relation>
					<relation id="61" version="1"><member type="relation" ref="60" role=""/><tag k="type" v="route_master"/><tag k="route_master" v="bus"/></relation></create></osmChange>`))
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
	before := must(subs.Get(ctx, pool, "transit")).DataVersion
	if res := must(osmdata.ReplicateOnce(ctx, cfg, pool)); !res.CaughtUp || res.Changed == 0 {
		t.Fatalf("%+v", res)
	}
	if got := text("SELECT ST_AsText(geom) FROM osmu.member_way"); got != "LINESTRING(9 45,9.2 45)" {
		t.Fatal(got)
	}
	if got := text("SELECT tags->>'name' FROM osmu.member_node"); got != "Piazza Duomo" {
		t.Fatal(got)
	}
	if got := text("SELECT string_agg(osm_id || ':' || members::text, ' ' ORDER BY osm_id) FROM osm_feeds.transit WHERE osm_id >= 60"); got != `60:[["w", 20, ""]] 61:[["r", 60, ""]]` {
		t.Fatal(got)
	}
	if must(subs.Get(ctx, pool, "transit")).DataVersion == before {
		t.Fatal("data_version did not move")
	}

	must(subs.Put(ctx, pool, "transit", subs.Spec{Filters: routes, Members: &no}))
	if n := count(t, ctx, pool, "SELECT (SELECT count(*) FROM osmu.member_way) + (SELECT count(*) FROM osm_feeds.transit WHERE members IS NOT NULL)"); n != 0 {
		t.Fatal("members left", n)
	}
}
