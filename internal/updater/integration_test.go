package updater_test

// End-to-end tests against a real PostGIS (set DATABASE_URL to a superuser login).

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/giopera/osm-updater/internal/api"
	"github.com/giopera/osm-updater/internal/config"
	"github.com/giopera/osm-updater/internal/db"
	"github.com/giopera/osm-updater/internal/osmdata"
	"github.com/giopera/osm-updater/internal/subs"
	"github.com/giopera/osm-updater/internal/updater"
)

func setup(t *testing.T) (context.Context, *config.Config, *pgxpool.Pool) {
	if os.Getenv("DATABASE_URL") == "" {
		t.Skip("needs DATABASE_URL")
	}
	t.Setenv("DATA_DIR", t.TempDir())
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	pool, err := db.Connect(ctx, cfg.DatabaseURL, 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	for _, s := range []string{"DROP SCHEMA IF EXISTS osm_feeds CASCADE", "DROP SCHEMA IF EXISTS osmu CASCADE"} {
		if _, err := pool.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx, pool); err != nil { // idempotent
		t.Fatal(err)
	}
	return ctx, cfg, pool
}

// must panics on error, which fails the test.
func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func exec(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(ctx, sql, args...); err != nil {
		t.Fatal(err)
	}
}

func count(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(ctx, sql).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func write(t *testing.T, ctx context.Context, cfg *config.Config, pool *pgxpool.Pool, up []*osmdata.Obj, del []osmdata.Deletion, keep *time.Time) int {
	t.Helper()
	var n int
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) (err error) {
		n, err = osmdata.WriteObjects(ctx, tx, cfg, up, del, keep)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func versions(t *testing.T, ctx context.Context, pool *pgxpool.Pool) map[string]int64 {
	out := map[string]int64{}
	for _, s := range must(subs.List(ctx, pool)) {
		out[s.Name] = s.DataVersion
	}
	return out
}

func markImported(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	if err := db.SetState(ctx, pool, "replication", db.Replication{Timestamp: "2026-01-01T00:00:00+00:00",
		ImportedAt: "2026-01-01T00:00:00+00:00"}); err != nil {
		t.Fatal(err)
	}
}

func charging(id int64, lon, lat float64) *osmdata.Obj {
	return &osmdata.Obj{Type: 'n', ID: id, Version: 1, Lon: lon, Lat: lat, Tags: map[string]string{"amenity": "charging_station"}}
}

func TestSubscriptionsFeedsAndVersions(t *testing.T) {
	ctx, cfg, pool := setup(t)
	desc := "EV charging"
	s := must(subs.Upsert(ctx, pool, "charging", []string{"nwr/amenity=charging_station", "man_made=charge_point"}, &desc))
	if s.Status != "backfill" { // nothing imported yet
		t.Fatal(s.Status)
	}
	markImported(t, ctx, pool)
	exec(t, ctx, pool, "UPDATE osmu.subscription SET status = 'ready'")

	// Covered by an existing ready subscription: ready at once.
	if s := must(subs.Upsert(ctx, pool, "fast", []string{"n/amenity=charging_station"}, nil)); s.Status != "ready" {
		t.Fatal("fast:", s.Status)
	}
	// Not covered: must be imported.
	if s := must(subs.Upsert(ctx, pool, "fuel", []string{"amenity=fuel"}, nil)); s.Status != "backfill" {
		t.Fatal("fuel:", s.Status)
	}
	// Same filters again: nothing changes, the description is kept.
	again := must(subs.Upsert(ctx, pool, "charging", []string{"man_made=charge_point", "amenity=charging_station"}, nil))
	if again.Description == nil || *again.Description != desc || again.Status != "ready" {
		t.Fatalf("%+v", again)
	}

	// A client's own view on a feed survives a change of the subscription,
	// and blocks its deletion.
	exec(t, ctx, pool, "CREATE VIEW public.on_feed AS SELECT osm_id FROM osm_feeds.charging")
	must(subs.Upsert(ctx, pool, "charging", []string{"man_made=charge_point", "amenity=charging_station"}, nil))
	must(subs.Upsert(ctx, pool, "charging", []string{"man_made=charge_point", "amenity=charging_station", "amenity=car_charger"}, nil))
	must(subs.Upsert(ctx, pool, "charging", []string{"man_made=charge_point", "amenity=charging_station"}, nil))
	if _, err := subs.Delete(ctx, pool, "charging"); !errors.Is(err, subs.ErrInUse) {
		t.Fatal("delete with a dependent view:", err)
	}
	exec(t, ctx, pool, "DROP VIEW public.on_feed")

	v0 := versions(t, ctx, pool)
	write(t, ctx, cfg, pool, []*osmdata.Obj{
		charging(1, 9.19, 45.46),
		{Type: 'w', ID: 2, Version: 1, Lon: 9.2, Lat: 45.47, Tags: map[string]string{"amenity": "charging_station"},
			Nodes: []int64{10, 11, 12, 10}, Coords: []osmdata.Point{{9.19, 45.46}, {9.21, 45.46}, {9.2, 45.48}, {9.19, 45.46}}},
		{Type: 'n', ID: 3, Version: 1, Lon: 9.3, Lat: 45.5, Tags: map[string]string{"amenity": "fuel"}},
		{Type: 'n', ID: 4, Version: 1, Lon: 2.35, Lat: 48.85, Tags: map[string]string{"amenity": "fuel"}}, // Paris: outside the region
	}, nil, nil)
	v1 := versions(t, ctx, pool)
	for n := range v0 {
		if v1[n] != v0[n]+1 {
			t.Fatalf("%s: %d -> %d", n, v0[n], v1[n])
		}
	}
	rows := must(pool.Query(ctx, "SELECT osm_type || osm_id || ':' || GeometryType(geom) FROM osm_feeds.charging ORDER BY 1"))
	got := must(pgx.CollectRows(rows, pgx.RowTo[string]))
	if strings.Join(got, " ") != "n1:POINT w2:POLYGON" {
		t.Fatal(got)
	}
	if count(t, ctx, pool, "SELECT count(*) FROM osm_feeds.fast") != 1 || count(t, ctx, pool, "SELECT count(*) FROM osm_feeds.fuel") != 1 {
		t.Fatal("feed counts")
	}

	// Same version, same data: nothing changes. Older versions never win.
	if n := write(t, ctx, cfg, pool, []*osmdata.Obj{charging(1, 9.19, 45.46),
		{Type: 'n', ID: 3, Version: 0, Tags: map[string]string{"amenity": "fuel"}}}, nil, nil); n != 0 {
		t.Fatal("changed", n)
	}
	// A delete touches only the subscriptions that contained the object.
	write(t, ctx, cfg, pool, nil, []osmdata.Deletion{{Type: 'n', ID: 3, Version: 2}}, nil)
	v2 := versions(t, ctx, pool)
	if v2["fuel"] != v1["fuel"]+1 || v2["charging"] != v1["charging"] {
		t.Fatal(v1, v2)
	}

	// Deleting a subscription removes the objects nobody asks for any more.
	write(t, ctx, cfg, pool, []*osmdata.Obj{{Type: 'n', ID: 5, Version: 1, Lon: 9.3, Lat: 45.5, Tags: map[string]string{"amenity": "fuel"}}}, nil, nil)
	if !must(subs.Delete(ctx, pool, "fuel")) {
		t.Fatal("not deleted")
	}
	if count(t, ctx, pool, "SELECT count(*) FROM osmu.object WHERE tags->>'amenity' = 'fuel'") != 0 ||
		count(t, ctx, pool, "SELECT count(*) FROM pg_views WHERE schemaname = 'osm_feeds' AND viewname = 'fuel'") != 0 {
		t.Fatal("fuel left over")
	}

	// Full import: objects absent from the extract and not changed since are removed.
	keep := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	write(t, ctx, cfg, pool, []*osmdata.Obj{charging(1, 9.19, 45.46)}, nil, &keep)
	if count(t, ctx, pool, "SELECT count(*) FROM osmu.object") != 1 {
		t.Fatal("full import")
	}
}

func TestClientLoginAndControlAPI(t *testing.T) {
	ctx, cfg, pool := setup(t)
	exec(t, ctx, pool, "DROP SCHEMA IF EXISTS testclient CASCADE")
	exec(t, ctx, pool, "DROP ROLE IF EXISTS testclient")
	url := must(updater.AddClient(ctx, pool, "testclient", "secret"))
	if !strings.HasPrefix(url, "postgresql://testclient:secret@postgis:5432/") {
		t.Fatal(url)
	}
	must(updater.AddClient(ctx, pool, "testclient", "secret")) // again: password reset
	if _, err := updater.AddClient(ctx, pool, "osmu", ""); err == nil {
		t.Fatal("reserved name accepted")
	}

	cfg.ControlToken = "tok"
	srv := httptest.NewServer((&api.Server{Cfg: cfg, Pool: pool}).Handler())
	defer srv.Close()
	call := func(method, path, body string, auth bool) (int, map[string]any, []byte) {
		req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		if auth {
			req.Header.Set("Authorization", "Bearer tok")
		}
		resp := must(http.DefaultClient.Do(req))
		defer resp.Body.Close()
		var buf bytes.Buffer
		buf.ReadFrom(resp.Body)
		var m map[string]any
		json.Unmarshal(buf.Bytes(), &m)
		return resp.StatusCode, m, buf.Bytes()
	}
	if code, _, _ := call("PUT", "/v1/subscriptions/shops", `{"filters": ["shop=bakery"]}`, false); code != 401 {
		t.Fatal("no token:", code)
	}
	code, m, _ := call("PUT", "/v1/subscriptions/shops", `{"filters": ["shop=bakery"]}`, true)
	if code != 200 || m["view"] != "osm_feeds.shops" || m["status"] != "backfill" || m["description"] != nil {
		t.Fatal(code, m)
	}
	for _, c := range []struct{ path, body string }{
		{"/v1/subscriptions/Bad-Name", `{"filters": ["shop"]}`},
		{"/v1/subscriptions/x", `{"filters": ["=bad"]}`},
		{"/v1/subscriptions/x", `{"filters": []}`},
		{"/v1/subscriptions/x", `not json`},
	} {
		if code, m, _ := call("PUT", c.path, c.body, true); code != 422 || m["detail"] == "" {
			t.Fatal(c, code, m)
		}
	}
	_, _, raw := call("GET", "/v1/subscriptions", "", true)
	var list []map[string]any
	json.Unmarshal(raw, &list)
	if len(list) != 1 || list[0]["name"] != "shops" {
		t.Fatal(string(raw))
	}
	if code, _, _ := call("GET", "/v1/subscriptions/nope", "", true); code != 404 {
		t.Fatal("get missing:", code)
	}
	code, st, raw := call("GET", "/v1/status", "", false)
	if code != 200 || st["subscriptions"].(map[string]any)["shops"].(map[string]any)["status"] != "backfill" || st["ok"] != false {
		t.Fatal(string(raw))
	}
	if code, _, _ := call("GET", "/healthz", "", false); code != 200 {
		t.Fatal("healthz", code)
	}

	// The client reads the feed and writes only in its own schema.
	cc := pool.Config().ConnConfig
	c := must(pgx.Connect(ctx, fmt.Sprintf("postgresql://testclient:secret@%s:%d/%s", cc.Host, cc.Port, cc.Database)))
	var n int
	if err := c.QueryRow(ctx, "SELECT count(*) FROM osm_feeds.shops").Scan(&n); err != nil || n != 0 {
		t.Fatal(err, n)
	}
	must(c.Exec(ctx, "CREATE TABLE mine (x int)"))
	var where string
	if err := c.QueryRow(ctx, "SELECT to_regclass('testclient.mine')::text").Scan(&where); err != nil || where == "" {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, "DELETE FROM osmu.object"); err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Fatal("client could write osmu.object:", err)
	}
	c.Close(ctx)

	if code, _, _ := call("DELETE", "/v1/subscriptions/shops", "", true); code != 204 {
		t.Fatal("delete", code)
	}
	if code, _, _ := call("DELETE", "/v1/subscriptions/shops", "", true); code != 404 {
		t.Fatal("delete again", code)
	}
	exec(t, ctx, pool, "DROP SCHEMA testclient CASCADE")
	exec(t, ctx, pool, "DROP ROLE testclient")
}

func gz(s string) []byte {
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	w.Write([]byte(s))
	w.Close()
	return b.Bytes()
}

func state(seq int64, ts time.Time) string {
	return fmt.Sprintf("#\nsequenceNumber=%d\ntimestamp=%s\n", seq, strings.ReplaceAll(ts.UTC().Format(time.RFC3339), ":", `\:`))
}

// A fake replication server, OSM API and region border.
func TestReplicationAndRegion(t *testing.T) {
	ctx, cfg, pool := setup(t)
	now := time.Now().UTC().Truncate(time.Minute)
	base := now.Add(-5 * time.Minute) // the import's data time
	diffs := map[int64]string{
		// 99 and 100 are before the import: replayed, harmless.
		99:  `<osmChange></osmChange>`,
		100: `<osmChange><create><node id="1" version="1" lat="45.0" lon="9.0"><tag k="amenity" v="charging_station"/></node></create></osmChange>`,
		101: `<osmChange><create><node id="2" version="1" lat="45.1" lon="9.1"/><node id="3" version="1" lat="45.2" lon="9.1"/><node id="4" version="1" lat="45.2" lon="9.2"/>
		      <node id="9" version="1" lat="48.8" lon="2.3"><tag k="amenity" v="charging_station"/></node></create>
		      <create><way id="50" version="1"><nd ref="2"/><nd ref="3"/><nd ref="4"/><nd ref="2"/><tag k="amenity" v="charging_station"/></way></create></osmChange>`,
		102: `<osmChange><modify><node id="1" version="2" lat="45.0" lon="9.0"/></modify>
		      <modify><node id="3" version="2" lat="45.3" lon="9.1"/></modify></osmChange>`,
	}
	full := map[string]string{
		"/api/way/50/full.json": `{"elements":[{"type":"node","id":2,"lat":45.1,"lon":9.1},{"type":"node","id":3,"lat":45.2,"lon":9.1},{"type":"node","id":4,"lat":45.2,"lon":9.2},
			{"type":"way","id":50,"version":1,"timestamp":"2026-12-18T08:00:00Z","nodes":[2,3,4,2],"tags":{"amenity":"charging_station"}}]}`,
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if body, ok := full[p]; ok {
			w.Write([]byte(body))
			return
		}
		if p == "/api/relation/7/full" { // a square with a hole
			w.Write([]byte(`<osm><node id="1" lat="44" lon="8"/><node id="2" lat="44" lon="10"/><node id="3" lat="46" lon="10"/><node id="4" lat="46" lon="8"/>
			<node id="5" lat="45.5" lon="8.5"/><node id="6" lat="45.5" lon="8.6"/><node id="7" lat="45.6" lon="8.6"/>
			<way id="1"><nd ref="1"/><nd ref="2"/><nd ref="3"/></way><way id="2"><nd ref="3"/><nd ref="4"/><nd ref="1"/></way>
			<way id="3"><nd ref="5"/><nd ref="6"/><nd ref="7"/><nd ref="5"/></way>
			<relation id="7"><member type="way" ref="1" role="outer"/><member type="way" ref="2" role="outer"/><member type="way" ref="3" role="inner"/></relation></osm>`))
			return
		}
		if p == "/minute/state.txt" {
			w.Write([]byte(state(102, now)))
			return
		}
		var seq int64
		var ext string
		if _, err := fmt.Sscanf(strings.ReplaceAll(strings.TrimPrefix(p, "/minute/"), "/", ""), "%09d.%s", &seq, &ext); err == nil {
			if ext == "state.txt" && seq >= 90 && seq <= 102 {
				w.Write([]byte(state(seq, now.Add(time.Duration(seq-102)*2*time.Minute))))
				return
			}
			if d, ok := diffs[seq]; ok && ext == "osc.gz" {
				w.Write(gz(d))
				return
			}
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	cfg.OSMMinuteURL = srv.URL + "/minute/"
	cfg.OSMReplicationBase = srv.URL
	cfg.OSMAPIURL = srv.URL + "/api"
	cfg.OSMMirrorMaxLagMin = 0
	cfg.RegionRelation = 7

	must(subs.Upsert(ctx, pool, "cscs_charging", []string{"nwr/amenity=charging_station"}, nil))
	if err := db.SetState(ctx, pool, "replication", db.Replication{Timestamp: db.ISO(base), ImportedAt: db.ISO(base)}); err != nil {
		t.Fatal(err)
	}
	exec(t, ctx, pool, "UPDATE osmu.subscription SET status = 'catching_up'")

	// Way 50 comes with diff 101. With no fetch allowed the batch 99-102 is cut
	// in half, to 99-100; the next one cannot be cut below diff 101.
	limit := cfg.OSMAPIMaxFetch
	cfg.OSMAPIMaxFetch = 0
	if res := must(osmdata.ReplicateOnce(ctx, cfg, pool)); res.CaughtUp || res.Applied != 2 {
		t.Fatalf("%+v", res)
	}
	if _, err := osmdata.ReplicateOnce(ctx, cfg, pool); err == nil || !strings.Contains(err.Error(), "too broad") {
		t.Fatal(err)
	}
	cfg.OSMAPIMaxFetch = limit
	res := must(osmdata.ReplicateOnce(ctx, cfg, pool))
	if !res.CaughtUp || res.Applied != 2 {
		t.Fatalf("%+v", res)
	}
	rep := must(db.GetReplication(ctx, pool))
	if *rep.Sequence != 102 || *rep.Granularity != "minute" || rep.Source != "region" || rep.ImportedAt == "" {
		t.Fatalf("%+v", rep)
	}
	if ts, _ := db.ParseISO(rep.Timestamp); !ts.Equal(now) {
		t.Fatal(rep.Timestamp)
	}
	// n1 lost its tag, n9 is in Paris, w50 came with its geometry from the API.
	rows := must(pool.Query(ctx, "SELECT osm_type || osm_id || ':' || GeometryType(geom) FROM osm_feeds.cscs_charging ORDER BY 1"))
	if got := must(pgx.CollectRows(rows, pgx.RowTo[string])); strings.Join(got, " ") != "w50:POLYGON" {
		t.Fatal(got)
	}
	if s := must(subs.Get(ctx, pool, "cscs_charging")); s.Status != "ready" {
		t.Fatal(s.Status)
	}
	if res := must(osmdata.ReplicateOnce(ctx, cfg, pool)); !res.CaughtUp || res.Applied != 0 {
		t.Fatalf("%+v", res)
	}

	// The border: objects outside it go away.
	write(t, ctx, cfg, pool, []*osmdata.Obj{charging(60, 12.5, 41.9), charging(61, 8.55, 45.52)}, nil, nil)
	if !must(osmdata.EnsureRegion(ctx, cfg, pool)) {
		t.Fatal("region not loaded")
	}
	if n := count(t, ctx, pool, "SELECT count(*) FROM osmu.region WHERE ST_NumInteriorRings(ST_GeometryN(geom, 1)) = 1"); n != 1 {
		t.Fatal("region has no hole")
	}
	rows = must(pool.Query(ctx, "SELECT osm_type || osm_id FROM osmu.object ORDER BY 1"))
	if got := must(pgx.CollectRows(rows, pgx.RowTo[string])); strings.Join(got, " ") != "w50" {
		t.Fatal(got)
	}
	if must(osmdata.EnsureRegion(ctx, cfg, pool)) {
		t.Fatal("region reloaded although fresh")
	}

	// The loop runs the jobs and keeps a heartbeat.
	u := &updater.Updater{Cfg: cfg, Pool: pool, Backoff: updater.NewBackoff()}
	busy, err := u.Step(ctx)
	if err != nil || busy {
		t.Fatal(busy, err)
	}
	var hb string
	if ok, err := db.GetState(ctx, pool, "heartbeat", &hb); !ok || err != nil {
		t.Fatal("no heartbeat", err)
	}
	if n := count(t, ctx, pool, "SELECT count(*) FROM osmu.state WHERE key LIKE 'error.%'"); n != 0 {
		t.Fatal("errors recorded")
	}
}
