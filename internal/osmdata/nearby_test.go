package osmdata

import (
	"context"
	"testing"

	"github.com/giopera/osm-updater/internal/filters"
)

func TestNearby(t *testing.T) {
	q := NearbyQuery{
		Points:  []NearbyPoint{{ID: "a", Lon: 9.0050, Lat: 45.0005}, {ID: "far", Lon: 12, Lat: 42}},
		Radius:  250,
		Filters: filters.MustParseAll([]string{"w/highway", "w/place=square", "n/highway=bus_stop"}),
		Require: []string{"name"},
		Tags:    []string{"name"},
	}
	res, err := Nearby(context.Background(), xmlOpener("testdata/nearby.osm"), q)
	if err != nil {
		t.Fatal(err)
	}
	got := res.Results["a"]
	// The long Via Roma segment is found by its distance, not its ends (both ~400 m away).
	want := []struct {
		typ  string
		id   int64
		name string
		dist float64
	}{{"n", 9, "Fermata Roma", 22.2}, {"w", 100, "Via Roma", 55.6}, {"w", 101, "Piazza Garibaldi", 155.7}}
	if len(got) != len(want) {
		t.Fatalf("got %+v", got)
	}
	for i, w := range want {
		g := got[i]
		if g.Type != w.typ || g.ID != w.id || g.Tags["name"] != w.name || len(g.Tags) != 1 || g.Distance < w.dist-1 || g.Distance > w.dist+1 {
			t.Errorf("%d: got %+v, want %+v", i, g, w)
		}
	}
	if len(res.Results["far"]) != 0 {
		t.Errorf("far: %+v", res.Results["far"])
	}

	// Distinct: one object per name.
	q.Distinct = "name"
	q.Filters = filters.MustParseAll([]string{"w/highway", "w/place=square", "n/highway=bus_stop", "n/name=Via Roma"})
	res, err = Nearby(context.Background(), xmlOpener("testdata/nearby.osm"), q)
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Results["a"]; len(got) != 3 || got[0].ID != 12 || got[0].Type != "n" || got[2].ID != 101 {
		t.Fatalf("distinct: %+v", got)
	}
	q.Distinct = ""

	q.Limit = 1
	q.Radius = 30
	res, err = Nearby(context.Background(), xmlOpener("testdata/nearby.osm"), q)
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Results["a"]; len(got) != 1 || got[0].ID != 12 {
		t.Fatalf("limit/radius: %+v", got)
	}
}
