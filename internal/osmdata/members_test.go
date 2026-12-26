package osmdata

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/giopera/osm-updater/internal/filters"
)

func TestReadExtractMembers(t *testing.T) {
	fs := filters.MustParseAll([]string{"r/route=bus", "r/route_master=bus", "n/highway=bus_stop"})
	objs, parts, err := ReadExtract(context.Background(), xmlOpener("testdata/members.osm"), fs, Extra{Members: fs[:2]})
	if err != nil {
		t.Fatal(err)
	}
	got := map[Key]*Obj{}
	for _, o := range objs {
		got[Key{o.Type, o.ID}] = o
	}
	route, master := got[Key{'r', 50}], got[Key{'r', 51}]
	if b, _ := json.Marshal(route.Refs); string(b) != `[["n",4,"platform"],["w",20,""],["w",21,"forward"],["w",999,""]]` {
		t.Fatal(string(b))
	}
	// A route master is placed among its routes; without any it has no place.
	if master == nil || master.Lon != route.Lon || master.Lat != route.Lat || got[Key{'r', 52}] != nil {
		t.Fatalf("%+v", master)
	}
	if got[Key{'n', 4}] == nil || got[Key{'w', 20}] != nil || len(objs) != 3 {
		t.Fatalf("%d objects", len(objs))
	}
	lines := map[Key]string{}
	for _, p := range parts {
		lines[Key{p.Type, p.ID}] = *p.lineWKT()
	}
	want := map[Key]string{
		{'w', 20}: "LINESTRING(9 45,9.1 45)",
		{'w', 21}: "LINESTRING(9.1 45,9.1 45.1,9 45,9.1 45)", // closed, still a line
		{'n', 4}:  "POINT(9.05 45.001)",
	}
	if len(lines) != len(want) {
		t.Fatal(lines)
	}
	for k, w := range want {
		if lines[k] != w {
			t.Fatalf("%v: %s", k, lines[k])
		}
	}
}
