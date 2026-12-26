package osmdata

import (
	"context"
	"fmt"
	stdhttp "net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/giopera/osm-updater/internal/config"
	"github.com/giopera/osm-updater/internal/filters"
	"github.com/giopera/osm-updater/internal/netx"
)

var testFilters = filters.MustParseAll([]string{"nwr/amenity=charging_station"})

func TestReadExtract(t *testing.T) {
	objs, _, err := ReadExtract(context.Background(), xmlOpener("testdata/extract.osm"), testFilters, Extra{})
	if err != nil {
		t.Fatal(err)
	}
	got := map[Key]*Obj{}
	for _, o := range objs {
		got[Key{o.Type, o.ID}] = o
	}
	if len(got) != 4 || got[Key{'n', 1}] == nil || got[Key{'w', 10}] == nil || got[Key{'r', 20}] == nil || got[Key{'r', 21}] == nil {
		t.Fatalf("objects: %v", got)
	}
	if ts := got[Key{'n', 1}].Timestamp; ts == nil || ts.Year() != 2026 {
		t.Fatalf("timestamp %v", ts)
	}
	w := got[Key{'w', 10}]
	if !strings.HasPrefix(w.WKT(), "POLYGON((9.1 45,") || w.Lat < 45.0666 || w.Lat > 45.0667 {
		t.Fatalf("way %s %v", w.WKT(), w.Lat)
	}
	if !slices.Equal(w.Nodes, []int64{2, 3, 4, 2}) {
		t.Fatalf("nodes %v", w.Nodes)
	}
	if r := got[Key{'r', 20}]; !strings.HasPrefix(r.WKT(), "POINT(") {
		t.Fatal(r.WKT())
	}
	// A relation whose member way does not match itself still gets a position.
	if r := got[Key{'r', 21}]; r.Lon != 10.1 || r.Lat != 46 {
		t.Fatalf("relation 21 at %v %v", r.Lon, r.Lat)
	}
}

func TestCollector(t *testing.T) {
	f, err := os.Open("testdata/diff.osc")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	m := Merged{}
	if err := ReadChange(f, testFilters, m); err != nil {
		t.Fatal(err)
	}
	bbox := func(lon, lat float64) bool { return 6.6 <= lon && lon <= 18.8 && 35.2 <= lat && lat <= 47.1 }
	c := NewCollector(testFilters, map[Key]bool{{'n', 1}: true, {'w', 10}: true, {'n', 9}: true}, bbox)
	c.Apply(m)
	if len(c.Upserts) != 1 || c.Upserts[0].ID != 7 { // Paris skipped; node 9 created then deleted
		t.Fatalf("upserts %v", c.Upserts)
	}
	want := []Deletion{{'n', 1, 2}, {'n', 9, 2}, {'w', 10, 3}} // n1 lost its tag, n9 and w10 deleted
	if !slices.Equal(c.Deletes, want) {
		t.Fatalf("deletes %v", c.Deletes)
	}
	if !c.RegionNodes[3] || c.RegionNodes[8] {
		t.Fatalf("region nodes %v", c.RegionNodes)
	}
	if _, ok := c.Fetch[Key{'w', 11}]; !ok {
		t.Fatalf("fetch %v", c.Fetch)
	}
}

func TestParseState(t *testing.T) {
	st, err := parseState("#Fri Dec 18 08:42:02 UTC 2026\nsequenceNumber=7123456\ntimestamp=2026-12-18T08\\:42\\:02Z\n")
	if err != nil {
		t.Fatal(err)
	}
	if st.Seq != 7123456 || !st.Time.Equal(time.Date(2026, 12, 18, 8, 42, 2, 0, time.UTC)) {
		t.Fatalf("%+v", st)
	}
	if seqPath(7123456) != "007/123/456" {
		t.Fatal(seqPath(7123456))
	}
}

func TestPoly(t *testing.T) {
	wkt, err := PolyToWKT("italy\n1\n 6 35\n 19 35\n 19 47\n 6 47\nEND\n!2\n 12 43\n 12.5 43\n 12.5 44\nEND\nEND\n")
	if err != nil {
		t.Fatal(err)
	}
	want := "MULTIPOLYGON(((6 35,19 35,19 47,6 47,6 35),(12 43,12.5 43,12.5 44,12 43)))"
	if wkt != want {
		t.Fatalf("got %s", wkt)
	}
}

func TestRelationLines(t *testing.T) {
	doc := `<osm><node id="1" lat="0" lon="0"/><node id="2" lat="0" lon="1"/><node id="3" lat="1" lon="1"/>
	<way id="5"><nd ref="1"/><nd ref="2"/><nd ref="3"/><nd ref="1"/></way>
	<relation id="9"><member type="way" ref="5" role="outer"/><member type="node" ref="1" role="label"/></relation></osm>`
	lines, err := RelationLines([]byte(doc), 9)
	if err != nil {
		t.Fatal(err)
	}
	if lines != "MULTILINESTRING((0 0,1 0,1 1,0 0))" {
		t.Fatal(lines)
	}
}

func TestExtractOutdated(t *testing.T) {
	// header.osm.pbf: the header block of an openstreetmap.fr extract
	// (replication timestamp 2026-12-21T03:22:04Z).
	pbf := filepath.Join("testdata", "header.osm.pbf")
	if ts, ok := headerTimestamp(context.Background(), pbf); !ok || !ts.Equal(time.Date(2026, 12, 21, 3, 22, 4, 0, time.UTC)) {
		t.Fatalf("header timestamp %v %v", ts, ok)
	}
	published := ""
	srv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		if !strings.HasSuffix(r.URL.Path, "/italy.state.txt") {
			w.WriteHeader(stdhttp.StatusNotFound)
			return
		}
		fmt.Fprintf(w, "sequenceNumber=1\ntimestamp=%s\n", strings.ReplaceAll(published, ":", `\:`))
	}))
	defer srv.Close()
	cfg := &config.Config{OSMExtractURL: srv.URL + "/extracts/europe/italy.osm.pbf"}
	cl := netx.New("test")
	for _, c := range []struct {
		published string
		want      bool
	}{
		{"2026-12-21T03:22:04Z", false},
		{"2026-12-22T01:00:00Z", false},
		{"2026-12-22T05:00:00Z", true},
	} {
		published = c.published
		if got := extractOutdated(context.Background(), cfg, cl, pbf); got != c.want {
			t.Errorf("published %s: outdated %v, want %v", c.published, got, c.want)
		}
	}
	// Unknown published time: keep the file.
	cfg.OSMExtractURL = srv.URL + "/missing.osm.pbf"
	if extractOutdated(context.Background(), cfg, cl, pbf) {
		t.Error("outdated without a published time")
	}
}

func TestFetchObjects(t *testing.T) {
	var asked []string
	srv := httptest.NewServer(stdhttp.HandlerFunc(func(w stdhttp.ResponseWriter, r *stdhttp.Request) {
		asked = append(asked, r.URL.RequestURI())
		switch r.URL.RequestURI() {
		case "/ways.json?ways=1,2,3":
			fmt.Fprint(w, `{"elements":[
				{"type":"way","id":1,"version":4,"timestamp":"2026-12-18T08:00:00Z","nodes":[11,12,13,11],"tags":{"amenity":"charging_station"}},
				{"type":"way","id":2,"version":2,"visible":false},
				{"type":"way","id":3,"version":5,"nodes":[11,12],"tags":{"highway":"service"}}]}`)
		case "/nodes.json?nodes=11,12,13":
			fmt.Fprint(w, `{"elements":[{"type":"node","id":11,"lat":45,"lon":9},{"type":"node","id":12,"lat":45,"lon":9.2},{"type":"node","id":13,"lat":45.2,"lon":9.2}]}`)
		case "/relation/7/full.json":
			fmt.Fprint(w, `{"elements":[{"type":"node","id":11,"lat":45,"lon":9},
				{"type":"relation","id":7,"version":1,"members":[{"type":"node","ref":11}],"tags":{"amenity":"charging_station"}}]}`)
		default: // 404: ways.json with an unknown id, and that way itself
			w.WriteHeader(stdhttp.StatusNotFound)
		}
	}))
	defer srv.Close()
	cfg := &config.Config{OSMAPIURL: srv.URL}
	cl := netx.New("test")

	objs, gone, err := FetchObjects(context.Background(), cl, cfg, testFilters, Extra{}, map[Key]int{{'w', 1}: 4, {'w', 2}: 1, {'w', 3}: 5, {'r', 7}: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 2 || objs[0].WKT() != "POLYGON((9 45,9.2 45,9.2 45.2,9 45))" || objs[0].Version != 4 || objs[0].Timestamp == nil ||
		objs[1].Type != 'r' || objs[1].Lat != 45 {
		t.Fatalf("objects %+v", objs)
	}
	if want := []Deletion{{'w', 2, Gone}, {'w', 3, Gone}}; !slices.Equal(gone, want) {
		t.Fatalf("gone %v", gone)
	}
	if len(asked) != 3 {
		t.Fatalf("requests %v", asked)
	}

	// An id the API does not know fails the bulk request: they are asked one by one.
	objs, gone, err = FetchObjects(context.Background(), cl, cfg, testFilters, Extra{}, map[Key]int{{'w', 99}: 1})
	if err != nil || len(objs) != 0 || !slices.Equal(gone, []Deletion{{'w', 99, Gone}}) {
		t.Fatalf("%v %v %v", objs, gone, err)
	}
}
