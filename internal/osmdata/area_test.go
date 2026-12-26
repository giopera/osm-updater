package osmdata

import (
	"context"
	"slices"
	"testing"

	"github.com/giopera/osm-updater/internal/filters"
)

func TestReadExtractAreas(t *testing.T) {
	fs := filters.MustParseAll([]string{"nwr/boundary=protected_area", "nwr/amenity=charging_station"})
	areas := Extra{Areas: fs[:1]}
	objs, _, err := ReadExtract(context.Background(), xmlOpener("testdata/areas.osm"), fs, areas)
	if err != nil {
		t.Fatal(err)
	}
	got := map[Key]*Obj{}
	for _, o := range objs {
		got[Key{o.Type, o.ID}] = o
	}
	r := got[Key{'r', 30}]
	if r == nil || !slices.Equal(r.Members, []int64{20, 21, 22}) { // way 23 is a subarea
		t.Fatalf("members: %+v", r)
	}
	if w := r.AreaWKT(); w == nil || *w != "MULTILINESTRING((9 45,10 45,10 46),(10 46,9 46,9 45),(9.4 45.4,9.6 45.4,9.6 45.6,9.4 45.4))" {
		t.Fatal(*w)
	}
	// Not asked for with areas, or not an area relation: only the point.
	for _, id := range []int64{31, 32} {
		if r := got[Key{'r', id}]; r == nil || r.Members != nil || r.AreaWKT() != nil {
			t.Fatalf("relation %d: %+v", id, r)
		}
	}
}
