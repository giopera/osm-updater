package filters

import (
	"slices"
	"testing"
)

func mustParse(t *testing.T, s string) Filter {
	t.Helper()
	f, err := Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestParseAndMatch(t *testing.T) {
	f := mustParse(t, "n/amenity=charging_station,fuel")
	if f.Types != "n" || f.Key != "amenity" || !slices.Equal(f.Values, []string{"charging_station", "fuel"}) {
		t.Fatalf("parsed %+v", f)
	}
	if !f.Matches('n', map[string]string{"amenity": "fuel"}) || f.Matches('w', map[string]string{"amenity": "fuel"}) ||
		f.Matches('n', map[string]string{"amenity": "bank"}) {
		t.Fatal("wrong match")
	}
	g := mustParse(t, "shop")
	if g.Types != "nwr" || g.Values != nil || !g.Matches('r', map[string]string{"shop": "x"}) {
		t.Fatalf("parsed %+v", g)
	}
	if mustParse(t, "w/highway=*").Values != nil {
		t.Fatal("* should mean any value")
	}
	if c := mustParse(t, "amenity=fuel").Canonical(); c != "nwr/amenity=fuel" {
		t.Fatal(c)
	}
	if c := mustParse(t, "rn/a=y,x,y").Canonical(); c != "nr/a=x,y" {
		t.Fatal(c)
	}
}

func TestInvalid(t *testing.T) {
	for _, bad := range []string{"", "=x", "n/", "a/b=c", "x=", "k=v=w", "k=,"} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("%q should be invalid", bad)
		}
	}
	if _, err := ParseAll(nil); err == nil {
		t.Error("empty list should be invalid")
	}
}

func TestCoversAndUnion(t *testing.T) {
	broad := mustParse(t, "nwr/amenity")
	narrow := mustParse(t, "n/amenity=fuel")
	if !broad.Covers(narrow) || narrow.Covers(broad) {
		t.Fatal("covers")
	}
	if !Covered([]Filter{narrow}, []Filter{broad}) || Covered([]Filter{mustParse(t, "shop")}, []Filter{broad}) {
		t.Fatal("covered")
	}
	u := Union([]Filter{narrow}, []Filter{broad}, []Filter{mustParse(t, "amenity")})
	if len(u) != 1 || u[0].Canonical() != "nwr/amenity" {
		t.Fatalf("union %v", u)
	}
}

func TestSQL(t *testing.T) {
	got := Where([]Filter{mustParse(t, "n/name=it's"), mustParse(t, "shop")})
	want := `(osm_type = ANY(ARRAY['n']::text[]) AND tags ->> 'name' = ANY(ARRAY['it''s']::text[])) OR (tags ? 'shop')`
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	if Where(nil) != "false" {
		t.Fatal("empty where")
	}
}
