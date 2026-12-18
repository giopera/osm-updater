package osmdata

import (
	"context"
	"encoding/json"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/giopera/osm-updater/internal/filters"
)

func TestZZItaly(t *testing.T) {
	path := os.Getenv("ITA")
	if path == "" {
		t.Skip()
	}
	b, _ := os.ReadFile("/tmp/pun_rows.json")
	var rows []struct {
		Ref      string
		Lon, Lat float64
	}
	json.Unmarshal(b, &rows)
	var pts []NearbyPoint
	for _, r := range rows {
		pts = append(pts, NearbyPoint{ID: r.Ref, Lon: r.Lon, Lat: r.Lat})
	}
	t0 := time.Now()
	res, err := Nearby(context.Background(), pbfOpener(path), NearbyQuery{Points: pts, Radius: 150,
		Filters: filters.MustParseAll([]string{"w/highway", "w/place=square"}), Require: []string{"name"}, Tags: []string{"name"}, Limit: 30, Distinct: "name"})
	if err != nil {
		t.Fatal(err)
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("took %v, points with results %d/%d, nodes %d, sys %dMB", time.Since(t0), len(res.Results), len(pts), res.Nodes, ms.Sys>>20)
	out, _ := json.Marshal(map[string]any{"results": res.Results})
	os.WriteFile("/tmp/cands.json", out, 0o644)
	t.Logf("json %d bytes", len(out))
}
