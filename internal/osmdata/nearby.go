package osmdata

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/paulmach/osm"
	"github.com/paulmach/osm/osmpbf"

	"github.com/giopera/osm-updater/internal/config"
	"github.com/giopera/osm-updater/internal/filters"
)

// Nearby lookups: which objects are close to some points, read straight from
// the extract on disk. For features too dense to subscribe to (streets,
// buildings), when a client needs them only around a few places, and when
// data as old as the extract (at most a week) is good enough.
//
// Three reads of the file, keeping very little in memory:
//
//  1. ways: the nodes of the matching ways go into a Bloom filter;
//  2. nodes: only the nodes near a point that are in the filter (or match
//     themselves) are kept, with their position;
//  3. ways: each matching way is measured against the points near its kept nodes.
//
// Relations are not looked at.

// NearbyPoint is one place to look around.
type NearbyPoint struct {
	ID  string  `json:"id"`
	Lon float64 `json:"lon"`
	Lat float64 `json:"lat"`
}

// NearbyObject is an object found near a point.
type NearbyObject struct {
	Type     string            `json:"osm_type"` // "n" or "w"
	ID       int64             `json:"osm_id"`
	Distance float64           `json:"distance_m"`
	Tags     map[string]string `json:"tags"`
}

// NearbyQuery says what to look for.
type NearbyQuery struct {
	Points  []NearbyPoint
	Radius  float64          // metres
	Filters []filters.Filter // what to look for (nodes and ways)
	Require []string         // keys the objects must also have
	Tags    []string         // tags to return (nil: all)
	Limit   int              // most objects per point, nearest first (0: no limit)
	// Distinct keeps only the nearest object for each value of this tag
	// (streets are often split into many ways with the same name).
	Distinct string
}

// ErrNoExtract means the extract is not on disk.
var ErrNoExtract = errors.New("the extract is not on disk")

// ExtractPath is where the updater keeps the extract.
func ExtractPath(cfg *config.Config) string {
	return filepath.Join(cfg.DataDir, "osm", "extract.osm.pbf")
}

// NearbyResult is the answer of NearbyInExtract.
type NearbyResult struct {
	Results          map[string][]NearbyObject
	ExtractTimestamp time.Time
	Nodes            int // nodes kept in memory
}

// NearbyInExtract runs a lookup on the extract on disk.
func NearbyInExtract(ctx context.Context, cfg *config.Config, q NearbyQuery) (*NearbyResult, error) {
	path := ExtractPath(cfg)
	if _, err := os.Stat(path); err != nil {
		return nil, ErrNoExtract
	}
	res, err := Nearby(ctx, pbfOpener(path), q)
	if err != nil {
		return nil, err
	}
	res.ExtractTimestamp = extractHeaderTime(ctx, path)
	return res, nil
}

const earthRadius = 6371008.8

// grid indexes the points in cells about cell metres wide.
type grid struct {
	cell  float64 // degrees of latitude
	cells map[[2]int32][]int
	pts   []NearbyPoint
}

func newGrid(pts []NearbyPoint, metres float64) *grid {
	g := &grid{cell: metres / earthRadius * 180 / math.Pi, cells: map[[2]int32][]int{}, pts: pts}
	for i, p := range pts {
		k := g.key(p.Lon, p.Lat)
		g.cells[k] = append(g.cells[k], i)
	}
	return g
}

// key uses cells of the same size in degrees of longitude and latitude: at
// Italian latitudes a cell is narrower than it is tall, so searching the 3x3
// cells around a position may need more columns (cols).
func (g *grid) key(lon, lat float64) [2]int32 {
	return [2]int32{int32(math.Floor(lon / g.cell)), int32(math.Floor(lat / g.cell))}
}

// near calls f for each point whose cell is within reach of (lon, lat).
func (g *grid) near(lon, lat float64, f func(i int)) {
	k := g.key(lon, lat)
	cols := int32(math.Ceil(1 / math.Max(math.Cos(lat*math.Pi/180), 0.1)))
	for dx := -cols; dx <= cols; dx++ {
		for dy := int32(-1); dy <= 1; dy++ {
			for _, i := range g.cells[[2]int32{k[0] + dx, k[1] + dy}] {
				f(i)
			}
		}
	}
}

// project gives metres east and north of (lon0, lat0) (good enough within a few km).
func project(lon0, lat0, lon, lat float64) (float64, float64) {
	return (lon - lon0) * math.Pi / 180 * earthRadius * math.Cos(lat0*math.Pi/180),
		(lat - lat0) * math.Pi / 180 * earthRadius
}

func segmentDistance(px, py, ax, ay, bx, by float64) float64 {
	dx, dy := bx-ax, by-ay
	t := 0.0
	if l := dx*dx + dy*dy; l > 0 {
		t = math.Max(0, math.Min(1, ((px-ax)*dx+(py-ay)*dy)/l))
	}
	return math.Hypot(px-(ax+t*dx), py-(ay+t*dy))
}

// bloom is a Bloom filter of node ids.
type bloom []uint64

const bloomHashes = 5

func newBloom(bits int) bloom { return make(bloom, bits/64) }

func mix(x uint64) uint64 { // splitmix64
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (b bloom) each(id int64, f func(word int, bit uint64) bool) bool {
	h1 := mix(uint64(id))
	h2 := mix(h1) | 1
	n := uint64(len(b)) * 64
	for i := uint64(0); i < bloomHashes; i++ {
		pos := (h1 + i*h2) % n
		if !f(int(pos/64), 1<<(pos%64)) {
			return false
		}
	}
	return true
}

func (b bloom) add(id int64) {
	b.each(id, func(w int, bit uint64) bool { b[w] |= bit; return true })
}

func (b bloom) has(id int64) bool {
	return b.each(id, func(w int, bit uint64) bool { return b[w]&bit != 0 })
}

// nodeTable holds node positions in 16 bytes each (a map would take 50 or
// more): millions of nodes can be near the points.
type nodeTable []struct {
	id       int64
	lon, lat int32 // 1e-7 degrees, as in OSM
}

func (t *nodeTable) add(id int64, lon, lat float64) {
	*t = append(*t, struct {
		id       int64
		lon, lat int32
	}{id, int32(math.Round(lon * 1e7)), int32(math.Round(lat * 1e7))})
}

func (t nodeTable) sort() {
	if !sort.SliceIsSorted(t, func(a, b int) bool { return t[a].id < t[b].id }) {
		sort.Slice(t, func(a, b int) bool { return t[a].id < t[b].id })
	}
}

func (t nodeTable) get(id int64) ([2]float64, bool) {
	i := sort.Search(len(t), func(i int) bool { return t[i].id >= id })
	if i < len(t) && t[i].id == id {
		return [2]float64{float64(t[i].lon) / 1e7, float64(t[i].lat) / 1e7}, true
	}
	return [2]float64{}, false
}

// Nearby runs a lookup on a file.
func Nearby(ctx context.Context, open opener, q NearbyQuery) (*NearbyResult, error) {
	res := &NearbyResult{Results: map[string][]NearbyObject{}}
	if len(q.Points) == 0 {
		return res, nil
	}
	keys := map[string]bool{}
	for _, f := range q.Filters {
		keys[f.Key] = true
	}
	match := func(t byte, tags osm.Tags) bool {
		found := false
		for _, tag := range tags {
			if keys[tag.Key] {
				found = true
				break
			}
		}
		if !found {
			return false
		}
		m := tagMap(tags)
		for _, k := range q.Require {
			if m[k] == "" {
				return false
			}
		}
		return filters.MatchesAny(q.Filters, t, m)
	}
	wantWays := slices.ContainsFunc(q.Filters, func(f filters.Filter) bool { return strings.ContainsRune(f.Types, 'w') })

	// A way is found through its nodes near a point: a segment within the
	// radius has both ends within radius + its length. Longer segments are
	// rare where people live, and still found when they cross the radius.
	reach := q.Radius + 300
	g := newGrid(q.Points, reach)
	nearAny := func(lon, lat float64, r float64) bool {
		found := false
		g.near(lon, lat, func(i int) {
			if !found {
				x, y := project(g.pts[i].Lon, g.pts[i].Lat, lon, lat)
				found = math.Hypot(x, y) <= r
			}
		})
		return found
	}

	// 1. Nodes of the matching ways. 2^28 bits (32 MiB): about 1% false
	// positives with the 30 million nodes of Italy's named streets.
	var used bloom
	if wantWays {
		used = newBloom(1 << 28)
		if err := run(ctx, open, pass{ways: true, way: func(w *osm.Way) bool { return match('w', w.Tags) }}, func(o osm.Object) {
			for _, n := range o.(*osm.Way).Nodes {
				used.add(int64(n.ID))
			}
		}); err != nil {
			return nil, fmt.Errorf("reading ways: %w", err)
		}
	}

	// 2. Nodes near a point, in a compact table sorted by id.
	var loc nodeTable
	add := func(i int, o NearbyObject) {
		id := g.pts[i].ID
		res.Results[id] = append(res.Results[id], o)
	}
	keep := func(n *osm.Node) bool {
		self := len(n.Tags) > 0 && match('n', n.Tags)
		if !self && (used == nil || !used.has(int64(n.ID))) {
			return false
		}
		return nearAny(n.Lon, n.Lat, reach)
	}
	if err := run(ctx, open, pass{nodes: true, node: keep}, func(o osm.Object) {
		n := o.(*osm.Node)
		if used != nil && used.has(int64(n.ID)) {
			loc.add(int64(n.ID), n.Lon, n.Lat)
		}
		if len(n.Tags) > 0 && match('n', n.Tags) {
			var tags map[string]string
			g.near(n.Lon, n.Lat, func(i int) {
				x, y := project(g.pts[i].Lon, g.pts[i].Lat, n.Lon, n.Lat)
				if d := math.Hypot(x, y); d <= q.Radius {
					if tags == nil {
						tags = pick(n.Tags, q.Tags)
					}
					add(i, NearbyObject{Type: "n", ID: int64(n.ID), Distance: round1(d), Tags: tags})
				}
			})
		}
	}); err != nil {
		return nil, fmt.Errorf("reading nodes: %w", err)
	}
	loc.sort()
	res.Nodes = len(loc)

	// 3. Ways near a point.
	if wantWays && len(loc) > 0 {
		wayMatch := func(w *osm.Way) bool {
			for _, n := range w.Nodes {
				if _, ok := loc.get(int64(n.ID)); ok {
					return match('w', w.Tags)
				}
			}
			return false
		}
		if err := run(ctx, open, pass{ways: true, way: wayMatch}, func(o osm.Object) {
			w := o.(*osm.Way)
			best := map[int]float64{}
			measure := func(i int, d float64) {
				if old, ok := best[i]; !ok || d < old {
					best[i] = d
				}
			}
			for j, n := range w.Nodes {
				a, ok := loc.get(int64(n.ID))
				if !ok {
					continue
				}
				g.near(a[0], a[1], func(i int) {
					p := g.pts[i]
					ax, ay := project(p.Lon, p.Lat, a[0], a[1])
					measure(i, math.Hypot(ax, ay))
					if j+1 < len(w.Nodes) {
						if b, ok := loc.get(int64(w.Nodes[j+1].ID)); ok {
							bx, by := project(p.Lon, p.Lat, b[0], b[1])
							measure(i, segmentDistance(0, 0, ax, ay, bx, by))
						}
					}
				})
			}
			var tags map[string]string
			for i, d := range best {
				if d <= q.Radius {
					if tags == nil {
						tags = pick(w.Tags, q.Tags)
					}
					add(i, NearbyObject{Type: "w", ID: int64(w.ID), Distance: round1(d), Tags: tags})
				}
			}
		}); err != nil {
			return nil, fmt.Errorf("reading ways: %w", err)
		}
	}

	for id, objs := range res.Results {
		sort.Slice(objs, func(a, b int) bool {
			if objs[a].Distance != objs[b].Distance {
				return objs[a].Distance < objs[b].Distance
			}
			if objs[a].Type != objs[b].Type {
				return objs[a].Type < objs[b].Type
			}
			return objs[a].ID < objs[b].ID
		})
		if q.Distinct != "" {
			seen := map[string]bool{}
			kept := objs[:0]
			for _, o := range objs {
				v, ok := o.Tags[q.Distinct]
				if ok && seen[v] {
					continue
				}
				seen[v] = true
				kept = append(kept, o)
			}
			objs = kept
		}
		if q.Limit > 0 && len(objs) > q.Limit {
			objs = objs[:q.Limit]
		}
		res.Results[id] = objs
	}
	return res, nil
}

func round1(f float64) float64 { return math.Round(f*10) / 10 }

// pick returns the wanted tags (all when wanted is nil).
func pick(t osm.Tags, wanted []string) map[string]string {
	m := tagMap(t)
	if wanted == nil {
		return m
	}
	out := map[string]string{}
	for _, k := range wanted {
		if v, ok := m[k]; ok {
			out[k] = v
		}
	}
	return out
}

// extractHeaderTime is the replication time in the extract header (zero if none).
func extractHeaderTime(ctx context.Context, path string) time.Time {
	f, err := os.Open(path)
	if err != nil {
		return time.Time{}
	}
	defer f.Close()
	s := osmpbf.New(ctx, f, 1)
	defer s.Close()
	if h, err := s.Header(); err == nil && h != nil && h.ReplicationTimestamp.Year() > 1970 {
		return h.ReplicationTimestamp.UTC()
	}
	return time.Time{}
}
