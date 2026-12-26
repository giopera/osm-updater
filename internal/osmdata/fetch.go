package osmdata

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/giopera/osm-updater/internal/config"
	"github.com/giopera/osm-updater/internal/filters"
	"github.com/giopera/osm-updater/internal/netx"
)

// Objects per request of the OSM API's multi-fetch calls (ways?ways=1,2,...):
// the ids are in the URL, which must stay under 8 kB.
const (
	waysPerRequest  = 100
	nodesPerRequest = 500
)

// pause between requests, to be gentle with the OSM API.
func pause(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(200 * time.Millisecond):
		return nil
	}
}

// FetchObjects fetches the current state of ways and relations, with their
// geometry, from the OSM API. Ways are fetched in bulk, with one more round for
// their nodes; relations one by one. It returns the objects that match the
// filters, and a deletion for those that are gone or no longer match.
// Relations come with what extra asks for.
func FetchObjects(ctx context.Context, cl *netx.Client, cfg *config.Config, fs []filters.Filter, extra Extra, want map[Key]int) ([]*Obj, []Deletion, error) {
	var ways []int64
	var single []Key
	for k := range want {
		if k.Type == 'w' {
			ways = append(ways, k.ID)
		} else {
			single = append(single, k)
		}
	}
	slices.Sort(ways)

	var objs []*Obj
	var gone []Deletion
	var found []*Obj // ways waiting for the positions of their nodes
	for ids := range slices.Chunk(ways, waysPerRequest) {
		elems, err := multiFetch(ctx, cl, cfg, "ways", ids)
		if netx.IsStatus(err, http.StatusNotFound) {
			// One unknown id fails the whole request: ask for these one by one.
			for _, id := range ids {
				single = append(single, Key{'w', id})
			}
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		got := map[int64]bool{}
		for i := range elems {
			e := &elems[i]
			got[e.ID] = true
			if e.deleted() || !filters.MatchesAny(fs, 'w', e.tags()) {
				gone = append(gone, Deletion{'w', e.ID, Gone})
				continue
			}
			o := &Obj{Type: 'w', ID: e.ID, Version: e.Version, Tags: e.tags(), Nodes: e.Nodes}
			if t, err := time.Parse(time.RFC3339, e.Timestamp); err == nil {
				o.Timestamp = timestamp(t)
			}
			found = append(found, o)
		}
		for _, id := range ids {
			if !got[id] {
				return nil, nil, fmt.Errorf("way %d not in the API answer", id)
			}
		}
	}

	if err := fetchCoords(ctx, cl, cfg, found); err != nil {
		return nil, nil, err
	}
	for _, o := range found {
		if c, ok := mean(o.Coords); ok {
			o.Lon, o.Lat = c[0], c[1]
			objs = append(objs, o)
		}
	}

	slices.SortFunc(single, func(a, b Key) int { return cmp.Or(cmp.Compare(a.Type, b.Type), cmp.Compare(a.ID, b.ID)) })
	for _, k := range single {
		obj, isGone, err := FetchFull(ctx, cl, cfg, fs, extra, k)
		if err != nil {
			return nil, nil, err
		}
		if isGone {
			gone = append(gone, Deletion{k.Type, k.ID, Gone})
		} else if obj != nil {
			objs = append(objs, obj)
		}
		if err := pause(ctx); err != nil {
			return nil, nil, err
		}
	}
	return objs, gone, nil
}

// fetchCoords gives ways the positions of their nodes.
func fetchCoords(ctx context.Context, cl *netx.Client, cfg *config.Config, ways []*Obj) error {
	var nodes []int64
	for _, o := range ways {
		nodes = append(nodes, o.Nodes...)
	}
	slices.Sort(nodes)
	nodes = slices.Compact(nodes)
	loc := make(map[int64]Point, len(nodes))
	for ids := range slices.Chunk(nodes, nodesPerRequest) {
		elems, err := multiFetch(ctx, cl, cfg, "nodes", ids)
		if err != nil {
			return err
		}
		for _, e := range elems {
			if !e.deleted() && e.Lon != nil && e.Lat != nil {
				loc[e.ID] = Point{*e.Lon, *e.Lat}
			}
		}
	}
	for _, o := range ways {
		for _, n := range o.Nodes {
			if p, ok := loc[n]; ok {
				o.Coords = append(o.Coords, p)
			}
		}
	}
	return nil
}

// multiFetch gets several nodes or ways in one request (kind: "nodes" or
// "ways"). Deleted objects are in the answer, marked as not visible.
func multiFetch(ctx context.Context, cl *netx.Client, cfg *config.Config, kind string, ids []int64) ([]apiElement, error) {
	list := make([]string, len(ids))
	for i, id := range ids {
		list[i] = strconv.FormatInt(id, 10)
	}
	b, err := cl.Bytes(ctx, fmt.Sprintf("%s/%s.json?%s=%s", cfg.OSMAPIURL, kind, kind, strings.Join(list, ",")), 2*time.Minute)
	if err != nil {
		return nil, err
	}
	var doc struct {
		Elements []apiElement `json:"elements"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, fmt.Errorf("%s: %w", kind, err)
	}
	return doc.Elements, pause(ctx)
}

func (e *apiElement) deleted() bool { return e.Visible != nil && !*e.Visible }

func (e *apiElement) tags() map[string]string {
	if e.Tags == nil {
		return map[string]string{}
	}
	return e.Tags
}
