package osmdata

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulmach/osm"

	"github.com/giopera/osm-updater/internal/config"
	"github.com/giopera/osm-updater/internal/db"
	"github.com/giopera/osm-updater/internal/filters"
	"github.com/giopera/osm-updater/internal/netx"
	"github.com/giopera/osm-updater/internal/subs"
)

// Key identifies an OSM object.
type Key struct {
	Type byte
	ID   int64
}

type candidate struct {
	id, ver int64
	refs    []Key
}

// Collector collects the relevant changes of a (merged) replication diff.
type Collector struct {
	fs     []filters.Filter
	known  map[Key]bool // the objects of the diff that are tracked already
	inBBox func(lon, lat float64) bool

	Upserts     []*Obj
	Deletes     []Deletion
	Fetch       map[Key]int    // ways and relations needing their geometry from the OSM API
	RegionNodes map[int64]bool // nodes created or changed inside the bounding box
	PartWays    map[int64]bool // member ways and nodes to refresh (subscriptions with members)
	PartNodes   map[int64]bool
	ways, rels  []candidate
}

func NewCollector(fs []filters.Filter, known map[Key]bool, inBBox func(lon, lat float64) bool) *Collector {
	return &Collector{fs: fs, known: known, inBBox: inBBox, Fetch: map[Key]int{}, RegionNodes: map[int64]bool{},
		PartWays: map[int64]bool{}, PartNodes: map[int64]bool{}}
}

// Apply processes the merged diff: nodes, then ways, then relations, by id.
func (c *Collector) Apply(m Merged) {
	elems := make([]*Element, 0, len(m))
	for _, e := range m {
		elems = append(elems, e)
	}
	order := map[byte]int{'n': 0, 'w': 1, 'r': 2}
	slices.SortFunc(elems, func(a, b *Element) int {
		at, aid, _ := a.key()
		bt, bid, _ := b.key()
		return cmp.Or(cmp.Compare(order[at], order[bt]), cmp.Compare(aid, bid))
	})
	for _, e := range elems {
		switch {
		case e.Node != nil:
			c.node(e.Node, e.Deleted)
		case e.Way != nil:
			c.way(e.Way, e.Deleted)
		default:
			c.relation(e.Relation, e.Deleted)
		}
	}
	c.finish()
}

func (c *Collector) node(n *osm.Node, deleted bool) {
	key := Key{'n', int64(n.ID)}
	if deleted {
		if c.known[key] {
			c.Deletes = append(c.Deletes, Deletion{'n', key.ID, n.Version})
		}
		return
	}
	in := c.inBBox(n.Lon, n.Lat)
	if in {
		c.RegionNodes[key.ID] = true
	}
	tags := tagMap(n.Tags)
	if filters.MatchesAny(c.fs, 'n', tags) {
		if in || c.known[key] {
			c.Upserts = append(c.Upserts, &Obj{Type: 'n', ID: key.ID, Version: n.Version, Lon: n.Lon, Lat: n.Lat,
				Tags: tags, Timestamp: timestamp(n.Timestamp)})
		}
	} else if c.known[key] {
		c.Deletes = append(c.Deletes, Deletion{'n', key.ID, n.Version}) // no longer matches
	}
}

func (c *Collector) way(w *osm.Way, deleted bool) {
	key := Key{'w', int64(w.ID)}
	if deleted {
		if c.known[key] {
			c.Deletes = append(c.Deletes, Deletion{'w', key.ID, w.Version})
		}
		return
	}
	if filters.MatchesAny(c.fs, 'w', tagMap(w.Tags)) {
		// The location check happens after the whole diff is read (nodes first).
		refs := make([]Key, len(w.Nodes))
		for i, n := range w.Nodes {
			refs[i] = Key{'n', int64(n.ID)}
		}
		c.ways = append(c.ways, candidate{key.ID, int64(w.Version), refs})
	} else if c.known[key] {
		c.Deletes = append(c.Deletes, Deletion{'w', key.ID, w.Version})
	}
}

func (c *Collector) relation(r *osm.Relation, deleted bool) {
	key := Key{'r', int64(r.ID)}
	if deleted {
		if c.known[key] {
			c.Deletes = append(c.Deletes, Deletion{'r', key.ID, r.Version})
		}
		return
	}
	if filters.MatchesAny(c.fs, 'r', tagMap(r.Tags)) {
		var refs []Key
		for _, m := range r.Members {
			switch m.Type {
			case osm.TypeNode:
				refs = append(refs, Key{'n', m.Ref})
			case osm.TypeWay:
				refs = append(refs, Key{'w', m.Ref})
			case osm.TypeRelation:
				refs = append(refs, Key{'r', m.Ref})
			}
		}
		c.rels = append(c.rels, candidate{key.ID, int64(r.Version), refs})
	} else if c.known[key] {
		c.Deletes = append(c.Deletes, Deletion{'r', key.ID, r.Version})
	}
}

func (c *Collector) finish() {
	fetchWays := map[int64]bool{}
	for _, w := range c.ways {
		if c.known[Key{'w', w.id}] || slices.ContainsFunc(w.refs, func(k Key) bool { return c.RegionNodes[k.ID] }) {
			c.Fetch[Key{'w', w.id}] = int(w.ver)
			fetchWays[w.id] = true
		}
	}
	for _, r := range c.rels {
		if c.known[Key{'r', r.id}] || slices.ContainsFunc(r.refs, func(k Key) bool {
			return (k.Type == 'w' && fetchWays[k.ID]) || (k.Type == 'n' && c.RegionNodes[k.ID])
		}) {
			c.Fetch[Key{'r', r.id}] = int(r.ver)
		}
	}
}

type apiElement struct {
	Type      string            `json:"type"`
	ID        int64             `json:"id"`
	Visible   *bool             `json:"visible"` // false: deleted (multi-fetch only)
	Version   int               `json:"version"`
	Timestamp string            `json:"timestamp"`
	Lat       *float64          `json:"lat"`
	Lon       *float64          `json:"lon"`
	Tags      map[string]string `json:"tags"`
	Nodes     []int64           `json:"nodes"`
	Members   []struct {
		Type string `json:"type"`
		Ref  int64  `json:"ref"`
		Role string `json:"role"`
	} `json:"members"`
}

// FetchFull fetches a way or relation with its geometry from the OSM API.
// gone is true if it was deleted or no longer matches; obj is nil without geometry.
func FetchFull(ctx context.Context, cl *netx.Client, cfg *config.Config, fs []filters.Filter, extra Extra, k Key) (obj *Obj, gone bool, err error) {
	name := map[byte]string{'w': "way", 'r': "relation"}[k.Type]
	b, err := cl.Bytes(ctx, fmt.Sprintf("%s/%s/%d/full.json", cfg.OSMAPIURL, name, k.ID), time.Minute)
	if netx.IsStatus(err, http.StatusNotFound, http.StatusGone) {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	var doc struct {
		Elements []apiElement `json:"elements"`
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, false, fmt.Errorf("%s %d: %w", name, k.ID, err)
	}
	nodes := map[int64]Point{}
	ways := map[int64]*apiElement{}
	var me *apiElement
	for i := range doc.Elements {
		e := &doc.Elements[i]
		switch {
		case e.Type == "node" && e.Lon != nil && e.Lat != nil:
			nodes[e.ID] = Point{*e.Lon, *e.Lat}
		case e.Type == "way":
			ways[e.ID] = e
		}
		if e.Type == name && e.ID == k.ID {
			me = e
		}
	}
	if me == nil {
		return nil, false, fmt.Errorf("%s %d not in the API answer", name, k.ID)
	}
	if me.Tags == nil {
		me.Tags = map[string]string{}
	}
	if !filters.MatchesAny(fs, k.Type, me.Tags) {
		return nil, true, nil
	}
	o := &Obj{Type: k.Type, ID: k.ID, Version: me.Version, Tags: me.Tags}
	if t, err := time.Parse(time.RFC3339, me.Timestamp); err == nil {
		o.Timestamp = timestamp(t)
	}
	var c Point
	var ok bool
	if k.Type == 'w' {
		for _, n := range me.Nodes {
			if p, found := nodes[n]; found {
				o.Coords = append(o.Coords, p)
			}
		}
		o.Nodes = me.Nodes
		c, ok = mean(o.Coords)
	} else {
		area := isArea(extra.Areas, me.Tags)
		if extra.wantsMembers(me.Tags) {
			o.Refs = make([]Ref, len(me.Members))
			member := map[Key]bool{}
			for i, m := range me.Members {
				o.Refs[i] = Ref{typeLetter[osm.Type(m.Type)], m.Ref, m.Role}
				member[Key{o.Refs[i].Type, m.Ref}] = true
			}
			for i := range doc.Elements {
				if e := &doc.Elements[i]; e.Type != "relation" && member[Key{typeLetter[osm.Type(e.Type)], e.ID}] {
					if p := e.part(nodes); p != nil {
						o.Parts = append(o.Parts, p)
					}
				}
			}
		}
		var pts []Point
		for _, m := range me.Members {
			if m.Type == "node" {
				if p, found := nodes[m.Ref]; found {
					pts = append(pts, p)
				}
			} else if w := ways[m.Ref]; m.Type == "way" && w != nil {
				var wc []Point
				for _, n := range w.Nodes {
					if p, found := nodes[n]; found {
						wc = append(wc, p)
					}
				}
				if p, found := mean(wc); found {
					pts = append(pts, p)
				}
				if area && boundaryRole(m.Role) {
					o.Members = append(o.Members, m.Ref)
					o.Lines = append(o.Lines, wc)
				}
			}
		}
		c, ok = mean(pts)
	}
	if !ok {
		if o.Refs != nil {
			return o, false, nil // a route master: the caller places it among its routes
		}
		return nil, false, nil
	}
	o.Lon, o.Lat = c[0], c[1]
	return o, false, nil
}

// Periods of the replication granularities.
var Periods = map[string]time.Duration{"minute": time.Minute, "hour": time.Hour, "day": 24 * time.Hour}

// PickGranularity: day or hour diffs to catch up after long outages.
func PickGranularity(lag time.Duration) string {
	switch {
	case lag > 48*time.Hour:
		return "day"
	case lag > 6*time.Hour:
		return "hour"
	}
	return "minute"
}

// ReplicateResult summarizes one batch of diffs.
type ReplicateResult struct {
	Granularity string  `json:"granularity"`
	Applied     int64   `json:"applied"`
	Changed     int     `json:"changed"`
	LagS        float64 `json:"lag_s"`
	CaughtUp    bool    `json:"caught_up"`
}

// ReplicateOnce applies one batch of diffs.
func ReplicateOnce(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool) (*ReplicateResult, error) {
	state, err := db.GetReplication(ctx, pool)
	if err != nil {
		return nil, err
	}
	if state == nil {
		return nil, fmt.Errorf("nothing imported yet")
	}
	all, err := subs.List(ctx, pool)
	if err != nil {
		return nil, err
	}
	fs, extra := subs.AllFilters(all), ExtraOf(all)
	ts, err := db.ParseISO(state.Timestamp)
	if err != nil {
		return nil, fmt.Errorf("replication timestamp: %w", err)
	}
	now := time.Now().UTC()
	lag := now.Sub(ts)
	gran := PickGranularity(lag)
	cl := netx.New(cfg.UserAgent)
	url := cfg.OSMMinuteURL
	if gran != "minute" {
		url = cfg.OSMReplicationBase + "/" + gran + "/"
	}
	server := NewServer(cl, url, Periods[gran])

	var start int64
	if state.Granularity != nil && *state.Granularity == gran && state.Sequence != nil {
		start = *state.Sequence + 1
	} else {
		// Switching granularity: step back one period so nothing is skipped.
		start, err = server.TimestampToSequence(ctx, ts.Add(-Periods[gran]))
		if err != nil && gran == "minute" {
			// The mirror uses the planet's sequence numbers.
			slog.Warn("regional mirror cannot map the timestamp, asking the planet", "error", err)
			planet := NewServer(cl, cfg.OSMReplicationBase+"/minute/", time.Minute)
			start, err = planet.TimestampToSequence(ctx, ts.Add(-time.Minute))
		}
		if err != nil {
			return nil, fmt.Errorf("cannot map %s to a %s sequence: %w", db.ISO(ts), gran, err)
		}
		slog.Info("replication: switching granularity", "granularity", gran, "sequence", start, "lag", lag.Round(time.Second))
	}

	latest, err := server.State(ctx, -1)
	if err != nil {
		slog.Warn("replication state unavailable", "url", url, "error", err)
		latest = nil
	}
	source := "planet"
	if gran == "minute" {
		source = "region"
	}
	if gran == "minute" && cfg.OSMMirrorMaxLagMin > 0 {
		// The regional mirror publishes in bursts and can fall behind the
		// planet. Its sequence numbers are the planet's, so while it lags we
		// continue from the planet minutely diffs and switch back later.
		if latest == nil || now.Sub(latest.Time) > time.Duration(cfg.OSMMirrorMaxLagMin)*time.Minute {
			planet := NewServer(cl, cfg.OSMReplicationBase+"/minute/", time.Minute)
			planetLatest, err := planet.State(ctx, -1)
			if err == nil && planetLatest != nil && (latest == nil || planetLatest.Seq > latest.Seq) {
				if state.Source != "planet" {
					behind := "unreachable"
					if latest != nil {
						behind = now.Sub(latest.Time).Round(time.Second).String() + " behind"
					}
					slog.Info("regional mirror lags, using planet minutely diffs", "mirror", behind)
				}
				server, latest, source = planet, planetLatest, "planet"
			}
		}
	}
	if latest == nil {
		return nil, fmt.Errorf("replication server unreachable")
	}
	if start > latest.Seq {
		return &ReplicateResult{Granularity: gran, LagS: lag.Seconds(), CaughtUp: true}, nil
	}

	var col *Collector
	var end int64
	for to := latest.Seq; ; {
		merged := Merged{}
		end, err = server.ApplyDiffs(ctx, start, to, int64(cfg.OSMMaxBatchMB)<<20, fs, merged)
		if err != nil {
			return nil, err
		}
		if end < 0 {
			return nil, fmt.Errorf("no diffs applied from sequence %d", start)
		}
		if col, err = collect(ctx, pool, cfg, fs, extra, merged); err != nil {
			return nil, err
		}
		fetch := len(col.Fetch) + len(col.PartWays) + len(col.PartNodes)
		if fetch <= cfg.OSMAPIMaxFetch {
			break
		}
		if end <= start {
			return nil, fmt.Errorf("%d ways/relations to fetch from the OSM API for one diff (limit OSM_API_MAX_FETCH=%d): a subscription is too broad",
				fetch, cfg.OSMAPIMaxFetch)
		}
		// Too much for one batch: take fewer diffs, the rest follows in the next ones.
		to = start + (end-start)/2
		slog.Info("replication: smaller batch", "to_fetch", fetch, "from", start, "to", to)
	}
	upserts, deletes := col.Upserts, col.Deletes
	fetched, gone, err := FetchObjects(ctx, cl, cfg, fs, extra, col.Fetch)
	if err != nil {
		return nil, err
	}
	if fetched, err = placeParents(ctx, pool, fetched); err != nil {
		return nil, err
	}
	parts, partsGone, err := FetchParts(ctx, cl, cfg, col.PartWays, col.PartNodes)
	if err != nil {
		return nil, err
	}
	for _, o := range fetched {
		parts = append(parts, o.Parts...)
	}
	upserts = append(upserts, fetched...)
	deletes = append(deletes, gone...)

	newTS := ts
	if info, err := server.State(ctx, end); err == nil && info != nil {
		newTS = info.Time
	}
	caughtUp := end >= latest.Seq
	var changed int
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if changed, err = WriteObjects(ctx, tx, cfg, upserts, deletes, nil); err != nil {
			return err
		}
		n, err := WriteParts(ctx, tx, parts, partsGone, false)
		if err != nil {
			return err
		}
		if changed == 0 {
			changed = n
		}
		next := *state
		next.Timestamp, next.Granularity, next.Sequence, next.Source = db.ISO(newTS), &gran, &end, source
		if err := db.SetState(ctx, tx, "replication", next); err != nil {
			return err
		}
		if caughtUp {
			return subs.MarkCaughtUp(ctx, tx)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slog.Info("replication batch", "granularity", gran, "source", source, "from", start, "to", end,
		"upserts", len(upserts), "deletes", len(deletes), "changed", changed, "data_up_to", db.ISO(newTS))
	return &ReplicateResult{Granularity: gran, Applied: end - start + 1, Changed: changed,
		LagS: now.Sub(newTS).Seconds(), CaughtUp: caughtUp}, nil
}

// collect finds the relevant changes of a merged diff. Only the objects of the
// diff are looked up in the database, however many are tracked.
func collect(ctx context.Context, pool *pgxpool.Pool, cfg *config.Config, fs []filters.Filter, extra Extra, merged Merged) (*Collector, error) {
	known, err := loadKnown(ctx, pool, merged)
	if err != nil {
		return nil, err
	}
	col := NewCollector(fs, known, cfg.InBBox)
	col.Apply(merged)
	// Ways whose nodes moved: refresh their geometry too.
	changed := make([]int64, 0, len(col.RegionNodes))
	for id := range col.RegionNodes {
		changed = append(changed, id)
	}
	slices.Sort(changed)
	for ids := range slices.Chunk(changed, lookupChunk) {
		// One index lookup per node (OFFSET 0 keeps it that way): a single
		// `nodes && <thousands of ids>` takes a thousand times longer.
		rows, err := pool.Query(ctx, `SELECT DISTINCT w.osm_id, w.version FROM unnest($1::bigint[]) AS n,
			LATERAL (SELECT osm_id, version FROM osmu.object WHERE osm_type = 'w' AND nodes && ARRAY[n] OFFSET 0) w`, ids)
		if err != nil {
			return nil, err
		}
		var id int64
		var ver int
		if _, err := pgx.ForEachRow(rows, []any{&id, &ver}, func() error {
			if _, ok := col.Fetch[Key{'w', id}]; !ok {
				col.Fetch[Key{'w', id}] = ver
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	if len(extra.Members) > 0 {
		if err := collectParts(ctx, pool, col, merged, changed); err != nil {
			return nil, err
		}
	}
	if len(extra.Areas) == 0 {
		return col, nil
	}
	// Area relations whose member ways changed (split, rerouted, deleted):
	// refresh their polygon, although the relation itself has no new version.
	var ways []int64
	for _, e := range merged {
		if e.Way != nil {
			ways = append(ways, int64(e.Way.ID))
		}
	}
	slices.Sort(ways)
	for ids := range slices.Chunk(ways, lookupChunk) {
		rows, err := pool.Query(ctx, `SELECT DISTINCT r.osm_id, r.version FROM unnest($1::bigint[]) AS n,
			LATERAL (SELECT osm_id, version FROM osmu.object WHERE members && ARRAY[n] OFFSET 0) r`, ids)
		if err != nil {
			return nil, err
		}
		var id int64
		var ver int
		if _, err := pgx.ForEachRow(rows, []any{&id, &ver}, func() error {
			if _, ok := col.Fetch[Key{'r', id}]; !ok {
				col.Fetch[Key{'r', id}] = ver
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return col, nil
}

// lookupChunk is how many ids are looked up in the database per query.
const lookupChunk = 5000

// loadKnown returns which objects of the diff are tracked.
func loadKnown(ctx context.Context, pool *pgxpool.Pool, merged Merged) (map[Key]bool, error) {
	byType := map[byte][]int64{}
	for _, e := range merged {
		t, id, _ := e.key()
		byType[t] = append(byType[t], id)
	}
	known := map[Key]bool{}
	for t, all := range byType {
		slices.Sort(all)
		for ids := range slices.Chunk(all, lookupChunk) {
			rows, err := pool.Query(ctx, "SELECT osm_id FROM osmu.object WHERE osm_type = $1 AND osm_id = ANY($2::bigint[])", string(t), ids)
			if err != nil {
				return nil, err
			}
			var id int64
			if _, err := pgx.ForEachRow(rows, []any{&id}, func() error {
				known[Key{t, id}] = true
				return nil
			}); err != nil {
				return nil, err
			}
		}
	}
	return known, nil
}
