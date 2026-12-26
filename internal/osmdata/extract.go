package osmdata

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulmach/osm"
	"github.com/paulmach/osm/osmpbf"
	"github.com/paulmach/osm/osmxml"

	"github.com/giopera/osm-updater/internal/config"
	"github.com/giopera/osm-updater/internal/db"
	"github.com/giopera/osm-updater/internal/filters"
	"github.com/giopera/osm-updater/internal/netx"
	"github.com/giopera/osm-updater/internal/subs"
)

// scanner is what osmpbf and osmxml scanners offer.
type scanner interface {
	Scan() bool
	Object() osm.Object
	Err() error
	Close() error
}

// pass selects what one read of the file decodes.
type pass struct {
	nodes, ways, relations bool
	node                   func(*osm.Node) bool
	way                    func(*osm.Way) bool
	relation               func(*osm.Relation) bool
}

// opener reads a file once with the given pass.
type opener func(ctx context.Context, p pass) (scanner, io.Closer, error)

// pbfOpener reads a PBF file, skipping the types a pass does not need at the
// protobuf level.
func pbfOpener(path string) opener {
	return func(ctx context.Context, p pass) (scanner, io.Closer, error) {
		f, err := os.Open(path)
		if err != nil {
			return nil, nil, err
		}
		s := osmpbf.New(ctx, f, runtime.GOMAXPROCS(0))
		s.SkipNodes, s.SkipWays, s.SkipRelations = !p.nodes, !p.ways, !p.relations
		s.FilterNode, s.FilterWay, s.FilterRelation = p.node, p.way, p.relation
		return s, f, nil
	}
}

// xmlOpener reads an .osm XML file (tests, small files).
func xmlOpener(path string) opener {
	return func(ctx context.Context, p pass) (scanner, io.Closer, error) {
		f, err := os.Open(path)
		if err != nil {
			return nil, nil, err
		}
		return &filtered{scanner: osmxml.New(ctx, f), p: p}, f, nil
	}
}

type filtered struct {
	scanner
	p pass
}

func (f *filtered) Scan() bool {
	for f.scanner.Scan() {
		switch o := f.scanner.Object().(type) {
		case *osm.Node:
			if f.p.nodes && (f.p.node == nil || f.p.node(o)) {
				return true
			}
		case *osm.Way:
			if f.p.ways && (f.p.way == nil || f.p.way(o)) {
				return true
			}
		case *osm.Relation:
			if f.p.relations && (f.p.relation == nil || f.p.relation(o)) {
				return true
			}
		}
	}
	return false
}

func run(ctx context.Context, open opener, p pass, each func(osm.Object)) error {
	s, f, err := open(ctx, p)
	if err != nil {
		return err
	}
	defer f.Close()
	defer s.Close()
	for s.Scan() {
		each(s.Object())
	}
	return s.Err()
}

// ReadExtract reads the objects matching the filters, with their geometry.
//
// Three reads of the file, relations, then ways, then nodes, each one
// collecting what the next needs: the member ways of matching relations, the
// nodes of the ways. Only those are kept in memory. Relations also get what
// extra asks for: the ways of their boundary, their members. parts are the
// member ways and nodes of the latter.
func ReadExtract(ctx context.Context, open opener, fs []filters.Filter, extra Extra) (objs, parts []*Obj, err error) {
	type rel struct {
		obj     *Obj
		members osm.Members
	}
	var rels []rel
	memberWays := map[int64]bool{}
	neededNodes := map[int64]bool{}
	isPart := map[Key]bool{} // the members of the relations whose members are wanted

	keys := map[string]bool{}
	for _, f := range fs {
		keys[f.Key] = true
	}
	// match avoids building a tag map for the many objects without a wanted key.
	match := func(t byte, tags osm.Tags) bool {
		for _, tag := range tags {
			if keys[tag.Key] {
				return filters.MatchesAny(fs, t, tagMap(tags))
			}
		}
		return false
	}
	matchRel := func(r *osm.Relation) bool { return match('r', r.Tags) }
	if err := run(ctx, open, pass{relations: true, relation: matchRel}, func(o osm.Object) {
		r := o.(*osm.Relation)
		obj := &Obj{Type: 'r', ID: int64(r.ID), Version: r.Version, Tags: tagMap(r.Tags), Timestamp: timestamp(r.Timestamp)}
		rels = append(rels, rel{obj, r.Members})
		if extra.wantsMembers(obj.Tags) {
			obj.Refs = make([]Ref, len(r.Members))
			for i, m := range r.Members {
				obj.Refs[i] = Ref{typeLetter[m.Type], m.Ref, m.Role}
				isPart[Key{typeLetter[m.Type], m.Ref}] = true
			}
		}
		for _, m := range r.Members {
			switch m.Type {
			case osm.TypeWay:
				memberWays[m.Ref] = true
			case osm.TypeNode:
				neededNodes[m.Ref] = true
			}
		}
	}); err != nil {
		return nil, nil, fmt.Errorf("reading relations: %w", err)
	}

	var ways []*Obj
	otherWays := map[int64][]int64{} // member ways of relations that do not match themselves
	matchWay := func(w *osm.Way) bool {
		return memberWays[int64(w.ID)] || match('w', w.Tags)
	}
	if err := run(ctx, open, pass{ways: true, way: matchWay}, func(o osm.Object) {
		w := o.(*osm.Way)
		ids := make([]int64, len(w.Nodes))
		for i, n := range w.Nodes {
			ids[i] = int64(n.ID)
			neededNodes[ids[i]] = true
		}
		if match('w', w.Tags) {
			ways = append(ways, &Obj{Type: 'w', ID: int64(w.ID), Version: w.Version, Tags: tagMap(w.Tags),
				Nodes: ids, Timestamp: timestamp(w.Timestamp)})
		} else {
			otherWays[int64(w.ID)] = ids
		}
		if isPart[Key{'w', int64(w.ID)}] {
			parts = append(parts, &Obj{Type: 'w', ID: int64(w.ID), Version: w.Version, Tags: tagMap(w.Tags), Nodes: ids})
		}
	}); err != nil {
		return nil, nil, fmt.Errorf("reading ways: %w", err)
	}

	var out []*Obj
	loc := map[int64]Point{}
	matchNode := func(n *osm.Node) bool {
		return neededNodes[int64(n.ID)] || match('n', n.Tags)
	}
	if err := run(ctx, open, pass{nodes: true, node: matchNode}, func(o osm.Object) {
		n := o.(*osm.Node)
		p := Point{n.Lon, n.Lat}
		if neededNodes[int64(n.ID)] {
			loc[int64(n.ID)] = p
		}
		if isPart[Key{'n', int64(n.ID)}] {
			parts = append(parts, &Obj{Type: 'n', ID: int64(n.ID), Version: n.Version, Lon: p[0], Lat: p[1], Tags: tagMap(n.Tags)})
		}
		if match('n', n.Tags) {
			out = append(out, &Obj{Type: 'n', ID: int64(n.ID), Version: n.Version, Lon: p[0], Lat: p[1],
				Tags: tagMap(n.Tags), Timestamp: timestamp(n.Timestamp)})
		}
	}); err != nil {
		return nil, nil, fmt.Errorf("reading nodes: %w", err)
	}

	coords := func(ids []int64) []Point {
		var c []Point
		for _, id := range ids {
			if p, ok := loc[id]; ok {
				c = append(c, p)
			}
		}
		return c
	}
	for _, p := range parts {
		if p.Type == 'w' {
			p.Coords = coords(p.Nodes)
		}
	}
	wayPts := map[int64]Point{}
	wayNodes := otherWays // plus the ways that match themselves
	for _, w := range ways {
		wayNodes[w.ID] = w.Nodes
		w.Coords = coords(w.Nodes)
		c, ok := mean(w.Coords)
		if !ok {
			continue
		}
		w.Lon, w.Lat = c[0], c[1]
		wayPts[w.ID] = c
		out = append(out, w)
	}
	for id, ids := range wayNodes {
		if _, done := wayPts[id]; done {
			continue
		}
		if c, ok := mean(coords(ids)); ok {
			wayPts[id] = c
		}
	}
	relPts := map[int64]Point{}
	var parents []rel // no node or way of their own: route masters
	for _, r := range rels {
		area := isArea(extra.Areas, r.obj.Tags)
		var pts []Point
		for _, m := range r.members {
			switch m.Type {
			case osm.TypeWay:
				if p, ok := wayPts[m.Ref]; ok {
					pts = append(pts, p)
				}
				if ids, ok := wayNodes[m.Ref]; ok && area && boundaryRole(m.Role) {
					r.obj.Members = append(r.obj.Members, m.Ref)
					r.obj.Lines = append(r.obj.Lines, coords(ids))
				}
			case osm.TypeNode:
				if p, ok := loc[m.Ref]; ok {
					pts = append(pts, p)
				}
			}
		}
		if c, ok := mean(pts); ok {
			r.obj.Lon, r.obj.Lat = c[0], c[1]
			relPts[r.obj.ID] = c
			out = append(out, r.obj)
		} else if r.obj.Refs != nil {
			parents = append(parents, r)
		}
	}
	for _, r := range parents {
		if r.obj.placeAmong(relPts) {
			out = append(out, r.obj)
		}
	}
	return out, parts, nil
}

// extractTimestamp is the time of the data in the extract.
func extractTimestamp(ctx context.Context, cfg *config.Config, http *netx.Client, pbf string) time.Time {
	if ts, ok := headerTimestamp(ctx, pbf); ok {
		return ts
	}
	// openstreetmap.fr publishes the extract position next to the file.
	if ts, err := remoteExtractTime(ctx, cfg, http); err == nil {
		return ts
	} else {
		slog.Warn("no extract state file", "error", err)
	}
	ts := time.Now().UTC().Add(-24 * time.Hour)
	if st, err := os.Stat(pbf); err == nil {
		ts = st.ModTime().UTC().Add(-24 * time.Hour)
	}
	slog.Warn("extract has no replication timestamp, assuming one", "timestamp", db.ISO(ts))
	return ts
}

// headerTimestamp reads the replication timestamp from the PBF header.
func headerTimestamp(ctx context.Context, pbf string) (time.Time, bool) {
	f, err := os.Open(pbf)
	if err != nil {
		return time.Time{}, false
	}
	defer f.Close()
	s := osmpbf.New(ctx, f, 1)
	defer s.Close()
	h, err := s.Header()
	if err != nil || h == nil || h.ReplicationTimestamp.IsZero() || h.ReplicationTimestamp.Year() <= 1970 {
		return time.Time{}, false
	}
	return h.ReplicationTimestamp.UTC(), true
}

// remoteExtractTime reads the data time of the published extract from its .state.txt.
func remoteExtractTime(ctx context.Context, cfg *config.Config, http *netx.Client) (time.Time, error) {
	url := strings.TrimSuffix(cfg.OSMExtractURL, ".osm.pbf") + ".state.txt"
	b, err := http.Bytes(ctx, url, time.Minute)
	if err != nil {
		return time.Time{}, err
	}
	st, err := parseState(string(b))
	if err != nil {
		return time.Time{}, err
	}
	return st.Time, nil
}

// extractOutdated reports whether the published extract is more than a day
// newer than the one on disk. The file's modification time is when it was
// downloaded, not how old its data is: an extract downloaded a few days ago
// may hold data from weeks earlier.
func extractOutdated(ctx context.Context, cfg *config.Config, http *netx.Client, pbf string) bool {
	local, ok := headerTimestamp(ctx, pbf)
	if !ok {
		return false
	}
	remote, err := remoteExtractTime(ctx, cfg, http)
	if err != nil {
		return false
	}
	if remote.Sub(local) > 24*time.Hour {
		slog.Info("a newer extract is published", "on_disk", db.ISO(local), "published", db.ISO(remote))
		return true
	}
	return false
}

// getExtract returns the extract on disk (downloaded again when fresh, older
// than a week, or behind the published one by more than a day).
func getExtract(ctx context.Context, cfg *config.Config, http *netx.Client, fresh bool) (string, time.Time, error) {
	extractMu.Lock()
	defer extractMu.Unlock()
	dir := filepath.Join(cfg.DataDir, "osm")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", time.Time{}, err
	}
	pbf := filepath.Join(dir, "extract.osm.pbf")
	if st, err := os.Stat(pbf); err == nil && (fresh || time.Since(st.ModTime()) > 7*24*time.Hour) {
		os.Remove(pbf)
	}
	// A backfill reuses the extract on disk, and replication moves back to
	// its time for every subscription: download the published one when it
	// is newer, so the rewind stays short. The download replaces the file
	// only once complete.
	_, err := os.Stat(pbf)
	if err != nil || extractOutdated(ctx, cfg, http, pbf) {
		md5 := ""
		if b, err := http.Bytes(ctx, cfg.OSMExtractURL+".md5", time.Minute); err == nil && len(strings.Fields(string(b))) > 0 {
			md5 = strings.Fields(string(b))[0]
		} else {
			slog.Warn("no checksum for extract", "error", err) // the checksum is optional
		}
		slog.Info("downloading extract", "url", cfg.OSMExtractURL)
		if err := http.Download(ctx, cfg.OSMExtractURL, pbf, md5); err != nil {
			return "", time.Time{}, err
		}
	}
	return pbf, extractTimestamp(ctx, cfg, http, pbf), nil
}

// extractMu: one download of the extract at a time (imports and EnsureExtract).
var extractMu sync.Mutex

// EnsureExtract keeps the extract on disk for POST /v1/nearby when
// KEEP_EXTRACT is on: it downloads it when missing (a database imported
// before the extract was kept, or by a version that removed it) and again
// when older than a week. The new file replaces the old one only once
// complete, so lookups keep working meanwhile. It returns true if it downloaded.
func EnsureExtract(ctx context.Context, cfg *config.Config) (bool, error) {
	if !cfg.KeepExtract {
		return false, nil
	}
	extractMu.Lock()
	defer extractMu.Unlock()
	pbf := ExtractPath(cfg)
	if st, err := os.Stat(pbf); err == nil && time.Since(st.ModTime()) <= 7*24*time.Hour {
		return false, nil
	}
	http := netx.New(cfg.UserAgent)
	md5 := ""
	if b, err := http.Bytes(ctx, cfg.OSMExtractURL+".md5", time.Minute); err == nil && len(strings.Fields(string(b))) > 0 {
		md5 = strings.Fields(string(b))[0]
	}
	slog.Info("downloading extract for nearby lookups", "url", cfg.OSMExtractURL)
	if err := http.Download(ctx, cfg.OSMExtractURL, pbf, md5); err != nil {
		return false, err
	}
	return true, nil
}

// ImportResult summarizes an import.
type ImportResult struct {
	Imported         int    `json:"imported"`
	Changed          int    `json:"changed"`
	ExtractTimestamp string `json:"extract_timestamp,omitempty"`
}

// ImportExtract imports objects from the extract.
//
// full (first start, periodic resync): every subscription, and objects missing
// from the extract are removed. Otherwise only the subscriptions waiting for
// their data (status backfill). Either way the replication position moves
// back to the extract time if it was ahead, so the imported objects are
// brought up to date by the diffs (replaying is harmless).
func ImportExtract(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool, full bool) (*ImportResult, error) {
	all, err := subs.List(ctx, pool)
	if err != nil {
		return nil, err
	}
	var targets []*subs.Subscription
	for _, s := range all {
		if full || s.Status == "backfill" {
			targets = append(targets, s)
		}
	}
	if len(targets) == 0 {
		return &ImportResult{}, nil
	}
	fs := subs.AllFilters(targets)
	http := netx.New(cfg.UserAgent)
	pbf, ts, err := getExtract(ctx, cfg, http, full)
	if err != nil {
		return nil, err
	}

	var region map[string]any
	if ok, err := db.GetState(ctx, pool, "region", &region); err != nil {
		return nil, err
	} else if !ok {
		if err := loadPolyRegion(ctx, cfg, pool, http); err != nil {
			slog.Warn("region polygon unavailable, using the bbox", "bbox", cfg.RegionBBox, "error", err)
		}
	}

	objs, parts, err := ReadExtract(ctx, pbfOpener(pbf), fs, ExtraOf(all))
	if err != nil {
		return nil, err
	}
	names := make([]string, len(targets))
	for i, s := range targets {
		names[i] = s.Name
	}
	slog.Info("extract read", "data_up_to", db.ISO(ts), "objects", len(objs), "members", len(parts), "subscriptions", strings.Join(names, ", "))

	var changed int
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(4244)"); err != nil { // no subscription changes meanwhile
			return err
		}
		var keep *time.Time
		if full {
			keep = &ts
		}
		if changed, err = WriteObjects(ctx, tx, cfg, objs, nil, keep); err != nil {
			return err
		}
		if _, err := WriteParts(ctx, tx, parts, nil, full); err != nil {
			return err
		}
		rep, err := db.GetReplication(ctx, tx)
		if err != nil {
			return err
		}
		if rep == nil {
			rep = &db.Replication{}
		}
		if prev, err := db.ParseISO(rep.Timestamp); err != nil || prev.After(ts) {
			rep.Timestamp, rep.Granularity, rep.Sequence = db.ISO(ts), nil, nil
		}
		if full {
			rep.ImportedAt = db.ISO(time.Now())
			rep.ImportSource = cfg.OSMExtractURL
		}
		if err := db.SetState(ctx, tx, "replication", rep); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "UPDATE osmu.subscription SET status = 'catching_up' WHERE name = ANY($1) AND status = 'backfill'",
			names)
		return err
	})
	if err != nil {
		return nil, err
	}
	if !cfg.KeepExtract {
		os.Remove(pbf)
	}
	return &ImportResult{Imported: len(objs), Changed: changed, ExtractTimestamp: db.ISO(ts)}, nil
}
