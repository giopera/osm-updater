package osmdata

import (
	"compress/gzip"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/paulmach/osm"

	"github.com/giopera/osm-updater/internal/filters"
	"github.com/giopera/osm-updater/internal/netx"
)

// State is a replication state: a sequence number and the time of its data.
type State struct {
	Seq  int64
	Time time.Time
}

func parseState(text string) (*State, error) {
	var st State
	var haveSeq, haveTime bool
	for _, line := range strings.Split(text, "\n") {
		k, v, ok := strings.Cut(strings.TrimSpace(line), "=")
		if !ok {
			continue
		}
		v = strings.ReplaceAll(v, `\`, "")
		switch k {
		case "sequenceNumber":
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("state: bad sequence %q", v)
			}
			st.Seq, haveSeq = n, true
		case "timestamp":
			t, err := time.Parse(time.RFC3339, v)
			if err != nil {
				return nil, fmt.Errorf("state: bad timestamp %q", v)
			}
			st.Time, haveTime = t.UTC(), true
		}
	}
	if !haveTime {
		return nil, fmt.Errorf("state: no timestamp")
	}
	if !haveSeq {
		st.Seq = -1
	}
	return &st, nil
}

// Server is an OSM replication directory (minute, hour or day diffs).
type Server struct {
	URL    string // ends with /
	Period time.Duration
	http   *netx.Client
}

func NewServer(http *netx.Client, url string, period time.Duration) *Server {
	if !strings.HasSuffix(url, "/") {
		url += "/"
	}
	return &Server{URL: url, Period: period, http: http}
}

func seqPath(seq int64) string {
	s := fmt.Sprintf("%09d", seq)
	return s[0:3] + "/" + s[3:6] + "/" + s[6:9]
}

// State returns a state, the latest one for seq < 0. A missing state is (nil, nil).
func (s *Server) State(ctx context.Context, seq int64) (*State, error) {
	url := s.URL + "state.txt"
	if seq >= 0 {
		url = s.URL + seqPath(seq) + ".state.txt"
	}
	b, err := s.http.Bytes(ctx, url, time.Minute) // never hang on a stalled mirror
	if netx.IsStatus(err, http.StatusNotFound, http.StatusGone) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	st, err := parseState(string(b))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", url, err)
	}
	if seq >= 0 {
		st.Seq = seq
	}
	return st, nil
}

// TimestampToSequence returns the last sequence whose data is not newer than ts.
func (s *Server) TimestampToSequence(ctx context.Context, ts time.Time) (int64, error) {
	upper, err := s.State(ctx, -1)
	if err != nil {
		return 0, err
	}
	if upper == nil {
		return 0, fmt.Errorf("%s: no state", s.URL)
	}
	if !ts.Before(upper.Time) {
		return upper.Seq, nil
	}
	// Step back until a state is not newer than ts, then bisect.
	step := int64(upper.Time.Sub(ts)/s.Period) + 1
	var lower *State
	for {
		seq := max(upper.Seq-step, 0)
		st, err := s.State(ctx, seq)
		if err != nil {
			return 0, err
		}
		if st == nil {
			return 0, fmt.Errorf("%s: state %d is no longer available, cannot reach %s", s.URL, seq, ts.Format(time.RFC3339))
		}
		if !st.Time.After(ts) {
			lower = st
			break
		}
		if seq == 0 {
			return 0, fmt.Errorf("%s: no data as old as %s", s.URL, ts.Format(time.RFC3339))
		}
		upper, step = st, step*2
	}
	for upper.Seq-lower.Seq > 1 {
		mid := (lower.Seq + upper.Seq) / 2
		st, err := s.State(ctx, mid)
		if err != nil {
			return 0, err
		}
		if st == nil {
			return 0, fmt.Errorf("%s: state %d missing", s.URL, mid)
		}
		if st.Time.After(ts) {
			upper = st
		} else {
			lower = st
		}
	}
	return lower.Seq, nil
}

// Element is one object of a diff, with what happened to it.
type Element struct {
	Deleted  bool
	Node     *osm.Node
	Way      *osm.Way
	Relation *osm.Relation
}

func (e *Element) key() (byte, int64, int) {
	switch {
	case e.Node != nil:
		return 'n', int64(e.Node.ID), e.Node.Version
	case e.Way != nil:
		return 'w', int64(e.Way.ID), e.Way.Version
	default:
		return 'r', int64(e.Relation.ID), e.Relation.Version
	}
}

type elemKey struct {
	t  byte
	id int64
}

// Merged keeps the newest version of each object of several diffs.
type Merged map[elemKey]*Element

// Add puts an element in, unless a newer version is there already.
func (m Merged) Add(e *Element) {
	t, id, v := e.key()
	if old, ok := m[elemKey{t, id}]; ok {
		if _, _, ov := old.key(); ov > v {
			return
		}
	}
	m[elemKey{t, id}] = e
}

// ReadChange reads an osmChange document into m. Of the objects that match no
// filter only the id, version and position are kept: a planet diff has
// millions of them, and all that matters is whether they were tracked before.
func ReadChange(r io.Reader, fs []filters.Filter, m Merged) error {
	matches := func(t byte, tags osm.Tags) bool { return len(tags) > 0 && filters.MatchesAny(fs, t, tagMap(tags)) }
	dec := xml.NewDecoder(r)
	deleted := false
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		switch se.Name.Local {
		case "create", "modify":
			deleted = false
		case "delete":
			deleted = true
		case "node":
			var n osm.Node
			if err := dec.DecodeElement(&n, &se); err != nil {
				return err
			}
			if !matches('n', n.Tags) {
				n = osm.Node{ID: n.ID, Version: n.Version, Lat: n.Lat, Lon: n.Lon}
			}
			m.Add(&Element{Deleted: deleted, Node: &n})
		case "way":
			var w osm.Way
			if err := dec.DecodeElement(&w, &se); err != nil {
				return err
			}
			if !matches('w', w.Tags) {
				w = osm.Way{ID: w.ID, Version: w.Version}
			}
			m.Add(&Element{Deleted: deleted, Way: &w})
		case "relation":
			var rel osm.Relation
			if err := dec.DecodeElement(&rel, &se); err != nil {
				return err
			}
			if !matches('r', rel.Tags) {
				rel = osm.Relation{ID: rel.ID, Version: rel.Version}
			}
			m.Add(&Element{Deleted: deleted, Relation: &rel})
		}
	}
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// Diff downloads one diff into m. It returns its compressed size, and
// found=false if the diff does not exist (yet).
func (s *Server) Diff(ctx context.Context, seq int64, fs []filters.Filter, m Merged) (size int64, found bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	resp, err := s.http.Get(ctx, s.URL+seqPath(seq)+".osc.gz", nil)
	if netx.IsStatus(err, http.StatusNotFound, http.StatusGone) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	defer resp.Body.Close()
	cr := &countingReader{r: resp.Body}
	gz, err := gzip.NewReader(cr)
	if err != nil {
		return 0, false, fmt.Errorf("diff %d: %w", seq, err)
	}
	if err := ReadChange(gz, fs, m); err != nil {
		return 0, false, fmt.Errorf("diff %d: %w", seq, err)
	}
	return cr.n, true, nil
}

// ApplyDiffs downloads diffs from start on, until about maxBytes (compressed)
// or the latest one. It returns the last sequence read, or -1 if none was available.
func (s *Server) ApplyDiffs(ctx context.Context, start, latest, maxBytes int64, fs []filters.Filter, m Merged) (int64, error) {
	end := int64(-1)
	var total int64
	for seq := start; seq <= latest && total < maxBytes; seq++ {
		n, found, err := s.Diff(ctx, seq, fs, m)
		if err != nil && end >= 0 {
			// Apply what was read; the next batch retries this diff.
			slog.Warn("diff download failed, applying the batch so far", "sequence", seq, "error", err)
			break
		}
		if err != nil {
			return end, err
		}
		if !found {
			break
		}
		total += n
		end = seq
	}
	return end, nil
}
