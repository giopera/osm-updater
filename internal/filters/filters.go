// Package filters implements tag filters in the syntax of `osmium tags-filter`.
//
// A subscription lists one or more expressions; an object is kept if any of
// them matches. Supported forms (a subset of osmium's syntax):
//
//	amenity                       any object with the key
//	n/amenity=charging_station    nodes only (types: any of n, w, r; default nwr)
//	nwr/shop=bakery,pastry        one of several values
//	w/highway=*                   same as `w/highway`
//
// The same filters select objects from the extract, filter replication diffs
// and are turned into SQL for the feed views.
package filters

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

var re = regexp.MustCompile(`^(?:([nwr]{1,3})/)?([^=/,!*\s][^=/,!*]*?)(?:=([^=]+))?$`)

// Filter matches objects of some types that have a key, optionally with one of some values.
type Filter struct {
	Types  string // subset of "nwr", in that order
	Key    string
	Values []string // sorted and unique; nil means any value
}

// Parse parses one expression.
func Parse(expr string) (Filter, error) {
	m := re.FindStringSubmatch(strings.TrimSpace(expr))
	if m == nil {
		return Filter{}, fmt.Errorf("invalid filter %q: use [nwr/]key[=value[,value...]]", expr)
	}
	types := m[1]
	if types == "" {
		types = "nwr"
	}
	f := Filter{Key: strings.TrimSpace(m[2])}
	for _, t := range "nwr" {
		if strings.ContainsRune(types, t) {
			f.Types += string(t)
		}
	}
	if m[3] != "" && m[3] != "*" {
		for _, v := range strings.Split(m[3], ",") {
			if v = strings.TrimSpace(v); v != "" {
				f.Values = append(f.Values, v)
			}
		}
		if len(f.Values) == 0 {
			return Filter{}, fmt.Errorf("invalid filter %q: empty value list", expr)
		}
		slices.Sort(f.Values)
		f.Values = slices.Compact(f.Values)
	}
	return f, nil
}

// ParseAll parses a list of expressions; at least one is required.
func ParseAll(exprs []string) ([]Filter, error) {
	if len(exprs) == 0 {
		return nil, fmt.Errorf("at least one filter is required")
	}
	out := make([]Filter, 0, len(exprs))
	for _, e := range exprs {
		f, err := Parse(e)
		if err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, nil
}

// MustParseAll is ParseAll for expressions known to be valid (stored ones).
func MustParseAll(exprs []string) []Filter {
	fs, err := ParseAll(exprs)
	if err != nil {
		panic(err)
	}
	return fs
}

// Matches reports whether an object of this type ('n', 'w' or 'r') and tags matches.
func (f Filter) Matches(osmType byte, tags map[string]string) bool {
	if strings.IndexByte(f.Types, osmType) < 0 {
		return false
	}
	v, ok := tags[f.Key]
	if !ok {
		return false
	}
	if f.Values == nil {
		return true
	}
	_, found := slices.BinarySearch(f.Values, v)
	return found
}

func subset(a, b []string) bool {
	for _, x := range a {
		if !slices.Contains(b, x) {
			return false
		}
	}
	return true
}

// Covers reports whether every object matched by other is also matched by f.
func (f Filter) Covers(other Filter) bool {
	return f.Key == other.Key && subset(strings.Split(other.Types, ""), strings.Split(f.Types, "")) &&
		(f.Values == nil || (other.Values != nil && subset(other.Values, f.Values)))
}

// Canonical is the normalized expression, also valid for `osmium tags-filter`.
func (f Filter) Canonical() string {
	if f.Values == nil {
		return f.Types + "/" + f.Key
	}
	return f.Types + "/" + f.Key + "=" + strings.Join(f.Values, ",")
}

func (f Filter) String() string { return f.Canonical() }

// SQL is a condition on the columns osm_type and tags of osmu.object.
func (f Filter) SQL() string {
	var parts []string
	if len(f.Types) < 3 {
		parts = append(parts, "osm_type = ANY("+literalArray(strings.Split(f.Types, ""))+")")
	}
	if f.Values == nil {
		parts = append(parts, "tags ? "+Literal(f.Key))
	} else {
		parts = append(parts, "tags ->> "+Literal(f.Key)+" = ANY("+literalArray(f.Values)+")")
	}
	return "(" + strings.Join(parts, " AND ") + ")"
}

// MatchesAny reports whether any filter matches.
func MatchesAny(fs []Filter, osmType byte, tags map[string]string) bool {
	for _, f := range fs {
		if f.Matches(osmType, tags) {
			return true
		}
	}
	return false
}

// Covered reports whether every filter of fs is covered by one of existing.
func Covered(fs, existing []Filter) bool {
	for _, f := range fs {
		if !slices.ContainsFunc(existing, func(e Filter) bool { return e.Covers(f) }) {
			return false
		}
	}
	return true
}

// Union of several filter lists, without filters covered by another one.
func Union(lists ...[]Filter) []Filter {
	var flat []Filter
	seen := map[string]bool{}
	for _, l := range lists {
		for _, f := range l {
			if c := f.Canonical(); !seen[c] {
				seen[c] = true
				flat = append(flat, f)
			}
		}
	}
	var out []Filter
	for i, f := range flat {
		redundant := false
		for j, g := range flat {
			if i != j && g.Covers(f) && (!f.Covers(g) || j < i) {
				redundant = true
				break
			}
		}
		if !redundant {
			out = append(out, f)
		}
	}
	return out
}

// Where is an SQL condition matching any of the filters.
func Where(fs []Filter) string {
	if len(fs) == 0 {
		return "false"
	}
	parts := make([]string, len(fs))
	for i, f := range fs {
		parts[i] = f.SQL()
	}
	return strings.Join(parts, " OR ")
}

// Literal quotes a string as an SQL literal (standard_conforming_strings on).
func Literal(s string) string {
	s = strings.ReplaceAll(s, "\x00", "")
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func literalArray(vals []string) string {
	q := make([]string, len(vals))
	for i, v := range vals {
		q[i] = Literal(v)
	}
	return "ARRAY[" + strings.Join(q, ",") + "]::text[]"
}
