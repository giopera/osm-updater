// Package subs manages subscriptions: the feature sets client programs ask the
// updater to track.
//
// Each subscription gets a view osm_feeds.<name> over the shared object table,
// restricted to its filters. A subscription is `ready` once its objects have
// been imported and replication has caught up; before that the view may be
// partial.
package subs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/giopera/osm-updater/internal/db"
	"github.com/giopera/osm-updater/internal/filters"
)

// NameRE is the rule for subscription and client names.
var NameRE = regexp.MustCompile(`^[a-z][a-z0-9_]{0,47}$`)

// NotifyChannel is the LISTEN channel: the payload is the name of a subscription whose data changed.
const NotifyChannel = "osm_updater"

// ErrInvalid wraps validation errors (HTTP 422).
var ErrInvalid = errors.New("invalid")

// ErrInUse: a client's own views depend on the feed view (HTTP 409).
var ErrInUse = errors.New("other database objects depend on the feed view; drop them first")

type Subscription struct {
	Name        string     `json:"name"`
	View        string     `json:"view"`
	Filters     []string   `json:"filters"`
	Description *string    `json:"description"`
	Areas       bool       `json:"areas"`   // the view has the polygons of relations too
	Members     bool       `json:"members"` // the view has the members of relations too
	Status      string     `json:"status"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	ReadyAt     *time.Time `json:"ready_at"`
	DataVersion int64      `json:"data_version"`
	ChangedAt   *time.Time `json:"changed_at"`
}

// Parsed returns the subscription's filters.
func (s *Subscription) Parsed() []filters.Filter { return filters.MustParseAll(s.Filters) }

const cols = "name, filters, description, areas, members, status, created_at, updated_at, ready_at, data_version, changed_at"

func scan(row pgx.Row) (*Subscription, error) {
	var s Subscription
	var raw []byte
	if err := row.Scan(&s.Name, &raw, &s.Description, &s.Areas, &s.Members, &s.Status, &s.CreatedAt, &s.UpdatedAt, &s.ReadyAt,
		&s.DataVersion, &s.ChangedAt); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &s.Filters); err != nil {
		return nil, err
	}
	s.View = "osm_feeds." + s.Name
	return &s, nil
}

// List returns every subscription, by name.
func List(ctx context.Context, q db.Q) ([]*Subscription, error) {
	rows, err := q.Query(ctx, "SELECT "+cols+" FROM osmu.subscription ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Subscription
	for rows.Next() {
		s, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// Get returns a subscription, or nil.
func Get(ctx context.Context, q db.Q, name string) (*Subscription, error) {
	s, err := scan(q.QueryRow(ctx, "SELECT "+cols+" FROM osmu.subscription WHERE name = $1", name))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return s, err
}

// AllFilters is the union of the filters of these subscriptions.
func AllFilters(ss []*Subscription) []filters.Filter {
	lists := make([][]filters.Filter, len(ss))
	for i, s := range ss {
		lists[i] = s.Parsed()
	}
	return filters.Union(lists...)
}

// AreaFilters is the union of the filters of the subscriptions that want the
// polygons of relations.
func AreaFilters(ss []*Subscription) []filters.Filter {
	return AllFilters(filterBy(ss, func(s *Subscription) bool { return s.Areas }))
}

// MemberFilters is the union of the filters of the subscriptions that want the
// members of relations.
func MemberFilters(ss []*Subscription) []filters.Filter {
	return AllFilters(filterBy(ss, func(s *Subscription) bool { return s.Members }))
}

func viewIdent(name string) string { return pgx.Identifier{"osm_feeds", name}.Sanitize() }

func createView(ctx context.Context, tx pgx.Tx, name string, fs []filters.Filter, areas, members bool) error {
	view := viewIdent(name)
	// CREATE OR REPLACE VIEW cannot remove or reorder columns: the optional
	// ones already there stay, in their order, and new ones go last.
	rows, err := tx.Query(ctx, `SELECT attname::text FROM pg_attribute
		WHERE attrelid = to_regclass($1) AND attname IN ('area', 'members') AND NOT attisdropped ORDER BY attnum`, view)
	if err != nil {
		return err
	}
	optional, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	if areas && !slices.Contains(optional, "area") {
		optional = append(optional, "area")
	}
	if members && !slices.Contains(optional, "members") {
		optional = append(optional, "members")
	}
	extra := ""
	for _, column := range optional {
		if column == "members" {
			extra += ", rel_members AS members"
			continue
		}
		extra += `,
		       (CASE WHEN osm_type = 'r' THEN area
		             WHEN GeometryType(geom) = 'POLYGON' THEN ST_Multi(geom) END)::geometry(MultiPolygon, 4326) AS area`
	}
	for _, stmt := range []string{
		// Replaced in place, not dropped: client programs build their own
		// views on top of it, which DROP VIEW would refuse to break.
		"CREATE OR REPLACE VIEW " + view + ` AS
        SELECT osm_type, osm_id, version, timestamp, tags, geom, point, updated_at` + extra + `
        FROM osmu.object WHERE ` + filters.Where(fs),
		"GRANT SELECT ON " + view + " TO osm_reader",
	} {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

// Prune deletes objects no subscription asks for any more.
func Prune(ctx context.Context, tx pgx.Tx) (int64, error) {
	ss, err := List(ctx, tx)
	if err != nil {
		return 0, err
	}
	tag, err := tx.Exec(ctx, "DELETE FROM osmu.object WHERE NOT COALESCE("+filters.Where(AllFilters(ss))+", false)")
	if err != nil {
		return 0, err
	}
	// Polygons no subscription asks for any more.
	_, err = tx.Exec(ctx, "UPDATE osmu.object SET area = NULL, members = NULL WHERE members IS NOT NULL AND NOT COALESCE("+
		filters.Where(AreaFilters(ss))+", false)")
	if err != nil {
		return 0, err
	}
	members := MemberFilters(ss)
	if _, err = tx.Exec(ctx, "UPDATE osmu.object SET rel_members = NULL WHERE rel_members IS NOT NULL AND NOT COALESCE("+
		filters.Where(members)+", false)"); err != nil {
		return 0, err
	}
	if len(members) == 0 { // otherwise the next full import removes what is left over
		_, err = tx.Exec(ctx, "TRUNCATE osmu.member_way, osmu.member_node")
	}
	return tag.RowsAffected(), err
}

func filterBy(ss []*Subscription, keep func(*Subscription) bool) []*Subscription {
	var out []*Subscription
	for _, s := range ss {
		if keep(s) {
			out = append(out, s)
		}
	}
	return out
}

// Spec is what a client asks for. A nil Description, Areas or Members keeps the
// current value (Areas and Members are off for a new subscription).
type Spec struct {
	Filters     []string
	Description *string
	Areas       *bool
	Members     *bool
}

// Upsert creates or changes a subscription, without touching its Areas and Members.
func Upsert(ctx context.Context, q db.Q, name string, exprs []string, description *string) (*Subscription, error) {
	return Put(ctx, q, name, Spec{Filters: exprs, Description: description})
}

// Put creates or changes a subscription. Its data is ready at once when
// other ready subscriptions already cover it; otherwise it is imported.
func Put(ctx context.Context, q db.Q, name string, spec Spec) (*Subscription, error) {
	exprs, description := spec.Filters, spec.Description
	if !NameRE.MatchString(name) {
		return nil, fmt.Errorf("%w: name must match ^[a-z][a-z0-9_]{0,47}$", ErrInvalid)
	}
	parsed, err := filters.ParseAll(exprs)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	var canon []string
	for _, f := range parsed {
		canon = append(canon, f.Canonical())
	}
	slices.Sort(canon)
	canon = slices.Compact(canon)

	tx, err := beginner(q).Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(4244)"); err != nil {
		return nil, err
	}
	old, err := Get(ctx, tx, name)
	if err != nil {
		return nil, err
	}
	areas := old != nil && old.Areas
	if spec.Areas != nil {
		areas = *spec.Areas
	}
	members := old != nil && old.Members
	if spec.Members != nil {
		members = *spec.Members
	}
	if old != nil && old.Areas == areas && old.Members == members && slices.Equal(sortedCopy(old.Filters), canon) {
		if description != nil && (old.Description == nil || *description != *old.Description) {
			if _, err := tx.Exec(ctx, "UPDATE osmu.subscription SET description = $1, updated_at = now() WHERE name = $2",
				*description, name); err != nil {
				return nil, err
			}
		}
		if err := createView(ctx, tx, name, parsed, areas, members); err != nil { // cheap; repairs a dropped view
			return nil, err
		}
	} else {
		// Objects already tracked for other subscriptions need no import.
		all, err := List(ctx, tx)
		if err != nil {
			return nil, err
		}
		have := filterBy(all, func(s *Subscription) bool { return s.Name != name })
		if old != nil {
			have = append(have, old)
		}
		if areas { // only a subscription with areas has the polygons
			have = filterBy(have, func(s *Subscription) bool { return s.Areas })
		}
		if members { // and only one with members has those
			have = filterBy(have, func(s *Subscription) bool { return s.Members })
		}
		rep, err := db.GetReplication(ctx, tx)
		if err != nil {
			return nil, err
		}
		status := "backfill"
		if rep != nil && filters.Covered(parsed, AllFilters(filterBy(have, func(s *Subscription) bool { return s.Status == "ready" }))) {
			status = "ready"
		} else if rep != nil && filters.Covered(parsed, AllFilters(filterBy(have, func(s *Subscription) bool { return s.Status != "backfill" }))) {
			status = "catching_up"
		}
		canonJSON, _ := json.Marshal(canon)
		if _, err := tx.Exec(ctx, `
			INSERT INTO osmu.subscription (name, filters, description, areas, members, status, ready_at)
			VALUES ($1, $2::jsonb, $3, $5, $6, $4, CASE WHEN $4 = 'ready' THEN now() END)
			ON CONFLICT (name) DO UPDATE SET filters = EXCLUDED.filters,
				description = COALESCE(EXCLUDED.description, osmu.subscription.description),
				areas = EXCLUDED.areas, members = EXCLUDED.members, status = EXCLUDED.status, ready_at = EXCLUDED.ready_at, updated_at = now(),
				data_version = osmu.subscription.data_version + 1, changed_at = now()`,
			name, string(canonJSON), description, status, areas, members); err != nil {
			return nil, err
		}
		if err := createView(ctx, tx, name, parsed, areas, members); err != nil {
			return nil, err
		}
		removed, err := Prune(ctx, tx)
		if err != nil {
			return nil, err
		}
		verb := "created"
		if old != nil {
			verb = "changed"
		}
		slog.Info("subscription "+verb, "name", name, "filters", strings.Join(canon, ", "), "areas", areas, "members", members, "status", status,
			"objects_no_longer_needed", removed)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return Get(ctx, q, name)
}

func sortedCopy(s []string) []string {
	c := slices.Clone(s)
	slices.Sort(c)
	return c
}

// Delete removes a subscription and its view. It returns false if there was none.
func Delete(ctx context.Context, q db.Q, name string) (bool, error) {
	tx, err := beginner(q).Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(4244)"); err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, "DELETE FROM osmu.subscription WHERE name = $1", name)
	if err != nil {
		return false, err
	}
	found := tag.RowsAffected() > 0
	if _, err := tx.Exec(ctx, "DROP VIEW IF EXISTS "+viewIdent(name)); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "2BP01" {
			return false, fmt.Errorf("%w: %s", ErrInUse, pgErr.Detail)
		}
		return false, err
	}
	if found {
		removed, err := Prune(ctx, tx)
		if err != nil {
			return false, err
		}
		slog.Info("subscription deleted", "name", name, "objects_no_longer_needed", removed)
	}
	return found, tx.Commit(ctx)
}

// Change is an object that was inserted, changed or removed.
type Change struct {
	Type byte
	Tags map[string]string
}

// Bump advances data_version of the subscriptions touched by these changes
// and notifies listeners. Runs inside the caller's transaction.
func Bump(ctx context.Context, tx pgx.Tx, changed []Change) ([]string, error) {
	return bump(ctx, tx, func(s *Subscription) bool {
		fs := s.Parsed()
		return slices.ContainsFunc(changed, func(c Change) bool { return filters.MatchesAny(fs, c.Type, c.Tags) })
	}, len(changed))
}

// BumpMembers does the same for the subscriptions with Members, when a member
// way or node changed but its relations did not.
func BumpMembers(ctx context.Context, tx pgx.Tx) error {
	_, err := bump(ctx, tx, func(s *Subscription) bool { return s.Members }, 1)
	return err
}

func bump(ctx context.Context, tx pgx.Tx, touched func(*Subscription) bool, n int) ([]string, error) {
	if n == 0 {
		return nil, nil
	}
	ss, err := List(ctx, tx)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, s := range ss {
		if touched(s) {
			names = append(names, s.Name)
		}
	}
	if len(names) == 0 {
		return nil, nil
	}
	if _, err := tx.Exec(ctx, `UPDATE osmu.subscription SET data_version = data_version + 1, changed_at = now()
		WHERE name = ANY($1)`, names); err != nil {
		return nil, err
	}
	for _, n := range names {
		if _, err := tx.Exec(ctx, "SELECT pg_notify($1, $2)", NotifyChannel, n); err != nil {
			return nil, err
		}
	}
	return names, nil
}

// MarkCaughtUp is called when replication reached the newest diff: imported feeds are ready.
func MarkCaughtUp(ctx context.Context, tx pgx.Tx) error {
	rows, err := tx.Query(ctx, `UPDATE osmu.subscription SET status = 'ready', ready_at = now()
		WHERE status = 'catching_up' RETURNING name`)
	if err != nil {
		return err
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, n := range names {
		if _, err := tx.Exec(ctx, "SELECT pg_notify($1, $2)", NotifyChannel, n); err != nil {
			return err
		}
		slog.Info("subscription is ready", "name", n)
	}
	return nil
}

type txBeginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

func beginner(q db.Q) txBeginner {
	b, ok := q.(txBeginner)
	if !ok {
		panic("subs: need a pool, connection or transaction")
	}
	return b
}
