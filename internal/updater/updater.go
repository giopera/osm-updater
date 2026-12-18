// Package updater runs the long-running update loop.
//
// There is no cron: every job's last run lives in the database, so after a
// reboot or a long offline period the loop sees what is overdue and catches up
// immediately. Each job commits its data and its checkpoint in one
// transaction, so it can be killed at any moment and simply runs again.
package updater

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/giopera/osm-updater/internal/config"
	"github.com/giopera/osm-updater/internal/db"
	"github.com/giopera/osm-updater/internal/filters"
	"github.com/giopera/osm-updater/internal/osmdata"
	"github.com/giopera/osm-updater/internal/subs"
)

// Backoff delays a failing job: 1 minute, then doubling up to 1 hour.
type Backoff struct {
	until map[string]time.Time
	delay map[string]time.Duration
}

func NewBackoff() *Backoff {
	return &Backoff{until: map[string]time.Time{}, delay: map[string]time.Duration{}}
}

func (b *Backoff) Ready(job string) bool { return !time.Now().Before(b.until[job]) }

func (b *Backoff) Fail(job string) {
	d := b.delay[job]
	if d == 0 {
		d = 30 * time.Second
	}
	d = min(d*2, time.Hour)
	b.delay[job] = d
	b.until[job] = time.Now().Add(d)
	slog.Info("job will be retried", "job", job, "in", d)
}

func (b *Backoff) OK(job string) {
	delete(b.delay, job)
	delete(b.until, job)
}

type jobError struct {
	Error string `json:"error"`
	At    string `json:"at"`
}

func age(iso string) time.Duration {
	t, err := db.ParseISO(iso)
	if err != nil {
		return 1<<63 - 1
	}
	return time.Since(t)
}

// Updater runs the jobs that are due.
type Updater struct {
	Cfg     *config.Config
	Pool    *pgxpool.Pool
	Backoff *Backoff

	extractBusy   atomic.Bool // a background extract download is running
	extractFailed time.Time   // when the last one failed (written by it before clearing extractBusy)
}

func (u *Updater) runJob(ctx context.Context, name string, fn func() error) bool {
	if !u.Backoff.Ready(name) || ctx.Err() != nil {
		return false
	}
	if err := fn(); err != nil {
		if ctx.Err() != nil {
			return false // shutting down
		}
		slog.Error("job failed", "job", name, "error", err)
		if e := db.SetState(ctx, u.Pool, "error."+name, jobError{err.Error(), db.ISO(time.Now())}); e != nil {
			slog.Warn("cannot record the error", "error", e) // the database itself may be the problem
		}
		u.Backoff.Fail(name)
		return false
	}
	u.Backoff.OK(name)
	if err := db.DelState(ctx, u.Pool, "error."+name); err != nil {
		slog.Warn("cannot clear the error", "job", name, "error", err)
	}
	return true
}

// Step runs whatever is due. It returns true if more work is pending right away.
func (u *Updater) Step(ctx context.Context) (bool, error) {
	cfg := u.Cfg
	busy := false
	all, err := subs.List(ctx, u.Pool)
	if err != nil {
		return false, err
	}
	rep, err := db.GetReplication(ctx, u.Pool)
	if err != nil {
		return false, err
	}
	if len(all) > 0 {
		// The border first: imports keep only objects inside it.
		u.runJob(ctx, "region", func() error {
			_, err := osmdata.EnsureRegion(ctx, cfg, u.Pool)
			return err
		})

		full := rep == nil || rep.ImportedAt == ""
		if rep != nil && cfg.OSMResyncDays > 0 && age(rep.ImportedAt) > time.Duration(cfg.OSMResyncDays)*24*time.Hour {
			slog.Info("periodic resync due")
			full = true
		}
		if rep != nil && age(rep.Timestamp) > time.Duration(cfg.OSMMaxLagDays)*24*time.Hour {
			slog.Info("data too old for diffs, re-importing")
			full = true
		}
		backfill := slices.ContainsFunc(all, func(s *subs.Subscription) bool { return s.Status == "backfill" })
		if full || backfill {
			u.runJob(ctx, "import", func() error {
				res, err := osmdata.ImportExtract(ctx, cfg, u.Pool, full)
				if err == nil {
					slog.Info("import done", "full", full, "imported", res.Imported, "changed", res.Changed)
				}
				return err
			})
		}

		// The extract stays on disk for nearby lookups (it is already there
		// after an import, unless KEEP_EXTRACT=false). Downloaded in the
		// background: it can take most of an hour, replication goes on.
		u.ensureExtract(ctx)

		if rep, err = db.GetReplication(ctx, u.Pool); err != nil {
			return false, err
		}
		var last float64
		hasLast, err := db.GetState(ctx, u.Pool, "replication.checked_at", &last)
		if err != nil {
			return false, err
		}
		if rep != nil && (!hasLast || float64(time.Now().Unix())-last >= float64(cfg.OSMReplicationInterval)) {
			var res *osmdata.ReplicateResult
			if u.runJob(ctx, "replication", func() error {
				res, err = osmdata.ReplicateOnce(ctx, cfg, u.Pool)
				return err
			}) {
				err := pgx.BeginFunc(ctx, u.Pool, func(tx pgx.Tx) error {
					checked := 0.0
					if res.CaughtUp {
						checked = float64(time.Now().UnixNano()) / 1e9
					}
					if err := db.SetState(ctx, tx, "replication.checked_at", checked); err != nil {
						return err
					}
					if res.CaughtUp {
						return subs.MarkCaughtUp(ctx, tx)
					}
					return nil
				})
				if err != nil {
					return false, err
				}
				busy = !res.CaughtUp
			}
		}
	}
	return busy, db.SetState(ctx, u.Pool, "heartbeat", db.ISO(time.Now()))
}

// ensureExtract starts a background download of the extract when it is
// missing or old, unless one is running or one failed in the last 30 minutes.
func (u *Updater) ensureExtract(ctx context.Context) {
	if !u.Cfg.KeepExtract || !u.extractBusy.CompareAndSwap(false, true) {
		return
	}
	if time.Since(u.extractFailed) < 30*time.Minute {
		u.extractBusy.Store(false)
		return
	}
	go func() {
		defer u.extractBusy.Store(false)
		if _, err := osmdata.EnsureExtract(ctx, u.Cfg); err != nil && ctx.Err() == nil {
			slog.Error("extract download failed, retrying in 30 min", "error", err)
			u.extractFailed = time.Now()
		}
	}()
}

// Loop runs Step until ctx is cancelled (or once).
func (u *Updater) Loop(ctx context.Context, once bool) {
	slog.Info("updater started")
	for ctx.Err() == nil {
		busy, err := u.Step(ctx)
		if err != nil && ctx.Err() == nil {
			slog.Warn("update step failed (database unavailable?)", "error", err)
		}
		if once {
			break
		}
		wait := 15 * time.Second
		if busy {
			wait = time.Second
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
	slog.Info("updater stopped")
}

var reserved = []string{"osmu", "osm_feeds", "osm_reader", "public"}

// AddClient creates a database login for a client program: its own schema
// (default for its tables, as it is named like the role) and read access to
// the feeds. It returns the connection URL for the client.
func AddClient(ctx context.Context, pool *pgxpool.Pool, name, password string) (string, error) {
	if !subs.NameRE.MatchString(name) || slices.Contains(reserved, name) {
		return "", fmt.Errorf("client name must match ^[a-z][a-z0-9_]{0,47}$ and not be a reserved name")
	}
	if password == "" {
		b := make([]byte, 24)
		rand.Read(b)
		password = base64.RawURLEncoding.EncodeToString(b)
	}
	ident := pgx.Identifier{name}.Sanitize()
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)", name).Scan(&exists); err != nil {
		return "", err
	}
	verb := "CREATE"
	if exists {
		verb = "ALTER"
	}
	for _, stmt := range []string{
		verb + " ROLE " + ident + " WITH LOGIN PASSWORD " + filters.Literal(password),
		"CREATE SCHEMA IF NOT EXISTS " + ident + " AUTHORIZATION " + ident,
		"GRANT osm_reader TO " + ident,
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("postgresql://%s:%s@postgis:5432/%s", name, password, pool.Config().ConnConfig.Database), nil
}
