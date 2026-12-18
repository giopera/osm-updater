// Package db holds the PostGIS connection, schema and checkpoints.
package db

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

// Q is what both a pool and a transaction offer.
type Q interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Connect opens a pool, waiting for the database to come up (e.g. after a
// reboot). retries < 0 waits forever.
func Connect(ctx context.Context, url string, maxConns int32, retries int) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	if cfg.ConnConfig.ConnectTimeout == 0 {
		cfg.ConnConfig.ConnectTimeout = 10 * time.Second
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	delay := time.Second
	for attempt := 0; ; attempt++ {
		err = pool.Ping(ctx)
		if err == nil {
			return pool, nil
		}
		if ctx.Err() != nil || (retries >= 0 && attempt >= retries) {
			pool.Close()
			return nil, err
		}
		slog.Warn("database not ready, retrying", "error", err, "in", delay)
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
		delay = min(delay*2, 30*time.Second)
	}
}

// Migrate creates or updates the schema. Idempotent: run at every start.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		// The updater and the control API start together.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(4243)"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, schema)
		return err
	})
}

// GetState reads a checkpoint into dst. It returns false if there is none.
func GetState(ctx context.Context, q Q, key string, dst any) (bool, error) {
	var raw []byte
	err := q.QueryRow(ctx, "SELECT value FROM osmu.state WHERE key = $1", key).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if string(raw) == "null" {
		return false, nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return false, fmt.Errorf("state %s: %w", key, err)
	}
	return true, nil
}

// SetState writes a checkpoint, as JSON.
func SetState(ctx context.Context, q Q, key string, value any) error {
	b, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = q.Exec(ctx, `INSERT INTO osmu.state (key, value, updated_at) VALUES ($1, $2::jsonb, now())
		ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()`, key, string(b))
	return err
}

// DelState removes a checkpoint.
func DelState(ctx context.Context, q Q, key string) error {
	_, err := q.Exec(ctx, "DELETE FROM osmu.state WHERE key = $1", key)
	return err
}

// ISO formats a time like Python's isoformat() in UTC, the format of the
// timestamps stored in osmu.state (read by client programs too).
func ISO(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.999999-07:00")
}

// ParseISO parses a timestamp written by ISO (or any RFC 3339 time).
func ParseISO(s string) (time.Time, error) {
	return time.Parse(time.RFC3339Nano, s)
}

// Replication is the replication position, state key "replication".
type Replication struct {
	Timestamp    string  `json:"timestamp"`
	Granularity  *string `json:"granularity"`
	Sequence     *int64  `json:"sequence"`
	Source       string  `json:"source,omitempty"`
	ImportedAt   string  `json:"imported_at,omitempty"`
	ImportSource string  `json:"import_source,omitempty"`
}

// GetReplication returns the replication position, or nil before the first import.
func GetReplication(ctx context.Context, q Q) (*Replication, error) {
	var r Replication
	ok, err := GetState(ctx, q, "replication", &r)
	if err != nil || !ok {
		return nil, err
	}
	return &r, nil
}
