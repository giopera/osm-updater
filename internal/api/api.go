// Package api is the control API: programs on the network ask the updater
// which features to track.
//
// The data itself is not served over HTTP: clients read the view
// osm_feeds.<name> straight from PostGIS, with a login made by
// `osm-updater add-client <name>`.
package api

import (
	"context"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/giopera/osm-updater/internal/config"
	"github.com/giopera/osm-updater/internal/filters"
	"github.com/giopera/osm-updater/internal/osmdata"
	"github.com/giopera/osm-updater/internal/subs"
)

//go:embed openapi.json
var openapi []byte

type Server struct {
	Cfg  *config.Config
	Pool *pgxpool.Pool

	nearbyOnce sync.Once
	nearbySem  chan struct{} // one extract read at a time
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"name": "OSM updater", "version": config.Version, "openapi": "/openapi.json"})
	})
	mux.HandleFunc("GET /openapi.json", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(openapi)
	})
	mux.HandleFunc("GET /v1/subscriptions", s.auth(s.list))
	mux.HandleFunc("GET /v1/subscriptions/{name}", s.auth(s.get))
	mux.HandleFunc("PUT /v1/subscriptions/{name}", s.auth(s.put))
	mux.HandleFunc("DELETE /v1/subscriptions/{name}", s.auth(s.delete))
	mux.HandleFunc("POST /v1/nearby", s.auth(s.nearby))
	mux.HandleFunc("GET /v1/status", s.status)
	mux.HandleFunc("GET /healthz", s.healthz)
	return logRequests(mux)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func detail(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"detail": msg})
}

// fail answers 503 when the database is unreachable, 500 otherwise.
func fail(w http.ResponseWriter, r *http.Request, err error) {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code == "57P01" || strings.HasPrefix(pgErr.Code, "08") {
		w.Header().Set("Retry-After", "30")
		detail(w, http.StatusServiceUnavailable, "database temporarily unavailable")
		slog.Warn("database unavailable", "path", r.URL.Path, "error", err)
		return
	}
	slog.Error("request failed", "path", r.URL.Path, "error", err)
	detail(w, http.StatusInternalServerError, "internal error")
}

func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.Cfg.ControlToken != "" {
			given := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
			if subtle.ConstantTimeCompare([]byte(given), []byte(s.Cfg.ControlToken)) != 1 {
				w.Header().Set("WWW-Authenticate", "Bearer")
				detail(w, http.StatusUnauthorized, "missing or wrong bearer token")
				return
			}
		}
		next(w, r)
	}
}

func ctx(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), 30*time.Second)
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	c, cancel := ctx(r)
	defer cancel()
	all, err := subs.List(c, s.Pool)
	if err != nil {
		fail(w, r, err)
		return
	}
	if all == nil {
		all = []*subs.Subscription{}
	}
	writeJSON(w, 200, all)
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	c, cancel := ctx(r)
	defer cancel()
	sub, err := subs.Get(c, s.Pool, r.PathValue("name"))
	if err != nil {
		fail(w, r, err)
		return
	}
	if sub == nil {
		detail(w, 404, "no such subscription")
		return
	}
	writeJSON(w, 200, sub)
}

type subscriptionIn struct {
	Filters     []string `json:"filters"`
	Description *string  `json:"description"`
	Areas       *bool    `json:"areas"`
	Members     *bool    `json:"members"`
}

// put creates or changes a subscription. Idempotent: clients call it at every start.
func (s *Server) put(w http.ResponseWriter, r *http.Request) {
	var in subscriptionIn
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	if err := dec.Decode(&in); err != nil {
		detail(w, 422, "body must be JSON: {\"filters\": [...], \"description\": ...}")
		return
	}
	switch {
	case len(in.Filters) < 1 || len(in.Filters) > 50:
		detail(w, 422, "filters: between 1 and 50 expressions")
		return
	case in.Description != nil && utf8.RuneCountInString(*in.Description) > 500:
		detail(w, 422, "description: at most 500 characters")
		return
	}
	c, cancel := ctx(r)
	defer cancel()
	sub, err := subs.Put(c, s.Pool, r.PathValue("name"), subs.Spec{Filters: in.Filters, Description: in.Description,
		Areas: in.Areas, Members: in.Members})
	if errors.Is(err, subs.ErrInvalid) {
		detail(w, 422, strings.TrimPrefix(err.Error(), subs.ErrInvalid.Error()+": "))
		return
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, 200, sub)
}

func (s *Server) delete(w http.ResponseWriter, r *http.Request) {
	c, cancel := ctx(r)
	defer cancel()
	found, err := subs.Delete(c, s.Pool, r.PathValue("name"))
	if errors.Is(err, subs.ErrInUse) {
		detail(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	if !found {
		detail(w, 404, "no such subscription")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type nearbyIn struct {
	Points   []osmdata.NearbyPoint `json:"points"`
	Radius   float64               `json:"radius_m"`
	Filters  []string              `json:"filters"`
	Require  []string              `json:"require"`
	Tags     []string              `json:"tags"`
	Limit    int                   `json:"limit"`
	Distinct string                `json:"distinct"`
}

// nearby finds the objects near some points in the extract on disk. It reads
// the whole extract (a minute or two for Italy), one request at a time.
func (s *Server) nearby(w http.ResponseWriter, r *http.Request) {
	var in nearbyIn
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<20)).Decode(&in); err != nil {
		detail(w, 422, "body must be JSON: {\"points\": [{\"id\", \"lon\", \"lat\"}...], \"radius_m\", \"filters\": [...]}")
		return
	}
	fs, err := filters.ParseAll(in.Filters)
	switch {
	case err != nil:
		detail(w, 422, err.Error())
		return
	case len(in.Filters) > 50:
		detail(w, 422, "filters: at most 50 expressions")
		return
	case len(in.Points) == 0 || len(in.Points) > 200000:
		detail(w, 422, "points: between 1 and 200000")
		return
	case in.Radius <= 0 || in.Radius > 1000:
		detail(w, 422, "radius_m: more than 0, at most 1000")
		return
	case in.Limit < 0:
		detail(w, 422, "limit: 0 (no limit) or more")
		return
	}
	for _, p := range in.Points {
		if p.ID == "" || p.Lon < -180 || p.Lon > 180 || p.Lat < -90 || p.Lat > 90 || p.Lon != p.Lon || p.Lat != p.Lat {
			detail(w, 422, "points: each needs an id and a valid lon, lat")
			return
		}
	}
	s.nearbyOnce.Do(func() { s.nearbySem = make(chan struct{}, 1) })
	select {
	case s.nearbySem <- struct{}{}:
		defer func() { <-s.nearbySem }()
	case <-r.Context().Done():
		return
	}
	start := time.Now()
	res, err := osmdata.NearbyInExtract(r.Context(), s.Cfg, osmdata.NearbyQuery{
		Points: in.Points, Radius: in.Radius, Filters: fs, Require: in.Require, Tags: in.Tags, Limit: in.Limit, Distinct: in.Distinct})
	if errors.Is(err, osmdata.ErrNoExtract) {
		w.Header().Set("Retry-After", "600")
		detail(w, http.StatusServiceUnavailable, "the extract is not on disk yet (or KEEP_EXTRACT=false)")
		return
	}
	if err != nil {
		if r.Context().Err() == nil {
			slog.Error("nearby lookup failed", "error", err)
			detail(w, http.StatusInternalServerError, "internal error")
		}
		return
	}
	slog.Info("nearby lookup", "points", len(in.Points), "found", len(res.Results), "nodes", res.Nodes,
		"took", time.Since(start).Round(time.Second))
	out := map[string]any{"results": res.Results}
	if !res.ExtractTimestamp.IsZero() {
		out["extract_timestamp"] = res.ExtractTimestamp.Format(time.RFC3339)
	}
	writeJSON(w, 200, out)
}

// status reports the replication position and pipeline health.
func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	c, cancel := ctx(r)
	defer cancel()
	kv := map[string]json.RawMessage{}
	rows, err := s.Pool.Query(c, "SELECT key, value FROM osmu.state")
	if err == nil {
		var k string
		var v []byte
		_, err = pgx.ForEachRow(rows, []any{&k, &v}, func() error {
			kv[k] = json.RawMessage(append([]byte(nil), v...))
			return nil
		})
	}
	type subStatus struct {
		Status      string `json:"status"`
		DataVersion int64  `json:"data_version"`
	}
	subsOut := map[string]subStatus{}
	if err == nil {
		rows, err = s.Pool.Query(c, "SELECT name, status, data_version FROM osmu.subscription ORDER BY name")
		if err == nil {
			var n string
			var st subStatus
			_, err = pgx.ForEachRow(rows, []any{&n, &st.Status, &st.DataVersion}, func() error {
				subsOut[n] = st
				return nil
			})
		}
	}
	var objects int64
	if err == nil {
		err = s.Pool.QueryRow(c, "SELECT count(*) FROM osmu.object").Scan(&objects)
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	rep := map[string]any{}
	if raw, ok := kv["replication"]; ok {
		json.Unmarshal(raw, &rep)
	}
	replication := map[string]any{}
	for _, k := range []string{"timestamp", "granularity", "sequence", "source", "imported_at"} {
		replication[k] = rep[k]
	}
	errs := map[string]json.RawMessage{}
	for k, v := range kv {
		if name, ok := strings.CutPrefix(k, "error."); ok {
			errs[name] = v
		}
	}
	null := json.RawMessage("null")
	region, heartbeat := kv["region"], kv["heartbeat"]
	if region == nil {
		region = null
	}
	if heartbeat == nil {
		heartbeat = null
	}
	writeJSON(w, 200, map[string]any{
		"version": config.Version, "ok": len(errs) == 0 && len(rep) > 0,
		"replication": replication, "region": region, "heartbeat": heartbeat, "objects": objects,
		"subscriptions": subsOut, "errors": errs,
	})
}

func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	c, cancel := ctx(r)
	defer cancel()
	if _, err := s.Pool.Exec(c, "SELECT 1"); err != nil {
		fail(w, r, err)
		return
	}
	writeJSON(w, 200, map[string]bool{"ok": true})
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.code = code
	s.ResponseWriter.WriteHeader(code)
}

func logRequests(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, code: 200}
		start := time.Now()
		h.ServeHTTP(rec, r)
		if r.URL.Path != "/healthz" {
			slog.Info("request", "method", r.Method, "path", r.URL.Path, "status", rec.code, "took", time.Since(start).Round(time.Millisecond))
		}
	})
}

// Serve listens until ctx is cancelled.
func (s *Server) Serve(ctx context.Context) error {
	srv := &http.Server{Addr: s.Cfg.Listen, Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	slog.Info("control API listening", "addr", s.Cfg.Listen)
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(sctx)
	}
}
