// Package config reads the runtime configuration from environment variables.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Version of the updater, reported by the control API.
const Version = "0.5.0"

type Config struct {
	DatabaseURL string
	DataDir     string

	// Region extract, used to import a feed and to resync every OSMResyncDays.
	OSMExtractURL string
	// Keep the extract on disk after an import, so that a new subscription is
	// imported without downloading it again (about 2 GB for Italy).
	KeepExtract      bool
	OSMRegionPolyURL string
	// Minutely diffs cropped to the region (OpenStreetMap France mirror, ~1 month retained).
	OSMMinuteURL string
	// Planet diffs: minutely while the mirror lags, hourly/daily after long outages.
	OSMReplicationBase string
	// OSM relation of the region border (0 = use the mirror's .poly, which is buffered).
	RegionRelation    int64
	RegionRefreshDays int
	RegionBBox        [4]float64
	OSMAPIURL         string

	OSMReplicationInterval int // seconds
	OSMMirrorMaxLagMin     int
	OSMMaxBatchMB          int
	OSMResyncDays          int
	OSMMaxLagDays          int
	// Ways and relations changed in a diff are fetched from the OSM API to get
	// their geometry (ways in bulk, 100 per request). A batch above this many
	// is split into smaller ones; a single diff above it is refused.
	OSMAPIMaxFetch int

	// Control API. Requests must carry "Authorization: Bearer <token>" when set.
	ControlToken string
	Listen       string

	UserAgent string
}

func env(name, def string) string {
	if v, ok := os.LookupEnv(name); ok {
		return v
	}
	return def
}

// Load reads the configuration from the environment.
func Load() (*Config, error) {
	var errs []string
	num := func(name string, def int) int {
		v := env(name, strconv.Itoa(def))
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: not an integer: %q", name, v))
		}
		return n
	}
	boolean := func(name string, def bool) bool {
		switch strings.ToLower(strings.TrimSpace(env(name, strconv.FormatBool(def)))) {
		case "1", "true", "yes", "on":
			return true
		}
		return false
	}
	c := &Config{
		DatabaseURL:            env("DATABASE_URL", "postgresql://osm:osm@localhost:5432/geo"),
		DataDir:                env("DATA_DIR", "/data"),
		OSMExtractURL:          env("OSM_EXTRACT_URL", "https://download.openstreetmap.fr/extracts/europe/italy.osm.pbf"),
		KeepExtract:            boolean("KEEP_EXTRACT", true),
		OSMRegionPolyURL:       env("OSM_REGION_POLY_URL", "https://download.openstreetmap.fr/polygons/europe/italy.poly"),
		OSMMinuteURL:           env("OSM_MINUTE_URL", "https://download.openstreetmap.fr/replication/europe/italy/minute/"),
		OSMReplicationBase:     strings.TrimRight(env("OSM_REPLICATION_BASE", "https://planet.openstreetmap.org/replication"), "/"),
		RegionRelation:         int64(num("REGION_RELATION", 365331)),
		RegionRefreshDays:      num("REGION_REFRESH_DAYS", 30),
		OSMAPIURL:              strings.TrimRight(env("OSM_API_URL", "https://api.openstreetmap.org/api/0.6"), "/"),
		OSMReplicationInterval: num("OSM_REPLICATION_INTERVAL", 60),
		OSMMirrorMaxLagMin:     num("OSM_MIRROR_MAX_LAG_MIN", 10),
		OSMMaxBatchMB:          num("OSM_MAX_BATCH_MB", 64),
		OSMResyncDays:          num("OSM_RESYNC_DAYS", 30),
		OSMMaxLagDays:          num("OSM_MAX_LAG_DAYS", 60),
		OSMAPIMaxFetch:         num("OSM_API_MAX_FETCH", 20000),
		ControlToken:           env("CONTROL_TOKEN", ""),
		Listen:                 env("LISTEN", ":8000"),
		UserAgent:              env("USER_AGENT", "osm-updater/"+Version+" (+https://github.com/giopera/osm-updater)"),
	}
	if !strings.HasSuffix(c.OSMMinuteURL, "/") {
		c.OSMMinuteURL += "/"
	}
	bbox := strings.Split(env("REGION_BBOX", "6.6,35.2,18.8,47.1"), ",")
	if len(bbox) != 4 {
		errs = append(errs, "REGION_BBOX: want minlon,minlat,maxlon,maxlat")
	} else {
		for i, s := range bbox {
			f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
			if err != nil {
				errs = append(errs, fmt.Sprintf("REGION_BBOX: %q is not a number", s))
			}
			c.RegionBBox[i] = f
		}
	}
	if len(errs) > 0 {
		return nil, fmt.Errorf("configuration: %s", strings.Join(errs, "; "))
	}
	return c, nil
}

// InBBox reports whether a point is inside the region's bounding box.
func (c *Config) InBBox(lon, lat float64) bool {
	b := c.RegionBBox
	return b[0] <= lon && lon <= b[2] && b[1] <= lat && lat <= b[3]
}
