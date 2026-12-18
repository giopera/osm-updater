"""Runtime configuration, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _bool(name: str, default: bool) -> bool:
    return os.environ.get(name, str(default)).strip().lower() in ("1", "true", "yes", "on")


@dataclass(frozen=True)
class Config:
    database_url: str = field(default_factory=lambda: _env("DATABASE_URL", "postgresql://osm:osm@localhost:5432/geo"))
    data_dir: Path = field(default_factory=lambda: Path(_env("DATA_DIR", "/data")))

    # Region extract, used to import a feed and to resync every OSM_RESYNC_DAYS.
    osm_extract_url: str = field(default_factory=lambda: _env("OSM_EXTRACT_URL", "https://download.openstreetmap.fr/extracts/europe/italy.osm.pbf"))
    # Keep the extract on disk after an import, so that a new subscription is
    # imported without downloading it again (about 2 GB for Italy).
    keep_extract: bool = field(default_factory=lambda: _bool("KEEP_EXTRACT", True))
    osm_region_poly_url: str = field(default_factory=lambda: _env("OSM_REGION_POLY_URL", "https://download.openstreetmap.fr/polygons/europe/italy.poly"))
    # Minutely diffs cropped to the region (OpenStreetMap France mirror, ~1 month retained).
    osm_minute_url: str = field(default_factory=lambda: _env("OSM_MINUTE_URL", "https://download.openstreetmap.fr/replication/europe/italy/minute/"))
    # Planet diffs: minutely while the mirror lags, hourly/daily after long outages.
    osm_replication_base: str = field(default_factory=lambda: _env("OSM_REPLICATION_BASE", "https://planet.openstreetmap.org/replication"))
    # OSM relation of the region border (0 = use the mirror's .poly, which is buffered).
    region_relation: int = field(default_factory=lambda: _int("REGION_RELATION", 365331))
    region_refresh_days: int = field(default_factory=lambda: _int("REGION_REFRESH_DAYS", 30))
    region_bbox: str = field(default_factory=lambda: _env("REGION_BBOX", "6.6,35.2,18.8,47.1"))
    osm_api_url: str = field(default_factory=lambda: _env("OSM_API_URL", "https://api.openstreetmap.org/api/0.6"))
    osm_replication_interval: int = field(default_factory=lambda: _int("OSM_REPLICATION_INTERVAL", 60))
    osm_mirror_max_lag_min: int = field(default_factory=lambda: _int("OSM_MIRROR_MAX_LAG_MIN", 10))
    osm_max_batch_mb: int = field(default_factory=lambda: _int("OSM_MAX_BATCH_MB", 64))
    osm_resync_days: int = field(default_factory=lambda: _int("OSM_RESYNC_DAYS", 30))
    osm_max_lag_days: int = field(default_factory=lambda: _int("OSM_MAX_LAG_DAYS", 60))
    # Ways and relations changed in a diff are fetched from the OSM API to get
    # their geometry. A feed of very common features (all roads, all buildings)
    # would hammer the API: refuse batches above this many fetches.
    osm_api_max_fetch: int = field(default_factory=lambda: _int("OSM_API_MAX_FETCH", 2000))

    # Control API. Requests must carry "Authorization: Bearer <token>" when set.
    control_token: str = field(default_factory=lambda: _env("CONTROL_TOKEN", ""))

    user_agent: str = field(default_factory=lambda: _env("USER_AGENT", "osm-updater/0.1 (+https://github.com/giopera/osm-updater)"))

    @property
    def region_bbox_tuple(self) -> tuple[float, float, float, float]:
        a = [float(x) for x in self.region_bbox.split(",")]
        return a[0], a[1], a[2], a[3]


def load() -> Config:
    return Config()
