"""Tag filters, in the syntax of `osmium tags-filter`.

A subscription lists one or more expressions; an object is kept if any of them
matches. Supported forms (a subset of osmium's syntax):

    amenity                       any object with the key
    n/amenity=charging_station    nodes only (types: any of n, w, r; default nwr)
    nwr/shop=bakery,pastry        one of several values
    w/highway=*                   same as `w/highway`

The same strings are passed unchanged to `osmium tags-filter` for imports, used
in Python to filter replication diffs and turned into SQL for the feed views.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Iterable, Mapping

from psycopg import sql

_RE = re.compile(r"^(?:(?P<types>[nwr]{1,3})/)?(?P<key>[^=/,!*\s][^=/,!*]*?)(?:=(?P<values>[^=]+))?$")


@dataclass(frozen=True)
class Filter:
    types: frozenset[str]
    key: str
    values: frozenset[str] | None  # None = any value

    def matches(self, osm_type: str, tags: Mapping[str, str]) -> bool:
        if osm_type not in self.types or self.key not in tags:
            return False
        return self.values is None or tags[self.key] in self.values

    def covers(self, other: "Filter") -> bool:
        """True if every object matched by `other` is also matched by this filter."""
        return (self.key == other.key and other.types <= self.types
                and (self.values is None or (other.values is not None and other.values <= self.values)))

    def canonical(self) -> str:
        t = "".join(c for c in "nwr" if c in self.types)
        v = "" if self.values is None else "=" + ",".join(sorted(self.values))
        return f"{t}/{self.key}{v}"

    def sql(self) -> sql.Composable:
        parts = [sql.SQL("osm_type = ANY({})").format(sql.Literal(sorted(self.types)))] if len(self.types) < 3 else []
        if self.values is None:
            parts.append(sql.SQL("tags ? {}").format(sql.Literal(self.key)))
        else:
            parts.append(sql.SQL("tags ->> {} = ANY({})").format(sql.Literal(self.key), sql.Literal(sorted(self.values))))
        return sql.SQL("(") + sql.SQL(" AND ").join(parts) + sql.SQL(")")


def parse(expr: str) -> Filter:
    m = _RE.match(expr.strip())
    if not m:
        raise ValueError(f"invalid filter {expr!r}: use [nwr/]key[=value[,value...]]")
    values = m["values"]
    vals = None if values in (None, "*") else frozenset(v.strip() for v in values.split(",") if v.strip())
    if vals is not None and not vals:
        raise ValueError(f"invalid filter {expr!r}: empty value list")
    return Filter(frozenset(m["types"] or "nwr"), m["key"].strip(), vals)


def parse_all(exprs: Iterable[str]) -> list[Filter]:
    out = [parse(e) for e in exprs]
    if not out:
        raise ValueError("at least one filter is required")
    return out


def matches_any(filters: Iterable[Filter], osm_type: str, tags: Mapping[str, str]) -> bool:
    return any(f.matches(osm_type, tags) for f in filters)


def covered(new: Iterable[Filter], existing: Iterable[Filter]) -> bool:
    existing = list(existing)
    return all(any(e.covers(f) for e in existing) for f in new)


def union(filter_lists: Iterable[Iterable[Filter]]) -> list[Filter]:
    """Union of several filter lists, without filters covered by another one."""
    flat = list(dict.fromkeys(f for fl in filter_lists for f in fl))
    return [f for i, f in enumerate(flat)
            if not any(g.covers(f) and (g != f) and (not f.covers(g) or j < i) for j, g in enumerate(flat))]


def where(filters: Iterable[Filter]) -> sql.Composable:
    filters = list(filters)
    if not filters:
        return sql.SQL("false")
    return sql.SQL(" OR ").join(f.sql() for f in filters)
