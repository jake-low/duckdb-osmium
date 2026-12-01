#!/usr/bin/env python3
"""
Compute expected values for test/sql/large_file.test using pyosmium.

This reads an OSM file independently using pyosmium, builds the same sets
of rows that the extension should emit for the queries in large_file.test,
and emits row counts and md5 hashes of their tags, metadata, members, and
geometries.

Usage: uv run --with osmium test/fingerprint.py test/data/manhattan.osm.pbf
"""

import hashlib
import sys

import osmium


def md5(lines):
    return hashlib.md5("\n".join(sorted(lines)).encode()).hexdigest()


def fmt(v):
    # match DuckDB's formatting of doubles, which drops a trailing ".0"
    s = repr(v)
    return s[:-2] if s.endswith(".0") else s


def coords(locs):
    return ", ".join(f"{fmt(loc.lon)} {fmt(loc.lat)}" for loc in locs)


def dedup(locs):
    # libosmium drops consecutive duplicate locations when building geometries
    out = []
    for loc in locs:
        if not out or (loc.x, loc.y) != (out[-1].x, out[-1].y):
            out.append(loc)
    return out


def signed_area(locs):
    return 0.5 * sum(a.lon * b.lat - b.lon * a.lat for a, b in zip(locs, locs[1:]))


def tags_line(obj, type_):
    tags = sorted(f"{t.k}={t.v}" for t in obj.tags)
    return f"{type_}:{obj.id}:" + ";".join(tags)


def meta_line(obj, type_):
    fields = [obj.version, obj.changeset, obj.uid, obj.user, int(obj.timestamp.timestamp())]
    return f"{type_}:{obj.id}:" + ":".join(str(f) if f else "NULL" for f in fields)


TYPE_NAMES = {"n": "node", "w": "way", "r": "relation"}

counts = {}
tags, meta, members, points, lines, areas = [], [], [], [], [], []


def count(kind, type_):
    counts[(kind, type_)] = counts.get((kind, type_), 0) + 1


for obj in osmium.FileProcessor(sys.argv[1]).with_locations():
    if obj.is_node():
        count("node", "node")
        tags.append(tags_line(obj, "node"))
        meta.append(meta_line(obj, "node"))
        points.append(f"{obj.id}:POINT ({coords([obj.location])})")

    elif obj.is_way():
        tags.append(tags_line(obj, "way"))
        meta.append(meta_line(obj, "way"))

        nodes = list(obj.nodes)
        closed = len(nodes) >= 4 and nodes[0].ref == nodes[-1].ref
        area_tag = obj.tags.get("area")
        is_line = not closed or area_tag != "yes"
        is_area = closed and area_tag != "no"

        valid = all(n.location.valid() for n in nodes)
        locs = dedup([n.location for n in nodes]) if valid else []

        if is_line:
            count("line", "way")
            if len(locs) >= 2:
                lines.append(f"{obj.id}:LINESTRING ({coords(locs)})")
        if is_area:
            count("area", "way")
            if len(locs) >= 4:
                ring = locs if signed_area(locs) >= 0 else locs[::-1]
                areas.append(f"{obj.id}:POLYGON (({coords(ring)}))")

    elif obj.is_relation():
        tags.append(tags_line(obj, "relation"))
        meta.append(meta_line(obj, "relation"))
        if obj.tags.get("type") in ("multipolygon", "boundary"):
            count("area", "relation")
        else:
            count("relation", "relation")
            parts = [f"{TYPE_NAMES[m.type]}{m.ref}@{m.role}" for m in obj.members]
            members.append(f"{obj.id}:" + ",".join(parts))

for (kind, type_), n in sorted(counts.items()):
    print(f"{kind}\t{type_}\t{n}")
print()
print("tags    ", md5(tags))
print("meta    ", md5(meta))
print("members ", md5(members))
print("points  ", md5(points))
print("lines   ", md5(lines))
print("areas   ", md5(areas))
