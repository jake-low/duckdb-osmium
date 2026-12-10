# Changelog

## v0.6.1

Released 2026-12-10.

- Push down weaker superset conditions for tag filters that can't be applied
  exactly, allowing rows that can't possibly match the filter to be skipped
  (improving performance). DuckDB still applies the original filter to the
  returned rows in these cases, so the results are always correct.
- Match tag predicates against an element's tags in a single pass, instead of
  one pass per tag key.
- Add custom `EXPLAIN` output showing the filters pushed into the scan (kinds,
  types, IDs, tag filters, tag count).

## v0.6.0

Released 2026-12-01.

- Add support for DuckDB v2.0.0
- Implement predicate pushdown for type and id columns
- Remove an unnecessary copy when constructing geometries
- Skip reading medatata from PBF elements unless it's needed by the query
- Don't materialize refs/ref_types/ref_roles when they aren't projected
- Emit untagged nodes too
- Add pushdown support for cardinality(tags) > 0 and similar predicates
- Fix multipolygon rows omitting type tag when geometry is projected
- Fix UB memory access when checking ways with zero nodes
- Expand test coverage (geometry tests, large file tests, PBF format tests)

## v0.5.2

Released 2026-08-14.

- Fix incorrect results when one query scans the same file twice with different
  filters (e.g. using a UNION ALL or similar set operator).
- Discard osmium index from cache if OSM PBF file is modified after opening
- Report osmium index size to DuckDB so it can manage the LRU cache better
- Check in read/scan loops to see if query has been cancelled and abort.
  This means Ctrl-C on a query works immediately.
- Merge multiple kind conjuncts together (instead of using incorrect
  last-one-wins semantics)

## v0.5.1

Released 2026-07-24.

- Added support for DuckDB v1.5.5

## v0.5.0

Released 2026-07-22.

- Expose metadata columns (version, timestamp, changeset, uid, username) when they
  are present in the OSM PBF file.
- Emit NULL geometries for elements whose geometry can't be constructed. Previously,
  these rows were silently skipped, leading to surprising results (like the fact that
  SELECT count(id) and SELECT count(geometry) could return different row counts).

## v0.4.2

Released 2026-07-09.

- Added support for DuckDB v1.5.4
- Fixed line and area handling to skip elements with incomplete geometries
  (rather than aborting the query when they are encountered)

## v0.4.1

Released 2026-06-06.

- Added support for DuckDB v1.5.3

## v0.4.0

Released 2026-05-01.

- Ensure that output polygons always follow OGC winding order (CCW exterior rings).
  Previously, polygons derived from closed ways would follow whatever direction
  they were drawn in the raw OSM data.

## v0.3.1

Released 2026-04-20.

- Added support for DuckDB v1.5.2

## v0.3.0

Released 2026-04-05.

- Added pushdown for `OR` conjunctions. This means `WHERE` clauses like
  `tags['foo'] == 'bar' OR tags['baz'] IS NOT NULL` and similar can be
  executed efficiently.

## v0.2.0

Released 2026-04-02.

- Added pushdown for `tags['key'] IN ('val1', 'val2')` style predicates,
  making them more performant

## v0.1.1

Released 2026-04-01.

- Fixed builds on Windows

## v0.1.0

Released 2026-03-28. Initial public release.
