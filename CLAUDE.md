# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

**How to read this file.** It is an index of invariants — the rules that are not
recoverable by reading one file, and the traps whose failure mode is silent. The
*reasoning* behind each lives in the doc comment at the named symbol, or in
`docs/`. When they disagree, the code is right; fix this file.

## Project Overview

Rewrite of [gugik2osm](https://github.com/openstreetmap-polska/gugik2osm) — compares
Polish government registry data (addresses from PRG, buildings from BDOT10k and
EGIB) with OpenStreetMap and generates GeoJSON packages for import into JOSM.

## Build & Test Commands

```bash
cargo build           # first build is slow: DuckDB + RocksDB compile from source
cargo test            # run all tests
cargo test <name>     # single test by name
cargo clippy          # lint
cargo fmt -- --check  # check formatting
cargo build --profile profiling   # release + debug symbols for samply/perf
```

Needs **CMake plus Ninja or GNU Make** on `PATH`. No external DuckDB/RocksDB
installation — both are bundled.

**Gotcha — two separate jemallocs, each fragile in a different way.** DuckDB's
bundled copy renames its API to `duckdb_je_*` and serves DuckDB only;
`rust-rocksdb`'s `jemalloc` feature pulls an *unprefixed* build whose
`malloc`/`free` override glibc's, backing RocksDB, Rust's `alloc`, and
everything non-DuckDB. Five load-bearing points:

1. **The `duckdb` git dep is deliberate; reverting it to crates.io silently
   drops DuckDB's jemalloc.** jemalloc lives in the `duckdb-sources` submodule,
   which the published crate `exclude`s, and the `bundled` amalgamation backend
   has no jemalloc sources at all. Only `bundled-cmake` has it, and it *requires*
   a git checkout. The tag pins a published release (`v1.20001.0`, DuckDB 2.0.1) — the git
   source buys the build backend and nothing else.
   `bundled-cmake` is marked experimental upstream.
2. **The dev-dependency must name the same source as the normal dependency.**
   Two packages both declaring `links = "duckdb"` is a hard cargo error.
3. **Neither flag errors on an unsupported platform; both go quiet.** On macOS a
   build succeeds with neither engine on jemalloc and says nothing. The only
   proof is symbols in the built binary — `duckdb_je_malloc` (DuckDB),
   `_rjem_je_*` (RocksDB) — never a config setting or a log line.
4. **`bundled-cmake` statically links the parquet extension.** This removes a
   runtime autoload dependency rather than changing behaviour.
   `DUCKDB_DISABLE_JEMALLOC=1` is the escape hatch for the DuckDB side only.
5. **Runtime options are split the same way, silently.** `MALLOC_CONF` (the
   unit's tuning line) reaches only the unprefixed jemalloc; DuckDB's reads
   `DUCKDB_JE_MALLOC_CONF` and otherwise runs on options it compiles in. A
   DuckDB option set through `MALLOC_CONF` is ignored with no warning.
   Reasoning on `example.service`.

**Gotcha — DuckDB's version stamp is the extension repository path.** DuckDB
derives its version from `git describe`, which fails in cargo's tagless checkout,
and then continues as the dummy **`v0.0.1`** with only a `message(WARNING)`.
Since the version string *is* the extension repository path, `INSTALL spatial`
404s, and that is in the default `duckdb_init_commands`, so *every* CLI command
and hundreds of tests fail from this one cause. Two things:

1. **duckdb-rs `v1.20000.1`+ stamps it itself**: its bundled-cmake build script
   passes `DUCKDB_EXPLICIT_VERSION`, derived from the crate version
   (`1.20001.x` ⇒ `v2.0.1`, overridable with `DUCKDB_VERSION`), on every build.
   Up to 1.10506 this project forced it with a CMake toolchain file
   (`cmake/duckdb_version.cmake` via `.cargo/config.toml`), which had to move in
   lockstep with the tag and did not trigger a rebuild when edited; both are
   gone. `db::tests::duckdb_reports_a_real_version_so_extensions_resolve` is
   still the guard, and pins the *shape*, so a routine bump needs no test edit.
2. **`spatial` cannot be statically linked.** Only DuckDB's *in-tree* extensions
   can be; `spatial` is out-of-tree and `bundled-cmake` panics on the mechanism
   that would pull it in. So a correct version stamp is non-negotiable. Since
   DuckDB 2.0, installing at all also needs the `duckdb_loadable_extensions`
   and `duckdb_httplib` libraries linked, which duckdb-rs `v1.20000.0` did not
   do and `v1.20000.1` does.

## Architecture

**Tech stack:** Rust + DuckDB (embedded, file-based) + RocksDB (KV store). Single
binary, easy to deploy.

**CLI commands** (`cargo run -- <command>`):

- `import <source>` — bulk-load (OSM from PBF, PRG from ZIP via `--file`/`--terc-file`,
  BDOT10k/EGIB from GeoParquet)
- `update <source>` — incremental (OSM minutely replication, re-download gov datasets)
- `compare <target>` — write the precomputed `*_unmatched` serving tables.
  Targets: `buildings`, `addresses`, `full`
- `queue <action>` — operate on the `match_dirty_cells` queue offline (requires
  exclusive DB access — never against a database a `run` server also has open).
  `reconcile` re-enqueues every live cell; `drain` runs the per-cell recompute
  until empty
- `reports <action>` — manage user reports offline: `list`, `revoke`,
  `reconcile`, `export`/`import` (JSONL). A revoke/expire only reaches the
  serving tables after a drain
- `tiles <action>` — operate on the persistent rendered-tile store (requires
  exclusive DB access, same caveat as `queue drain`). `warm` pre-renders every
  z12–z14 tile the data covers (list derived from `cell_totals`, not a bbox, so
  sea and border tiles are skipped; already-stored tiles are skipped too, so an
  interrupted warm resumes); `clear` empties it
- `kv compact` — rewrite the OSM RocksDB families into their compacted shape,
  the same step `import osm` ends with (requires exclusive access). For a store
  imported before that step existed; changes no data
- `db copy <dest>` — rewrite the DuckDB database into a new file (requires
  exclusive access; the operator swaps it in with the service stopped). The only
  way to reach a newer storage version: `storage_compatibility_version` applies
  when a file is *created*, never to an existing one, and `import` rebuilds
  tables, not the file. Also drops accumulated free blocks. Deliberately not
  `COPY FROM DATABASE`, which grows every RTREE row by row and scrambles row
  order under `preserve_insertion_order = false` — reasons on `src/db_copy.rs`.
  RocksDB is not copied
- `db reindex` — drop and rebuild every RTREE index in place (requires
  exclusive access; seconds per index, no data changes). The only way an
  existing database picks up `db::RTREE_MIN_NODE_CAPACITY`, since `db copy`
  replays each index's stored DDL; also shrinks indexes grown by weeks of
  writes. See the gotcha under *Storage and schema*
- `run` — HTTP service (`/health`, `/status`, `/tiles/{z}/{x}/{y}`, `/package`
  (a `bbox`, a POSTed polygon, or `?relation=<id>` — an OSM relation's area
  assembled from RocksDB by `osm::boundary`, all-or-nothing, with its own
  `max_relation_area_sq_deg` limit), `/updates`, `/stats` + `/stats/areas` +
  `/stats/units` (the `stats.html` page's data, queried per request, cached
  only by HTTP `max-age`), `POST /report`,
  `/josm_plugins/v2/nearest_building` — a compatibility endpoint for
  josm-plbuildings-server, shape pinned in `server::josm_plugins`) plus
  background update, drain, tile-refresh and reconcile jobs

**Storage:** DuckDB for geospatial queries and processed data; RocksDB for raw
OSM node coordinates and structural mappings (way node refs, relation members,
reverse indexes).

**Key design decisions** (see `adr/`): DuckDB for geospatial + file-based storage
(ADR-002); API returns GeoJSON, not OSM XML (ADR-003); single multithreaded
process, since DuckDB has no multi-writer support.

### Government-dataset updates

A refresh stages a snapshot in `<table>__staging`, diffs it against the live
table, and applies only the delta. The delta, the `dataset_refreshes` row and the
per-tile `dataset_change_areas` rows all commit in one transaction; change areas
are written **before** the delta, because they read the pre-update geometry of
removed/modified rows out of the live table.

**Gotcha — a refresh downloads *before* it takes `refresh_lock`, and its
timeout covers the download.** `server::jobs::dataset_update` runs
`update::fetch` (HEAD check, download, PRG's TERC) holding neither the lock
nor a pool connection, then `update::apply` under the lock. GUGiK throttles
each connection to ~0.55 MB/s (measured 2026-12-21), so a 2 GB snapshot is
~1 h of the run. Under the lock, the second source's download queued behind
the first one's whole refresh on a timeout clock that started at the tick, and
BDOT10k timed out four days running without reaching staging. Three things:
**(1)** the download polls `is_cancelled` (`download::download_file_cancellable`),
so a timed-out job stops mid-transfer instead of finishing a file it then
discards; **(2)** `update::Fetched` owns the file and deletes it on drop, because
a file left in `download_dir` is *reused by name* on the next run, without
fetching; **(3)** `config::DATASET_UPDATE_TIMEOUT_SECONDS` (4 h) has to outlast a
*slow* download. A *stalled* one is the read timeout's job, not this one's.

**Gotcha — `dataset_change_areas` is read by `/tiles`, and three numbers in
three files have to stay ordered.** `server::tiles::agg_bin_ctes` LEFT JOINs it
into every z5–z11 tile as a per-bin, per-source `ts_*` timestamp, which the
frontend compares against its own window. So: the longest window in
`web/app.js`'s `CHANGES_WINDOWS` (7 d) ≤ `[changes] max_age_days` (7) ≤
`[jobs.retention_prune] change_areas_days` (90). Violate the second inequality
and nothing errors — the overlay just goes blind for the tail of the window it
still advertises. The first is now enforced at runtime instead:
`max_age_days` is published in `/status` and `applyChangesMaxAge` hides any
preset longer than it — but only once `/status` has answered, and never
against a server too old to publish it. The first inequality is currently an
**equality**: the "7 dni" preset sits exactly on `max_age_days`, which is the
intended maximum, so
*adding* a longer preset is a config change first — and one that costs every
z5–z11 tile, per the next point, not just this overlay. The window is otherwise
free: it is a paint-time comparison against a raw `ts_*` the tile already
carries, so switching presets costs no refetch and no restyle, and the picked
preset rides in the `layers=` hash entry and `localStorage`, like every other
legend choice (hash > `localStorage` > HTML default; the view options below
persist in `localStorage` alone). Two further consequences:

- **Per-tile cost is linear in `max_age_days` and independent of the tile.**
  The table has no index and no useful cell ordering (`insert_change_areas`
  writes via `GROUP BY cell_x, cell_y` under `preserve_insertion_order =
  false`), so the `detected_at` bound is the only pruning there is — zonemaps
  work on it because rows are appended per refresh. Widening `max_age_days`
  slows the **existing grid**, not just the overlay, because the read sits
  inside the main aggregate query. Measured on a 90-day, 3.6M-row table: the
  7-day bound scans 280k rows.
- **`LEFT JOIN`, never a fifth `UNION ALL` branch into `bins`.** A union branch
  *creates* bins, and a bin standing on change data alone has no denominator,
  so `ratio_sql` gives it `RATIO_UNKNOWN` and the frontend paints a cell that
  was not in the grid before. `cell_totals` gets to be a union branch precisely
  because a totals row *is* a denominator. Pinned by
  `tiles::tests::change_rows_in_a_cell_with_no_grid_data_add_no_bin`.

**Gotcha — change detection is configured per source, and each configuration is
a measured choice.** A refresh decides "modified" by joining on the record key
and comparing a *named list* of columns — never a whole-row hash, which cannot
tell a record changing from its *serialization* changing (a routine BDOT10k
re-export rewrote all 16,344,762 rows). Both halves live on `DatasetSpec`
(`src/dataset.rs`): `key_columns` for identity, `compared_columns` +
`compare_geometry` (`GeometryCompare::None` / `Exact` / `Tolerance { metres }`)
for change. The three configurations look inconsistent from outside; each is
deliberate. Measurements:
`docs/superpowers/plans/2026-08-14-key-based-diff.md`,
`docs/egib_geometry_tolerance.md`.

**Gotcha — "modified" has one *definition* and three *expressions*, and the one
the diff runs is not the one that defines it.** All three are generated from the
same `compared_columns` + `compare_geometry`, which is what keeps each source's
measured column choices inherited everywhere for free:

| expression | who runs it | vs. the definition, `None`/`Exact` | `Tolerance` (EGIB) | stability |
|---|---|---|---|---|
| `changed_predicate_sql` | **tests only** — the definition | — | — | — |
| `content_hash_sql` | `update::diff::compute` | differs ⇔ modified | modified ⇒ differs (a prefilter) | transient, per query |
| `content_signature_sql` | `reports::reconcile_source` | differs ⇔ modified | byte-exact, unchanged | **stored in `object_reports`; must never change** |

1. **`changed_predicate_sql` has no production caller and must not be deleted
   as dead code** (it carries `#[cfg_attr(not(test), allow(dead_code))]` saying
   so; only its geometry half, `geometry_changed_sql`, runs, in the tolerance
   diff's stage 2). It is what the other two are correct *against*:
   `dataset::tests::signature_changes_exactly_when_the_diff_says_modified`
   asserts row by row that both differ exactly when it does. Delete it and the
   remaining two are pinned only to each other, free to drift together in
   silence. **For `Tolerance` the equivalences become implications**, each
   pinned row by row: the hash never hides a flagged row
   (`the_tolerance_prefilter_never_hides_a_row_the_definition_flags`), the
   two-stage diff equals the definition
   (`diff::tests::the_two_stage_diff_equals_the_definition`), and the
   signature stays byte-exact because the apply rewrites only modified rows —
   not modified ⇒ live bytes untouched ⇒ signature untouched
   (`a_tolerance_refresh_moves_the_signature_only_of_rows_it_rewrites`), so no
   migration. PRG's and BDOT10k's SQL is pinned byte-identical to before
   (`exact_and_ignored_geometry_sql_is_unchanged`, in `dataset` and `diff`).
2. **The diff hashes each side *before* the join** — `(key, hash)` subqueries
   joined on the key, never `JOIN ... WHERE changed_predicate`, which would drag
   every compared column (EGIB's 17.6M polygons included) through the hash join
   as payload. That was the `Out of Memory Error` of 2026-09-12. The subqueries
   must stay **inline**: materializing them into temp tables gives back the
   entire win (measured). Only `diff_modified` needs it — the two `ANTI JOIN`s
   already project keys alone. Pinned structurally by
   `diff::tests::the_modified_diff_hashes_each_side_before_joining`, because the
   answer is identical either way and no functional test can see the difference.
   **`Tolerance` keeps that shape for stage 1**, writing the differing keys to
   `diff_modified_candidates` with an attrs-changed flag (`content_hash_sql` is a
   struct of two digests for exactly this); stage 2 joins geometry back **only
   for the geometry-only candidates**. Materializing that key set is fine;
   materializing either full side is the trap above.
3. **This is still not a whole-row hash**, the thing the paragraph above
   forbids. It hashes exactly the curated `compared_columns`, so BDOT10k's
   geometry churn stays excluded —
   `dataset::tests::bdot10k_predicate_does_not_mention_geometry` checks
   `content_hash_sql` alongside the predicate, and it is the half that bites,
   being the expression that actually runs.
4. **A 64-bit hash is sound here because the bound is per-key, not birthday.**
   Two digests are only ever compared for records that already matched on the
   key, so a missed modification needs one specific pair to collide: 2^-64 per
   record, not `n^2 / 2^65` over the table.
5. **`content_signature_sql` is deliberately not reused for the diff.** It is
   `md5(concat(..., hex(ST_AsWKB(geom))))`, documented as `O(active reports)`
   and never `O(source table)` — but the real reason is that its value is
   persisted, so it must stay byte-stable across releases forever. `hash()` is
   DuckDB's internal hash with no such promise, which costs nothing inside one
   query and would be a trap if the two shared an expression.

- **BDOT10k — `GeometryCompare::None`.** BDOT10k periodically re-serializes
  every geometry wholesale (0.94%, 4.5%, then **100%** of rows across measured
  snapshot pairs). Re-serialized bytes are indistinguishable from real movement.
  Accepted cost: a geometry-only edit with no `WERSJA` bump and no attribute
  change is missed until that record next changes. **The comparison is `IS
  DISTINCT FROM`, never `>`** — attributes change *without* a `WERSJA` bump
  (6,395 records in one pair, including 64 `KATEGORIAISTNIENIA` transitions that
  `rule::BDOT10K_EKSPLOATOWANY_FILTER` gates on), so `>` would miss them entirely.
- **PRG — the version columns are excluded.** PRG bulk-republishes by gmina:
  `wersja_id` moved 34–147× more often than any content changed (149,198 version
  bumps vs 1,012 real changes in one pair). `poczatek_wersji_obiektu` moves in
  exact lockstep with it (0 disagreements in 8.6M records), so adding *it*
  silently reinstates the churn. `wersja_id` is still load-bearing as
  `deduplicate_by_key`'s ordering column, nothing else. `teryt_miejscowosc` is
  compared for a non-obvious reason: it selects which `street_name_mappings` row
  applies, so a change to it rewrites the exported `addr:street` *and* can flip
  the address between matched and unmatched. `miejscowosc` is a match input too,
  via the locality rule for streetless addresses.
- **EGIB — `czas_pozyskania` (99.7% churn per export) and `pozostale_atrybuty`
  (32.8%, carries a per-export `gml_id`) are excluded**, and geometry is *not*
  optional: 617,207 records have all three compared attributes NULL, so geometry
  is their only signal. **It is compared with a 2 cm tolerance
  (`EGIB_GEOMETRY_TOLERANCE_M`), not byte for byte**: GUGiK re-serializes whole
  powiats at a different coordinate precision between exports, which read as
  ~3.1M of 17.6M rows modified a day and 5.5–6.5 h applies. Modified ⇔ structure
  changed (type, parts, rings, vertices per ring) or some vertex moved ≥ 2 cm,
  paired in `ST_Points` order and measured by latitude-scaled degree deltas
  (never `ST_Distance_Sphere`/`_Spheroid` — `geometry_always_xy`, as for area).
  Four things: **(1)** not rounding — that flags any vertex near a grid line
  however small the move (7 decimals still flags ~10% of the noise); **(2)** the
  prefilter snaps to 1e-7° and is sound only while the tolerance ≥ the cell
  diagonal (≤ 1.33 cm in Poland) — `the_tolerance_covers_the_prefilter_grid_diagonal`
  computes it; **(3)** served geometry stays raw: an unmodified row keeps the
  previous export's bytes, within 2 cm of the latest; **(4)** `import egib`
  rebuilds from raw bytes, so it still expires reports on noise — accepted for
  a manual rebuild. Any byte comparison is `ST_AsWKB(...)`, never bare
  `GEOMETRY` (24.18s vs 2.50s for the identical answer).

**Gotcha — the key diff needs a non-null, unique key, and nothing at diff time
can check that.** `update::diff::compute` joins with plain equality. A NULL key
never matches itself, so a NULL-keyed record lands in *both* `diff_added` and
`diff_removed`, and the apply then deletes nothing and inserts nothing —
silently, forever. This was real: EGIB shipped 210,080 NULL `id_budynku` rows
(1.2%). A duplicate key fans the join out instead. Both guarantees are
established **at load and only there**: `dataset::non_null_key_sql` inside the
load SELECT (with `null_key_sql`, its exact complement, for the skip count) and
`dataset::deduplicate_by_key` after the table is built. All three loaders do
both — PRG included, whose `lokalny_id` is unique in four of five national
snapshots but not the fifth.

**Gotcha — a value derived outside `compared_columns` never self-heals.**
`centroid` (`DatasetSpec::with_centroid_select`), `rodzaj_kod`
(`mappings::egib::RODZAJ_KOD_CASE_SQL`) and PRG's `ULICA_PREFIX_STRIP_SQL` are
recomputed for every *staged* row, so a record modified for some other reason
picks up a new expression — but an **unmodified record keeps its old value
forever**. Editing any of them requires a re-import, not a refresh.
`ULICA_PREFIX_STRIP_SQL` is the mild case (`ulica` is compared, so an edit
surfaces as an ordinary modification and self-heals per record); BDOT10k is the
sharp one, since geometry is outside its predicate too.
`update::dataset::check_column_shapes_match` compares staging and live column
lists (**ordered** — the apply's `INSERT ... SELECT s.*` is positional, so a
reordering is as fatal as an addition) and bails before the diff runs. It
compares **types as well as names**, which guards something the apply itself
would survive: a positional `INSERT` simply coerces, but the diff no longer
coerces either, since `content_hash_sql` hashes a `DOUBLE` 1.0 differently from
an `INTEGER` 1 where row-wise `IS DISTINCT FROM` called them equal. Unguarded,
a loader that retyped a compared column would report every row in the source as
modified — a national rewrite dirtying every z14 cell, with nothing naming the
cause. It compares the declared type strings exactly, so an integer *width*
change trips it too, and must: `hash()` of a negative value differs between
`INTEGER` and `BIGINT` (`TINYINT`/`SMALLINT`/`INTEGER` agree, and so do
positive values; same on DuckDB 1.5.5 and 2.0).

### The match rule and its three vetoes

**Gotcha — the match rule has one home.** The predicate deciding whether a
government object is "matched" lives in `src/compare/rule.rs`. The per-cell
incremental recompute (`compare::incremental::recompute_cell_in_txn`) and the
full **building** compare (`compare::buildings::compare_buildings`) both call
`rule::unmatched_buildings_sql`, sharing the actual predicate text. The full
**address** compare (`compare::addresses::compare_addresses`) uses its own
grid-key SQL for performance and so restates the predicate — but it must never
re-derive what it *does* share: both distance constants
(`MATCH_DISTANCE_METERS`, `NAME_MATCH_DISTANCE_METERS`), `normalized_name_sql`,
and the street-resolution builders in `mappings::street_names`.
`addresses::full_and_per_cell_paths_agree` pins the two paths, and its fixture
must exercise every branch *and its negative* — two paths that both dropped a
rule would agree perfectly and pass. `compare::full_vs_incremental_equivalence`
pins full `compare` against reconcile+drain end-to-end. **Never re-derive the
match distance or the containment condition anywhere else.**

**Gotcha — the former-building suppression veto, layered on the match rule.**
`osm_former_buildings` holds OSM ways/relations tagged with a lifecycle-prefixed
building key (`demolished:building`, `ruins:building`, …) — OSM's record that a
building here is gone — and `rule::unmatched_buildings_sql` excludes a government
building it substantially overlaps.

1. **The key list has one home**, `osm::lifecycle::LIFECYCLE_BUILDING_KEYS`
   (18 keys, in priority order — 24 Polish ways carry more than one).
   `import osm` reads it as a DuckDB list literal, `update osm` as plain Rust
   (`lifecycle::key_of`); `osm::lifecycle::tests::matched_key_sql_agrees_with_key_of`
   is the only thing pinning the two extractions together. The disjointness half
   — an object also carrying a live `building` key is a standing building, not a
   former one — has one home per language for the same reason. **Keep them
   composed, not split:** the parity test pairs
   `CASE WHEN is_former_building_sql THEN matched_key_sql END` against `key_of`,
   so inlining the disjointness at the call sites instead would spell the rule
   three times with nothing pinning them together, and the test would pass either
   way.
2. **The veto lives only inside `unmatched_buildings_sql`** (via the shared
   `former_building_covers_sql` builder, whose sibling `osm_building_covers_sql`
   holds the live-`osm_buildings` half), so both compare paths inherit it. It
   uses its own constant, `FORMER_BUILDING_MIN_OVERLAP_FRACTION`, deliberately
   kept separate from `MIN_OVERLAP_FRACTION` even though both are 0.10 — one
   answers "did OSM already map this", the other "is this veto trustworthy
   enough to suppress an import", and they must be free to move apart. The floor
   is not a rounding nicety: 1,228 of 6,088 raw `ST_Intersects` hits nationally
   (20%) are under 2% overlap — party-wall touches and slivers against a
   *neighbouring* demolished building — so a bare `ST_Intersects` veto would
   wrongly suppress those. See `docs/former_buildings.md` and
   `rule.rs`'s `building_barely_touching_former_neighbor_stays_unmatched`.
3. **A suppressed building still counts in `cell_totals`**, unlike a
   `KATEGORIAISTNIENIA`-filtered one: it is comparable and OSM has effectively
   handled it, whereas an `extra_filter`-excluded row is out of comparison
   entirely. `suppressed_buildings_sql` (the mirror of the veto) returns exactly
   the rows the veto removes, so `matched + unmatched + suppressed = total` stays
   exact. Without a separate count every suppressed row would read as `matched`,
   which is precisely the number an operator checks to see whether the feature
   works at all.

   **`suppressed_buildings_sql`'s clause *order* is load-bearing**, and it is why
   it does not share `unmatched_buildings_sql`'s flat shape. It is the one
   predicate run **once over the whole source extent**, so the two clauses meet
   wildly different row counts: the veto is savagely selective (~6k of 16.35M
   rows), while the `osm_buildings` anti-join covers 17.99M rows. Written flat,
   DuckDB plans the anti-join *underneath* the semi-join and the delim machinery
   materializes `b.geom`: **2.18 GB of WKB**, dying with
   `Out of Memory Error` after 71 s having spilled ~15 GB. Building the veto's
   candidates in a CTE first and anti-joining over *those* measures ~4.7 s.
   **The index is a red herring and believing otherwise is the trap:**
   `osm_buildings` is an `RTREE_INDEX_SCAN` in *both* shapes, but its window is
   `Bounds: deferred (from join filter)`, so probing with all of Poland yields a
   whole-country bound that prunes nothing. Only shrinking the probe side works.
   **`MATERIALIZED` is insurance, not the active ingredient — the CTE is**: a
   bare `WITH` plans identically apart from `CTE_SCAN`.
   `rule::tests::suppressed_buildings_predicate_filters_by_the_veto_first` pins
   the order structurally.
4. **`update osm` must maintain `osm_former_buildings` at every site that
   maintains `osm_buildings`** — way/relation delete, and both the changeset and
   *inferred* tag-determination arms of `rebuild_way_geometry` /
   `rebuild_relation_geometry`. The inferred arm is the one to watch: its early
   return must consider the former key too, or a former-building way whose node
   moved keeps a stale pre-move geometry forever. And since it deletes and
   re-inserts, it must re-insert the **stored values**
   (`update::osm::stored_rebuild_tags`), never placeholders: it used to write
   `housenumber = ''` and `building = 'yes'`, so any node move blanked the
   addresses of every building sharing that node, un-matching the PRG addresses
   they covered (303 rows in the local DB after a few days of diffs). `Layer::Buildings` is the
   correct dirty-cell layer (its `flush` maps to `bdot10k` + `egib`).
   `prg_unmatched` is deliberately unreachable from this table — "former building
   ⇒ nearby address is bogus too" needs its own design, not a drive-by wire-up.
5. **`db::create_schema` and `import::osm::reset_osm_tables` both declare this
   table and must agree on its shape.** `create_schema` creates it *without* its
   RTREE index — `create_spatial_indexes` only runs inside `import osm`.

**Gotcha — the user-report veto is a third layer, and its rules are not the
former-building ones repeated.** `object_reports` holds user submissions
(`POST /report`, `src/server/reports.rs`) saying a government object should not
be proposed at all. An `active` report vetoes its object out of
`<source>_unmatched`.

1. **The clause has one home**, `compare::rule::reported_sql`, and unlike the
   former-building pair it is `pub`, because the address full compare
   legitimately restates the surrounding query and splices the same builder in.
   To enumerate its callers, grep — do not trust a count written here:
   `grep -rn 'reported_sql(' src/`. Both rule entry points take a
   `spec: &DatasetSpec` for it, because the source table string is
   `"candidates"` on the incremental path and the spec cannot be recovered from it.
2. **`EXISTS`, never a `LEFT JOIN`.** The table has no UNIQUE constraint, and two
   reports on one object are ordinary rather than an error. Guard:
   `reports::tests::two_reports_on_one_object_still_suppress_exactly_one_row`.
3. **Precedence is OSM-covered → suppressed → reported → unmatched**, and
   `suppressed_buildings_sql` was deliberately left alone: a row that is both
   former-covered and reported counts as *suppressed*, which keeps that count's
   definition byte-identical and the four categories disjoint.
   `reported_buildings_sql` follows the **CTE-first** shape for exactly the
   reason documented above — it runs once over the national extent.
4. **A reported object stays in `cell_totals`.** The denominator is "objects that
   could be imported here", not "objects currently offered".
5. **Expiry reuses the diff's own notion of change, and that is the whole
   design.** `DatasetSpec::content_signature_sql` is built from the same
   `compared_columns` + `compare_geometry` as `changed_predicate_sql`, so "has
   this record changed" has one answer for both, and each source's measured
   column choices are inherited for free (PRG ignores its version churn, so a
   gmina bulk-republish expires nothing; BDOT10k includes `WERSJA` but not
   geometry, so a bump does expire — precisely the "new version ⇒ importable
   again" behaviour). `dataset::tests::signature_changes_exactly_when_the_diff_says_modified`
   pins them together. EGIB's tolerance needed no signature change: it is
   compared against the *live* row, which a sub-tolerance re-serialization
   never rewrites. It hashes the *curated* compared set for
   `O(active reports)` rows, never `O(source table)` — do not widen it.
6. **`reconcile_source` has four call sites and the `import` one is not
   redundant**: `update::dataset::refresh` (inside the apply transaction), every
   `import` arm (a re-import rebuilds the table with *no diff at all*), `reports
   reconcile`, and `server::jobs::reports_reconcile` (off by default). It
   enqueues dirty cells **before** the status `UPDATE`s — the same
   read-before-write ordering `update::changeset::insert_change_areas` needs.
7. **BDOT10k's key forced a serving-table change.** `bdot10k_unmatched` carried
   only `LOKALNYID`, which is not guaranteed unique, so a client could not name a
   complete identity; `PRZESTRZENNAZW` is now carried through
   `compare::columns::classification_columns`, the schema and `BUILDINGS_MVT_SQL`.
   The frontend reads it as key material only — `POPUP_HIDDEN_ATTRIBUTES` in
   `web/app.js` keeps it out of the displayed attribute list.
8. **A vetoed object is still visible — on the `*_all` layers, and only there.**
   The veto removes it from `<source>_unmatched`, so it leaves the
   `buildings`/`addresses` tile layers entirely; the "wszystkie" layers read the
   raw government tables and still draw it, where it was indistinguishable from a
   record OSM already has. `ALL_ADDRESSES_MVT_SQL`/`ALL_BUILDINGS_MVT_SQL`
   therefore carry a `reported` attribute built from the same `reported_sql` the
   compare paths negate, and `web/app.js`'s `featureStatus` turns it into a
   "Zgłoszony" chip. Three traps: it is `CASE WHEN … THEN TRUE END` so `ST_AsMVT`
   drops it on unreported features — but the *key* still enters the layer
   dictionary, so a test grepping tile bytes for `"reported"` passes with nothing
   reported (`all_buildings_sql`/`all_addresses_sql` take a `projection` seam so
   tests read the flag per row); the two source scans had to move into
   `MATERIALIZED` CTEs, since a correlated `EXISTS` alongside the spatial filter
   lets the optimizer re-plan the RTREE scan into a SEQ_SCAN; and this needs **no
   migration at all**, being computed at read time.

Two things `object_reports` is alone in. It is **the only table that cannot be
reconstructed from an external source** — everything else is an `import full`
away — so `reports export`/`import` (JSONL) is part of the feature; `import`
reallocates ids from the current maximum, so a round trip is faithful in content
but not in id. And it is the only endpoint where an **anonymous client writes
rows that change what every other user sees**, with — by explicit decision — no
rate limit and **nothing identifying the submitter stored: no address, no hash of
one, no `User-Agent`**. So `server::mod`'s `axum::serve(listener, app)` must stay
as it is (no `into_make_service_with_connect_info`, no `X-Forwarded-For`), and
cleanup after an abusive burst is time-scoped rather than actor-scoped:
`reports revoke --since <ts> [--source S]`, with `reports.enabled = false` as the
immediate stop.

**Gotcha — the backup job exists because a cron job cannot do it, and "wrote a
file" is not where it ends.** `server::jobs::backup` dumps `object_reports` to a
directory on a schedule. DuckDB lets one process hold the database file and
`run` holds it read-write, so an external `reports export` against the live file
does not produce a stale dump — it cannot open the database at all, and neither
can a *read-only* open (`IO Error: Could not set lock on file`). That is the
whole reason this is a job and not a line in crontab. Four things:

1. **The dump format has one home**, `reports::export_to_string`, called by both
   the CLI arm and the job, because `reports::import_rows` is the tested inverse
   of *that* text and a second serializer would drift from it silently — with
   the symptom arriving at restore time.
2. **A dated file is written only when the content changed**, so an hourly job
   does not bury the directory in identical copies and a listing shows when
   something actually happened. That rule makes the prune's exemption
   load-bearing: **the newest dump is never pruned whatever its age**, or a
   table nobody reported against for `keep_days` would delete its only copy.
   `the_newest_dump_is_never_pruned_however_old_it_is` pins it.
3. **Every file is written to a temporary and renamed into place**, since the
   directory is served over HTTP while the job runs; and the temporary's suffix
   deliberately does not end in `.jsonl`, so a half-written file can never be
   picked up as the newest dump or pruned as a real one. `reports-latest.jsonl`
   shares the prefix *and* the extension with the dated files, so every scan
   excludes it by name — let it through and it sorts last, becoming the "newest
   dump" for both the comparison and the prune.
4. **Exposure is the reverse proxy's job, not this server's.** The dump is
   public because nothing identifying the submitter is stored (see above), and
   serving it from Caddy keeps it reachable while this process is down — which
   is when it is wanted. Writing the file is also not yet a backup: it sits on
   the same host as the database, so something off-host has to pull it.

**Gotcha — BDOT10k buildings are pre-filtered by `KATEGORIAISTNIENIA` inside the
shared match rule, not at import.** `rule::unmatched_buildings_sql` takes an
`extra_filter`; both bdot10k paths pass `rule::BDOT10K_EKSPLOATOWANY_FILTER`, so
a row whose category is `w budowie`, `nieczynny` or `zniszczony` counts as
neither matched *nor* unmatched — excluded from comparison entirely. EGIB has no
equivalent column and passes `None`. The raw `bdot10k_buildings` table is
untouched: this is a compare-time filter, unlike invalid-geometry filtering,
which deletes rows at import.

### Precomputed unmatched serving

`compare` writes unmatched government objects into `bdot10k_unmatched` /
`egib_unmatched` / `prg_unmatched`, and `/tiles` + `/package` read those directly
instead of comparing live. Between full runs, each producer enqueues the z14
cells it touched into `match_dirty_cells`, and the `match_refresh` job drains
that queue by recomputing just those cells.

The same cell coordinates key the *tile* queue (`tile_dirty_cells`), which is
what makes precomputed tiles possible at all: `match_dirty_cells` is already
keyed on the z14 XYZ tile numbers `/tiles/14/x/y` uses, so "which tiles just
went stale" is a bit shift away from work the write path already did. See the
tile-invalidation gotcha under *Serving, caching and the HTTP layer*.

**Gotcha — serving tables store rows, not id references.** They copy the columns
needed to render a feature instead of pointing back at the source by id or
rowid. BDOT10k's identity is the composite `(PRZESTRZENNAZW, LOKALNYID)`, and
DuckDB rowids aren't stable across the DELETE+INSERT every recompute does — so id
references would go stale silently. (Measured on the live national table:
`LOKALNYID` alone happens to be unique across all 16,351,813 rows. Nothing in the
schema or the export *guarantees* that, `key_columns` declares the composite, and
the raw pre-dedup export does carry duplicate composite keys.) Recompute is always
DELETE-then-INSERT for the affected cell, never an in-place UPDATE.

**Gotcha — bdot10k/egib's representative point is a stored column, not
computed.** Both tables carry a `centroid GEOMETRY`, populated by their
`load_into` and RTREE-indexed like `geom`. Every consumer reads this column
instead of computing `ST_Centroid(geom)` inline — **an RTREE index cannot be used
through a function wrapped around the indexed column**, which was the root cause
of the full-table-scan bottleneck (`docs/per_cell_recompute_full_scan.md`; fix
measured in `docs/centroid_index_measured.md`, ~10–100× per z14 cell). The column
is deliberately *not* in `compared_columns`, so it can never affect the diff — at
the cost that it never self-heals. Scope is bdot10k/egib only: PRG's `geom`
already is its representative point, and the `*_unmatched` and `osm_buildings`
tables still compute `ST_Centroid` inline.

**Gotcha — `now()` is transaction-start-scoped.** DuckDB evaluates it at BEGIN,
not at statement time. The government refresh enqueues its dirty cells *inside*
the apply transaction, so every cell a 5-minute refresh touched is stamped with
that transaction's start time, and `/status`'s `oldest_enqueued_at` reads ~5
minutes worse than reality right afterwards. Cosmetic — the drain's cutoff is
snapshot-based — but don't "fix" the metric by reaching for `now()` in the drain.

**Gotcha — the drain's cutoff is load-bearing.** `drain_batch` takes one
`batch_start` and uses it for *both* the read (`enqueued_at <= batch_start`) and
the paired queue-delete. Both sides must use that same stored value, never
`now()`: a cell re-dirtied after `batch_start` must survive the delete (its edit
wasn't seen by this tick) and be picked up by the next one. Using `now()` on
either side — or two different timestamps — either strands a cell dirty forever
or deletes a queue row for a change the recompute never read.
`jobs::tile_refresh` follows the same convention for `tile_dirty_cells`.

**Gotcha — a drain batch commits every `CELLS_PER_COMMIT` (64) cells, and
cancellation commits.** Not per cell: a commit per cell is a WAL append and
flush each, the wrong ratio against ~0.02 s of real work per cell or less. Not
per batch either: on DuckDB 1.5 that held 123–171 MiB of transaction memory
until COMMIT (the chunked-writes rule below), and on 2.0 it would still make
one failed cell roll back and replay the whole batch. Three things make
grouping safe, and none of them is obvious:

1. **Cancellation commits rather than rolling back.** Each unit of work — a
   cell, or a run of cells recomputed together (next gotcha) — is paired with
   its own queue delete, so a transaction is a *grouping of independently
   valid units* and committing at any unit boundary is correct — which is also
   what makes the 64-cell commits correct. `is_cancelled` is still polled
   between units. Rolling back instead would redo that work every
   tick and on every shutdown.
2. **A failed group replays one cell at a time.** A poison cell would otherwise
   stall the queue forever, since nothing gets deleted. The replay isolates it,
   warns, leaves it queued, and drains everything else. Only the failed group
   replays: earlier groups are committed and must not be re-run
   (`a_failing_cell_in_a_later_group_replays_only_that_group`). Each group's
   tile enqueue runs in that group's transaction, for exactly its cells.
3. **The conflict surface does not widen with transaction size.** The only
   table shared with a concurrent dataset refresh is `match_dirty_cells`
   (`tile_dirty_cells` is append-vs-append), and append-vs-delete-of-different-
   rows is not a conflict for DuckDB's optimistic CC. `drain_refresh_concurrency`
   drives `drain_batch` directly and is the standing evidence.

**Gotcha — the drain recomputes a run of neighbouring cells with one
statement, and every row is still decided against its own cell.** A drained
cell costs ~10 ms before it reads a row (three RTREE scans and two spatial
joins to set up), so `drain_group` hands each run of cells sharing a render
block to `incremental::recompute_cells_in_txn`: one statement per table for the
run, instead of one per cell. Measured draining a refresh-like queue of 18,065
cells (three sources, 4×4-cell patches) on the national database: 6m 14s →
2m 28s, with `*_unmatched` and `cell_totals` identical row for row. Five
things:

1. **The union of the cells only scopes the RTREE scans.** `rule::Area::Cells`
   makes the building rule test each row, and the OSM side, against the row's
   own cell as well (`CELL_BOUNDS_COLUMNS`, joined on in `candidates`). That is
   not decoration: the building rule reads OSM from the *unbuffered* cell, so a
   government building straddling a cell edge is not matched by an OSM building
   lying wholly in the neighbour. Tested against the union it would be, and the
   decision would then depend on which cells shared a statement. Guard:
   `a_multi_cell_recompute_tests_each_building_against_its_own_cell`.
   Addresses need no such half on the OSM read: every address rule is bounded
   by a distance the buffer already covers.
2. **The cells are one bound text parameter**, parsed back by
   `rule::CellSet::cells_sql`, so the statement text depends on the source
   alone and its plan is cached like the per-cell one. Spelled in as a
   `VALUES` list, planning was ~26 ms a statement, half of a 16-cell
   statement's cost. The bounds come back bit for bit
   (`cell_bounds_survive_the_text_parameter_exactly`), which is what keeps a
   row on a cell edge decided the same way as by the per-cell statement, where
   they are bound as `f64`.
3. **The join on the cell tag sits in a CTE of its own**, after the one that
   scans by the union: it is an equality on an expression over the indexed
   column, the same index-losing shape as the per-cell guard below.
4. **Only cells close together share a statement** (`drain::reads_compactly`:
   their bounding box holds at most four cells per cell recomputed). The
   statement reads that whole box, so two cells in opposite corners of a block
   would read 64. A lone or scattered cell — an OSM edit — keeps the per-cell
   statement.
5. **A failed run is taken apart by the same replay**, one cell at a time, so
   a poison cell is still isolated and left queued. Cancellation is polled
   between runs.

The per-tick `batch_size` default went from 512 to 2048 with this: with the
30 s interval it is the drain's ceiling whatever a cell costs.

A queue row naming a source `dataset::spec_by_name` does not know is **purged**,
not skipped: filtering it out of the read alone would leave it in the table
forever, inflating `/status`'s queue depth with work nothing will ever do.

**Gotcha — `tile_dirty_cells` is deliberately keyed unlike `match_dirty_cells`.**
No `source` (a tile is source-agnostic — it renders all three) and no `cell_z`
(always `CHANGE_CELL_ZOOM`, the granularity every producer already computes).
One row per changed cell. Do not "make it consistent" with the match queue:
the extra columns would only ever be constants, and de-duplicating across
sources at read time is the whole reason the tile job's per-tick work stays
small.

**Gotcha — both queue readers break timestamp ties by render block, and the
tie is the common case.** `now()` is transaction-start-scoped, so a dataset
refresh enqueues its whole delta under one `enqueued_at`. Ordered by
`MIN(enqueued_at)` alone, a tick took those cells in hash order — scattered
over the changed area — which defeats the two things `tile_refresh` relies on:
adjacent cells share eight of nine ring tiles and their z12/z13 parents, but
only cells in the *same tick* collapse; and `render_blocks` batches by common
ancestor, which a scattered tick mostly cannot. `tile_dirty::block_order_sql`
is the one home for the tiebreak (z12 block, then z13, then z14, shifts derived
from `RENDER_BLOCK_SHIFT`). The drain uses it too, because each 64-cell commit
enqueues its tile cells under its own timestamp, and that only arrives as a
compact run if the drain took them compactly. Age still comes first, so
nothing is starved. Measured on the queue a real EGIB refresh left (42,348
cells, every tile resident): 10.7 → 3.5 tiles rendered per cell, 309 → 32 ms
per cell. The tick also deletes its queue rows in one statement now, not one
per cell (798 → 12 ms a tick: each DELETE scans the unindexed queue).

**Gotcha — dirty-queue source strings must match everywhere.**
`match_dirty_cells.source` is a plain string (`"bdot10k"` / `"egib"` / `"prg"`),
not an enum, and every producer must spell it identically. To enumerate the
producers, grep rather than trusting a list here:
`grep -rn 'INSERT INTO match_dirty_cells' src/`. A mismatched string silently
orphans that source's cells — enqueued but never drained.

**Gotcha — the OSM producer's enqueue reach is exact, derived from the match
rule's OSM read envelope.** `update::dirty_cells::note_existing` takes the cell
range of the edited row's bbox, widened by `layer_buffer_deg` — **`0.0` for
`Layer::Buildings`, `rule::OSM_MATCH_BUFFER_DEG` for `Layer::Addresses`**. That
asymmetry is not tuning: the building rule tests OSM against the cell's
*unbuffered* envelope, the address rule reads `osm_addresses` from the buffered
one. **If either rule's OSM read gains or loses a buffer, `layer_buffer_deg` must
move with it** — that function is the one home for the coupling, and it imports
the constant rather than restating the number. The value is coupled to the
*widest* distance any branch uses (`NAME_MATCH_DISTANCE_METERS`), not the
narrowest; `rule::tests::osm_match_buffer_covers_the_widest_match_distance`
computes that requirement rather than trusting prose, because the failure mode is
silent. Four further things:

1. A fixed 3x3 neighbourhood measured **5.6× amplification** on the live queue
   for a margin 98.08% of real building footprints never needed.
2. **Y is inverted** — higher latitude means a *smaller* `cell_y` — so `ST_YMax`
   maps to the min index; getting this backwards yields an empty range and
   silently enqueues nothing.
3. None of the standing safety nets protect this: the equivalence and concurrency
   tests seed the queue via `reconcile::enqueue_all`, which never goes through
   `DirtyCells` at all. The tests that do are `dirty_cells`'s straddling/corner
   cases and `update::osm::tests::osc_xml_straddling_cell_boundary_updates_the_neighbouring_cells_serving_table`.
4. `MAX_ENQUEUE_CELLS_PER_ROW` (1024) skips the enqueue for a row demanding more
   cells, with a warning. It guards an input class government exports don't have:
   a node dragged to (0, 0) makes a Polish building way span **2,659,592** z14
   cells from a single edit. The widest real `osm_buildings` row spans 0.7306
   cells, leaving 256× headroom. `queue reconcile` is the backstop, so skipping
   rather than clamping degrades to "stale until the next sweep".

Do not confuse this with the two unrelated "3x3" mechanisms: `compare::addresses`'
grid-key neighbourhood (a different 0.005° grid) and
`server::tile_dirty::tiles_for_cell`'s z14 invalidation ring (exact by the
`filter_oversized_geometry` invariant — **must not be narrowed**).

**Gotcha — `update osm` applies each object's *last version* only, collapsed
across the whole batch.** One `.osc` can hold an object's whole lifecycle
(create → modify → delete → undelete), and two uploads in one minute put two
versions of a way in one file. The rebuild used to take tags from the *first*
matching `WayChange`/`RelationChange` while the node list ended at the last one,
so an address or a `demolished:building` retag added in v3 was silently lost
until the object's next edit. `OsmChange::collapse` (`src/osm/replication.rs`) is
the fix, and `apply_batch` runs it over the whole batch before `apply_collapsed`.
Four things:

1. **Order is by `version`, never file position** — the feed does not promise
   ascending versions. A missing `version` parses as 0, and the sort is *stable*,
   so ties go to the later sequence, then the later element; that is the
   pre-collapse behaviour. It is also why `apply_batch`'s input must stay sorted
   by `seq`.
2. **Dropping intermediate versions is exact, not an approximation**: every
   write depends only on the stored and final states (the argument is on
   `collapse`). So an intermediate position is never enqueued —
   `a_batch_collapses_positions_that_were_never_committed` pins that and fails
   if the batch collapse is lost.
3. **`apply_collapsed` assumes one change per id** and looks tags up in a
   `HashMap`. Anything feeding it must go through `collapse`; `apply_changes` is
   the test-only wrapper that does. Guards: `a_way_edited_twice_in_one_diff_is_served_with_its_last_version_s_tags`,
   `a_way_s_versions_out_of_file_order_are_applied_by_version_number`.
4. **The parser keeps every version** — collapsing is the apply side's job
   (`test_parse_osc_keeps_every_version_in_document_order`).

**Gotcha — an OSM object at the extract's edge is ignored with a warning, never
built from what is present.** The feed is a Poland-filtered diff, so a way can
reference nodes that never reached us, and a relation can reference such a way.
`unresolved_way_members` checks before any insert; an object that would be
stored (building, former-building or address tags) but cannot be fully resolved
is skipped with a `WARN Ignoring way/…: way/… is missing node/…` naming every
missing id. Three points:

1. **A relation is skipped whole**, never built from its resolvable members — a
   partial multipolygon is a wrong footprint that would suppress or unsuppress
   government buildings. `import osm` does *not* follow this rule (it builds
   relations from whatever members resolve), so a border relation imported
   partially disappears, with the warning, on its next edit.
2. **It does not come back when the missing node arrives later.** Only node refs
   are stored, not tags, and the inferred rebuild has no row to read tags from.
   It returns on its next direct edit or `import osm` — accepted, and pinned by
   `a_way_whose_missing_node_arrives_in_a_later_diff_stays_ignored`.
3. **A served object that becomes unresolvable is removed and its cell
   enqueued**, not left at its old geometry — the check runs after the delete.

### Mappings

**Gotcha — the street-name mapping is a match input, and that is why its loader
enqueues dirty cells.** The resolution chain has **one home** —
`mappings::street_names::resolved_street_join_sql` + `resolved_street_expr_sql` —
and four callers: `server::package::unmatched_addresses`, `server::tiles`'s
`ADDRESSES_MVT_SQL`, and both compare paths. Lookup is `lower(trim(...))` on both
sides; priority is settlement row → global row (NULL `teryt_simc_code`) → raw
name, so an empty table serves PRG names verbatim instead of failing.
`ALL_ADDRESSES_MVT_SQL` deliberately does not apply it — that layer shows every
PRG address including matched ones, which is never tag-preview material.

1. **A mapping edit changes which addresses are unmatched**, so
   `validate_and_swap` enqueues prg dirty cells, and an offline
   `import street-mappings` leaves queue work behind for `match_refresh` (or an
   explicit `queue drain`).
2. **The delta is a symmetric difference over the full
   `(teryt_simc_code, lower(prg_street_name), osm_street_name)` triple**, computed
   *before* the swap's `DELETE` — the live table's pre-swap contents are half the
   difference and gone a statement later. Each `EXCEPT` must be parenthesized
   (`EXCEPT` and `UNION` have equal precedence and are left-associative, so the
   bare form silently means something else), and `EXCEPT`'s NULL-as-equal
   semantics are what keep unchanged *global* rows out of the delta — a
   `NOT EXISTS ... AND teryt_simc_code = ...` rewrite would put every global row
   in the delta on every reload. Only the *name* is projected out, which is
   deliberately over-broad: a settlement-scoped edit dirties that name's
   addresses nationally, which is cheap and removes a class of reasoning.
   Measured: a no-op reload enqueues **0** cells, a full 3,272-row replacement
   enqueues **8,964 of 112,264**.
3. **The fan-out guarantee is borrowed, not local.** The two `LEFT JOIN`s can
   each match at most one row *only because* `validate_and_swap` rejects
   duplicate `(lower(prg_street_name), teryt_simc_code)` keys. The table carries
   no UNIQUE constraint, so a hand-INSERTed duplicate duplicates rows in
   `prg_unmatched`. Guard:
   `rule::tests::a_global_and_a_settlement_mapping_for_the_same_name_emit_one_row_per_address`.
4. **The epoch bump stays and is not superseded by the enqueue.** An undrained
   cell serves the old match decision with the new serve-time `addr:street`, and
   `addresses_all` plus z5–z13 are epoch-only regardless.
5. `make_seeded_state` in `server/package.rs` builds its tables from a local
   `SEED` constant rather than `create_schema` — a new serving table has to be
   added there too.

**Gotcha — building-type mapping is serving-time only, with adjacency computed
live, not stored.** `bdot10k_building_types`/`egib_building_types` are applied by
the same `LEFT JOIN LATERAL` shape in `server::package` and `server::tiles`
(reusing the shared `ADJACENCY_READ_BUFFER_DEG` / `*_ADJACENCY_KEY` constants
rather than re-typing them). **Unlike** the street-name mapping, none of this can
change which buildings are unmatched — `unmatched_buildings_sql` reads no
classification column — so a building-type edit needs no `compare`, reconcile or
drain. The classification *columns* themselves are carried at compare time via
`compare::columns::classification_columns`. Same-class adjacency is computed
inline against the live source tables (buffered read,
`ADJACENCY_READ_BUFFER_DEG = 0.0005°`) — a spatial bbox read, not an id lookup, so
it does not violate the "serving tables store rows, not id references" invariant.
See `docs/superpowers/specs/2026-08-03-building-type-mappings-design.md`. As with
street names, `make_seeded_state` (`server/package.rs`) and `make_full_state`
(`server/updates.rs`) build tables from local constants — a schema change has to
land in both, plus `db.rs`.

**Gotcha — `egib_buildings.rodzaj_kod` is precomputed at import.** The EGIB
`rodzaj` cascade (`mappings::egib::RODZAJ_KOD_CASE_SQL`, Appendix B of
`docs/building_type_mappings.md`) runs once per import via
`with_rodzaj_kod_select`. This is the one piece of the feature that isn't purely
serving-time: running the cascade at serve time measured +1.0s (regexp cascade
over ~96k candidate rows). Like `centroid`, it never self-heals.

**Gotcha — PRG's `ulica` is normalized at import.** Warsaw's PRG records embed
the street type in the name (`ulica Wał Miedzeszyński`) *while also* declaring
`<prgad:rodzaj>1</prgad:rodzaj>` (= ulica); `prg_convert` only ever prepends a
*missing* type word, so it passes the duplicate through.
`import::prg::ULICA_PREFIX_STRIP_SQL` strips it in `materialize_into` — the one
funnel both `import prg` and `update prg`'s staging load pass through. See
`docs/prg_ulica_prefix.md` (122,826 rows, all but 4 of them Warsaw). Three
load-bearing points: **(1)** Only `ulica`/`ul.` are stripped, never the other
cecha words Warsaw spells out — `Aleja`, `Aleje`, `Trakt`, `Osiedle` are part of
the correct name and OSM uses them verbatim, so generalizing the pattern would
corrupt 70,574 rows. **(2)** Unlike `centroid` and `rodzaj_kod`, this rewrites a
*stored* value that is itself compared, so an edit surfaces as an ordinary
modification and self-heals per record. **(3)** **It is a match input**: both
compare paths resolve `ulica` through `street_name_mappings` and compare the
result against OSM's `addr:street`, so an edit can flip an address between
matched and unmatched.

### Geometry: three inputs, three different rules

**Gotcha — invalid *government* geometry is dropped, not repaired.** A small
number of BDOT10k/EGIB rows have topologically invalid geometry, which crashes
`ST_AsMVTGeom` and takes down the whole tile
(`docs/invalid_geometry_tile_500s.md`). `dataset::filter_invalid_geometry` deletes
them immediately after `load_into` creates the table — the one place both
`import` and `update`'s staging load funnel through — so the compare paths never
see them.

Its sibling `dataset::filter_oversized_geometry` drops a different bad row: one
whose bbox spans at least one full z14 cell in either axis — too wide to be a real
building, and in practice a corrupted merge of two unrelated features that each
individually pass `ST_IsValid`. The threshold is expressed in **cell units**,
never degrees or metres, because the latitude threshold is not constant in
degrees (0.0135° at 52°N vs 0.0126° at 55°N). Measured over the full tables: 0
BDOT10k rows dropped (the longest genuine building measures 0.696 cells) and 85
EGIB rows. The motivating record is a 2-part MULTIPOLYGON whose two parts are real
buildings ~44 km apart. **Build it from `tile_math::cell_x_frac_sql`/`cell_y_frac_sql`
(the *unfloored* fractional cell coordinate), never the floored pair** — flooring
first would compare which cell each edge lands in rather than how far apart they
are, deleting a legitimate ~10 m shed sitting on a cell boundary. The threshold
also isn't insurance: because a surviving row's bbox is strictly narrower than one
cell in both axes, its reach from its own centroid's cell is `<= 1` **by
construction** — which is what makes the 3x3 serving-version ring exact rather
than approximate.

The third, `dataset::filter_undersized_geometry`, drops footprints under
`MIN_BUILDING_AREA_M2` (1 m²) or empty: 92 BDOT10k and 707 EGIB rows, 580 of
them then unmatched and proposed for import. It is **area only**, never a
thinness test — most thin outlines are over 10 m² and may be real — and 1–2 m²
is deliberately kept (6,244 rows, overwhelmingly square sheds). Area comes from
`dataset::area_m2_sql`, a latitude-scaled planar area on the WGS84 ellipsoid,
**not** `ST_Area_Spheroid`: that reads lon/lat only under
`geometry_always_xy = true`, which the server sets and a bare CLI session does
not, so the same text is ~45% high in one of them with no error. The explicit
`ST_IsEmpty` is load-bearing: `POLYGON EMPTY` passes `ST_IsValid` and has a
NULL latitude, so the area alone reads NULL and keeps the row. The same
expression feeds the tiles' `approx_area_m2` (`server::tiles::approx_area_m2_sql`),
so "under 1 m²" means one thing at load and on the map.

All three are row *filters* — they change which rows exist, never the content
of a surviving row. The one real ordering constraint: all must run **before**
`deduplicate_by_key`, so a duplicate pair whose newest member has bad geometry
falls back to the older valid member instead of collapsing to a row a filter then
deletes, losing the object entirely. `LoadStats::merge_oversized` and
`merge_undersized` fold the counts into the one `LoadStats` each loader returns, self-reported to
`job_run_log` under `import:<source>` / `update:<source>` and read back by
`/status`. Note the reporting asymmetry: PRG's `update_prg` shares the same
`refresh()` that self-reports, so `update:prg` appears (never with a geometry
clause — PRG's own skip reasons are `missing-coordinates`, null-key and
duplicate-key);
`import:prg` does not, since PRG's import path never goes through `refresh()`;
`import:osm` self-reports directly, and its message carries a *repaired*-geometry
clause where the others report rows *skipped*. A refresh whose ETag is unchanged
returns early via `record_noop_refresh` before `dataset::refresh` runs, so
`job_run_log["update:<source>"].ran_at` can be days older than the corresponding
`jobs[].last_finished_at` without indicating anything is wrong.

**Gotcha — *request* geometry is repaired, and an unrepairable one is a 400.**
`/package`'s polygon body is arbitrary client input: `parse_polygon_body` checks
JSON shape, geometry type, coordinate ranges and a non-degenerate envelope, but
never topological validity, so a self-intersecting "bowtie" reaches SQL intact.
Two mechanisms handle that. First, every SQL site consuming the request geometry
wraps it as `ST_MakeValid(ST_GeomFromGeoJSON(?))` — including the
`package_exports` INSERT in `log_export`, so the logged area is always the
geometry actually queried. Second, `check_request_geometry` decides whether that
repair is *meaningful*: already valid → proceed; invalid but repairing to a
non-degenerate Polygon/MultiPolygon (a bowtie correctly becomes a MultiPolygon —
that is the intended repair, not something to normalise away) → proceed; empty,
zero-area or non-polygonal → 400, because a near-collinear freehand scribble
repairs to a LineString and "everything intersecting a line" is not the package
anyone asked for. The check runs only when `RequestArea::is_user_supplied` —
`parse_bbox` cannot produce invalid geometry, so `GET /package` must not pay for a
pool acquisition and a GEOS round trip; don't "simplify" that flag away.

**Gotcha — invalid *OSM* geometry is repaired, never deleted, and that direction
is the whole point.** OSM enforces no validity and both OSM paths build polygons
with a bare `ST_MakePolygon`, so a self-intersecting building way lands intact —
and the overlap fraction calls `ST_Intersection`, whose GEOS overlay throws where
the `ST_Intersects` above it tolerates the same input happily. One such way rolls
back an entire national `compare full` and, in the server, makes one z14 cell fail
on every drain tick forever. Measured on the 2026-08 Poland extract: 3 invalid
rows in 17,986,820 — and only *one* actually throws, so the count measures
exposure, not breakage. Five points:

1. **Repair, not delete — the opposite of the government rule, deliberately.** A
   government row is a *candidate*, so dropping a corrupt one is a safe false
   negative; an OSM row is *evidence* that something is already mapped, so
   dropping it makes the government building it covered look unmatched and get
   proposed — a duplicate added to OSM.
   `osm::geometry::tests::repair_fixes_the_overlay_crash_on_the_real_failing_pair`
   asserts that counterfactual directly.
2. **The expression has one home**, `osm::geometry::repaired_geom_sql`, and it is
   `ST_CollectionExtract(ST_MakeValid(g), 3)` — the extraction is not dressing:
   MakeValid preserves every vertex, so a zero-area spike comes back as a
   LINESTRING inside a GEOMETRYCOLLECTION (2 of the 3 real rows do exactly that).
3. **The two paths apply it at different moments on purpose**: `import osm` runs
   `repair_invalid_geometry` as a post-pass once per polygon table (covering all
   insert passes, including any added later) while `update osm` wraps the
   expression inline at each per-object INSERT. Not a performance split — over
   2,000,000 real rows the `ST_IsValid` scan costs 0.344 s and unconditional
   wrapping 0.466 s — but a "how many sites can forget" one.
4. **An inline wrapper must be paired with `has_polygon_sql` in the same
   statement's WHERE.** A fully degenerate ring repairs to a linestring and
   extracts to `MULTIPOLYGON EMPTY`; an empty geometry makes `ST_XMin` read NULL,
   failing `note_existing`'s `r.get::<_, i32>` on the next edit. The import path
   needs no guard because its post-pass deletes those rows afterwards — the one
   case where OSM data *is* dropped, counted separately as `dropped_degenerate`.
5. An existing database keeps its invalid rows until `import osm` is re-run.

**Gotcha — PRG's axis order is read from each point's `srsName`, checked
against Poland's extent, and only ever corrected in the parser.** GUGiK's
2021-schema files changed on 2026-10-01 from `srsName="EPSG:2180"` with easting
first to `urn:ogc:def:crs:EPSG::2180` with northing first. Read in the wrong
order, every address is mirrored across the line easting = northing and nothing
errors: `update prg` diffs all ~8.6M rows as modified (PRG compares geometry),
and every active PRG report expires (its signature includes the geometry).
Write-up and measurements: `docs/prg_axis_order.md`. Five things:

1. **The rule lives in `prg_convert`**, not here
   (`common::coord_order_for_srs_name`): the short form `EPSG:2180` is easting
   first, and everything else — the URN, any other form, a missing attribute —
   is northing first. `stream_gml_into` passes `None` to follow it.
   `[prg] coordinate_order` / `--coordinate-order` (CLI wins) forces an order
   for a file whose declaration is wrong, and is passed to the parser too.
2. **`prg_axis::check_axis_order` is the backstop, and its signal is the
   dataset's extent, not the rows.** Most mirrored points stay inside Poland;
   what moves is the extent. Mirrored, the October snapshot puts 316,280 rows
   (3.67%) outside `POLAND_EXTENT` against 0 for real data — and all of them
   come from four voivodeships (lubelskie, podlaskie, podkarpackie,
   małopolskie). **The other twelve mirror entirely onto Polish territory, so
   a mirrored load of one of them alone passes**, the lubuskie test fixture
   included. `a_mirrored_load_of_lubuskie_alone_passes` pins that as a
   limitation; tests of the failing path must use eastern points.
3. **The check runs before the target is dropped and rebuilt**, so a rejected
   `import prg` leaves an existing `prg_addresses` intact, and it drops the raw
   table itself because `refresh`'s `ScratchGuard` does not know about it. It
   is one streaming aggregate; the example ids come from a separate `LIMIT`
   query run only on failure — collecting them inside the aggregate would hold
   every outside id.
4. **Never recompute a position in SQL**, not even to repair a swap. DuckDB's
   PROJ and `prg_convert`'s `proj4rs` disagree in the last bits for 33.6% of
   rows (at most 2.4 nm), so a third of the table would diff as modified. A
   failed load is not repaired at all: the override re-reads it through the
   parser, which is what makes August → October a diff of only real edits
   (8,589,935 of 8,595,749 shared ids bit-identical).
5. **The projection library is the same hazard.** `proj4rs` 0.1.9 → 0.1.10
   moved every latitude by 0.1 mm.
   `import::prg::tests::the_parser_projects_a_known_point_to_known_bits` pins
   one fixture point bit for bit; when a dependency bump fails it, the next
   `update prg` would rewrite the table and expire the reports, so decide what
   to do about that before editing the numbers.

Individual records are deliberately out of scope: 34 addresses in gmina Mosina
are written in the opposite order to the rest of their file in every snapshot,
and nothing checks, repairs or drops them.

**Gotcha — `/package` membership is intersection, not centroid containment.**
Both building queries select with `ST_Intersects(b.geom, <request polygon>)`, so a
building the request area merely clips is exported. This is deliberate: the user
picks the area explicitly, so everything it touches is what they asked for, and a
building landing in two separately-drawn exports is theirs to resolve. The
tempting "optimization" back to a centroid test is wrong on both counts — it
changes behaviour, and the `*_unmatched` serving tables have no stored `centroid`
column to index anyway. `unmatched_bdot10k_buildings_includes_building_clipped_by_edge`
and its EGIB twin pin this. Note the `nb` adjacency CTE's buffer has slightly less
headroom under intersection semantics — a selected building can sit entirely at the
area's edge — which is still comfortable, but is the number to revisit if adjacency
counts ever look wrong at request boundaries.

### Storage and schema

**Gotcha — no migration path exists, anywhere.** Every table is
`CREATE TABLE IF NOT EXISTS`, and no `ALTER TABLE` migrates a live database. A
new carried column, a new derived column, or a changed loader projection needs
the table rebuilt and `compare` (or `queue reconcile` + drain) re-run; until then
the column reads NULL. The one `ALTER TABLE` in the codebase
(`dataset::drop_ordering_column`) runs against a table the *same load's own*
`CREATE TABLE AS SELECT` built moments earlier, never a pre-existing database.

**Inside a transaction, write a set with one statement per table per chunk,
never one per row**: a parameterized multi-row `VALUES` list (`db::values_sql`,
every placeholder cast so an all-NULL column still types) and an interpolated
integer `IN` list for ids (`db::id_list_sql`). `update::osm` (`REBUILD_CHUNK`),
`reports::import_rows` and the drain's `CELLS_PER_COMMIT` follow this. On
DuckDB 1.5 it was a memory rule: every INSERT inside a transaction held ~18–29
KiB per column until COMMIT on the parallel insert path, which took a mass OSM
revert to 2.8 GB and `Out of Memory Error`, twice. DuckDB 2.0 fixed that
(`575fd1b97b`; 300 single-row INSERTs now hold 0 MiB, was ~21 MiB), and the
tests that guarded it are gone. The rule stays for speed: the mass revert went
1,598 s → 58 s, mostly per-object DELETEs each scanning an unindexed table. One
cost to know: a 1,000-id `IN` list is planned as a MARK hash join that reads
every projected column, so one lookup caches ~817 MiB of `osm_buildings`
blocks (evictable buffer pool, not transaction memory). Write-up:
`docs/duckdb_per_statement_insert_memory.md`.

**Arrow batches load through the `Appender`.** `import::prg::stream_gml_into`
uses `Appender::append_record_batch` (`appender-arrow` feature) into a table
from `import::prg::create_table_for_schema`, whose column types come from the
same `to_duckdb_logical_type_for_field` the Appender types its chunks with, so
they cannot drift apart. History: up to duckdb-rs 1.10505 the `arrow()` table
function's `arrow_recordbatch_to_query_params` kept every batch in a global
store forever, ~2.8 GiB per daily `update prg` (`docs/prg_arrow_batch_leak.md`).
duckdb-rs 1.20000 replaced it with a registration freed on drop, and `db.rs`
no longer registers `arrow()` at all.

**Gotcha — the government loaders store only the columns anything reads.** They
project an explicit column list, not `SELECT *`/`EXCLUDE`/`REPLACE` — a source
publishing a column nothing reads no longer means storing it forever
(`docs/superpowers/plans/2026-08-14-column-trimming.md`; dropped PRG columns and
their restore cost in `docs/prg_dropped_columns.md`). Two loaders keep one column
that exists ONLY to feed `deduplicate_by_key`'s `ORDER BY` (EGIB's
`czas_pozyskania`, PRG's `wersja_id`): the dedup runs as a window function against
the table *after* `CREATE TABLE AS SELECT` built it, so the ordering column has to
be real at that point and cannot be projected away by the same statement. Both
call `dataset::drop_ordering_column` immediately after. Adding a consumer for a
dropped column means adding it back to the projection AND re-running
`import <source>`.

**Gotcha — a `LEFT JOIN` downstream of a filtered CTE silently defeats the RTREE
index unless the CTE is `MATERIALIZED`.** `WITH candidates AS (SELECT ... WHERE
ST_Intersects(...))` followed by `candidates LEFT JOIN other` looks like it
preserves the constant-argument `ST_Intersects` property, but DuckDB's join-order
optimizer can re-plan the filtered CTE into a plain `SEQ_SCAN` plus a separate
`FILTER` once a join consumes it — verified by `EXPLAIN`, not assumed.
`MATERIALIZED` forces the CTE to be computed independently first, restoring the
`RTREE_INDEX_SCAN`. `ADDRESSES_MVT_SQL`'s `candidates` and `BUILDINGS_MVT_SQL`'s
four `*_pkg`/`*_nb` CTEs are all `MATERIALIZED` for this reason — removing the
keyword reintroduces a full table scan while every functional test still passes.
Only `server::tiles::tests::mvt_bbox_filter_uses_the_rtree_index`, which asserts
on `EXPLAIN` text, catches it. Every such test matches `db::EXPLAIN_RTREE_SCAN`,
the one home for the text label: it changed with DuckDB 2.0 (`RTREE_INDEX_SCAN`
→ `Rtree Index Scan`), and a renamed label turns these tests into failures
that look like lost indexes.

**Gotcha — an RTREE index keeps the connection that bound it, so bind them on
one that never closes.** This is the upstream bug
[duckdb-spatial#915](https://github.com/duckdb/duckdb-spatial/issues/915).
The index evaluates its key through the `ClientContext` of whichever
connection created or first bound it, and it does so at every later COMMIT
that writes to its table. Once that connection is closed, the read is of
freed memory. On DuckDB 2.0 the commit fails with `Attempted to dereference
shared_ptr that is NULL!`, which invalidates the database: five
auto-restarts in production on 2026-11-09. The workaround has two halves,
both marked with the issue link so they can be removed together once a
spatial release fixes it:
- `db::bind_rtree_indexes` binds every index on `init_db`'s connection,
  which is the pool's base connection for the life of the server.
- `server::build_pool` never reaps pooled connections.

So **never create an RTREE index on a pooled connection**. A `CREATE INDEX`
that runs inside a server job would bring the crash back.

**Gotcha — every RTREE index is built with `min_node_capacity = 16`, and the
default makes a clustered delete pathological.** When a delete leaves an
R-tree node under the minimum (DuckDB's default: 50 of 128), spatial dissolves
it and re-inserts every remaining entry from the root. A split leaves ~64
entries a leaf, so modifying a region's rows in place — new entries in, old
ones out, which is what a dataset refresh does and what every drained cell
does to `*_unmatched` — halves each leaf to ~32 and the region's leaves
dissolve into each other over and over. Rows scattered over the country never
trigger it, so a uniform benchmark reads fine. Measured on the national
`egib_buildings`, capped like production: COMMIT of 699,946 clustered rows
deleted and re-inserted, 132.5–145.8 s → 4.5–6.6 s; the apply of a real
2.54M-row `update egib` delta, **27m 58s → 27.6 s** (production: 3h 14m for
3.26M rows). Four things:

1. **One home**: `db::RTREE_INDEXES` (the set) and `db::RTREE_MIN_NODE_CAPACITY`
   (the option). Loaders call `db::create_rtree_indexes(conn, table)`; nothing
   spells `CREATE INDEX ... USING RTREE` by hand outside test fixtures.
2. **Never 0.** A split only rebalances a side that fell *below* the minimum,
   so at 0 it can leave one node full and the insert retries forever (the
   same test did not finish in ten minutes).
3. **The option is fixed when the index is built**, and `db copy` replays the
   stored DDL, old options included. `db reindex` is the migration: it walks
   the declared list (so an interrupted run is repaired by running it again),
   takes seconds per index (all 11 on the national database: 33 s), and the
   server warns at start while any index is outdated. It builds each index
   from scratch, so it also resets one that weeks of writes have grown
   (production held 5.1 GiB of index memory against ~2.4 GiB freshly built).
4. **It is a refresh fix, not a drain fix.** The drain's 64-cell commits got
   cheaper too (46.8 → 18.6 ms), but 81% of a drain is the per-cell match
   INSERT (19 ms a cell), which no index option touches. And it only helps
   rows that are *replaced*: deleting a region's rows outright still empties
   whole leaves (30 s for the same 699,946 rows). The index work happens
   inside COMMIT, and a refresh in the middle of it did not stop within 45 s
   of SIGTERM.

**Gotcha — the same index loss has a second, unrelated trigger: an expression
equality filter on the indexed column alongside the `ST_Intersects`.** Both
per-cell recomputes append a write-narrow guard
(`cell_x_sql(b.centroid) = X AND cell_y_sql(b.centroid) = Y`) to the shared rule.
That guard is an expression filter on the *same column* the RTREE indexes, and it
alone flips `RTREE_INDEX_SCAN` to `Sequential Scan`. Isolated clause by clause on
real data, only the guard loses the index — so cost was **independent of cell
contents** (a rural cell measured 1.089 s, a dense Warsaw cell 1.091 s), paid
twice per drained cell. Both now wrap the source scan in a `candidates` CTE via a
`build_sql` seam. Four things:

1. Unlike the tiles.rs case, **`MATERIALIZED` is not the active ingredient here —
   the CTE is.** Measured on the real 16.35M-row table: flat = 2 RTREE + 1
   `Sequential Scan` @ 0.974 s, bare `WITH` = 3 RTREE @ 0.098 s, `MATERIALIZED` =
   3 RTREE @ 0.099 s. It is kept as insurance against a future re-plan — don't
   infer from its presence that a test pins it.
2. The envelope and `extra_filter` are applied **twice** (once building
   `candidates`, once inside the predicate) deliberately: both are idempotent,
   and trimming the second copy would mean giving `rule.rs` a "skip the redundant
   filter" mode — two predicate texts, breaking "the match rule has one home".
3. The `build_sql` seams exist so the `EXPLAIN` regression tests assert on the
   *real* generated SQL — `rule.rs`'s own index test cannot catch this, because it
   asserts before the guard is appended.
4. **Do not apply this to the full compare.** The full paths have a structurally
   identical guard over a coarse grid, and the same wrap measured **worse** at
   every cell size tried: fetching a row through the RTREE costs ~54 µs of CPU
   regardless of the cell, because the tables are not spatially clustered on
   disk, so a grid cell holding a real fraction of the table loses to one
   sequential scan — whereas a z14 cell is ~1/340,000 of it. Both full paths
   *want* their sequential scan. The consequence runs the other way from
   intuition: since every cell pays one full table scan (~0.6 s) whatever it
   holds, the building grid's `GRID_STEP` is **2°, and larger is faster** —
   0.5° → 2° took bdot10k from 4m 20s to 1m 42s. Memory is what bounds it; the
   measurements and the two benchmarking traps that each produced a confident
   wrong answer (a pruned stand-in projection, and the debug binary's ~2.7×
   per-cell penalty) are on the constant in `compare::buildings`.

**Gotcha — the `tiles` column family is the one that opts out of everything
the others do.** It holds rendered z12–z14 `/tiles` bodies
(`server::tile_store`), and four of its settings look like oversights next to
the four OSM families:

1. **Compression is `None`, not Zstd.** Values arrive already gzipped (see the
   serving section below), so compressing them again burns CPU on every write
   and every compaction for nothing.
2. **It has its own block cache** (`rocksdb_tile_block_cache_mb`, default 256),
   so a browsing session's tile blocks can never evict the OSM node blocks
   `update osm` reads on every minutely diff.
3. **Adding it did NOT bump `KV_FORMAT_VERSION`**, deliberately: it changes no
   existing key or value layout, `create_missing_column_families(true)` is
   already set, and bumping would force a ~12-minute `import osm` on deploy for
   nothing. Its guard is instead a per-value `tile_store::TILE_VALUE_FORMAT`
   whose mismatch decodes as a **miss** — the opposite policy to the one below,
   because the recovery costs differ by four orders of magnitude (one
   re-render vs a full re-import).
4. **It is the only family with a bloom filter, and both halves are
   measured.** `TileStore::may_exist` is `key_may_exist_cf`, which says "yes"
   whenever it cannot decide without I/O — without a filter, 99.78% of absent
   tiles on the warmed store, which silently broke `tiles warm`'s resume and
   `tile_refresh`'s residency bound. The OSM families measured the opposite: a
   filter avoided **zero** reads (their lookups are hits) for +53 MB. **A
   filter does not retrofit** — it is written into each SST, and
   `compact_range_cf` skips already-bottommost files — so a store written
   before it needs `tiles clear` + `tiles warm`. The rejected tuning ideas and
   their numbers: `docs/rocksdb_tuning_measured.md`.

`kvstore::clear` drops it along with everything else, which is correct: a
re-import rebuilds every OSM table, so every match decision changes anyway.
`kvstore::clear_tiles` empties just this family, and is what `tiles clear` and
`TileStore::clear` call — it goes through `make_cf_opts` rather than
`Options::default()` precisely so a recreate cannot silently re-enable Zstd.

**Gotcha — the block cache rides on the per-family table factory, and setting
it on the DB-level options does nothing at all.** A `ColumnFamilyDescriptor`'s
options *replace* the DB-level ones for every column-family-scoped setting
rather than merging, and the block-based table factory — which is what carries
`block_cache` — is one of those. A family that sets no factory silently gets
`Options::default()`'s, which lazily builds its **own 32 MB cache**. No warning,
no error; the only symptom is `capacity: 32.00 MB` in RocksDB's `LOG`. This ran
in production for the life of v0.1.2: `rocksdb_block_cache_mb = 512` bought
three saturated 32 MB caches. Write-up:
`docs/rocksdb_block_cache_not_applied.md`. Four things:

1. **`make_cf_opts` sets the factory for every family**, and `open` deliberately
   does *not* set one on `db_opts` — there is a comment there saying so, because
   adding it back looks like an obvious fix and is inert.
2. **The OSM families share one `Cache` handle**, which is what
   `rocksdb_block_cache_mb`'s "shared across all column families" means. A fresh
   `new_lru_cache` per family would multiply the configured budget by the family
   count while every *capacity* reading still looked right.
3. **`RocksDB` is a struct, not a type alias**, and owns its two `Cache`
   handles. That is not decoration: `clear`/`clear_tiles` recreate a family on a
   live database, and without the original cache in hand the recreated family
   falls back to the 32 MB default — so the bug would return after every
   `tiles clear`. It `Deref`s to the database, so call sites are unaffected.
   It owns its DB-level `Options` for the parallel reason: statistics live on
   the options object, not the database, and `/status`'s `rocksdb.*` counters
   (`RocksDB::stats`) are unreadable once it is dropped. Those counters are
   database-wide, not per family.
4. **The guard is
   `every_column_family_opens_on_its_configured_block_cache`**, and it must
   never be configured with 32 MB: that is RocksDB's default, so the capacity
   assertion would pass for a family that had silently fallen back to it. It
   also flushes an SST before checking usage, since a memtable read never
   consults the block cache.

**Gotcha — the RocksDB store's byte layout is versioned, because none of it is
self-describing.** `kvstore::KV_FORMAT_VERSION` exists for one reason: an old
store read by a new binary decodes to *plausible* garbage rather than failing. An
8-byte `i32` coordinate pair read out of a 16-byte `f64` value yields real-looking
numbers in the wrong place, so every building silently lands in the Gulf of Guinea
— no error, no warning, and `/tiles` renders an empty Poland. There is no in-place
migration and none is wanted; the version's entire job is to make the mismatch
loud. **Bump it whenever any key or value layout changes.** Note `clear` drops
*every* CF including `meta`, so it must re-stamp
(`clear_restamps_the_format_version` pins that). The store is backed by the
`rust-rocksdb` fork (RocksDB 11.8.1) rather than the upstream crate — a *crate*
swap, not a layout change. Three encoding decisions, each with its own reason:

1. **Node values are two `i32` decimicrodegrees, not two `f64`.** OSM coordinates
   live on an exact 1e-7 degree grid and `180 * 1e7` fits in `i32`, so this is
   lossless and halves the largest column family. The cost: there is no memcpy
   shortcut from stored bytes into a WKB geometry buffer —
   `multi_get_nodes_wkb_coords` widens through `encoding::push_wkb_coords`, and it
   is named that way so nobody re-derives the opposite. **Convert back with
   `/ 1e7`, never `* 1e-7`**: `1e7` is exactly representable so the division
   rounds once, correctly. In the other direction `f64_to_decimicro` **rounds
   rather than truncates**, because the `.osc` path parses decimal text whose
   nearest `f64` can land a hair below the true value.
2. **Keys are big-endian.** RocksDB sorts lexicographically and delta-encodes
   within a block, and a block is the unit of I/O; little-endian sorts by the
   *least* significant byte, scattering numerically-adjacent ids across the
   keyspace. A building's nodes are usually consecutive ids, so big-endian
   co-locates them in one block. Negative ids would sort above positives as
   unsigned bytes, which never happens in a PBF or a replication diff.
3. **There are two id-list encodings and they are not interchangeable.** Way node
   refs use `encode_delta_id_list` (delta + zigzag varint): near-consecutive ids
   cost one byte instead of eight. It is order-preserving and **must never be
   sorted** — a way's ref order *is* its polygon vertex order. The reverse-index
   CFs keep the fixed-width `encode_fixed_id_list` because they carry a merge
   operator whose *partial* merge concatenates bare 8-byte operands without
   decoding them, which only works on a fixed-width format.

**Gotcha — `import osm` streams all three key spaces in one pass, and that is
safe for a specific reason.** All three are **pure writes** — none reads back out
of RocksDB — so they have no ordering dependency and this does *not* rely on the
PBF being sorted by element type. The passes that do read run after it returns.
Four things:

1. **`BlobReader`, not `IndexedReader`** — `create_index` reads only blob
   *headers*, so it knows offsets but not contents, and the per-blob id ranges
   that would let it skip anything are filled in lazily only once a blob has been
   decompressed. Reading every blob exactly once beats any amount of skipping.
2. **`way.refs()`, never `way.raw_refs()`** — the latter returns *delta-coded*
   values straight out of the protobuf, so using it silently stores garbage ids.
3. **The sequential blob loop is a measured decision, not an oversight.** It is
   genuinely *safe* to parallelize (every write is a blind put or a commutative
   merge), and an earlier version did with `par_bridge`. Removed after
   measurement: 12 cores bought **41s on a 5m 00s pass**, because the pass is
   bound by RocksDB write throughput and the sequential blob read, not decode CPU.
   Nearly all of the win over three scans comes from decompressing once.
   **The same measurement covers the decompression backend, where the trap is
   subtler**: forcing `zlib-ng` measured 4m 46s vs 5m 00s, because the default
   build is *already* on a fast zlib — `zip` (via `prg_convert`) enables
   `flate2/zlib-rs` for the whole graph, so `osmpbf`'s nominal `rust-zlib` default
   never selects miniz_oxide here. Anyone re-benchmarking a flate2 feature must
   check the *resolved* feature set (`cargo tree -f "{p} [{f}]"`).
4. The shutdown flag is polled once per blob (~8k elements), frequent enough to
   stay responsive without hammering an atomic millions of times.

**Gotcha — `import osm` must end with a *forced* compaction, because the
streaming pass leaves `nodes` and `ways` uncompacted.** They are written in id
order, so every flush is non-overlapping and RocksDB *trivially moves* it down
to the bottommost level: the import LOG shows ~320 `nodes` files moved and zero
real compactions, and every one keeps its sequence numbers. The resulting store
probes several levels per lookup and carries an 8-byte seqno trailer on a
16-byte record. `kvstore::compact_osm_families` fixes both; `kv compact` runs it
by hand for a store imported before it existed. Measured on the real store:
`nodes` −16%, `ways` −8.5%, and `update osm`'s read path −33% warm. Three
things:

1. **`BottommostLevelCompaction::Force` is the active ingredient.** A plain
   `compact_range` leaves a trivially moved bottommost file exactly as written —
   same file, seqnos intact. The reverse indexes stay on a plain compaction
   deliberately: their merge operands already forced real compactions at
   import, and forcing `node_to_ways` measured −0.2% for 143 s. Guard:
   `kvstore::tests::compaction_rewrites_id_ordered_data_a_plain_compaction_leaves_alone`.
2. **The bulk commands open with `open_for_bulk_load`** (`max_subcompactions` =
   cores) — `import osm`/`full`, `init`, `kv compact`, chosen in `main.rs`. A
   full Poland import measured 10m57s → 8m04s, all of it in this step, which
   is now faster than the plain reverse-index compaction it replaced. Every
   other command, `run` included, keeps RocksDB's default of 1: it was never
   measured with more, and `run` shares its cores with requests. It has to be
   set at open because `rust-rocksdb` wraps neither the per-call override nor
   `SetDBOptions`.
3. **A family's compaction cannot be interrupted**, only the gaps between
   them, so Ctrl+C can wait up to a minute (`nodes`). It needs ~1.4 GB of free
   disk while it runs (measured peak), and a store it has already compacted
   is simply rewritten again — harmless, just not free.

**Gotcha — `import osm`'s replication stamp is written last, not first.**
`import::osm::import` reads the PBF header's replication info immediately so a
malformed header fails fast, but does not *write* it until every data-loading step
has succeeded. An interrupted import must never leave the stamp visible: it would
make a half-imported database look complete to a later `update osm` or `run`.
Pinned by `failed_import_does_not_stamp_replication_metadata`.

### Serving, caching and the HTTP layer

**Gotcha — tile invalidation is *pushed*, and the rule is about what a site
changes.** There is no read-time freshness check anywhere: `server::tile_store`
is authoritative and a hit is served as-is. What keeps it correct is that every
site changing what a tile renders enqueues the affected z14 cell.

> A site enqueues `tile_dirty_cells` iff it changes **what a tile renders**.
> It enqueues `match_dirty_cells` iff it changes **which objects are
> unmatched**.

Most producers do both. Two do exactly one, and they are the test of the rule:

| site | tile | match | why |
|---|---|---|---|
| `update::changeset::insert_dirty_cells` (refresh apply txn) | ✓ | ✓ | the raw tables changed, so the `*_all` layers are stale the moment the apply commits — before any drain, and even if the delta changes no match decision |
| `compare::drain::drain_batch` (in the batch txn) | ✓ | — | `*_unmatched` changed; it *is* the match recompute |
| `reports::` insert / revoke / expire / import | ✓ | ✓ | `reported` is computed at serve time on layers that read the raw tables, which no drain touches |
| `mappings::street_names::validate_and_swap` | ✓ | ✓ | resolved at serve time *and* a match input |
| `mappings::building_types::validate_and_swap` | ✓ | — | serving-time only; the match rule reads no classification column |
| `update::dirty_cells::note_existing` (OSM) | — | ✓ | `/tiles` reads no `osm_*` table, so an OSM edit reaches a tile only through the drain |
| `compare::reconcile` (`queue reconcile`) | — | ✓ | changes nothing itself; the drain it feeds does the enqueueing |

To enumerate the producers, grep rather than trusting this table:
`grep -rn 'tile_dirty_cells' src/`.

Four further points:

1. **Producers enqueue the bare changed cell**, never a pre-expanded tile list.
   `server::tile_dirty::tiles_for_cell` is the one home for turning a cell into
   tile keys, which keeps the queue an eleventh the size and the ring/parent
   asymmetry in one place.
2. **The expansion is per-tier, and the asymmetry is load-bearing.** z14
   selects rows by *geometry* while tagging them by their representative
   point's cell, so it renders rows its neighbours own and a changed cell
   dirties the **3×3 ring**; radius 1 is exact by
   `dataset::filter_oversized_geometry`'s invariant, not a margin. z12–z13
   select by *cell range* (`cell_x BETWEEN`), so each is an exact function of
   the cells beneath it and a changed cell dirties exactly **one parent per
   zoom**, a pure bit shift. A ring at z12 is waste; a parent-only expansion at
   z14 leaves eight neighbours permanently stale, silently.
3. **What has no dirty cell must wipe the store instead.** `import <source>`
   and `compare <any target>` — not just `full` — rewrite what tiles render
   nationally while enqueueing nothing, so `main.rs`'s dispatch calls
   `clear_tile_store` after each. A single-source `compare buildings` is
   included deliberately: it rewrites `bdot10k_unmatched` across the whole
   country.
4. **`server::tiles::TILE_FORMAT_VERSION` must be bumped by hand whenever the
   MVT SQL changes shape** — a new attribute, a renamed one, a different
   simplification. Nothing about the *rows* changed, so no invalidation fires
   on its own; the constant lives next to the SQL it describes and is stamped
   into every stored value, so a mismatch is a miss and the tile re-renders.
   Without it, every warmed tile keeps its old shape until something unrelated
   dirties its cell.

`jobs::tile_refresh` **overwrites stale tiles in place and deletes a cell's
queue row only after every resident tile it expands to is written** — never
delete-first. It used to evict every resident key and the queue rows up front,
then re-render. A tick cut short in between (a 300 s timeout in a dataset
window is routine) left the rest evicted *and* unqueued, and since residency is
the only way back into the job, they stayed cold until requested. Blocks render
z12 → z13 → z14, so it was always the z14 tier that wore away. A cut-short tick
now leaves its unfinished cells queued with their old tiles resident. A *failed*
render is the one case that evicts and drains — retrying would let a poison block
squat at the head of the oldest-first queue. Re-rendering only store-resident
keys is what keeps background load proportional to what has actually been
rendered. Guard:
`a_tick_cut_short_before_z14_keeps_the_tile_and_its_cell_for_the_next_tick`.

**Gotcha — the HTTP cache layer has one home too.** `src/server/http_cache.rs`
builds every `Cache-Control` and `ETag` this server sends — nothing else should
format one by hand. The API default, `Cache-Control: no-store`, is applied by a
single `SetResponseHeaderLayer::if_not_present` in `build_router`, and it must
stay after `.fallback_service(...)`: `Router::layer` only wraps routes that
already exist when it is called, so applying it earlier would leave the static
frontend and axum's own 404/405/rejection responses unwrapped. The one layer
allowed after it is `CorsLayer::permissive()`, outermost for the same reason
(every response class must carry `Access-Control-Allow-Origin: *`). Three
consequences of that order: CORS preflights (`OPTIONS`, any path) are answered
by the CORS layer itself and never reach a handler or the `no-store` layer, so
they carry no `Cache-Control`; tower-http *appends* its `Vary` rather than
replacing it, which is what keeps the tiles' mandatory `Vary: Accept-Encoding`
intact; and CORS changes what a cross-origin page can *read*, not what it can
*write* — `post_report` takes a bare `String` body, so a `text/plain` POST
needed no preflight and reached it before the layer existed. `/package` (both verbs) is `no-store` for a **correctness** reason, not
freshness: a cached response never reaches `package::log_export`, so
`package_exports` would under-count and `/updates` would under-report. Tile 500s
are deliberately left header-less so the outer default stamps them — an errored
tile cached for even a minute turns a transient DB hiccup into an outage that
outlives it, which is also why a 500 never carries an `ETag`. Only z14 gets an
`ETag`: z5..=z13 are the aggregated/point tiers and `serving_version`'s coverage
is z14-cell-shaped, so falling back to the epoch alone would pin them stale until
the next bump — strictly worse than the plain TTL they already get. **A second
reason has since attached itself to that:** the z5–z11 tile's `ts_*` attributes
are bounded by `now() - [changes] max_age_days`, so its *content* moves with
wall-clock time while nothing in `serving_version` does. Giving that tier an
`ETag` — or a `TileCache` entry — would freeze the recently-updated overlay at
whatever the first request happened to compute. The
static-asset middleware classifies purely on **response status**, not a filename
list: a 404 is left header-less and inherits `no-store`, while anything `ServeDir`
actually served — including its own `304` — gets at least `no-cache`, with
`/fonts/` and `/vendor/` upgraded to a long `max-age`.

**Gotcha — `/status` publishes a slice of the config, and it is an allowlist
that must stay one.** `server::public_config::PublicConfig` is filled field by
field from `Config`; `Config` itself deliberately does not derive `Serialize`.
A "serialize everything but the secrets" shape would publish every field added
later by default, and `Config` holds the TERYT API password, filesystem paths,
the listen address and the backup directory. Three things:

1. **`the_published_config_has_exactly_these_fields` pins the key set**, so
   adding a field fails a test rather than happening as a side effect, and
   `nothing_sensitive_reaches_the_published_config` checks by marker that no
   secret-shaped setting leaks through whatever is published.
2. **A URL goes through `public_url`**: http(s) only, userinfo, query and
   fragment stripped, anything else (a `file://` URL, a bare path) withheld as
   `null`. A secret in the *path* cannot be recognised and is published.
3. **The frontend's own constants are fallbacks, not mirrors.**
   `applyServerConfig` in `web/app.js` validates each value before it replaces
   a default and leaves the default standing when one is missing, because the
   frontend is deployed separately and can sit in front of an older server. A
   new frontend use of a server limit belongs there, not in a new hardcoded
   constant.

**Gotcha — three tiers, two caches, and the tier boundary is not where it
looks.** z12–z14 are *persisted* in RocksDB (`server::tile_store`), push-
invalidated, and content-hash-`ETag`ged; z5–z11 lives in a RAM TTL cache
(`server::tile_cache`). Both `TileStore::disabled()` and `TileCache::new(0, ttl)`
are genuine working no-ops rather than special-cased `Option`s, so
`persist_tiles = false` / `tile_cache_max_bytes = 0` revert either feature by
config alone. Five things to keep straight:

1. **The z5–z11 TTL must be the same config field as that tier's `max-age`.**
   `server::agg_tile_ttl` reads `cache.agg_tile_max_age_seconds`, which is
   exactly what `http_cache` builds its `Cache-Control` from. That equality *is*
   the soundness proof for caching a tier whose content moves with the clock:
   the server can never hold a copy staler than one every browser is already
   entitled to hold under the header we ourselves sent. That field also supplies
   z12–z13's `max-age`, where it carries no such proof and is merely a shared
   default — so if it is ever split, the z5–z11 equality is the half that is
   load-bearing.
2. **`tiles::tile_body_response` is the single response-shaping path** for every
   successful tile, from either cache or a fresh render, so residency cannot
   change status, headers, or bytes. Both caches hold the *same* `TileBody`, so
   that path needs no per-tier branch.
3. **There is no empty-tile 204, and adding one would be a regression.**
   `ST_AsMVT` emits a layer header even over zero features, so an in-range tile
   always has bytes — 23 of them (`empty_tile_returns_ok_not_500` pins this
   against an empty database). `finish_tile_response`'s empty-bytes 204 branch
   fires only for the out-of-range zoom dispatch. "Empty tile ⇒ 204" is the
   convention in other tile servers and is exactly the assumption to not import
   here. **The z12–z13 query has to work for that**, because it groups: a bare
   `GROUP BY tx, ty` emits no row at all for a tile holding nothing, and a
   missing row is not an empty tile. `points_mvt_sql` drives its groups from
   the requested tile list (`env LEFT JOIN proj`) and drops the join's null row
   with a `FILTER`, so an empty group still produces those 23 bytes. Pinned by
   `a_points_batch_answers_for_every_requested_tile_including_empty_ones`.
4. **The store is not consulted for z5–z11 and the RAM cache is not consulted
   above z11.** Sharing one cache across tiers with different invalidation
   stories is the bug the split exists to prevent.
5. **Every persisted tier renders a *batch* of tiles per query.**
   `tiles::render_blocks` groups keys into same-zoom 8×8 blocks under a common
   ancestor and `render_block` picks the tier's query; `tiles warm` and
   `jobs::tile_refresh` call nothing else. Measured against rendering the same
   tiles one at a time: z13 **27×**, and z14 **7.7×** on dense Warsaw, 17× rural,
   32× on sea. Four things follow.

   - **Blocks are same-zoom and ancestor-aligned.** `render_block` derives every
     tile's envelope from one `z`, so a mixed-zoom block would render at the
     wrong zoom rather than fail; and a block's bounding box *is* its ancestor's,
     which is what keeps the batched source scans reading only the area asked
     for. `RENDER_BLOCK_SHIFT = 3` also bounds the result set — a dense 64-tile
     z14 block is ~9.2 MB of MVT in one go.
   - **A block fails as a unit**, degrading to "those tiles stay unwarmed /
     stale" — the same outcome a per-tile failure had, only coarser.
   - **z12–z13 has one SQL text; z14 has two, and that is measured, not
     sloppy.** `points_mvt_sql` batches for free at a batch of one, so it
     *replaced* the per-tile query. z14 cannot: `TileScope::Single` vs
     `Batched` exist because the `buildings` layer's adjacency count is per
     (building, tile), so `Batched` fans the neighbour set out and groups by
     `(tx, ty, rid)` — and at one tile that key has a single distinct value, so
     DuckDB plans a `HASH_JOIN` and materialises the whole `pkg × nb` cross
     product (71.9 → 202.2 ms on the densest tile). The request path stays on
     `Single`. Both arms share every predicate, constant and column list; only
     the wrapper differs.
   - **The `Single` texts must stay constant**, because `query_mvt_layer` caches
     the prepared statement on the text and DuckDB re-plans otherwise — worth
     ~3 ms on every z14 tile. `render_points_tiles` and `query_batched_layer`
     interpolate their tile lists, so they deliberately use plain `prepare`.

**Gotcha — a batched tile query must materialise `ST_AsMVTGeom` in a CTE
before aggregating, or DuckDB crashes.** `ST_AsMVT` raises
`INTERNAL Error: Buffer overflow` — an assertion failure that poisons the
connection, so every later query on it returns
`FATAL … database has been invalidated` — whenever `ST_AsMVTGeom` is evaluated
**inside the aggregate's own input expression** and some group has no surviving
row. An empty tile in a batch is exactly that group, so this fires on sea tiles
and on any ring member with nothing in it. Reduced:

```sql
-- crashes when a group is empty:
SELECT ST_AsMVT(struct_pack(geom := ST_AsMVTGeom(r.geom, …)), …)
  FROM env e LEFT JOIN rows r ON … GROUP BY e.tx
-- works:
WITH proj AS (SELECT ST_AsMVTGeom(r.geom, …) AS geom FROM rows r JOIN env e ON …)
SELECT ST_AsMVT(struct_pack(geom := g.geom), …)
  FROM env e LEFT JOIN proj g ON … GROUP BY e.tx
```

`points_mvt_sql` is safe only because it happens to be written the second way;
`TileScope::body` is written that way deliberately. It is not a wrong-bytes bug
that a smoke test would survive — it takes the process's database handle down —
so `a_z14_batch_answers_for_tiles_holding_nothing` and
`a_points_batch_answers_for_every_requested_tile_including_empty_ones` are the
two tests to keep.

**Gotcha — tiles are stored in the form they are served: gzipped.** This server
does no other response compression (`tower-http` is built with
`["fs", "set-header"]`), so before this the reverse proxy gzipped every tile on
every request; compressing once at level 9 at render time removes that and
shrinks the store at once. Five consequences, each with a silent failure mode:

- **`Vary: Accept-Encoding` is mandatory** and rides on the 304 as well as the
  200 — one URL now has two representations.
- **The identity fallback is not dead code.** `curl` and most monitoring probes
  send no `Accept-Encoding`; they get an on-the-fly gunzip.
- **`Accept-Encoding` is token-parsed** (`http_cache::accepts_gzip`), never
  substring-matched: `gzip;q=0` is a refusal, and `contains("gzip")` would read
  it as consent.
- **The `ETag` hashes the *uncompressed* bytes**, so it identifies content
  rather than encoding — which is what makes one weak validator honest across
  both representations, and what stops a `flate2` version bump from
  invalidating every client's cache. It is FNV-1a 64 by hand because
  `DefaultHasher` is not stable across Rust releases.

- **`orig_len` is stored explicitly**, since a gzip of zero bytes is ~20 bytes
  and the payload length therefore cannot answer "did the render produce
  nothing".

**Gotcha — every MVT query sorts, and dropping the `ORDER BY` breaks the
`ETag` silently rather than loudly.** `ST_AsMVT` emits features in whatever
order the scan produced, which under a parallel scan is not stable — measured
before the sort existed: a z12 tile re-rendered with `match_refresh` disabled,
so `*_unmatched` provably could not have changed, came back the same length
with 331 bytes different and a new `ETag`. Since the `ETag` is a content hash,
that handed a 200 to every client revalidating a tile `tile_refresh` had merely
touched. `server::tiles::deterministic_mvt_order_sql` is the one home for the
sort and carries the measurements; five things about it:

1. **The key is `(ST_YMin, ST_XMin, the whole row)` on the *tile-space*
   geometry.** The row as the final tiebreak is what makes it a total order
   over *distinguishable* rows by construction — two rows tying on it are equal
   structs, so their features are byte-identical and their order cannot matter.
   Explicit identity columns would be provably total for three of the four z14
   layers and only *probably* so for `buildings_all`, whose `LOKALNYID` is
   unique by measurement rather than by schema, and the row measured free.
2. **Y before X is a compression decision**, not a spelling. Tiles are stored
   and served gzipped: over a 253-tile z13 batch, `(y, x)` is −5.0% against
   unordered while `(x, y)` is **+2.1%** and `ST_Hilbert` — the obvious
   spatial-locality answer — is worse still.
3. **Raw tile size is order-invariant at z12/z13 and *not* at z14.** Geometry
   deltas never cross a feature boundary, so reordering cannot move the
   geometry bytes; but `ST_AsMVT` interns attribute values once per layer and
   references them by varint index, so on a layer with a large dictionary the
   order decides which values get one-byte indices. Measured: byte-identical
   raw lengths across five orderings at z12/z13, −0.9% to −1.7% at z14.
4. **The cost lands on cheap tiles, not dense ones.** A one-object z14 tile
   goes 12.7 → 17.1 ms (+33%: four sorted aggregates over almost nothing) while
   the densest pay +6.6%. Budget ~15 extra CPU-minutes on a full-country
   `tiles warm`.
5. **The validator stays weak regardless.** Weak is what lets one `ETag` serve
   both the gzip and the identity representation of the same tile; determinism
   is a separate property and `weak_etag`'s doc should not be read as licence
   to drop the sort.

Adding the sort did **not** bump `TILE_FORMAT_VERSION`, deliberately: a tile
stored in the old order is still a correct tile, so forcing a national
re-render to fix feature order would be a large cost for no client-visible
change. Each tile picks up the new order the first time something dirties its
cell, and its `ETag` moves once and then holds. An operator who wants the
smaller bytes sooner runs `tiles clear` + `tiles warm`.

**Gotcha — cancellation has two signals and one message, and `Ok` vs `Err` is
per-path, never a style choice.** Ctrl+C/SIGTERM sets a process-global flag
(`shutdown::is_requested`, installed by `ctrlc` with `termination`, so
SIGINT/SIGTERM/SIGHUP all land there). Separately, each background job carries a
per-run cancel flag (`JobContext::is_cancelled`) set by a supervisor timeout or
`Scheduler::shutdown`. Long-running work polls whichever can reach it; the ones
reachable from both take the injected `is_cancelled: &dyn Fn() -> bool`. The CLI
passes `&|| false` there and still gets Ctrl+C, because those functions poll the
global flag as well.

1. **`shutdown::check_requested()` is the one home for "stop, the user asked".**
   It bails with `shutdown::SHUTDOWN_BAIL_MESSAGE`, and every purely-global seam
   calls it rather than spelling out its own check. The message being identical is
   the point: an operator reading `job_run_log` needs an interrupted run to look
   the same whichever seam noticed first. Two seams deliberately don't call it —
   `compare_buildings_with_cancel` and `update::dataset::check_cancelled` must
   consult their *injected* closure, so they use the constant directly.
2. **`Ok(())` vs `Err` is decided by whether the path has a durable checkpoint,
   and the two conventions must not be "made consistent".** `update::osm::update`
   returns **`Ok(())`**: it commits one batch at a time and resumes from the
   `metadata` stamp, so stopping early is real partial progress. Everything else
   returns **`Err`**, having no such checkpoint. `compare_buildings`'s grid loop is
   inside a clear-then-repopulate transaction, so an early `Ok` would COMMIT a
   `dest` missing every cell after the interrupt — the silent-outage failure mode
   that transaction exists to prevent. `refresh` lands nothing until its apply
   commits, so an early `Ok` would write a **`Success`** row for a refresh that
   did nothing.
3. **`refresh` checks at exactly three points, all outside the apply
   transaction.** Do not add a fourth inside it: that transaction is the atomic
   unit two tests depend on, and a check inside buys nothing over checking before
   `BEGIN` while adding a rollback path to reason about.
4. **A flag polled between statements cannot touch a statement already running**,
   which is most of the wall time. `shutdown::register_interrupt_handle` closes
   that gap by failing the in-flight DuckDB statement. `try_clone` opens a
   brand-new connection with its own handle, so each owner registers its own:
   `main.rs` the CLI's connection, `server::ClonedConnectionManager` every pooled
   connection. Without the pool's registration a SIGTERM waited out each job's
   statement until systemd killed the process, skipping the checkpoint a clean
   close performs. Clones made outside the pool (`tiles warm`'s workers) are not
   registered and finish their statement.
   `interrupting_a_running_statement_does_not_poison_the_connection` pins both
   that the interrupt lands and that the connection still works afterwards,
   which is what makes `in_transaction`'s `ROLLBACK`-after-error work on the way
   out.

**Gotcha — the prefetch thread's window has a floor as well as a ceiling, and
both must read a *fetch-time* counter.** `update::osm`'s prefetcher and the
apply loop share a download directory and one filename per sequence
(`osc_local_file_name`), so whichever downloads a sequence first, the other
finds it on disk and skips the network call. That dedup is also the trap: two
parties targeting one sequence at once is not a benign duplicate, because
`download::do_download` renames its temp file onto the destination
*unconditionally* — its own comment reasons that the loser of the rename race
merely wastes identical bytes, which is wrong once the winner has since
*unlinked* that path. The apply loop unlinks each `.osc.gz` in
`decompress_and_remove` the moment it is **fetched**, well before
`apply_batch` runs, so a prefetch finishing after that re-creates a file
nothing will ever read again.

`update()`'s `fetch_frontier` is therefore the highest sequence the apply loop
has **claimed** — stored with `batch_end` *before* the batch's fetch loop, and
initialised to the first batch's end *before the thread is spawned* (via
`batch_end_for`, which exists to keep those two expressions from drifting).
The prefetcher skips `next` straight to `frontier + 1` whenever
`next <= frontier`, and takes its ceiling from the frontier too, so the
disk bound counts *unconsumed* files.

**It used to be `last_applied`, advanced inside `apply_batch`, and that leaked
a file per tick.** An apply-time floor still points at sequences the apply
loop is fetching-and-deleting right now, so throughout every batch's fetch
phase the prefetcher was aimed exactly there. Measured, stock defaults: a
steady-state tick (one pending sequence) orphaned **one file, on 10 of 10
ticks, monotonically** — `download_dir` is `std::env::temp_dir()` by default,
so ~1440 files/day on a minutely feed — while downloading that one sequence
**twice** (30 HTTP requests for 10 ticks, now 20). A 100-sequence catch-up
orphaned 15 files and made 117 requests, now 0 and 101. Guards:
`steady_state_ticks_leave_no_downloaded_diff_behind` and
`the_prefetcher_stays_out_of_the_batch_the_apply_loop_claimed`. The latter
asserts duplicate-freedom **and** that the request log has inversions, because
`prefetch_ahead = 0` satisfies duplicate-freedom vacuously.

**The frontier alone leaves an in-flight race, and `PrefetchInFlight` closes
it.** The frontier is read before a download, not held across one, so the
apply loop could claim a sequence the prefetcher was already mid-download of
and fetch it too. That used to be tolerated as a duplicate-count *bound*, and
it was the source of CPU-load flakiness: under load the starved prefetch
thread runs in lockstep with the apply loop and duplicates on nearly every
step (11 of 100 measured), so no fixed bound holds. Now the prefetcher records
its one in-flight sequence and re-reads the frontier under a mutex, and the
apply loop — after storing the frontier — waits out a download of a sequence
it claimed. Each side writes before it reads the other's value, so at least
one always sees the other. **Duplicate downloads are asserted at exactly zero**; a
bound there would hide a regression of this handshake. With the wait removed,
the tests fail in 3 of 5 runs on 4 pinned, loaded cores.

**The prefetcher also unlinks what it downloaded and the apply loop never
reached**, in the same pass after its own loop (so `break`, never `return`,
on `stop`). That backlog — up to `prefetch_ahead` sequences past the stamp after
a shutdown, supervisor timeout or failed batch — is bounded and self-healing,
since replication diffs are immutable and a resuming run reads them off disk
happily; it is cleaned anyway because a run that stops for good never resumes
and `example_config.toml` promises replication diffs are cleaned up regardless
of `cleanup_downloaded_files`. **Driven by the thread's own record of what it
wrote, never a `*.osc.gz` scan of `download_dir`** — the directory is shared
with the apply loop and possibly another instance, and a scan cannot tell a
file this run abandoned from one another run is about to consume. **And it
waits on `stop` first**, because falling out of the download loop does *not*
mean the run is over: that loop also ends on its own once `next` passes
`latest_seq`, which happens as soon as the frontier is within
`prefetch_ahead` of the head, with the apply loop still behind it — so an
ungated cleanup deletes live files (measured: `prefetch_ahead` above the
backlog re-downloaded **63 of 100** sequences, and an unlink landing between
the apply loop's exists-check and `decompress_gz`'s open fails the run
outright). Guards:
`a_cancelled_update_cleans_up_prefetched_sequences_it_never_applied` and
`the_prefetch_cleanup_does_not_delete_files_the_apply_loop_still_needs` —
the latter pins a run that *succeeds* either way, so only its request count
sees the difference.

**Gotcha — two ordering rules in the server's shutdown path, each fixing a silent
hang.** (1) `run` binds `axum::serve(...).await`'s result instead of `?`-ing it,
always calls `scheduler.shutdown(...)`, and only then propagates: a serve error is
exactly when the scheduler most needs telling to stop. (2) `supervise` constructs
its `Notify` waiter and calls `notified.as_mut().enable()` **before** checking
`stop`, not inside the `select!`. `notify_waiters()` only wakes waiters already
registered — it is not a latch — so a supervisor that read `stop == false` a moment
before `shutdown()` set it would register too late and sleep until its next tick,
up to `interval_seconds` (86400 for the dataset jobs), turning a 30s grace into a
de facto 24-hour one. Moving the pair back inside the `select!` silently
reintroduces that race, and **no test catches it** (a deterministic one needs
tokio's `test-util` feature, which this repo does not enable).

## Data Sources

- **OSM:** Poland PBF extract from OSM France, minutely replication feed
- **PRG:** Government address registry (ZIP, parsed via
  [prg_convert](https://github.com/ttomasz/prg_convert/))
- **BDOT10k / EGIB:** Government building registries (GeoParquet)

## Configuration

`--config <path>` points at a TOML file (see `example_config.toml`). Without it,
defaults are used. `RUST_LOG` overrides the config's `log_level`.

**Gotcha:** `duckdb_init_commands` replaces the entire default list — if you
override it, include everything you need (spatial extension, memory limits, etc.).

## Testing

- **Unit tests:** inline `#[cfg(test)]` modules. **Integration tests:** `tests/`,
  using `assert_cmd` with `tempfile` for isolated DBs.
- Run one: `cargo test --test cli_import_osm`
- **Fixtures:** regenerate with `fixtures/scripts/prepare_fixtures.sh`
- **Gotcha — hand-written geometry fixtures need exact binary fractions.**
  Ordinary decimals aren't exactly representable in `f64`, so a ring written to be
  collinear (`21.0`/`21.005`/`21.01`) rounds to a point ~1e-18 off the line, and
  GEOS reports the result as a *valid* sliver polygon rather than the degenerate
  geometry the test meant to exercise — the test then passes for the wrong reason.
  Use eighths (`21.0`/`21.0625`/`21.125`) when a test needs genuine collinearity.
  Related: assert on the *exact* error string (via the named constant) rather than
  a substring, since several guards reject with messages sharing words like
  "degenerate", and a substring assertion can silently pin a different guard.
- **Gotcha — reproducing a CPU-load-dependent flaky test.** Run the whole test
  module (the compiled binary, filtered e.g. `update::osm::tests`), not an isolated
  `--exact` single test, under synthetic CPU load (background `while true; do :;
  done` loops). An isolated run rarely reproduces contention-dependent races: the
  shared `download_runtime`/`download_client` statics and real OS thread scheduling
  only get stressed when sibling tests genuinely compete for CPU in the same process.
- **Gotcha — always run a benchmark inside a memory- and CPU-capped cgroup.**
  Anything that runs `compare`, `import`, `update` or a profiling query against
  the national tables goes through `systemd-run`, never bare:

  ```bash
  systemd-run --user --scope -q \
      -p MemoryMax=12G -p MemorySwapMax=0 -p CPUQuota=400% \
      ./target/release/osmpbudynkiv2 --config <scratch config> compare buildings
  ```

  **The limits are the production server's, not this machine's**, so a number
  measured here is one production could plausibly see. Read off the host on
  2026-10-11: 4 vCPUs (`CPUQuota=400%`), 14.9 GiB RAM with 12 GiB of swap, and
  `MemoryMax=12G` on the service unit (no `MemoryHigh`, no CPU quota). The
  scratch config has to carry the other half — production's DuckDB settings,
  which are not this repo's defaults:

  ```toml
  "SET GLOBAL memory_limit = '6.5GB'",          # default here: 4GB
  "SET GLOBAL threads = 3",                     # default here: 8
  "SET GLOBAL max_temp_directory_size = '12GB'", # default here: 8GB
  ```

  Capping the cgroup at 400% while leaving `threads = 8` is not the same
  thing: eight threads throttled to four cores measure contention, not a
  four-core machine. When the values drift, re-read them rather than trusting
  this paragraph: `nproc`, the `SET GLOBAL` lines of the deployed
  `config.toml`, and `systemctl show osmpbudynkiv2 -p MemoryMax -p MemoryHigh
  -p MemorySwapMax`.

  The cap is also what keeps the desktop alive. An uncapped run on a machine
  that was already swapping pushed the whole session into reclaim on
  2026-10-11: no OOM kill, just an unresponsive desktop and a forced reboot
  that took the scratch directory with it. Four things:

  1. **`MemoryMax` must stay well above `memory_limit`.** DuckDB's limit
     governs its buffer pool, not the process: RSS runs ~0.4 GB over it, and
     the cap also counts the page cache the run touches — which is what makes
     the cgroup reclaim *its own* cache instead of evicting the desktop's.
     Note a `compare` run by hand on the server is not inside the unit, so
     there the 12G is a stand-in for "what a 14.9 GiB shared host can spare".
  2. **`MemorySwapMax=0` is the default, and the one deliberate departure from
     production.** With it, a run that outgrows the cap is killed, alone;
     without it the run swaps into zram and keeps "making progress" for
     minutes. Production does swap (7.6 of its 12 GiB were in use when these
     values were read), so to reproduce *that* — a phase that takes an hour
     there and seconds here — pass `-p MemorySwapMax=12G` instead, knowingly.
  3. **The cap skews multi-phase timings.** Later phases find the cgroup's
     cache full of the earlier phases' pages and re-read from disk (the address
     phase measured 31 s at the end of a capped `compare full`, 10.4 s on its
     own). Time each phase in its own scope.
  4. **Keep scratch off the root disk.** A database copy and DuckDB's
     `temp_directory` under `/tmp` put the benchmark's I/O on the same SSD every
     other program pages its code back in from. Use a directory on
     `/mnt/nvme` (or wherever the real database lives).

  And the two measurement rules that go with it, each of which produced a
  confident wrong answer for `compare::buildings::GRID_STEP`: **the release
  binary only** (the debug binary is ~2.7× slower per grid cell although
  DuckDB is compiled identically in both), and **the real statement only** (a
  stand-in projection lets DuckDB prune columns and understates memory).

## Web frontend (`web/`) & browser testing

`web/index.html` / `app.js` / `style.css` is a static MapLibre GL JS frontend
served from a config-set disk directory (not embedded in the binary). It reads
`/tiles/{z}/{x}/{y}` and `/status` from the running server.

To verify a frontend change in a real browser (required for anything touching
MapLibre style/paint — type-checking and unit tests don't catch rendering bugs):

1. Run the server: `cargo run -- --config example_config.toml run` — **redirect
   output to a file** (`> server.log 2>&1`), don't pipe through `tail -N` without
   `-f`. A non-follow `tail` buffers everything until the process exits, which
   looks identical to a hung server; poll the log with `grep` instead.
2. Drive a browser with `npx playwright cli <command>`. Needs no install — it
   reuses the already-cached `playwright-core`. The `mcp__playwright__*` MCP tool
   has failed in this environment before (missing system Chrome, no sudo). **`npx
   playwright cli open` bare (or `--browser=chrome`) fails the same way** — pass
   `--browser=chromium` explicitly; a plain Chromium build is already cached.
3. **After editing `app.js`, close and reopen the CLI browser session rather than
   reloading the page.** The browser caches the script over plain HTTP, so a
   same-session reload can silently re-run the stale pre-edit version.
4. Check console output before trusting a screenshot — a layer can fail to parse
   and simply not render, with no symptom except a console error.
5. **This environment has no outbound network**, so `tile.openstreetmap.org` 404s
   and the raster basemap renders blank. Vector-tile layers still draw normally — a
   blank basemap is expected, not a failed verification. Corollary: a color chosen
   to read well *against the basemap* can't be judged here, only against white.

**Gotcha — map interaction handlers must respect `appDrawState`.** The
area-drawing tool (rectangle / "Punkty" / freehand, feeding `POST /package`) is a
modal state machine — `"idle"` / `"drawing"` / `"selected"` — layered over map
handlers registered once at startup that know nothing about it. Any handler
reacting to click or hover needs an `if (appDrawState === "drawing") return;`
guard, or it fires *during* drawing: the feature-popup handlers on
`CLICKABLE_LAYERS` opened a popup on every vertex click landing on a building, and
the `mouseenter`/`mouseleave` pair fought the crosshair cursor. All four are
guarded now, and **nothing catches a missing guard automatically** — a popup is not
a console error and no test covers it. In the other direction, `teardownDrawMode`
is the single place undoing everything drawing mode changed (`dragPan`,
`doubleClickZoom`, the cursor, the mode's own listeners), unconditionally and
without needing to know which mode was active; every exit path goes through it,
which keeps "no path leaves the map stuck" true by construction.

**Gotcha — the view options are per-viewer and deliberately stay out of the
URL hash.** `#display-options-modal` (a building-area range, the two
"Wszystkie" layers) is stored under `DISPLAY_OPTIONS_STORAGE_KEY` only, and
defaults are stored as *nothing*. A shared link describes what to look at and
must not hide the recipient's buildings. Because the options survive visits,
the orange dot on "Opcje widoku" is load-bearing: without it a returning user
sees buildings missing with nothing saying why. The area filter bounds the
z14 tiles' `approx_area_m2`, so it cannot reach the z12–13 dots or the z5–11
grid, and it never touches `/package`. It *does* reach bulk reporting, which
is correct: `computeReportSelection` uses `queryRenderedFeatures`, which skips
filtered-out features. The two-thumb slider is two stacked native range inputs
indexing `AREA_STEPS` (the last position is "no upper limit", stored as
`null`), and the text fields under it store *any* whole number — so the
steps are the slider's vocabulary, not the state's. Two consequences: a thumb
shows a typed value at the nearest step **outward** (`minThumbIndex` rounds
down, `maxThumbIndex` up, so the fill never looks narrower than the applied
range), and a thumb move sets **only its own bound** — rebuilding both from
thumb positions would snap a typed 12 m² to 10. The inputs take pointer
events **on their thumbs only** — without that the upper input swallows every
press aimed at the lower thumb.

**Gotcha — the `hidden` attribute loses to any class that sets `display`.**
`.source-toggle` and `.ratio-legend` set `display: flex`, which ties the UA
stylesheet's `[hidden] { display: none }` on specificity and wins because author
CSS beats the UA sheet — so toggling `hidden` from JS silently does nothing.
`style.css` carries an explicit `[hidden]` override per affected element; a new
class-styled element that JS shows/hides via the attribute needs its own.

**Gotcha — MapLibre paint properties don't resolve CSS `var(...)`.** They're
MapLibre's own expression language, evaluated against the style JSON at
construction time. Baking `var(--x)` into a paint property fails style validation
immediately — the layer never renders, and patching it later via
`setPaintProperty` in a `load` handler is too late, since construction already
threw. Resolve real values from `getComputedStyle(document.documentElement)`
*before* building the style object — `app.js` reads them into a block of
`const …Color` bindings (`buildingAccentColor`, `addressUnmatchedColor`, …) at
the top of its IIFE — so `style.css` stays the single source of truth for colors,
light and dark included.

**Gotcha — the theme is an attribute, and MapLibre never sees it change.** Dark
tokens key on `:root[data-theme="dark"]`, never on the `prefers-color-scheme`
media query: an inline script in `index.html`'s `<head>` resolves stored choice
> system setting into that attribute before first paint (no flash), and
`#theme-toggle` flips it. A dark-only CSS rule written against the media query
instead would ignore an explicit light choice. `unavailable.html` carries its
own copy of the script and tokens, since the proxy serves it when nothing else
is reachable; `stats.html` carries a copy of the script and `stats.js` its own
toggle (the map-free half of app.js's), so a change to the storage key or the
store rule has three homes. The six tokens the dark block redefines are `let`,
filled by `readThemeColors`; on a switch, `applyThemeToMap` pushes them into
every paint property that used one. **A new paint use of a theme-dependent
token needs a line there** — a missed one keeps the previous theme's colour
until a reload, and nothing errors.
