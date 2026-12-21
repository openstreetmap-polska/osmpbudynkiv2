use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use duckdb::Connection;
use duckdb::arrow::datatypes::Schema;
use duckdb::core::LogicalTypeId;
use duckdb::vtab::arrow::to_duckdb_logical_type_for_field;
use prg_convert::terc::Terc;
use prg_convert::{CoordOrder, get_address_parser_2021_zip, get_teryt_mapping};
use tracing::info;
use zip::ZipArchive;

use crate::config::{Config, CoordinateOrder};
use crate::download::download_file_cancellable;
use crate::utils::format_duration;

const PRG_DOWNLOAD_FILENAME: &str = "PRG-punkty_adresowe.zip";

/// Resolved PRG input: the zip path, whether it was downloaded (vs.
/// user-supplied), and the TERC mapping needed to parse it.
pub(crate) type PreparedSource = (PathBuf, bool, Arc<HashMap<String, Terc>>);

/// Import PRG addresses (2021 GML schema) from a local zip file into the
/// `prg_addresses` DuckDB table.
///
/// The current GUGiK distribution (`PRG-punkty_adresowe_YYYY-MM-DD.zip`) is a
/// single zip containing one `NOWE_*.gml` per voivodeship plus the legacy
/// `*.xml` 2012-schema files. We process every entry whose name ends in `.gml`
/// (case-insensitive) and ignore the rest.
///
/// A TERC mapping is required to resolve voivodeship/county/municipality names
/// from the TERYT codes embedded in the 2021 GML. Resolution priority:
/// `--terc-file` CLI flag > `teryt.file_path` in config > TERYT API download.
///
/// `coordinate_order` is the `--coordinate-order` CLI flag; see
/// [`resolve_coordinate_order`].
pub fn import(
    conn: &Connection,
    config: &Config,
    file: Option<&Path>,
    terc_file: Option<&Path>,
    url: &str,
    coordinate_order: Option<CoordinateOrder>,
) -> Result<()> {
    let total = std::time::Instant::now();

    let (zip_path, was_downloaded, terc) =
        prepare_source(config, file, terc_file, url, true, &|| false)?;
    let coordinate_order = resolve_coordinate_order(config, coordinate_order);

    let raw_table = "prg_addresses_raw";
    stream_gml_into(conn, &zip_path, &terc, raw_table, coordinate_order)?;
    cleanup_if_downloaded(&zip_path, was_downloaded && config.cleanup_downloaded_files);

    // Materialize the final table with a geometry column built from
    // EPSG:4326 lon/lat (the parser already reprojected from EPSG:2180).
    let t = std::time::Instant::now();
    let stats = materialize_into(conn, crate::dataset::PRG.table, raw_table)?;
    // `import prg` has no `job_run_log` integration the way `update prg`'s
    // `refresh` -> `summarize_refresh` does, so this `info!` is the only
    // operator-visible signal that `materialize_into` silently dropped a row
    // for having no coordinates or a NULL or duplicate `lokalny_id` --
    // surface every count rather than discarding the returned `LoadStats`.
    info!(
        elapsed = %format_duration(t.elapsed()),
        skipped_missing_coordinates = stats.skipped_missing_coordinates,
        skipped_null_key = stats.skipped_null_key,
        skipped_duplicate_key = stats.skipped_duplicate_key,
        "Step done: build prg_addresses with geom column"
    );

    let t = std::time::Instant::now();
    crate::db::create_rtree_indexes(conn, "prg_addresses")?;
    info!(
        elapsed = %format_duration(t.elapsed()),
        "Step done: create spatial index"
    );

    store_teryt_units(conn, &terc);

    let count: i64 = conn.query_row("SELECT COUNT(*) FROM prg_addresses", [], |row| row.get(0))?;

    info!(
        count,
        elapsed = %format_duration(total.elapsed()),
        "PRG import complete"
    );

    super::record_imported_at(conn, &crate::dataset::PRG);
    Ok(())
}

/// Refresh `prg_addresses` from a fresh snapshot, reusing the import
/// streaming path to build the staging table.
///
/// Takes the inputs [`prepare_source`] produced, via `update::fetch`, which
/// runs it before the dataset job takes `refresh_lock` and owns the zip's
/// cleanup. So this neither downloads nor deletes anything.
///
/// `source_etag` is the validator observed by the caller's HEAD check (see
/// `update::source_unchanged`), if any; it is threaded through unchanged to
/// `dataset::refresh` so it lands in `dataset_refreshes.source_etag`.
///
/// `is_cancelled` is threaded through unchanged to `dataset::refresh`, which
/// polls it (alongside `crate::shutdown::is_requested()`) at three points
/// before its apply transaction begins -- see `dataset::refresh`'s and
/// `check_cancelled`'s doc comments for why cancellation is checked only
/// there and not, e.g., mid-stream through `stream_gml_into`.
pub fn update_prg(
    conn: &Connection,
    config: &Config,
    zip_path: &Path,
    terc: &Arc<HashMap<String, Terc>>,
    coordinate_order: Option<CoordinateOrder>,
    source_etag: Option<&str>,
    is_cancelled: &dyn Fn() -> bool,
) -> Result<()> {
    let coordinate_order = resolve_coordinate_order(config, coordinate_order);
    let result = crate::update::dataset::refresh(
        conn,
        &crate::dataset::PRG,
        |c, target| {
            let raw = format!("{target}_raw");
            stream_gml_into(c, zip_path, terc, &raw, coordinate_order)?;
            // PRG does not filter invalid geometry (that's bdot10k/egib-only,
            // see `crate::dataset::filter_invalid_geometry`), so
            // `materialize_into`'s `LoadStats` carries only the null-key and
            // duplicate-key counts.
            materialize_into(c, target, &raw)
        },
        source_etag,
        is_cancelled,
    );
    if result.is_ok() {
        store_teryt_units(conn, terc);
    }
    result.map(|_| ())
}

/// The axis order to force on the parser, or `None` to let it follow each
/// point's `srsName`. Resolution priority: `--coordinate-order` CLI flag >
/// `prg.coordinate_order` in config; both default to `auto`.
///
/// `None` is right for every file published so far: `prg_convert` reads
/// `srsName="EPSG:2180"` as easting first (the 2021-schema files until August
/// 2026) and anything else as northing first (the files since 2026-10-01).
/// Forcing an order is for a file whose declaration contradicts its numbers,
/// which is what `prg_axis::check_axis_order` reports.
fn resolve_coordinate_order(
    config: &Config,
    cli_override: Option<CoordinateOrder>,
) -> Option<CoordOrder> {
    let order = cli_override.unwrap_or(config.prg.coordinate_order);
    if order != CoordinateOrder::Auto {
        tracing::warn!(
            coordinate_order = ?order,
            "PRG axis order is forced; the srsName declared in the file is ignored"
        );
    }
    order.forced()
}

/// Replace `teryt_units` with the TERC map this load used (see
/// `import::teryt`). Warns instead of failing: by the time it runs the
/// addresses are already committed, and a helper table the statistics page
/// reads for context is no reason to report the PRG load itself as failed.
fn store_teryt_units(conn: &Connection, terc: &HashMap<String, Terc>) {
    match super::teryt::store(conn, terc) {
        Ok(rows) => info!(rows, "Step done: store teryt_units"),
        Err(e) => tracing::warn!(error = %format!("{e:#}"), "could not store teryt_units"),
    }
}

/// Resolve the PRG zip (local file or download) and build the TERC mapping
/// needed to parse it. Resolution priority for TERC: `--terc-file` CLI flag >
/// `teryt.file_path` in config > TERYT API download.
///
/// Does not touch the database — this is pure "get the inputs ready" work
/// shared by both `import` and `update::fetch` (for `update_prg`), and the
/// latter depends on that: it runs outside `refresh_lock`.
///
/// Returns whether the zip was downloaded (vs. a user-supplied `--file`), so
/// callers know whether it's theirs to delete once consumed. `is_cancelled`
/// is polled by the zip download (see `download_file_cancellable`).
pub(crate) fn prepare_source(
    config: &Config,
    file: Option<&Path>,
    terc_file: Option<&Path>,
    url: &str,
    show_progress: bool,
    is_cancelled: &dyn Fn() -> bool,
) -> Result<PreparedSource> {
    let (zip_path, was_downloaded) = match file {
        Some(p) => (PathBuf::from(p), false),
        None => {
            info!(url, "Downloading PRG data");
            let path = download_file_cancellable(
                url,
                &config.download_dir(),
                Some(PRG_DOWNLOAD_FILENAME),
                show_progress,
                is_cancelled,
            )
            .context("Failed to download PRG data")?;
            (path, true)
        }
    };

    let zip_str = zip_path
        .to_str()
        .context("PRG zip path is not valid UTF-8")?;

    // Resolve TERYT: CLI flag takes priority, then config file_path, then API download
    let terc_file_path = terc_file
        .map(PathBuf::from)
        .or_else(|| config.teryt.file_path.as_ref().map(PathBuf::from));

    info!(
        path = zip_str,
        teryt_source = if terc_file_path.is_some() {
            "file"
        } else {
            "api"
        },
        "Preparing PRG addresses source (2021 schema)"
    );

    // Build TERC mapping (small, ~3000 entries — fits comfortably in memory).
    let t = std::time::Instant::now();
    let terc = if let Some(ref path) = terc_file_path {
        let terc_str = path.to_str().context("TERC path is not valid UTF-8")?;
        info!(path = terc_str, "Loading TERC mapping from file");
        get_teryt_mapping(false, &None, &None, &Some(path.clone()))
            .with_context(|| format!("Failed to load TERC mapping from {terc_str}"))?
    } else {
        // No file path provided — check if download is enabled
        if !config.teryt.download {
            bail!(
                "PRG 2021 import requires a TERYT dictionary; \
                 pass --terc-file <PATH>, set teryt.file_path in config, \
                 or set teryt.download = true to fetch from the API"
            );
        }
        // Auto-download from TERYT API
        let username = config
            .teryt
            .api_username
            .clone()
            .or_else(|| std::env::var("TERYT_API_USERNAME").ok())
            .context(
                "TERYT API username required: set teryt.api_username in config \
                 or TERYT_API_USERNAME env var",
            )?;
        let password = config
            .teryt
            .api_password
            .clone()
            .or_else(|| std::env::var("TERYT_API_PASSWORD").ok())
            .context(
                "TERYT API password required: set teryt.api_password in config \
                 or TERYT_API_PASSWORD env var",
            )?;
        info!("Downloading TERC mapping from TERYT API");
        get_teryt_mapping(true, &Some(username), &Some(password), &None)
            .context("Failed to download TERC mapping from TERYT API")?
    };
    let terc = Arc::new(terc);
    info!(
        entries = terc.len(),
        elapsed = %format_duration(t.elapsed()),
        "Step done: load TERC mapping"
    );

    Ok((zip_path, was_downloaded, terc))
}

/// Remove the zip once it's been fully consumed. `should_delete` must already
/// fold in both "we downloaded it ourselves" (a user-supplied `--file` is
/// never deleted) and `config.cleanup_downloaded_files`.
fn cleanup_if_downloaded(zip_path: &Path, should_delete: bool) {
    if should_delete {
        info!(path = %zip_path.display(), "Cleaning up downloaded file");
        let _ = std::fs::remove_file(zip_path);
    }
}

/// Enumerate every `.gml` entry in the PRG zip and stream its parsed arrow
/// batches into `raw_table`, creating it from the first batch's schema and
/// appending the rest. Drops any leftover `raw_table` from a previous run
/// first.
///
/// **Batches go through the `Appender`, not the `arrow()` table function.**
/// Up to duckdb-rs 1.10505, `arrow_recordbatch_to_query_params` pushed every
/// batch into a process-global store that was never freed, so calling it per
/// batch retained the entire parsed PRG snapshot -- ~2.8 GiB of Arrow string
/// buffers -- for the life of the server, once per daily `update prg` (found by
/// heap profiling in production; `docs/prg_arrow_batch_leak.md`). duckdb-rs
/// 1.20000 replaced it with `ArrowBatchRegistration`, which frees its batch on
/// drop, so that hazard is gone. The Appender stays because it copies each
/// batch into the table directly, with no registry and no SQL round trip.
///
/// The table is created by [`create_table_for_schema`] rather than a
/// `CREATE TABLE AS SELECT` over the first batch, so it needs no table
/// function either.
///
/// `coordinate_order` goes straight to the parser (see
/// [`resolve_coordinate_order`]). **An axis order is only ever corrected
/// here, in the parser, never afterwards in SQL**: PRG compares geometry by
/// value, and DuckDB's reprojection differs from `prg_convert`'s in the last
/// bits for a third of all rows, so a position recomputed in SQL would make
/// those rows diff as modified. See `docs/prg_axis_order.md`.
fn stream_gml_into(
    conn: &Connection,
    zip_path: &Path,
    terc: &Arc<HashMap<String, Terc>>,
    raw_table: &str,
    coordinate_order: Option<CoordOrder>,
) -> Result<()> {
    let zip_str = zip_path
        .to_str()
        .context("PRG zip path is not valid UTF-8")?;

    // List the zip once and pick the indices of all 2021 GML entries.
    let mut archive =
        ZipArchive::new(File::open(zip_path).with_context(|| format!("Failed to open {zip_str}"))?)
            .with_context(|| format!("Failed to read PRG zip archive {zip_str}"))?;

    let gml_indices = collect_gml_indices(&mut archive)
        .with_context(|| format!("Failed to enumerate entries in {zip_str}"))?;
    if gml_indices.is_empty() {
        bail!("No .gml entries found in PRG zip {zip_str}");
    }
    info!(
        entries = gml_indices.len(),
        "Found PRG 2021 GML entries in archive"
    );

    // Drop any leftover staging table from a previous run; we (re)create it
    // lazily from the first arrow batch's schema.
    conn.execute_batch(&format!("DROP TABLE IF EXISTS {raw_table}"))
        .with_context(|| format!("Failed to drop existing {raw_table}"))?;

    let t = std::time::Instant::now();
    // Created lazily on the first non-empty batch: the parser's schema is only
    // known from a batch, and an `Appender` cannot be opened on a table that
    // does not exist yet.
    let mut appender: Option<duckdb::Appender<'_>> = None;
    let mut total_rows: usize = 0;
    for (n, &idx) in gml_indices.iter().enumerate() {
        // Checked once per voivodeship entry as well as once per batch below
        // -- a full PRG zip has ~16 entries, each itself taking a while to
        // stream, so this catches a shutdown request sitting between entries
        // without waiting for the next batch-loop check to happen to fire.
        // This function is shared by both `import prg` and `update prg`'s
        // staging load (see `update_prg`'s call above in this file), so a
        // single check here covers both paths. Bails with an `Err`, matching
        // `import::osm::import`'s `check_shutdown` convention: a partially
        // streamed staging table must be reported as a failure, not silently
        // accepted as if the whole zip had loaded -- `materialize_into`
        // would otherwise build the final table from a truncated
        // `raw_table` with no indication anything was cut short.
        crate::shutdown::check_requested()?;
        info!(
            entry = n + 1,
            of = gml_indices.len(),
            zip_index = idx,
            "Streaming PRG GML entry"
        );
        let parser = get_address_parser_2021_zip(
            &mut archive,
            &2048, // STANDARD_VECTOR_SIZE; arrow vtab panics on larger batches
            terc,
            idx,
            coordinate_order,
        )
        .with_context(|| format!("Failed to build PRG 2021 parser for zip entry {idx}"))?;

        for batch in parser {
            // Same rationale as the entry-loop check above, at finer grain:
            // a single GML entry (one voivodeship) can itself take a while
            // to stream through its ~2048-row batches, so this is the seam
            // that actually bounds how long a shutdown request waits before
            // being noticed.
            crate::shutdown::check_requested()?;
            if batch.num_rows() == 0 {
                continue;
            }
            total_rows += batch.num_rows();
            let app = match appender.as_mut() {
                Some(app) => app,
                None => {
                    create_table_for_schema(conn, raw_table, &batch.schema())?;
                    appender.insert(
                        conn.appender(raw_table)
                            .with_context(|| format!("Failed to open appender on {raw_table}"))?,
                    )
                }
            };
            app.append_record_batch(batch)
                .with_context(|| format!("Failed to append PRG batch to {raw_table}"))?;
        }
    }
    let Some(mut appender) = appender else {
        bail!("PRG parser yielded no rows");
    };
    // Explicit, not left to `Drop`: the appender buffers rows and flushes the
    // remainder on drop, where a failure can only be swallowed. `materialize_into`
    // would then build from a silently truncated `raw_table`.
    appender
        .flush()
        .with_context(|| format!("Failed to flush PRG rows into {raw_table}"))?;
    info!(
        rows = total_rows,
        elapsed = %format_duration(t.elapsed()),
        "Step done: stream PRG batches into staging table"
    );

    Ok(())
}

/// `CREATE TABLE {table}` with one column per field of `schema`.
///
/// Column types come from `to_duckdb_logical_type_for_field` -- the exact
/// function `Appender::append_record_batch` uses to type the data chunks it
/// appends -- so the table matches the chunks by construction instead of by a
/// second, hand-written Arrow-to-SQL mapping that could drift from it. The only
/// thing restated here is the `LogicalTypeId` -> SQL keyword spelling, and an
/// id with no entry fails loudly rather than guessing: a new `prg_convert`
/// column type must be added deliberately.
fn create_table_for_schema(conn: &Connection, table: &str, schema: &Schema) -> Result<()> {
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let id = to_duckdb_logical_type_for_field(field)
            .map_err(|e| anyhow::anyhow!("PRG column {:?}: {e}", field.name()))?
            .id();
        let sql_type = match id {
            LogicalTypeId::Varchar => "VARCHAR",
            LogicalTypeId::Double => "DOUBLE",
            LogicalTypeId::Float => "FLOAT",
            LogicalTypeId::Boolean => "BOOLEAN",
            LogicalTypeId::Tinyint => "TINYINT",
            LogicalTypeId::Smallint => "SMALLINT",
            LogicalTypeId::Integer => "INTEGER",
            LogicalTypeId::Bigint => "BIGINT",
            LogicalTypeId::Date => "DATE",
            LogicalTypeId::Timestamp => "TIMESTAMP",
            LogicalTypeId::TimestampTZ => "TIMESTAMPTZ",
            other => bail!(
                "PRG column {:?} maps to DuckDB type {other:?}, which create_table_for_schema has no SQL spelling for",
                field.name()
            ),
        };
        columns.push(format!(
            "\"{}\" {sql_type}",
            field.name().replace('"', "\"\"")
        ));
    }
    conn.execute_batch(&format!("CREATE TABLE {table} ({})", columns.join(", ")))
        .with_context(|| format!("Failed to create {table} from the PRG arrow schema"))?;
    Ok(())
}

/// Strip the redundant street-type prefix PRG embeds in `ulica`.
///
/// Warsaw's EMUiA operator writes `TERYTNazwa1` as `ulica Wał Miedzeszyński`
/// while *also* declaring `<prgad:rodzaj>1</prgad:rodzaj>` (= ulica), so the
/// type word arrives duplicated inside the name. `prg_convert` only ever
/// prepends a *missing* type word, never removes an embedded one, so it
/// faithfully passes the duplicate through and we strip it here. See
/// `docs/prg_ulica_prefix.md`.
///
/// Deliberately narrow: only `ulica` / `ul.` are removed. The other cecha
/// words Warsaw spells out — `Aleja`, `Aleje`, `Trakt`, `Osiedle` — are part
/// of the correct name and are used verbatim by OSM.
///
/// The trailing `\S` keeps a bare `"ulica"` (nothing after the prefix) intact
/// rather than turning it into an empty string.
const ULICA_PREFIX_STRIP_SQL: &str = r"CASE
        WHEN regexp_matches(ulica, '^(?i)(ulica|ul\.)\s+\S')
            THEN regexp_replace(ulica, '^(?i)(ulica|ul\.)\s+', '')
        ELSE ulica
     END";

/// Build `target_table` from the streamed `raw_table`, adding a geometry
/// column built from EPSG:4326 lon/lat (the parser already reprojected from
/// EPSG:2180), then drop any row with a NULL record key (see
/// `dataset::non_null_key_sql`) and collapse duplicate keys down to one row
/// each (see `dataset::deduplicate_by_key`). Drops `raw_table` afterwards.
/// Does NOT create an index.
///
/// PRG's record key -- `crate::dataset::PRG.key_columns` -- feeds all three
/// sites below that have to agree on it (the load select's `IS NOT NULL`
/// filter, the count query's `IS NULL` complement, and the dedup's
/// `PARTITION BY`), so they cannot drift.
///
/// Projects an explicit column list rather than `SELECT *`/`SELECT *
/// REPLACE(...)` -- see
/// `docs/superpowers/plans/2026-08-14-column-trimming.md` for the audit
/// behind which of PRG's 24 raw columns are kept (the dropped ones and their
/// restore cost are catalogued in `docs/prg_dropped_columns.md`).
/// `teryt_gmina`/`gmina` are kept despite having no current reader, the same
/// "kept but not compared" shape as `wazny_od_lub_data_nadania` below.
/// `wersja_id` is a special case: it stays in the projection only long
/// enough to feed the dedup's `ORDER BY` below, then is removed via
/// `dataset::drop_ordering_column` -- see that function's doc comment.
///
/// Also normalizes `ulica` via [`ULICA_PREFIX_STRIP_SQL`]. This is the one
/// funnel both `import` and `update`'s staging load pass through, so the
/// normalization lands on both paths from a single site. It is safe to edit
/// freely, unlike the columns discussed next: `ulica` is one of
/// `PRG.compared_columns`, so a change to this expression surfaces as an
/// ordinary "modified" record on the next refresh and self-heals per record
/// with no version bump to remember.
///
/// Contrast that with values derived *outside* `compared_columns` --
/// `centroid` (`DatasetSpec::with_centroid_select`) and EGIB's `rodzaj_kod`
/// (`mappings::egib::RODZAJ_KOD_CASE_SQL`). Those are recomputed for every
/// *staged* row on every refresh, so a record that happens to be modified for
/// some unrelated reason picks up the new expression -- but a record that
/// stays unmodified keeps its old, stale value forever. Editing one of those
/// expressions requires a re-import, not merely a refresh.
pub fn materialize_into(
    conn: &Connection,
    target_table: &str,
    raw_table: &str,
) -> Result<crate::dataset::LoadStats> {
    let non_null = crate::dataset::non_null_key_sql(crate::dataset::PRG.key_columns);
    // The rows the load select keeps. Shared with the axis-order check below,
    // so the check judges exactly the rows that are about to be stored.
    let loaded_rows = format!(
        "dlugosc_geograficzna IS NOT NULL \
           AND szerokosc_geograficzna IS NOT NULL \
           AND {non_null}"
    );
    let inner = format!(
        "SELECT lokalny_id, numer_porzadkowy, \
                ({ULICA_PREFIX_STRIP_SQL}) AS ulica, \
                miejscowosc, kod_pocztowy, teryt_miejscowosc, teryt_gmina, gmina, \
                wazny_od_lub_data_nadania, wersja_id, \
                {point} AS geom \
         FROM {raw_table} \
         WHERE {loaded_rows}",
        point = super::prg_axis::POINT_SQL,
    );

    // A filtered CTAS doesn't report how many rows its WHERE excluded, so
    // count them with a second, narrow query -- unlike BDOT10k/EGIB, which
    // count against the source parquet file on disk (and so can run the
    // count at any point relative to their CREATE TABLE), PRG's source here
    // is the in-database `raw_table`, and the CREATE TABLE statement below
    // drops `raw_table` as the last step of its own `execute_batch`. This
    // count MUST run before that batch executes, or it fails with "table
    // does not exist".
    let null_key_rows: i64 = conn
        .query_row(
            &format!(
                "SELECT count(*) FROM {raw_table} WHERE {}",
                crate::dataset::null_key_sql(crate::dataset::PRG.key_columns)
            ),
            [],
            |r| r.get(0),
        )
        .with_context(|| format!("Failed to count NULL-keyed rows in {raw_table}"))?;

    // The other row `inner`'s WHERE drops: no coordinates to build `geom`
    // from. Before this was counted, a PRG snapshot could lose addresses here
    // with `update:prg`'s job log saying nothing at all, where BDOT10k/EGIB
    // report every row they drop. Keyed rows only (`AND {non_null}`), so it
    // stays disjoint from the null-key count above. Same "before the batch
    // drops `raw_table`" constraint.
    let missing_coordinates_sql =
        format!("(dlugosc_geograficzna IS NULL OR szerokosc_geograficzna IS NULL) AND {non_null}");
    let skipped_missing_coordinates: i64 = conn
        .query_row(
            &format!("SELECT count(*) FROM {raw_table} WHERE {missing_coordinates_sql}"),
            [],
            |r| r.get(0),
        )
        .with_context(|| format!("Failed to count coordinate-less rows in {raw_table}"))?;
    let mut skipped_missing_coordinates_example_ids = Vec::new();
    if skipped_missing_coordinates > 0 {
        let mut stmt = conn
            .prepare(&format!(
                "SELECT lokalny_id FROM {raw_table} WHERE {missing_coordinates_sql} \
                 LIMIT {}",
                crate::dataset::MAX_EXAMPLE_IDS
            ))
            .with_context(|| format!("Failed to prepare coordinate-less id scan on {raw_table}"))?;
        for id in stmt
            .query_map([], |r| r.get::<_, String>(0))
            .with_context(|| format!("Failed to scan coordinate-less ids in {raw_table}"))?
        {
            skipped_missing_coordinates_example_ids
                .push(id.context("Failed to read coordinate-less id")?);
        }
    }

    // Last thing before `target_table` is dropped and rebuilt: an import that
    // fails here leaves an existing `prg_addresses` exactly as it was. The
    // rejected rows are not left behind either -- on the `update` path the raw
    // table is not one of the scratch tables `refresh` cleans up.
    if let Err(e) = super::prg_axis::check_axis_order(conn, raw_table, &loaded_rows) {
        if let Err(drop_err) = conn.execute_batch(&format!("DROP TABLE IF EXISTS {raw_table}")) {
            tracing::warn!(raw_table, error = %drop_err, "failed to drop rejected PRG raw table");
        }
        return Err(e);
    }

    conn.execute_batch(&format!(
        "DROP TABLE IF EXISTS {target_table};
         CREATE TABLE {target_table} AS {inner};
         DROP TABLE {raw_table};"
    ))
    .with_context(|| format!("Failed to materialize {target_table}"))?;

    // Unlike BDOT10k/EGIB, PRG runs no geometry filters at all (there is no
    // `filter_invalid_geometry`/`filter_oversized_geometry`/
    // `filter_undersized_geometry` call for PRG points -- a point has no
    // area, so the last would drop every row), so their "must come after the
    // geometry filters" ordering
    // constraint on the dedup does not apply here. It still has to come
    // after the table is built, to match the other two loaders.
    //
    // `wersja_id DESC` is deliberate: measured on the real 2026-01-10
    // snapshot, lokalny_id 49ba6299-04f9-48c1-8c50-56737d64927e appears
    // twice, differing only in wersja_id and in a field the newer version
    // corrects (`wazny_od_lub_data_nadania` -- one copy carries the typo
    // `0200-07-15`, the other the correction `2003-07-15` at a later
    // wersja_id). Newest wersja_id wins so the correction survives, not the
    // stale typo.
    let mut unique = crate::dataset::deduplicate_by_key(
        conn,
        target_table,
        crate::dataset::PRG.key_columns,
        "wersja_id DESC",
        // Deterministic tiebreak: two rows can only still tie when the diff
        // cannot tell them apart. See `deduplicate_by_key`'s doc comment.
        &crate::dataset::PRG.content_signature_sql(crate::dataset::DEDUP_ROW_ALIAS),
        "lokalny_id",
    )?;
    unique.skipped_null_key = null_key_rows;
    unique.skipped_missing_coordinates = skipped_missing_coordinates;
    unique.skipped_missing_coordinates_example_ids = skipped_missing_coordinates_example_ids;

    // `wersja_id` has served its only purpose (ranking the dedup above) --
    // nothing reads it downstream, so it does not survive into the stored
    // table. Must run after `deduplicate_by_key`, not before: see
    // `dataset::drop_ordering_column`'s doc comment.
    crate::dataset::drop_ordering_column(conn, target_table, "wersja_id")?;

    Ok(unique)
}

/// Walk the archive once and collect indices of entries whose name ends in
/// `.gml` (case-insensitive). The 2021 schema lives in those files; the
/// 2012-schema `.xml` entries are ignored.
fn collect_gml_indices(archive: &mut ZipArchive<File>) -> Result<Vec<usize>> {
    let mut indices = Vec::new();
    for i in 0..archive.len() {
        let entry = archive
            .by_index(i)
            .with_context(|| format!("Failed to read zip entry {i}"))?;
        let is_gml = entry
            .enclosed_name()
            .and_then(|n| {
                n.extension()
                    .map(|e| e.to_ascii_lowercase() == OsStr::new("gml"))
            })
            .unwrap_or(false);
        if is_gml {
            indices.push(i);
        }
    }
    Ok(indices)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::init_db;

    /// Materialize `inputs` (raw `ulica` values) through the real
    /// `materialize_into` and read the resulting column back, so the tests
    /// exercise the actual import SQL rather than a copy of the expression.
    /// Each row gets its own `lokalny_id` (derived from `ord`, so distinct)
    /// and a constant `wersja_id` -- these tests care about `ulica`
    /// stripping, not the key/dedup machinery, so the key columns are just
    /// populated well enough to stay out of the way. The remaining columns
    /// (`numer_porzadkowy` through `wazny_od_lub_data_nadania`) exist purely
    /// because `materialize_into`'s explicit projection now names them --
    /// see `docs/superpowers/plans/2026-08-14-column-trimming.md` -- and are
    /// filled with placeholder constants nothing in these tests inspects.
    fn materialized_ulica(inputs: &[Option<&str>]) -> Vec<Option<String>> {
        let init = vec!["INSTALL spatial".to_string(), "LOAD spatial".to_string()];
        let conn = init_db(Path::new(":memory:"), &init, None).unwrap();
        conn.execute_batch(
            "CREATE TABLE prg_raw (
                 ord INTEGER,
                 ulica VARCHAR,
                 dlugosc_geograficzna DOUBLE,
                 szerokosc_geograficzna DOUBLE,
                 lokalny_id VARCHAR,
                 wersja_id INTEGER,
                 numer_porzadkowy VARCHAR,
                 miejscowosc VARCHAR,
                 kod_pocztowy VARCHAR,
                 teryt_miejscowosc VARCHAR,
                 teryt_gmina VARCHAR,
                 gmina VARCHAR,
                 wazny_od_lub_data_nadania DATE
             );",
        )
        .unwrap();
        for (i, value) in inputs.iter().enumerate() {
            conn.execute(
                "INSERT INTO prg_raw VALUES
                     (?, ?, 21.0, 52.0, ?, 1, '1', 'Test', '00-000', '1465011', '1465011', 'Test Gmina', NULL)",
                duckdb::params![i as i32, value, format!("key-{i}")],
            )
            .unwrap();
        }

        materialize_into(&conn, "prg_out", "prg_raw").unwrap();

        // `ord` is a test-only helper column, not part of `materialize_into`'s
        // explicit projection (see its doc comment), so it does not survive
        // into `prg_out`. `lokalny_id` ("key-{i}") sorts the same as `ord`
        // for the single-digit input counts every caller here uses.
        let mut stmt = conn
            .prepare("SELECT ulica FROM prg_out ORDER BY lokalny_id")
            .unwrap();
        let rows: Vec<Option<String>> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        rows
    }

    #[test]
    fn materialize_strips_the_redundant_ulica_prefix() {
        assert_eq!(
            materialized_ulica(&[
                Some("ulica Wał Miedzeszyński"),
                Some("Ulica Szkółka Brzeźnica"),
                Some("ul. Szkolna"),
                Some("UL. Szkolna"),
            ]),
            vec![
                Some("Wał Miedzeszyński".to_string()),
                Some("Szkółka Brzeźnica".to_string()),
                Some("Szkolna".to_string()),
                Some("Szkolna".to_string()),
            ]
        );
    }

    /// The other cecha words Warsaw spells out are part of the correct name —
    /// OSM uses "Aleja Krakowska" and "Aleje Jerozolimskie" itself — so the
    /// strip must not generalize to them.
    #[test]
    fn materialize_keeps_other_street_type_words() {
        let names = ["Aleja Krakowska", "Aleje Jerozolimskie", "Trakt Lubelski"];
        assert_eq!(
            materialized_ulica(&names.map(Some)),
            names.map(|n| Some(n.to_string())).to_vec()
        );
    }

    /// `Ulanów` shares a prefix with `ulica` but is a whole different word;
    /// the `\s+` in the pattern is what keeps it intact.
    #[test]
    fn materialize_does_not_strip_a_word_merely_starting_with_ul() {
        assert_eq!(
            materialized_ulica(&[Some("Ulanów"), Some("Ulica Ulanowska")]),
            vec![Some("Ulanów".to_string()), Some("Ulanowska".to_string()),]
        );
    }

    /// A bare `"ulica"` has nothing to strip down to, and a NULL street has
    /// nothing to strip at all — neither may become an empty string.
    #[test]
    fn materialize_leaves_degenerate_street_names_alone() {
        assert_eq!(
            materialized_ulica(&[Some("ulica"), Some("ul."), None]),
            vec![Some("ulica".to_string()), Some("ul.".to_string()), None]
        );
    }

    /// The explicit projection must not disturb the rest of the SELECT: the
    /// geometry column still has to be built from the lon/lat pair, and the
    /// coordinate-less filter still applies.
    #[test]
    fn materialize_still_writes_geometry() {
        let init = vec!["INSTALL spatial".to_string(), "LOAD spatial".to_string()];
        let conn = init_db(Path::new(":memory:"), &init, None).unwrap();
        conn.execute_batch(
            "CREATE TABLE prg_raw (
                 ulica VARCHAR,
                 dlugosc_geograficzna DOUBLE,
                 szerokosc_geograficzna DOUBLE,
                 lokalny_id VARCHAR,
                 wersja_id INTEGER,
                 numer_porzadkowy VARCHAR,
                 miejscowosc VARCHAR,
                 kod_pocztowy VARCHAR,
                 teryt_miejscowosc VARCHAR,
                 teryt_gmina VARCHAR,
                 gmina VARCHAR,
                 wazny_od_lub_data_nadania DATE
             );
             INSERT INTO prg_raw VALUES
                 ('ulica Herbaciana', 21.0, 52.0, 'a', 1, '1', 'Test', '00-000', '1465011', '1465011', 'Test Gmina', NULL),
                 ('Aleja Krakowska', 21.5, 52.5, 'b', 1, '2', 'Test', '00-000', '1465011', '1465011', 'Test Gmina', NULL),
                 -- filtered out: no coordinates
                 ('ulica Bezdomna', NULL, NULL, 'c', 1, '3', 'Test', '00-000', '1465011', '1465011', 'Test Gmina', NULL);",
        )
        .unwrap();

        materialize_into(&conn, "prg_out", "prg_raw").unwrap();

        let (rows, null_geoms): (i64, i64) = conn
            .query_row(
                "SELECT COUNT(*),
                        COUNT(*) FILTER (WHERE geom IS NULL)
                 FROM prg_out",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            rows, 2,
            "the coordinate-less row must still be filtered out"
        );
        assert_eq!(null_geoms, 0, "every row must carry a geometry");
    }

    /// A duplicate `lokalny_id` collapses to the row carrying the higher
    /// `wersja_id` -- the real case measured on the 2026-01-10 snapshot (see
    /// `materialize_into`'s doc comment): two rows share one `lokalny_id`,
    /// differing only in `wersja_id` and in a field the newer version
    /// corrects. Driven through the real `materialize_into`, not a copy of
    /// its SQL.
    #[test]
    fn materialize_collapses_duplicate_lokalny_id_to_the_newer_wersja_id() {
        let init = vec!["INSTALL spatial".to_string(), "LOAD spatial".to_string()];
        let conn = init_db(Path::new(":memory:"), &init, None).unwrap();
        conn.execute_batch(
            "CREATE TABLE prg_raw (
                 lokalny_id VARCHAR,
                 wersja_id INTEGER,
                 ulica VARCHAR,
                 dlugosc_geograficzna DOUBLE,
                 szerokosc_geograficzna DOUBLE,
                 numer_porzadkowy VARCHAR,
                 miejscowosc VARCHAR,
                 kod_pocztowy VARCHAR,
                 teryt_miejscowosc VARCHAR,
                 teryt_gmina VARCHAR,
                 gmina VARCHAR,
                 wazny_od_lub_data_nadania DATE
             );
             INSERT INTO prg_raw VALUES
                 ('dup-key', 1, 'stale', 21.0, 52.0, '1', 'Test', '00-000', '1465011', '1465011', 'Test Gmina', NULL),
                 ('dup-key', 2, 'fresh', 21.0, 52.0, '1', 'Test', '00-000', '1465011', '1465011', 'Test Gmina', NULL),
                 ('unique-key', 1, 'other', 22.0, 53.0, '2', 'Test', '00-000', '1465011', '1465011', 'Test Gmina', NULL);",
        )
        .unwrap();

        let stats = materialize_into(&conn, "prg_out", "prg_raw").unwrap();

        assert_eq!(stats.skipped_duplicate_key, 1);
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM prg_out", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 2, "duplicate collapses down to one row per key");

        let surviving_ulica: String = conn
            .query_row(
                "SELECT ulica FROM prg_out WHERE lokalny_id = 'dup-key'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            surviving_ulica, "fresh",
            "the higher wersja_id must win the tie-break, not just any surviving row"
        );
    }

    /// A NULL `lokalny_id` row has no usable identity and cannot be diffed
    /// or deduplicated, so it must not survive into the target table --
    /// mirroring BDOT10k/EGIB's `load_into_drops_null_keyed_rows`.
    #[test]
    fn materialize_drops_null_lokalny_id_rows() {
        let init = vec!["INSTALL spatial".to_string(), "LOAD spatial".to_string()];
        let conn = init_db(Path::new(":memory:"), &init, None).unwrap();
        conn.execute_batch(
            "CREATE TABLE prg_raw (
                 lokalny_id VARCHAR,
                 wersja_id INTEGER,
                 ulica VARCHAR,
                 dlugosc_geograficzna DOUBLE,
                 szerokosc_geograficzna DOUBLE,
                 numer_porzadkowy VARCHAR,
                 miejscowosc VARCHAR,
                 kod_pocztowy VARCHAR,
                 teryt_miejscowosc VARCHAR,
                 teryt_gmina VARCHAR,
                 gmina VARCHAR,
                 wazny_od_lub_data_nadania DATE
             );
             INSERT INTO prg_raw VALUES
                 ('has-key', 1, 'ok', 21.0, 52.0, '1', 'Test', '00-000', '1465011', '1465011', 'Test Gmina', NULL),
                 (NULL, 1, 'no-key', 22.0, 53.0, '2', 'Test', '00-000', '1465011', '1465011', 'Test Gmina', NULL);",
        )
        .unwrap();

        let stats = materialize_into(&conn, "prg_out", "prg_raw").unwrap();

        assert_eq!(stats.skipped_null_key, 1);
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM prg_out", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 1, "the NULL-keyed row must not survive");
    }

    /// A keyed row with no coordinates cannot become a point, so it is
    /// dropped -- and, unlike before, *counted*, so `update:prg`'s job log
    /// reports it the way BDOT10k/EGIB report every row they drop. A row
    /// missing both its key and its coordinates counts as null-key only.
    #[test]
    fn materialize_counts_rows_without_coordinates() {
        let init = vec!["INSTALL spatial".to_string(), "LOAD spatial".to_string()];
        let conn = init_db(Path::new(":memory:"), &init, None).unwrap();
        conn.execute_batch(
            "CREATE TABLE prg_raw (
                 lokalny_id VARCHAR,
                 wersja_id INTEGER,
                 ulica VARCHAR,
                 dlugosc_geograficzna DOUBLE,
                 szerokosc_geograficzna DOUBLE,
                 numer_porzadkowy VARCHAR,
                 miejscowosc VARCHAR,
                 kod_pocztowy VARCHAR,
                 teryt_miejscowosc VARCHAR,
                 teryt_gmina VARCHAR,
                 gmina VARCHAR,
                 wazny_od_lub_data_nadania DATE
             );
             INSERT INTO prg_raw VALUES
                 ('has-both', 1, 'ok', 21.0, 52.0, '1', 'Test', '00-000', '1465011', '1465011', 'Test Gmina', NULL),
                 ('no-lon', 1, 'x', NULL, 52.0, '2', 'Test', '00-000', '1465011', '1465011', 'Test Gmina', NULL),
                 ('no-lat', 1, 'x', 21.0, NULL, '3', 'Test', '00-000', '1465011', '1465011', 'Test Gmina', NULL),
                 (NULL, 1, 'x', NULL, NULL, '4', 'Test', '00-000', '1465011', '1465011', 'Test Gmina', NULL);",
        )
        .unwrap();

        let stats = materialize_into(&conn, "prg_out", "prg_raw").unwrap();

        assert_eq!(stats.skipped_missing_coordinates, 2);
        let mut ids = stats.skipped_missing_coordinates_example_ids.clone();
        ids.sort();
        assert_eq!(ids, vec!["no-lat".to_string(), "no-lon".to_string()]);
        assert_eq!(
            stats.skipped_null_key, 1,
            "the keyless row counts under null-key only"
        );
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM prg_out", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 1);
    }

    /// Part of `docs/superpowers/plans/2026-08-14-column-trimming.md`'s
    /// Testing requirement: `wersja_id`'s removal
    /// (`dataset::drop_ordering_column`, run after the dedup) is a separate
    /// statement from the projection, so it is exactly the kind of step that
    /// gets lost in a refactor while every other test still passes. Also
    /// confirms `teryt_gmina`/`gmina` -- kept despite having no current
    /// reader, see `materialize_into`'s doc comment -- actually survive.
    #[test]
    fn materialize_drops_wersja_id_and_keeps_teryt_gmina_and_gmina() {
        let init = vec!["INSTALL spatial".to_string(), "LOAD spatial".to_string()];
        let conn = init_db(Path::new(":memory:"), &init, None).unwrap();
        conn.execute_batch(
            "CREATE TABLE prg_raw (
                 lokalny_id VARCHAR,
                 wersja_id INTEGER,
                 ulica VARCHAR,
                 dlugosc_geograficzna DOUBLE,
                 szerokosc_geograficzna DOUBLE,
                 numer_porzadkowy VARCHAR,
                 miejscowosc VARCHAR,
                 kod_pocztowy VARCHAR,
                 teryt_miejscowosc VARCHAR,
                 teryt_gmina VARCHAR,
                 gmina VARCHAR,
                 wazny_od_lub_data_nadania DATE
             );
             INSERT INTO prg_raw VALUES
                 ('a', 1, 'Testowa', 21.0, 52.0, '1', 'Test', '00-000', '1465011', '0805011', 'Kolsko', NULL);",
        )
        .unwrap();

        materialize_into(&conn, "prg_out", "prg_raw").unwrap();

        let has_wersja_id: bool = conn
            .query_row(
                "SELECT COUNT(*) > 0 FROM duckdb_columns()
                 WHERE table_name = 'prg_out' AND column_name = 'wersja_id'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            !has_wersja_id,
            "wersja_id must not survive into the stored table -- \
             nothing reads it once the dedup it orders has run"
        );

        let (teryt_gmina, gmina): (String, String) = conn
            .query_row(
                "SELECT teryt_gmina, gmina FROM prg_out WHERE lokalny_id = 'a'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            (teryt_gmina.as_str(), gmina.as_str()),
            ("0805011", "Kolsko")
        );
    }

    /// Asserts against the raw table `stream_gml_into` produces, deliberately,
    /// rather than against `prg_addresses`: the obvious check
    /// (`SELECT DISTINCT wojewodztwo FROM prg_addresses`) is impossible because
    /// `wojewodztwo` is one of the columns `materialize_into` drops (see
    /// `docs/superpowers/plans/2026-08-14-column-trimming.md`,
    /// recommendation (1) under "One real coverage loss to resolve"). TERC is
    /// consumed inside `prg_convert`'s parser regardless of what this loader
    /// stores afterward, so `--terc-file` stays required either way -- this
    /// test pins that the mapping actually landed, not that the flag is merely
    /// accepted.
    #[test]
    fn stream_gml_into_applies_the_terc_mapping_before_materialize_projects_it_away() {
        let init = vec!["INSTALL spatial".to_string(), "LOAD spatial".to_string()];
        let conn = init_db(Path::new(":memory:"), &init, None).unwrap();

        let terc = get_teryt_mapping(
            false,
            &None,
            &None,
            &Some(PathBuf::from("fixtures/teryt.zip")),
        )
        .unwrap();
        let terc = Arc::new(terc);

        stream_gml_into(&conn, Path::new("fixtures/prg.zip"), &terc, "prg_raw", None).unwrap();

        let woj: String = conn
            .query_row("SELECT DISTINCT wojewodztwo FROM prg_raw", [], |r| r.get(0))
            .unwrap();
        assert_eq!(woj, "lubuskie");
    }

    fn stream_fixture(conn: &Connection, coordinate_order: Option<CoordOrder>) {
        let terc = get_teryt_mapping(
            false,
            &None,
            &None,
            &Some(PathBuf::from("fixtures/teryt.zip")),
        )
        .unwrap();
        stream_gml_into(
            conn,
            Path::new("fixtures/prg.zip"),
            &Arc::new(terc),
            "prg_raw",
            coordinate_order,
        )
        .unwrap();
    }

    /// **The exact bits of one projected point, pinned on purpose.** PRG
    /// compares geometry by value and its report signature includes the
    /// geometry, so if this test fails after a dependency bump, the projection
    /// moved and the next `update prg` will (1) diff every one of ~8.6M rows as
    /// modified, dirtying every cell, and (2) expire every active PRG report.
    /// It already happened once: `proj4rs` 0.1.9 -> 0.1.10 (with
    /// `crs-definitions` 0.3.1 -> 0.4.0) moved every latitude by 9e-10 degrees,
    /// about 0.1 mm. Do not "fix" this by editing the numbers without deciding
    /// what to do about those two consequences first.
    #[test]
    fn the_parser_projects_a_known_point_to_known_bits() {
        let init = vec!["INSTALL spatial".to_string(), "LOAD spatial".to_string()];
        let conn = init_db(Path::new(":memory:"), &init, None).unwrap();
        stream_fixture(&conn, None);

        let (x, y, lon, lat): (f64, f64, f64, f64) = conn
            .query_row(
                "SELECT x_epsg_2180, y_epsg_2180, dlugosc_geograficzna, szerokosc_geograficzna
                 FROM prg_raw ORDER BY lokalny_id LIMIT 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!((x, y), (216691.39, 505645.69));
        // `f64` equality on purpose: the same bits, not merely a close value.
        assert_eq!((lon, lat), (14.839103470789498, 52.343421935204525));
    }

    /// The fixture declares `srsName="EPSG:2180"` (easting first), so `auto`
    /// and a forced `xy` agree and a forced `yx` mirrors every point. This is
    /// the proof that the order reaches the parser at all.
    #[test]
    fn stream_gml_into_passes_the_coordinate_order_to_the_parser() {
        let init = vec!["INSTALL spatial".to_string(), "LOAD spatial".to_string()];
        let conn = init_db(Path::new(":memory:"), &init, None).unwrap();
        let read = |order| -> Vec<(f64, f64)> {
            stream_fixture(&conn, order);
            let mut stmt = conn
                .prepare("SELECT x_epsg_2180, y_epsg_2180 FROM prg_raw ORDER BY lokalny_id")
                .unwrap();
            stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<duckdb::Result<_>>()
                .unwrap()
        };

        let auto = read(None);
        assert!(!auto.is_empty());
        assert_eq!(read(Some(CoordOrder::XY)), auto);
        let mirrored: Vec<(f64, f64)> = auto.iter().map(|&(x, y)| (y, x)).collect();
        assert_eq!(read(Some(CoordOrder::YX)), mirrored);
    }

    /// A load that fails the axis-order check must leave an existing target
    /// table exactly as it was and must not leave the rejected rows behind.
    #[test]
    fn materialize_rejects_a_mirrored_load_before_touching_the_target() {
        let init = vec!["INSTALL spatial".to_string(), "LOAD spatial".to_string()];
        let conn = init_db(Path::new(":memory:"), &init, None).unwrap();
        // Hrubieszów (23.9E, 50.8N) with longitude and latitude exchanged.
        conn.execute_batch(
            "CREATE TABLE prg_out AS SELECT 'kept' AS marker;
             CREATE TABLE prg_raw (
                 ulica VARCHAR,
                 dlugosc_geograficzna DOUBLE,
                 szerokosc_geograficzna DOUBLE,
                 lokalny_id VARCHAR,
                 wersja_id INTEGER,
                 numer_porzadkowy VARCHAR,
                 miejscowosc VARCHAR,
                 kod_pocztowy VARCHAR,
                 teryt_miejscowosc VARCHAR,
                 teryt_gmina VARCHAR,
                 gmina VARCHAR,
                 wazny_od_lub_data_nadania DATE
             );
             INSERT INTO prg_raw VALUES
                 ('Testowa', 50.8, 23.9, 'a', 1, '1', 'Test', '00-000', '0611011', '0611011', 'Test Gmina', NULL);",
        )
        .unwrap();

        let err = materialize_into(&conn, "prg_out", "prg_raw").unwrap_err();
        assert!(
            format!("{err:#}").starts_with(crate::import::prg_axis::AXIS_ORDER_BAIL_MESSAGE),
            "{err:#}"
        );

        let marker: String = conn
            .query_row("SELECT marker FROM prg_out", [], |r| r.get(0))
            .unwrap();
        assert_eq!(marker, "kept");
        let raw_left: i64 = conn
            .query_row(
                "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'prg_raw'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(raw_left, 0);
    }
}
