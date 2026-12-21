use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(default)]
pub struct TerytConfig {
    /// When true, download TERYT dictionary from the government SOAP API.
    /// When false, a local file must be provided via `file_path` or `--terc-file`.
    pub download: bool,
    /// Username for TERYT API. Falls back to TERYT_API_USERNAME env var.
    pub api_username: Option<String>,
    /// Password for TERYT API. Falls back to TERYT_API_PASSWORD env var.
    pub api_password: Option<String>,
    /// Path to a local TERC dictionary file (.zip or .xml).
    /// Overridden by the --terc-file CLI flag.
    pub file_path: Option<String>,
}

impl Default for TerytConfig {
    fn default() -> Self {
        Self {
            download: true,
            api_username: None,
            api_password: None,
            file_path: None,
        }
    }
}

/// Order of the two numbers in each PRG `<gml:pos>`; see [`PrgConfig`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum CoordinateOrder {
    /// Follow the `srsName` each point declares (`prg_convert`'s rule).
    #[default]
    Auto,
    /// Easting first, whatever the file declares.
    Xy,
    /// Northing first, whatever the file declares.
    Yx,
}

impl CoordinateOrder {
    /// The order to force on the parser, or `None` to let it follow `srsName`.
    pub fn forced(self) -> Option<prg_convert::CoordOrder> {
        match self {
            CoordinateOrder::Auto => None,
            CoordinateOrder::Xy => Some(prg_convert::CoordOrder::XY),
            CoordinateOrder::Yx => Some(prg_convert::CoordOrder::YX),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
pub struct PrgConfig {
    /// Override for a PRG file whose `srsName` declares one axis order while
    /// its numbers use the other. `auto` is right for every file published so
    /// far; `import::prg_axis::check_axis_order` is what says when it is not.
    /// Overridden by the `--coordinate-order` CLI flag.
    pub coordinate_order: CoordinateOrder,
}

#[derive(Debug, Deserialize)]
#[serde(default)]
pub struct Config {
    pub db_path: String,
    pub rocksdb_path: String,
    pub rocksdb_block_cache_mb: u64,
    pub rocksdb_write_buffer_mb: u64,
    /// Block-cache size for the `tiles` column family only. Deliberately
    /// separate from `rocksdb_block_cache_mb`: tile blocks and OSM node blocks
    /// have unrelated access patterns, and sharing one cache would let a
    /// browsing session evict the nodes `update osm` reads on every minutely
    /// diff. Stored values are already gzipped, so this holds 3-4x more tiles
    /// than the same budget would hold raw MVT.
    pub rocksdb_tile_block_cache_mb: u64,
    pub log_level: String,
    pub http_listen_addr: String,
    /// Directory the `run` HTTP server serves static frontend assets from
    /// (mounted as a fallback route, so it never shadows `/health`,
    /// `/status`, `/tiles`, `/package`, `/updates`). Deployed and versioned
    /// separately from the binary — see the frontend architecture decision:
    /// the release ships binary + config + this directory as sibling files
    /// rather than embedding assets in the binary, since a deployment
    /// already has multiple files (config, systemd unit) to manage.
    /// A missing directory is not an error at startup; requests that would
    /// have served a file just 404.
    pub web_dir: String,
    pub download_dir: Option<String>,
    /// When true (default), files that `import`/`update` downloaded
    /// themselves are deleted once consumed. Set to false to keep them in
    /// `download_dir` — e.g. to avoid re-downloading a large snapshot across
    /// repeated local runs.
    ///
    /// Never applies to a user-supplied `--file` input, which is never
    /// deleted regardless of this setting.
    ///
    /// Gotcha: `download_file`/`download_file_as` skip downloading when a
    /// file already exists at the destination (see `src/download.rs`), and
    /// datasets that always download to the same filename (PRG's zip,
    /// BDOT10k/EGIB's parquet) will silently reuse a stale leftover file
    /// instead of fetching the current snapshot if it was never cleaned up.
    /// Turning this off is safe for one-off/local use but risky for the
    /// unattended `update`/background-job paths — a stale snapshot would be
    /// re-applied as if it were fresh.
    ///
    /// Does NOT cover the OSM incremental replication downloads
    /// (`state.txt`, per-sequence `.osc.gz`) in `update::osm` — those are
    /// always cleaned up unconditionally, because `state.txt` downloads to a
    /// fixed filename and a leftover copy would make every subsequent
    /// `update osm` read a stale sequence number and silently stop applying
    /// new changes.
    pub cleanup_downloaded_files: bool,
    pub teryt: TerytConfig,
    pub prg: PrgConfig,
    pub duckdb_init_commands: Vec<String>,
    /// Number of connections in the shared DuckDB pool used by the `run`
    /// (HTTP server) command. All connections are `try_clone()`s of one base
    /// connection (see `server::ClonedConnectionManager`), so they share live
    /// MVCC state -- raising this increases how many queries (reads and
    /// writes) can genuinely run concurrently instead of queueing behind a
    /// single connection.
    pub db_pool_size: u32,
    pub download_urls: DownloadUrls,
    pub jobs: JobsConfig,
    pub package: PackageConfig,
    pub updates: UpdatesConfig,
    pub changes: ChangesConfig,
    pub cache: CacheConfig,
    pub reports: ReportsConfig,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct JobConfig {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub timeout_seconds: u64,
    /// When false, the job's first run is skipped at server start and it
    /// waits a full `interval_seconds` before running for the first time.
    /// Useful for jobs like the government dataset refreshes, where running
    /// immediately on every server restart (deploys, crashes) is undesirable
    /// but `osm_update`-style "catch up right away" behavior is not needed.
    pub run_on_start: bool,
}

impl Default for JobConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_seconds: 60,
            timeout_seconds: 600,
            run_on_start: true,
        }
    }
}

/// Config for the `osm_update` background job (OSM minutely replication
/// catch-up). Same three fields and defaults as the generic [`JobConfig`] it
/// replaces (`enabled = true`, `interval_seconds = 60`, `timeout_seconds =
/// 600`), plus three catch-up tuning fields read by
/// [`crate::update::osm::update`]: `prefetch_ahead` bounds the background
/// prefetch window (`spawn_prefetcher`), and `batch_commit_threshold` /
/// `batch_size` feed `catch_up_chunk_size`, which decides how many sequences
/// share one DuckDB transaction. All three affect catch-up only -- at
/// `pending == 1` the chunk size is 1, i.e. today's one-sequence-per-
/// transaction path.
#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct OsmUpdateConfig {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub timeout_seconds: u64,
    /// See `JobConfig::run_on_start`.
    pub run_on_start: bool,
    /// How many replication diffs to download ahead of the sequence
    /// currently being applied, during catch-up.
    pub prefetch_ahead: usize,
    /// Batching only engages once the number of pending sequences exceeds
    /// this threshold, so steady state (one pending sequence per tick) stays
    /// on today's one-sequence-per-transaction path byte-for-byte. Applies
    /// only during catch-up.
    pub batch_commit_threshold: u64,
    /// Sequences per DuckDB transaction while catching up. A failed batch
    /// re-downloads every sequence in it (downloaded `.osc.gz` files are
    /// deleted right after decompression, so there is nothing on disk to
    /// resume from), which is a reason to keep this modest. Applies only
    /// during catch-up.
    pub batch_size: usize,
}

impl Default for OsmUpdateConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_seconds: 60,
            timeout_seconds: 600,
            run_on_start: true,
            prefetch_ahead: 8,
            batch_commit_threshold: 20,
            batch_size: 20,
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct RetentionPruneConfig {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub timeout_seconds: u64,
    /// See `JobConfig::run_on_start`.
    pub run_on_start: bool,
    /// How long `package_exports` rows are kept (feeds `GET /updates`).
    pub package_exports_days: u64,
    /// How long `dataset_change_areas` rows are kept. Must stay comfortably
    /// above `[changes].max_age_days` -- rows older than that are never
    /// served anyway.
    pub change_areas_days: u64,
}

impl Default for RetentionPruneConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_seconds: 86400,
            timeout_seconds: 60,
            run_on_start: true,
            package_exports_days: 365,
            change_areas_days: 90,
        }
    }
}

/// The `health_log` job: a periodic journal line with DuckDB's memory by tag,
/// the process's own memory, and the OSM replication lag, plus a WARN when the
/// lag passes `osm_lag_warn_seconds`.
///
/// Added 2026-09-24. Those figures were only readable live from `/status`, so
/// after the fact the journal could not say when `ART_INDEX` had started
/// climbing or how long OSM had been behind.
#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct HealthLogConfig {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub timeout_seconds: u64,
    /// See `JobConfig::run_on_start`.
    pub run_on_start: bool,
    /// Warn once the last applied OSM diff is older than this. The feed
    /// publishes every minute, so a healthy lag stays around 1-2 minutes.
    /// `0` disables the warning. Ignored while `osm_update` is disabled,
    /// when a growing lag is expected.
    pub osm_lag_warn_seconds: u64,
}

impl Default for HealthLogConfig {
    fn default() -> Self {
        Self {
            // On: it only reads, and it is what the journal is missing
            // without it.
            enabled: true,
            interval_seconds: 3600,
            timeout_seconds: 60,
            run_on_start: true,
            osm_lag_warn_seconds: 1800,
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct BackupConfig {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub timeout_seconds: u64,
    /// See `JobConfig::run_on_start`.
    pub run_on_start: bool,
    /// Directory the dumps are written to. Created if missing. Put it on the
    /// same filesystem the server can write to unattended, and expose it with
    /// a static file server (see `example_config.toml`) rather than adding a
    /// route here -- a dump served by the reverse proxy stays reachable while
    /// this process is down, which is exactly when it is wanted.
    pub dir: String,
    /// How long a timestamped dump is kept. `0` disables pruning entirely.
    ///
    /// The newest dump is never pruned whatever its age: dumps are only
    /// written when the content changed, so a table nobody has reported
    /// against in `keep_days` would otherwise delete its own last copy.
    pub keep_days: u64,
}

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            // Opt-in: it writes files to a path the operator chooses, and a
            // default-on job would start dropping them into the working
            // directory of every `run` anywhere.
            enabled: false,
            // Hourly rather than daily. The dump is small and written only
            // when something changed, so the interval costs almost nothing
            // and buys a tighter bound on how much can be lost.
            interval_seconds: 3600,
            timeout_seconds: 60,
            run_on_start: true,
            dir: "backups".to_string(),
            keep_days: 30,
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct MatchRefreshConfig {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub timeout_seconds: u64,
    /// See `JobConfig::run_on_start`.
    pub run_on_start: bool,
    /// Max number of distinct dirty (source, cell) recomputed per tick.
    ///
    /// With the interval this is the drain's ceiling: 2048 every 30 s is 68
    /// cells a second, however fast a cell is. It was 512 while a cell cost
    /// ~20 ms; a run of neighbouring cells now costs ~8 ms a cell on the
    /// national tables, so a full batch is still under 20 s. A batch that
    /// overruns the timeout loses nothing, since cancellation commits what
    /// is finished (`compare::drain::drain_batch`).
    pub batch_size: usize,
}

impl Default for MatchRefreshConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_seconds: 30,
            timeout_seconds: 300,
            run_on_start: true,
            batch_size: 2048,
        }
    }
}

/// `jobs.tile_refresh` — drains `tile_dirty_cells` (see `server::tile_dirty`),
/// re-rendering in place only the stale tiles already resident in
/// `server::tile_store::TileStore`. See `server::jobs::tile_refresh` for why
/// it never deletes first. Mirrors `MatchRefreshConfig`'s shape and defaults
/// on purpose: the two queues share the same "drain what's dirty, oldest
/// first, bounded per tick" pattern, just against a different table and a
/// different store.
#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct TileRefreshConfig {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub timeout_seconds: u64,
    /// See `JobConfig::run_on_start`.
    pub run_on_start: bool,
    /// Max number of distinct dirty `(cell_x, cell_y)` processed per tick.
    pub batch_size: usize,
}

impl Default for TileRefreshConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            interval_seconds: 10,
            timeout_seconds: 300,
            run_on_start: true,
            batch_size: 256,
        }
    }
}

/// Periodic `enqueue_all` sweep — the design's safety net against a dropped
/// enqueue (design ~line 282).
///
/// **Disabled by default, deliberately.** Two measured reasons. The first has
/// largely gone away; the second has not, which is why the default has not
/// moved.
///
/// 1. *Mostly resolved.* A sweep enqueues ~339,000 cells. At the drain's
///    then-measured ~0.9 s/cell that was ~85 h of work, so any interval under
///    ~4 days would pile sweeps on top of each other. Restoring the centroid
///    RTREE on the per-cell recompute cut that to ~0.02–0.05 s/cell (see
///    `docs/per_cell_recompute_cell_guard_scan.md`, sequel to
///    `per_cell_recompute_full_scan.md`), i.e. roughly **2–5 h** — which does
///    fit inside the 24 h default interval.
/// 2. *Still true, and now the sole blocker.* The drain is deliberately
///    oldest-enqueued-first (so no source starves). A bulk sweep therefore
///    sits *in front of* every subsequent OSM edit: a building edited a minute
///    after the sweep started would not reach the serving tables until the
///    whole sweep drained. Even at 2–5 h that is hours of lost freshness on
///    the thing the safety net exists to protect.
///
/// So the remaining work is not "make the cell cheaper" — it is to stop a
/// sweep from head-of-line-blocking live edits (e.g. drain reconcile-sourced
/// cells at a lower priority than OSM-sourced ones, which would need a
/// provenance column on `match_dirty_cells`). Until then, leave this off and
/// rely on `queue reconcile` being run by hand.
#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct MatchReconcileConfig {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub timeout_seconds: u64,
    /// See `JobConfig::run_on_start`.
    pub run_on_start: bool,
}

impl Default for MatchReconcileConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval_seconds: 86400,
            timeout_seconds: 1800,
            run_on_start: true,
        }
    }
}

/// `jobs.reports_reconcile` — retire reports whose government record changed or
/// disappeared. Off by default, but for a different reason than
/// `match_reconcile` above: the cost is trivial (`O(active reports)`, not
/// `O(source table)`), it is simply that `reports::reconcile_source` already
/// runs inside every dataset refresh and every import, so this only ever finds
/// something after an *offline* change — an import run against a stopped
/// server, or a restored snapshot. See `server::jobs::reports_reconcile`.
#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct ReportsReconcileConfig {
    pub enabled: bool,
    pub interval_seconds: u64,
    pub timeout_seconds: u64,
    /// See `JobConfig::run_on_start`.
    pub run_on_start: bool,
}

impl Default for ReportsReconcileConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval_seconds: 86400,
            timeout_seconds: 300,
            run_on_start: false,
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct UpdatesConfig {
    pub default_minutes: u64,
    pub max_minutes: u64,
}

impl Default for UpdatesConfig {
    fn default() -> Self {
        Self {
            default_minutes: 60,
            max_minutes: 1440,
        }
    }
}

/// The recently-updated grid overlay: how far back a z5..z11 tile may carry
/// `dataset_change_areas` timestamps. See `server::tiles::agg_bin_ctes`.
#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct ChangesConfig {
    /// Outer bound on the overlay's reach. The frontend picks its own,
    /// shorter window inside this one and evaluates it client-side, so this
    /// should be at least as long as the longest window the frontend offers
    /// (`CHANGES_WINDOWS` in `web/app.js`, currently 7 d -- exactly this
    /// value, so a longer preset there needs this raised first). Set lower,
    /// nothing goes blind: the value is published through
    /// `server::public_config` and the frontend withdraws the presets it
    /// exceeds.
    ///
    /// Beyond that floor, keep it tight rather than generous. Every z5..z11
    /// tile scans every change row inside this window nationwide -- that is
    /// the only pruning `dataset_change_areas` supports, having no index and
    /// no useful cell ordering -- so per-tile cost is linear in this value and
    /// independent of the tile. 7 days survives a week-long stall of the
    /// daily refresh jobs, and is what the frontend's own longest preset
    /// ("7 dni") now spends in full.
    ///
    /// Unrelated to `jobs.retention_prune.change_areas_days`, which decides
    /// how long the rows are *kept*; rows older than this are simply never
    /// served.
    pub max_age_days: u64,
}

impl Default for ChangesConfig {
    fn default() -> Self {
        Self { max_age_days: 7 }
    }
}

/// `Cache-Control` policy for every response the `run` HTTP server sends --
/// see `server::http_cache` for the one place these values turn into actual
/// header bytes and the full per-endpoint policy table.
#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct CacheConfig {
    /// z14 `/tiles` response max-age. z14 is the finest zoom -- the one
    /// `match_refresh` keeps freshest -- so it gets the shortest TTL of the
    /// two tile tiers.
    pub tile_max_age_seconds: u64,
    /// z5..=z13 (aggregated bins and unbinned points) `/tiles` response
    /// max-age. Coarser zooms move less per individual edit, so they tolerate
    /// a longer TTL than z14.
    pub agg_tile_max_age_seconds: u64,
    /// `/updates` response max-age. Matches the endpoint's pre-Phase-2
    /// hardcoded value (60s) -- see `server::updates`.
    pub updates_max_age_seconds: u64,
    /// `/stats` and `/stats/areas` response max-age. Both are queried per
    /// request (see `server::stats`), so this is their only caching.
    pub stats_max_age_seconds: u64,
    /// max-age for static frontend assets under `web_dir/vendor/` (e.g. the
    /// MapLibre GL JS bundle) -- versioned by path but not content-hashed, so
    /// it gets a cautious week rather than the `immutable` treatment fonts get.
    pub static_max_age_seconds: u64,
    /// max-age for `web_dir/fonts/**`. Glyph PBFs are named by a fixed byte
    /// range per font and never change in place, so they're safe to mark
    /// `immutable` and cache for a year.
    pub font_max_age_seconds: u64,
    /// Maximum size in bytes of the in-process z5..=z11 `/tiles` response
    /// cache (`server::tile_cache::TileCache`) -- see that module's doc for
    /// the two-generation eviction design. Setting this to `0` disables the
    /// cache entirely: `TileCache::new(0, ttl)` is a genuine no-op (every
    /// lookup misses, every insert drops), not a placeholder that still
    /// allocates.
    ///
    /// The default holds that whole tier several times over: z5..=z11 is
    /// ~4,260 tiles, ~20 MB gzipped for all of Poland. z12..=z14 does not
    /// live here at all -- it is persisted in RocksDB by
    /// `server::tile_store`.
    pub tile_cache_max_bytes: u64,
    /// Whether z12..=z14 `/tiles` bodies are persisted to the `tiles` RocksDB
    /// column family. `false` makes `TileStore` a genuine no-op (every lookup
    /// misses, every write drops) and every tile renders cold, which is the
    /// escape hatch if the store is ever suspected of serving stale bytes --
    /// `tiles clear` is the other.
    pub persist_tiles: bool,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            tile_max_age_seconds: 60,
            agg_tile_max_age_seconds: 300,
            updates_max_age_seconds: 60,
            stats_max_age_seconds: 300,
            static_max_age_seconds: 604_800,
            font_max_age_seconds: 31_536_000,
            tile_cache_max_bytes: 67_108_864,
            persist_tiles: true,
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct JobsConfig {
    pub osm_update: OsmUpdateConfig,
    pub retention_prune: RetentionPruneConfig,
    pub backup: BackupConfig,
    pub health_log: HealthLogConfig,
    pub bdot10k_update: JobConfig,
    pub egib_update: JobConfig,
    pub prg_update: JobConfig,
    pub match_refresh: MatchRefreshConfig,
    pub tile_refresh: TileRefreshConfig,
    pub match_reconcile: MatchReconcileConfig,
    pub reports_reconcile: ReportsReconcileConfig,
    pub street_mappings_update: JobConfig,
    pub building_types_update: JobConfig,
}

/// The default `timeout_seconds` of all three dataset refresh jobs: 4 h.
///
/// The timeout covers the snapshot download, which is most of the run and is
/// set by GUGiK's throttle, not by us: ~0.55 MB/s per connection measured
/// 2026-12-21, so ~50 min for BDOT10k's 1.72 GB and ~60 min for EGIB's 2.03
/// GB, against ~35 min the same week. Staging, diff and apply add ~5–10 min,
/// plus whatever wait for `refresh_lock` another source's database half
/// costs. 4 h leaves room for the throttle to tighten further, and is still
/// far inside the daily interval. A download that *stalls* is not what this
/// bounds: the download client's read timeout fails it within minutes.
pub const DATASET_UPDATE_TIMEOUT_SECONDS: u64 = 4 * 3600;

impl Default for JobsConfig {
    fn default() -> Self {
        // Government snapshots are republished irregularly, so a daily poll
        // is plenty; the ETag HEAD check makes a no-op poll nearly free.
        let daily = |timeout_seconds| JobConfig {
            enabled: true,
            interval_seconds: 86400,
            timeout_seconds,
            run_on_start: true,
        };
        Self {
            osm_update: OsmUpdateConfig::default(),
            retention_prune: RetentionPruneConfig::default(),
            backup: BackupConfig::default(),
            health_log: HealthLogConfig::default(),
            bdot10k_update: daily(DATASET_UPDATE_TIMEOUT_SECONDS),
            egib_update: daily(DATASET_UPDATE_TIMEOUT_SECONDS),
            prg_update: daily(DATASET_UPDATE_TIMEOUT_SECONDS),
            match_refresh: MatchRefreshConfig::default(),
            tile_refresh: TileRefreshConfig::default(),
            match_reconcile: MatchReconcileConfig::default(),
            reports_reconcile: ReportsReconcileConfig::default(),
            street_mappings_update: JobConfig {
                enabled: false,
                interval_seconds: 86400,
                timeout_seconds: 300,
                run_on_start: true,
            },
            // Same rationale as street_mappings_update: applied at serve
            // time, so a stale mapping is harmless and there is no urgency
            // to auto-refresh -- an operator opts in explicitly.
            building_types_update: JobConfig {
                enabled: false,
                interval_seconds: 86400,
                timeout_seconds: 300,
                run_on_start: true,
            },
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct PackageConfig {
    /// Maximum allowed area of a /package request bounding box, in square degrees.
    /// Published through `server::public_config`, which is where the frontend
    /// gets its drawing limit.
    pub max_area_sq_deg: f64,
    /// Maximum bounding-box area of an OSM relation requested by id
    /// (`GET /package?relation=`), in square degrees. Separate from
    /// `max_area_sq_deg` because a relation is a whole administrative unit
    /// rather than a hand-drawn area: 629 of the 2,477 gminas exceed 0.04.
    /// The default admits every powiat: the largest, powiat białostocki,
    /// measures 0.790. Measured on the release binary under production's
    /// limits, the heaviest powiat package (powiat poznański, 34,557
    /// features, 13.6 MB) took 3.2 s cold. Not published -- the frontend
    /// draws nothing against it.
    pub max_relation_area_sq_deg: f64,
}

impl Default for PackageConfig {
    fn default() -> Self {
        Self {
            max_area_sq_deg: 0.04,
            max_relation_area_sq_deg: 1.0,
        }
    }
}

/// `POST /report`, the one endpoint where an anonymous client writes rows that
/// change what every other user sees.
///
/// There is deliberately no rate limit and nothing identifying the submitter is
/// stored -- see the `object_reports` comment in `db::create_schema`. The
/// controls are the two below plus after-the-fact `reports revoke --since`.
#[derive(Debug, Deserialize, Clone)]
#[serde(default)]
pub struct ReportsConfig {
    /// Master switch. `false` makes `POST /report` a 404 without a redeploy --
    /// the operator's immediate answer to abuse, since nothing else throttles
    /// the endpoint. Published through `server::public_config` along with the
    /// cap below, so the frontend removes its report controls when it is off.
    pub enabled: bool,
    /// Cap on objects per request. Bounds one request, not a sequence of them:
    /// its real job is to make a mis-drawn bulk selection cheap to recover from
    /// rather than to stop a determined abuser.
    pub max_objects_per_request: usize,
}

impl Default for ReportsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_objects_per_request: 100,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(default)]
pub struct DownloadUrls {
    pub osm_pbf: String,
    pub bdot10k: String,
    pub egib: String,
    pub prg: String,
    pub osm_replication: String,
    pub street_mappings: String,
    pub bdot10k_building_types: String,
    pub egib_building_types: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            db_path: "./osmpbudynkiv2.duckdb".to_string(),
            rocksdb_path: "./osmpbudynkiv2.rocksdb".to_string(),
            rocksdb_block_cache_mb: 512,
            rocksdb_write_buffer_mb: 64,
            rocksdb_tile_block_cache_mb: 256,
            log_level: "info".to_string(),
            http_listen_addr: "127.0.0.1:3000".to_string(),
            web_dir: "./web".to_string(),
            download_dir: None,
            cleanup_downloaded_files: true,
            teryt: TerytConfig::default(),
            prg: PrgConfig::default(),
            // All SET commands use GLOBAL scope. The `run` server pools multiple
            // connections that are try_clone()s of one base connection (see
            // server::ClonedConnectionManager); most DuckDB settings default to
            // GLOBAL scope and are automatically visible to every clone, but a
            // few (e.g. geometry_always_xy, which the spatial extension
            // registers as SESSION-scoped) are NOT and silently only apply to
            // whichever single connection ran the bare `SET` -- verified
            // empirically, see docs/duckdb_connection_visibility_investigation.md.
            // Writing `SET GLOBAL` for all of them makes every setting behave
            // the same way (apply once, visible to every pooled connection)
            // instead of depending on which options happen to default to
            // SESSION scope today.
            duckdb_init_commands: vec![
                "INSTALL spatial".to_string(),
                "LOAD spatial".to_string(),
                "INSTALL icu".to_string(),
                "LOAD icu".to_string(),
                "SET GLOBAL preserve_insertion_order = false".to_string(),
                "SET GLOBAL geometry_always_xy = true".to_string(),
                "SET GLOBAL temp_directory = './osmpbudynkiv2.duckdb.tmp'".to_string(),
                "SET GLOBAL memory_limit = '4GB'".to_string(),
                "SET GLOBAL threads = 8".to_string(),
            ],
            db_pool_size: 8,
            download_urls: DownloadUrls::default(),
            jobs: JobsConfig::default(),
            package: PackageConfig::default(),
            updates: UpdatesConfig::default(),
            changes: ChangesConfig::default(),
            cache: CacheConfig::default(),
            reports: ReportsConfig::default(),
        }
    }
}

impl Default for DownloadUrls {
    fn default() -> Self {
        Self {
            osm_pbf: "https://download.openstreetmap.fr/extracts/europe/poland-latest.osm.pbf"
                .to_string(),
            bdot10k: "https://opendata.geoportal.gov.pl/bdot10k/schemat2021/GeoParquet/OT_BUBD_A.parquet"
                .to_string(),
            egib: "https://opendata.geoportal.gov.pl/InneDane/latest_exports/eziudp_wfs/PARQUET/0_budynki.parquet"
                .to_string(),
            prg: "https://integracja.gugik.gov.pl/PRG/pobierz.php?adresy_zbiorcze_gml"
                .to_string(),
            osm_replication:
                "https://download.openstreetmap.fr/replication/europe/poland/minute".to_string(),
            street_mappings:
                "https://raw.githubusercontent.com/openstreetmap-polska/osmpbudynkiv2/main/mappings/street_names_mappings.csv"
                    .to_string(),
            bdot10k_building_types:
                "https://raw.githubusercontent.com/openstreetmap-polska/osmpbudynkiv2/main/mappings/bdot10k_building_types.csv"
                    .to_string(),
            egib_building_types:
                "https://raw.githubusercontent.com/openstreetmap-polska/osmpbudynkiv2/main/mappings/egib_building_types.csv"
                    .to_string(),
        }
    }
}

impl Config {
    /// Returns the effective download directory: the configured path, or the system temp dir.
    pub fn download_dir(&self) -> PathBuf {
        match &self.download_dir {
            Some(dir) => PathBuf::from(dir),
            None => std::env::temp_dir(),
        }
    }
}

pub fn load_config(path: Option<&Path>) -> Result<Config> {
    match path {
        Some(p) => {
            let content = fs::read_to_string(p)
                .with_context(|| format!("Failed to read config file: {p:?}"))?;
            let config: Config = toml::from_str(&content)
                .with_context(|| format!("Failed to parse config file: {p:?}"))?;
            Ok(config)
        }
        None => Ok(Config::default()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn test_load_config_none_returns_defaults() {
        let config = load_config(None).unwrap();
        assert_eq!(config.db_path, "./osmpbudynkiv2.duckdb");
        assert_eq!(config.rocksdb_path, "./osmpbudynkiv2.rocksdb");
        assert_eq!(config.rocksdb_block_cache_mb, 512);
        assert_eq!(config.rocksdb_write_buffer_mb, 64);
        assert_eq!(config.log_level, "info");
        assert_eq!(config.web_dir, "./web");
        assert!(config.download_dir.is_none());
        assert_eq!(config.download_dir(), std::env::temp_dir());
        assert_eq!(config.duckdb_init_commands.len(), 9);
        assert_eq!(
            config.download_urls.osm_pbf,
            "https://download.openstreetmap.fr/extracts/europe/poland-latest.osm.pbf"
        );
        assert_eq!(
            config.download_urls.osm_replication,
            "https://download.openstreetmap.fr/replication/europe/poland/minute"
        );
    }

    #[test]
    fn test_load_config_partial_file() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        writeln!(tmp, "db_path = \"/custom/path.duckdb\"").unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert_eq!(config.db_path, "/custom/path.duckdb");
        // Other fields should be defaults
        assert_eq!(config.log_level, "info");
        assert_eq!(config.duckdb_init_commands.len(), 9);
    }

    #[test]
    fn test_load_config_full_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
db_path = "/other/db.duckdb"
log_level = "debug"
duckdb_init_commands = ["INSTALL spatial", "LOAD spatial"]

[download_urls]
osm_pbf = "https://example.com/osm.pbf"
bdot10k = "https://example.com/bdot10k.zip"
egib = "https://example.com/egib.parquet"
prg = "https://example.com/prg.zip"
osm_replication = "https://example.com/replication"
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert_eq!(config.db_path, "/other/db.duckdb");
        assert_eq!(config.log_level, "debug");
        assert_eq!(config.duckdb_init_commands.len(), 2);
        assert_eq!(config.download_urls.osm_pbf, "https://example.com/osm.pbf");
        assert_eq!(
            config.download_urls.osm_replication,
            "https://example.com/replication"
        );
    }

    #[test]
    fn test_load_config_nonexistent_file() {
        let result = load_config(Some(Path::new("/nonexistent/config.toml")));
        assert!(result.is_err());
    }

    #[test]
    fn test_load_config_invalid_toml() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(tmp, "this is not valid toml [[[").unwrap();

        let result = load_config(Some(tmp.path()));
        assert!(result.is_err());
    }
    #[test]
    fn test_download_dir_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        writeln!(tmp, "download_dir = \"/my/downloads\"").unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert_eq!(config.download_dir.as_deref(), Some("/my/downloads"));
        assert_eq!(
            config.download_dir(),
            std::path::PathBuf::from("/my/downloads")
        );
    }

    #[test]
    fn test_web_dir_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        writeln!(tmp, "web_dir = \"/srv/osmpbudynkiv2/web\"").unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert_eq!(config.web_dir, "/srv/osmpbudynkiv2/web");
    }

    #[test]
    fn test_cleanup_downloaded_files_default() {
        let config = load_config(None).unwrap();
        assert!(config.cleanup_downloaded_files);
    }

    #[test]
    fn test_cleanup_downloaded_files_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        writeln!(tmp, "cleanup_downloaded_files = false").unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert!(!config.cleanup_downloaded_files);
    }

    #[test]
    fn test_rocksdb_config_defaults() {
        let config = load_config(None).unwrap();
        assert_eq!(config.rocksdb_path, "./osmpbudynkiv2.rocksdb");
        assert_eq!(config.rocksdb_block_cache_mb, 512);
        assert_eq!(config.rocksdb_write_buffer_mb, 64);
        assert_eq!(config.rocksdb_tile_block_cache_mb, 256);
    }

    #[test]
    fn test_rocksdb_config_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
rocksdb_path = "/custom/rocksdb"
rocksdb_block_cache_mb = 256
rocksdb_write_buffer_mb = 32
rocksdb_tile_block_cache_mb = 64
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert_eq!(config.rocksdb_path, "/custom/rocksdb");
        assert_eq!(config.rocksdb_block_cache_mb, 256);
        assert_eq!(config.rocksdb_write_buffer_mb, 32);
        assert_eq!(config.rocksdb_tile_block_cache_mb, 64);
    }

    #[test]
    fn test_teryt_config_defaults() {
        let config = load_config(None).unwrap();
        assert!(config.teryt.download);
        assert!(config.teryt.api_username.is_none());
        assert!(config.teryt.api_password.is_none());
        assert!(config.teryt.file_path.is_none());
    }

    #[test]
    fn test_teryt_config_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
[teryt]
download = false
api_username = "testuser"
api_password = "testpass"
file_path = "/data/TERC.zip"
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert!(!config.teryt.download);
        assert_eq!(config.teryt.api_username.as_deref(), Some("testuser"));
        assert_eq!(config.teryt.api_password.as_deref(), Some("testpass"));
        assert_eq!(config.teryt.file_path.as_deref(), Some("/data/TERC.zip"));
    }

    #[test]
    fn test_prg_coordinate_order_defaults_to_auto() {
        let config = load_config(None).unwrap();
        assert_eq!(config.prg.coordinate_order, CoordinateOrder::Auto);
        assert_eq!(config.prg.coordinate_order.forced(), None);
    }

    #[test]
    fn test_prg_coordinate_order_override() {
        for (value, order, forced) in [
            ("auto", CoordinateOrder::Auto, None),
            ("xy", CoordinateOrder::Xy, Some(prg_convert::CoordOrder::XY)),
            ("yx", CoordinateOrder::Yx, Some(prg_convert::CoordOrder::YX)),
        ] {
            let mut tmp = tempfile::NamedTempFile::new().unwrap();
            write!(tmp, "[prg]\ncoordinate_order = \"{value}\"\n").unwrap();
            let config = load_config(Some(tmp.path())).unwrap();
            assert_eq!(config.prg.coordinate_order, order);
            assert_eq!(config.prg.coordinate_order.forced(), forced);
        }
    }

    /// A typo must not silently fall back to `auto`: the setting exists to
    /// override a wrong reading, and a misspelt override would leave it on.
    #[test]
    fn test_prg_coordinate_order_rejects_an_unknown_value() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(tmp, "[prg]\ncoordinate_order = \"ne\"\n").unwrap();
        assert!(load_config(Some(tmp.path())).is_err());
    }

    #[test]
    fn test_jobs_config_defaults() {
        let config = load_config(None).unwrap();
        assert!(config.jobs.osm_update.enabled);
        assert_eq!(config.jobs.osm_update.interval_seconds, 60);
        assert_eq!(config.jobs.osm_update.timeout_seconds, 600);
        assert_eq!(config.jobs.osm_update.prefetch_ahead, 8);
        assert_eq!(config.jobs.osm_update.batch_commit_threshold, 20);
        assert_eq!(config.jobs.osm_update.batch_size, 20);
        assert!(config.jobs.match_refresh.enabled);
        assert_eq!(config.jobs.match_refresh.interval_seconds, 30);
        assert_eq!(config.jobs.match_refresh.timeout_seconds, 300);
        assert_eq!(config.jobs.match_refresh.batch_size, 2048);
        assert!(config.jobs.tile_refresh.enabled);
        assert_eq!(config.jobs.tile_refresh.interval_seconds, 10);
        assert_eq!(config.jobs.tile_refresh.timeout_seconds, 300);
        assert_eq!(config.jobs.tile_refresh.batch_size, 256);
        // Off by default on purpose: a sweep enqueues ~339k cells, which the
        // drain cannot absorb at its current per-cell cost, and would starve
        // fresh OSM edits behind it. See MatchReconcileConfig.
        assert!(!config.jobs.match_reconcile.enabled);
        assert_eq!(config.jobs.match_reconcile.interval_seconds, 86400);
        assert!(config.jobs.health_log.enabled);
        assert_eq!(config.jobs.health_log.interval_seconds, 3600);
        assert_eq!(config.jobs.health_log.osm_lag_warn_seconds, 1800);
    }

    /// The reconcile job must still be configurable on, or the safety net is
    /// unreachable without a code change.
    #[test]
    fn match_reconcile_can_be_enabled_from_config() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("c.toml");
        std::fs::write(
            &path,
            "[jobs.match_reconcile]\nenabled = true\ninterval_seconds = 604800\n",
        )
        .unwrap();
        let config = load_config(Some(path.as_path())).unwrap();
        assert!(config.jobs.match_reconcile.enabled);
        assert_eq!(config.jobs.match_reconcile.interval_seconds, 604800);
        // Unset field still falls back to the default.
        assert_eq!(config.jobs.match_reconcile.timeout_seconds, 1800);
    }

    #[test]
    fn test_jobs_config_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
[jobs.osm_update]
enabled = false
interval_seconds = 30
timeout_seconds = 120
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert!(!config.jobs.osm_update.enabled);
        assert_eq!(config.jobs.osm_update.interval_seconds, 30);
        assert_eq!(config.jobs.osm_update.timeout_seconds, 120);
    }

    #[test]
    fn test_jobs_config_partial_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
[jobs.osm_update]
interval_seconds = 120
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        // overridden
        assert_eq!(config.jobs.osm_update.interval_seconds, 120);
        // defaults preserved
        assert!(config.jobs.osm_update.enabled);
        assert_eq!(config.jobs.osm_update.timeout_seconds, 600);
        // the three new prefetch/batch fields also fall back to defaults
        // when the TOML doesn't mention them
        assert_eq!(config.jobs.osm_update.prefetch_ahead, 8);
        assert_eq!(config.jobs.osm_update.batch_commit_threshold, 20);
        assert_eq!(config.jobs.osm_update.batch_size, 20);
    }

    /// The three catch-up tuning fields round-trip through TOML, and
    /// omitting one of them still falls back to its own default rather than
    /// to zero. (Their *behaviour* is covered in `update::osm`; this pins
    /// only parsing and defaulting.)
    #[test]
    fn osm_update_config_prefetch_and_batch_fields_parse_from_toml() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
[jobs.osm_update]
prefetch_ahead = 16
batch_commit_threshold = 50
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert_eq!(config.jobs.osm_update.prefetch_ahead, 16);
        assert_eq!(config.jobs.osm_update.batch_commit_threshold, 50);
        // omitted -- falls back to its own default, not zero
        assert_eq!(config.jobs.osm_update.batch_size, 20);
    }

    #[test]
    fn test_package_config_defaults() {
        let config = load_config(None).unwrap();
        assert_eq!(config.package.max_area_sq_deg, 0.04);
        assert_eq!(config.package.max_relation_area_sq_deg, 1.0);
    }

    #[test]
    fn test_package_config_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
[package]
max_area_sq_deg = 0.1
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert_eq!(config.package.max_area_sq_deg, 0.1);
    }

    #[test]
    fn test_retention_prune_config_defaults() {
        let config = load_config(None).unwrap();
        assert!(config.jobs.retention_prune.enabled);
        assert_eq!(config.jobs.retention_prune.interval_seconds, 86400);
        assert_eq!(config.jobs.retention_prune.timeout_seconds, 60);
        assert_eq!(config.jobs.retention_prune.package_exports_days, 365);
        assert_eq!(config.jobs.retention_prune.change_areas_days, 90);
    }

    #[test]
    fn test_retention_prune_config_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
[jobs.retention_prune]
enabled = false
interval_seconds = 3600
timeout_seconds = 30
package_exports_days = 30
change_areas_days = 14
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert!(!config.jobs.retention_prune.enabled);
        assert_eq!(config.jobs.retention_prune.interval_seconds, 3600);
        assert_eq!(config.jobs.retention_prune.timeout_seconds, 30);
        assert_eq!(config.jobs.retention_prune.package_exports_days, 30);
        assert_eq!(config.jobs.retention_prune.change_areas_days, 14);
    }

    #[test]
    fn test_updates_config_defaults() {
        let config = load_config(None).unwrap();
        assert_eq!(config.updates.default_minutes, 60);
        assert_eq!(config.updates.max_minutes, 1440);
    }

    #[test]
    fn test_updates_config_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
[updates]
default_minutes = 30
max_minutes = 720
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert_eq!(config.updates.default_minutes, 30);
        assert_eq!(config.updates.max_minutes, 720);
    }

    #[test]
    fn test_changes_config_defaults() {
        let config = load_config(None).unwrap();
        assert_eq!(config.changes.max_age_days, 7);
    }

    #[test]
    fn test_changes_config_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
[changes]
max_age_days = 2
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert_eq!(config.changes.max_age_days, 2);
    }

    #[test]
    fn test_dataset_update_job_defaults() {
        let config = load_config(None).unwrap();
        assert!(config.jobs.bdot10k_update.enabled);
        assert_eq!(config.jobs.bdot10k_update.interval_seconds, 86400);
        assert_eq!(config.jobs.bdot10k_update.timeout_seconds, 14400);
        assert!(config.jobs.bdot10k_update.run_on_start);
        assert!(config.jobs.egib_update.enabled);
        assert_eq!(config.jobs.egib_update.interval_seconds, 86400);
        assert_eq!(config.jobs.egib_update.timeout_seconds, 14400);
        assert!(config.jobs.egib_update.run_on_start);
        assert!(config.jobs.prg_update.enabled);
        assert_eq!(config.jobs.prg_update.interval_seconds, 86400);
        assert_eq!(config.jobs.prg_update.timeout_seconds, 14400);
        assert!(config.jobs.prg_update.run_on_start);
    }

    #[test]
    fn test_dataset_update_job_run_on_start_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
[jobs.bdot10k_update]
enabled = true
interval_seconds = 3600
timeout_seconds = 300
run_on_start = false
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert!(!config.jobs.bdot10k_update.run_on_start);
        // Untouched jobs keep the default.
        assert!(config.jobs.egib_update.run_on_start);
    }

    #[test]
    fn street_mappings_job_is_disabled_by_default() {
        let cfg = Config::default();
        assert!(!cfg.jobs.street_mappings_update.enabled);
        assert_eq!(cfg.jobs.street_mappings_update.interval_seconds, 86400);
    }

    #[test]
    fn test_dataset_update_job_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
[jobs.bdot10k_update]
enabled = false
interval_seconds = 3600
timeout_seconds = 300
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert!(!config.jobs.bdot10k_update.enabled);
        assert_eq!(config.jobs.bdot10k_update.interval_seconds, 3600);
        assert_eq!(config.jobs.bdot10k_update.timeout_seconds, 300);
        // Unrelated jobs keep their defaults.
        assert!(config.jobs.egib_update.enabled);
        assert_eq!(config.jobs.egib_update.interval_seconds, 86400);
    }

    #[test]
    fn building_types_job_is_disabled_by_default() {
        let cfg = Config::default();
        assert!(!cfg.jobs.building_types_update.enabled);
        assert_eq!(cfg.jobs.building_types_update.interval_seconds, 86400);
    }

    #[test]
    fn building_types_urls_default_to_this_repo() {
        let cfg = Config::default();
        assert_eq!(
            cfg.download_urls.bdot10k_building_types,
            "https://raw.githubusercontent.com/openstreetmap-polska/osmpbudynkiv2/main/mappings/bdot10k_building_types.csv"
        );
        assert_eq!(
            cfg.download_urls.egib_building_types,
            "https://raw.githubusercontent.com/openstreetmap-polska/osmpbudynkiv2/main/mappings/egib_building_types.csv"
        );
    }

    #[test]
    fn building_types_urls_can_be_overridden() {
        let toml = r#"
[download_urls]
bdot10k_building_types = "https://example.test/b.csv"
egib_building_types = "https://example.test/e.csv"
"#;
        let cfg: Config = toml::from_str(toml).unwrap();
        assert_eq!(
            cfg.download_urls.bdot10k_building_types,
            "https://example.test/b.csv"
        );
        assert_eq!(
            cfg.download_urls.egib_building_types,
            "https://example.test/e.csv"
        );
    }

    #[test]
    fn street_mappings_url_defaults_to_this_repo() {
        let cfg = Config::default();
        assert_eq!(
            cfg.download_urls.street_mappings,
            "https://raw.githubusercontent.com/openstreetmap-polska/osmpbudynkiv2/main/mappings/street_names_mappings.csv"
        );
    }

    #[test]
    fn street_mappings_url_can_be_overridden() {
        let toml = r#"
[download_urls]
street_mappings = "https://example.test/m.csv"
"#;
        let cfg: Config = toml::from_str(toml).unwrap();
        assert_eq!(
            cfg.download_urls.street_mappings,
            "https://example.test/m.csv"
        );
    }

    #[test]
    fn test_cache_config_defaults() {
        let config = load_config(None).unwrap();
        assert_eq!(config.cache.tile_max_age_seconds, 60);
        assert_eq!(config.cache.agg_tile_max_age_seconds, 300);
        assert_eq!(config.cache.updates_max_age_seconds, 60);
        assert_eq!(config.cache.stats_max_age_seconds, 300);
        assert_eq!(config.cache.static_max_age_seconds, 604_800);
        assert_eq!(config.cache.font_max_age_seconds, 31_536_000);
        assert_eq!(config.cache.tile_cache_max_bytes, 67_108_864);
        assert!(config.cache.persist_tiles);
    }

    #[test]
    fn test_cache_config_partial_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
[cache]
tile_max_age_seconds = 30
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert_eq!(config.cache.tile_max_age_seconds, 30);
        // Unset fields still fall back to their defaults.
        assert_eq!(config.cache.agg_tile_max_age_seconds, 300);
        assert_eq!(config.cache.updates_max_age_seconds, 60);
        assert_eq!(config.cache.stats_max_age_seconds, 300);
        assert_eq!(config.cache.static_max_age_seconds, 604_800);
        assert_eq!(config.cache.font_max_age_seconds, 31_536_000);
        assert_eq!(config.cache.tile_cache_max_bytes, 67_108_864);
        assert!(config.cache.persist_tiles);
    }

    #[test]
    fn test_teryt_partial_override() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        write!(
            tmp,
            r#"
[teryt]
download = false
file_path = "/data/TERC.zip"
"#
        )
        .unwrap();

        let config = load_config(Some(tmp.path())).unwrap();
        assert!(!config.teryt.download);
        assert!(config.teryt.api_username.is_none());
        assert_eq!(config.teryt.file_path.as_deref(), Some("/data/TERC.zip"));
    }
}
