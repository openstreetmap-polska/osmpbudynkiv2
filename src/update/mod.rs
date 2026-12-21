pub mod changeset;
pub mod dataset;
pub mod diff;
pub mod dirty_cells;
pub mod osm;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use duckdb::Connection;
use prg_convert::terc::Terc;

use crate::cli::UpdateSource;
use crate::config::{Config, CoordinateOrder, DownloadUrls};
use crate::dataset as spec;
use crate::download::download_file_cancellable;
use crate::osm::kvstore::RocksDB;
use crate::utils::format_duration;

/// `show_progress` distinguishes the interactive CLI path (`main.rs`'s
/// `Command::Update`, `true`) from the scheduled background path
/// (`server::jobs::dataset_update::DatasetUpdateJob`, `false`), same
/// rationale as `osm::update`'s parameter of the same name -- a redrawn
/// progress bar is fine on a terminal but just spams a log file. Note OSM's
/// *background* job bypasses `run` entirely and calls `osm::update` directly
/// (see `server::jobs::osm_update`), so this only ever reaches the `Osm` arm
/// from the CLI.
///
/// For a government dataset this is [`fetch`] followed by [`apply`] on the
/// same connection. The background job calls the two itself, with
/// `refresh_lock` taken between them; the CLI has exclusive access to the
/// database and nothing to serialize against.
///
/// `is_cancelled` is forwarded unchanged into both halves -- `run` has no
/// opinion of its own on cancellation, it only routes the caller's signal
/// through. What concrete closure a given call passes depends on the caller:
/// `main.rs`'s `Command::Update` arm passes `&|| false` (the CLI has no job
/// supervisor to cancel it), `server::jobs::dataset_update::DatasetUpdateJob`
/// passes `&|| ctx.is_cancelled()`.
pub fn run(
    conn: &Connection,
    kv: &RocksDB,
    source: UpdateSource,
    config: &Config,
    urls: &DownloadUrls,
    show_progress: bool,
    is_cancelled: &dyn Fn() -> bool,
) -> Result<()> {
    if let UpdateSource::Osm = source {
        return osm::update(
            conn,
            kv,
            config,
            &urls.osm_replication,
            show_progress,
            is_cancelled,
        );
    }
    let stored = dataset_name(&source).and_then(|name| stored_etag(conn, name));
    let fetched = fetch(
        source,
        stored.as_deref(),
        config,
        urls,
        show_progress,
        is_cancelled,
    )?;
    apply(conn, fetched, config, is_cancelled)
}

/// A government snapshot that [`fetch`] has made ready for [`apply`]:
/// downloaded (or supplied with `--file`) and found to differ from the last
/// one applied, or found unchanged.
///
/// Owns the downloaded file, which is deleted when this is dropped, so a
/// fetch that never reaches `apply` (a cancelled job waiting for
/// `refresh_lock`, an error in between) still cleans up after itself.
pub struct Fetched {
    snapshot: Snapshot,
    /// The validator observed by the HEAD check, recorded with the refresh.
    etag: Option<String>,
}

enum Snapshot {
    /// The remote validator matches the one recorded by the last refresh.
    Unchanged {
        source: &'static str,
    },
    Bdot10k(SnapshotFile),
    Egib(SnapshotFile),
    Prg {
        zip: SnapshotFile,
        terc: Arc<HashMap<String, Terc>>,
        coordinate_order: Option<CoordinateOrder>,
    },
}

impl Snapshot {
    fn file(&self) -> Option<&SnapshotFile> {
        match self {
            Snapshot::Unchanged { .. } => None,
            Snapshot::Bdot10k(file) | Snapshot::Egib(file) => Some(file),
            Snapshot::Prg { zip, .. } => Some(zip),
        }
    }
}

/// The network half of a government-dataset refresh: the HEAD check against
/// `stored_etag` (see [`source_unchanged`]), the snapshot download, and for
/// PRG the TERC mapping. Touches no database, deliberately: this is the part
/// that takes an hour (a ~2 GB snapshot at ~0.55 MB/s, measured 2026-12-21),
/// and it must neither hold a pool connection nor sit inside `refresh_lock`.
/// Inside the lock, each source's download also queued behind the others',
/// and the supervisor's timeout clock ran through all of it: four days of
/// BDOT10k refreshes (2026-12-18..21) timed out without ever reaching staging.
///
/// `stored_etag` is [`stored_etag`]'s answer for this source; it is ignored
/// when a local file is given. The download polls `is_cancelled`, so a job
/// whose timeout fires mid-transfer stops instead of finishing a file it will
/// discard. Bails for `UpdateSource::Osm`, which has no snapshot to fetch.
pub fn fetch(
    source: UpdateSource,
    stored_etag: Option<&str>,
    config: &Config,
    urls: &DownloadUrls,
    show_progress: bool,
    is_cancelled: &dyn Fn() -> bool,
) -> Result<Fetched> {
    let Some(name) = dataset_name(&source) else {
        anyhow::bail!("OSM has no snapshot to fetch; it is updated by `osm::update`");
    };
    let (file, url) = match &source {
        UpdateSource::Bdot10k { file } => (file.as_deref(), urls.bdot10k.as_str()),
        UpdateSource::Egib { file } => (file.as_deref(), urls.egib.as_str()),
        UpdateSource::Prg { file, .. } => (file.as_deref(), urls.prg.as_str()),
        UpdateSource::Osm => unreachable!("handled above"),
    };

    let mut etag = None;
    if file.is_none() {
        let (unchanged, remote) = source_unchanged(name, stored_etag, url);
        etag = remote;
        if unchanged {
            tracing::info!(source = name, "source unchanged; skipping refresh");
            return Ok(Fetched {
                snapshot: Snapshot::Unchanged { source: name },
                etag,
            });
        }
    }

    let t = std::time::Instant::now();
    let fetch_file = || -> Result<SnapshotFile> {
        let (path, was_downloaded) = resolve(file, config, url, show_progress, is_cancelled)?;
        Ok(SnapshotFile::new(path, was_downloaded, config))
    };
    let snapshot = match &source {
        UpdateSource::Bdot10k { .. } => Snapshot::Bdot10k(fetch_file()?),
        UpdateSource::Egib { .. } => Snapshot::Egib(fetch_file()?),
        UpdateSource::Prg {
            terc_file,
            coordinate_order,
            ..
        } => {
            let (zip, was_downloaded, terc) = crate::import::prg::prepare_source(
                config,
                file,
                terc_file.as_deref(),
                url,
                show_progress,
                is_cancelled,
            )?;
            Snapshot::Prg {
                zip: SnapshotFile::new(zip, was_downloaded, config),
                terc,
                coordinate_order: *coordinate_order,
            }
        }
        UpdateSource::Osm => unreachable!("handled above"),
    };
    if let Some(snapshot_file) = snapshot.file() {
        log_fetched(name, snapshot_file, t);
    }
    Ok(Fetched { snapshot, etag })
}

/// The database half of a government-dataset refresh: stage, diff and apply
/// what [`fetch`] got (via `dataset::refresh`, or `import::prg::update_prg`),
/// or record a no-op refresh for an unchanged source. The background job runs
/// it under `refresh_lock`. The downloaded file is deleted once it returns,
/// whatever the outcome.
pub fn apply(
    conn: &Connection,
    fetched: Fetched,
    config: &Config,
    is_cancelled: &dyn Fn() -> bool,
) -> Result<()> {
    let Fetched { snapshot, etag } = fetched;
    match snapshot {
        Snapshot::Unchanged { source } => record_noop_refresh(conn, source, etag.as_deref()),
        Snapshot::Bdot10k(file) => {
            let p = path_str(&file.path)?;
            dataset::refresh(
                conn,
                &spec::BDOT10K,
                |c, target| crate::import::bdot10k::load_into(c, target, &p),
                etag.as_deref(),
                is_cancelled,
            )
            .map(|_| ())
        }
        Snapshot::Egib(file) => {
            let p = path_str(&file.path)?;
            dataset::refresh(
                conn,
                &spec::EGIB,
                |c, target| crate::import::egib::load_into(c, target, &p),
                etag.as_deref(),
                is_cancelled,
            )
            .map(|_| ())
        }
        Snapshot::Prg {
            zip,
            terc,
            coordinate_order,
        } => crate::import::prg::update_prg(
            conn,
            config,
            &zip.path,
            &terc,
            coordinate_order,
            etag.as_deref(),
            is_cancelled,
        ),
    }
}

/// The dataset name an update source refreshes, or `None` for OSM, which is
/// not a snapshot refresh.
fn dataset_name(source: &UpdateSource) -> Option<&'static str> {
    match source {
        UpdateSource::Osm => None,
        UpdateSource::Bdot10k { .. } => Some(spec::BDOT10K.name),
        UpdateSource::Egib { .. } => Some(spec::EGIB.name),
        UpdateSource::Prg { .. } => Some(spec::PRG.name),
    }
}

/// The validator recorded by the last refresh of `source` that recorded one,
/// for [`fetch`] to compare against. A failed read is `None`, which only ever
/// means "download it" -- see [`source_unchanged`].
pub fn stored_etag(conn: &Connection, source: &str) -> Option<String> {
    conn.query_row(
        "SELECT source_etag FROM dataset_refreshes
         WHERE source = ? AND source_etag IS NOT NULL
         ORDER BY snapshot_id DESC LIMIT 1",
        duckdb::params![source],
        |row| row.get(0),
    )
    .ok()
}

/// True when the remote snapshot still carries `stored`, the validator
/// recorded by the last successful refresh of `source`. Also returns the
/// remote validator, for the refresh to record.
///
/// A missing validator on either side means "unknown", which is treated as
/// changed — skipping must only ever happen on a positive match.
fn source_unchanged(source: &str, stored: Option<&str>, url: &str) -> (bool, Option<String>) {
    let remote = match crate::download::fetch_etag(url) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(source, error = %e, "HEAD check failed; downloading anyway");
            return (false, None);
        }
    };
    let Some(remote) = remote else {
        return (false, None);
    };
    (stored == Some(remote.as_str()), Some(remote))
}

/// Record a refresh that ran but had nothing to do, so "ran and found no
/// changes" stays distinguishable from "never ran" in /status.
fn record_noop_refresh(conn: &Connection, source: &str, etag: Option<&str>) -> Result<()> {
    // Same rule as the apply path: allocate snapshot_id in the same
    // transaction that consumes it, so the MAX+1 read cannot be split from
    // the INSERT by a concurrent refresh.
    conn.execute_batch("BEGIN TRANSACTION")
        .context("Failed to begin no-op refresh transaction")?;

    let recorded = (|| -> Result<()> {
        let snapshot_id: i64 = conn.query_row(
            "SELECT COALESCE(MAX(snapshot_id), 0) + 1 FROM dataset_refreshes",
            [],
            |row| row.get(0),
        )?;
        conn.execute(
            "INSERT INTO dataset_refreshes VALUES (?, ?, now(), now(), ?, 0, 0, 0)",
            duckdb::params![snapshot_id, source, etag],
        )
        .context("Failed to record no-op refresh")?;
        Ok(())
    })();

    match recorded {
        Ok(()) => {
            if let Err(e) = conn.execute_batch("COMMIT") {
                if let Err(rb) = conn.execute_batch("ROLLBACK") {
                    tracing::warn!(error = %rb, "failed to roll back after failed commit");
                }
                return Err(e).context("Failed to commit no-op refresh");
            }
        }
        Err(e) => {
            if let Err(rb) = conn.execute_batch("ROLLBACK") {
                tracing::warn!(error = %rb, "failed to roll back no-op refresh");
            }
            return Err(e);
        }
    }
    Ok(())
}

/// Resolve a local path or download the snapshot, then verify it is a
/// non-empty regular file BEFORE any staging work begins. Returns whether
/// the file was downloaded (vs. a user-supplied `--file`), so callers know
/// whether it's theirs to delete once consumed.
fn resolve(
    file: Option<&Path>,
    config: &Config,
    url: &str,
    show_progress: bool,
    is_cancelled: &dyn Fn() -> bool,
) -> Result<(PathBuf, bool)> {
    let (path, was_downloaded) = match file {
        Some(p) => (p.to_path_buf(), false),
        None => {
            let path = download_file_cancellable(
                url,
                &config.download_dir(),
                None,
                show_progress,
                is_cancelled,
            )?;
            (path, true)
        }
    };
    let meta = std::fs::metadata(&path)
        .with_context(|| format!("Source file {} is not readable", path.display()))?;
    if !meta.is_file() {
        anyhow::bail!("Source path {} is not a regular file", path.display());
    }
    if meta.len() == 0 {
        anyhow::bail!(
            "Source file {} is empty — refusing to proceed",
            path.display()
        );
    }
    Ok((path, was_downloaded))
}

/// A snapshot file on disk, removed when dropped if it is this run's to
/// remove: downloaded by it (a user-supplied `--file` is never deleted) and
/// `config.cleanup_downloaded_files` set.
///
/// A guard rather than a call after the refresh, because [`fetch`] and
/// [`apply`] are separate calls with a lock wait between them: a file
/// dropped on any path in between must not stay in `download_dir`, where the
/// next run's download would find it by name and use it without fetching.
struct SnapshotFile {
    path: PathBuf,
    delete_on_drop: bool,
}

impl SnapshotFile {
    fn new(path: PathBuf, was_downloaded: bool, config: &Config) -> Self {
        Self {
            path,
            delete_on_drop: was_downloaded && config.cleanup_downloaded_files,
        }
    }
}

impl Drop for SnapshotFile {
    fn drop(&mut self) {
        if self.delete_on_drop {
            tracing::info!(path = %self.path.display(), "Cleaning up downloaded file");
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// One line per fetched snapshot: the download is most of a refresh's run,
/// and without this it showed only as a gap between the job's start and its
/// first staging line.
fn log_fetched(source: &str, file: &SnapshotFile, started: std::time::Instant) {
    let bytes = std::fs::metadata(&file.path).map(|m| m.len()).unwrap_or(0);
    tracing::info!(
        source,
        path = %file.path.display(),
        bytes,
        elapsed = %format_duration(started.elapsed()),
        "Step done: fetch snapshot"
    );
}

fn path_str(p: &Path) -> Result<String> {
    p.to_str()
        .map(str::to_string)
        .with_context(|| format!("Path {} is not valid UTF-8", p.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::init_db;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    fn conn() -> Connection {
        let init = vec![
            "INSTALL spatial".to_string(),
            "LOAD spatial".to_string(),
            "INSTALL icu".to_string(),
            "LOAD icu".to_string(),
        ];
        init_db(Path::new(":memory:"), &init, None).unwrap()
    }

    /// One-shot blocking HTTP server (std, not tokio — this runs from a
    /// plain `#[test]`, and `fetch_etag` builds its own tokio runtime
    /// internally) that answers a single HEAD request with `header_line`
    /// (already CRLF-terminated per header) and then exits.
    fn serve_head_once(header_line: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let resp = format!("HTTP/1.1 200 OK\r\n{header_line}Content-Length: 0\r\n\r\n");
                let _ = stream.write_all(resp.as_bytes());
            }
        });
        format!("http://{addr}/f.bin")
    }

    /// One-shot blocking HTTP server that answers a single GET with `body`.
    fn serve_body_once(body: &'static [u8], name: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let resp = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.write_all(body);
            }
        });
        format!("http://{addr}/{name}")
    }

    /// Blocking HTTP server for [`fetch`], which sends a HEAD check before
    /// its GET: answers up to `requests` connections, HEAD with headers only.
    fn serve_snapshot(body: &'static [u8], name: &'static str, requests: usize) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for _ in 0..requests {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).unwrap_or(0);
                let head = buf[..n].starts_with(b"HEAD");
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
                if !head {
                    let _ = stream.write_all(body);
                }
            }
        });
        format!("http://{addr}/{name}")
    }

    fn config_with_download_dir(dir: &Path) -> Config {
        Config {
            download_dir: Some(dir.to_string_lossy().into_owned()),
            ..Config::default()
        }
    }

    #[test]
    fn resolve_downloads_and_reports_was_downloaded() {
        let dir = tempfile::tempdir().unwrap();
        let config = config_with_download_dir(dir.path());
        let url = serve_body_once(b"snapshot data", "resolve_download.bin");

        let (path, was_downloaded) = resolve(None, &config, &url, true, &|| false).unwrap();

        assert!(was_downloaded);
        assert!(path.exists());
        assert_eq!(std::fs::read(&path).unwrap(), b"snapshot data");
    }

    #[test]
    fn resolve_uses_local_file_without_downloading() {
        let dir = tempfile::tempdir().unwrap();
        let config = config_with_download_dir(dir.path());
        let mut local = tempfile::NamedTempFile::new().unwrap();
        local.write_all(b"local snapshot").unwrap();

        let (path, was_downloaded) =
            resolve(Some(local.path()), &config, "unused", true, &|| false).unwrap();

        assert!(!was_downloaded);
        assert_eq!(path, local.path());
    }

    #[test]
    fn a_downloaded_snapshot_file_is_removed_when_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("downloaded.bin");
        std::fs::write(&path, b"data").unwrap();

        drop(SnapshotFile::new(path.clone(), true, &Config::default()));

        assert!(!path.exists());
    }

    #[test]
    fn a_user_supplied_snapshot_file_is_kept_when_dropped() {
        let tmp = tempfile::NamedTempFile::new().unwrap();

        drop(SnapshotFile::new(
            tmp.path().to_path_buf(),
            false,
            &Config::default(),
        ));

        assert!(tmp.path().exists());
    }

    #[test]
    fn a_downloaded_snapshot_file_is_kept_when_cleanup_is_disabled() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let config = Config {
            cleanup_downloaded_files: false,
            ..Config::default()
        };

        drop(SnapshotFile::new(tmp.path().to_path_buf(), true, &config));

        assert!(tmp.path().exists());
    }

    /// A fetch the job never applies -- cancelled while it waited for
    /// `refresh_lock` -- must not leave its download in `download_dir`,
    /// where the next run's download would find it by name and skip
    /// fetching the current snapshot.
    #[test]
    fn a_fetched_snapshot_never_applied_still_removes_its_download() {
        let dir = tempfile::tempdir().unwrap();
        let config = config_with_download_dir(dir.path());
        let urls = DownloadUrls {
            bdot10k: serve_snapshot(b"snapshot data", "never_applied.parquet", 2),
            ..DownloadUrls::default()
        };

        let fetched = fetch(
            UpdateSource::Bdot10k { file: None },
            None,
            &config,
            &urls,
            false,
            &|| false,
        )
        .unwrap();
        let path = dir.path().join("never_applied.parquet");
        assert!(path.exists(), "the fetch must have downloaded the snapshot");

        drop(fetched);

        assert!(!path.exists());
    }

    #[test]
    fn a_cancelled_fetch_downloads_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let config = config_with_download_dir(dir.path());
        let urls = DownloadUrls {
            bdot10k: serve_snapshot(b"snapshot data", "cancelled.parquet", 2),
            ..DownloadUrls::default()
        };

        let err = fetch(
            UpdateSource::Bdot10k { file: None },
            None,
            &config,
            &urls,
            false,
            &|| true,
        )
        .err()
        .expect("a cancelled fetch must fail");

        assert_eq!(err.to_string(), crate::download::DOWNLOAD_CANCELLED_MESSAGE);
        assert!(!dir.path().join("cancelled.parquet").exists());
    }

    fn insert_refresh_with_etag(conn: &Connection, source: &str, etag: Option<&str>) {
        conn.execute(
            "INSERT INTO dataset_refreshes VALUES (
                 (SELECT COALESCE(MAX(snapshot_id), 0) + 1 FROM dataset_refreshes),
                 ?, now(), now(), ?, 0, 0, 0)",
            duckdb::params![source, etag],
        )
        .unwrap();
    }

    #[test]
    fn source_unchanged_true_when_remote_etag_matches_stored() {
        let conn = conn();
        insert_refresh_with_etag(&conn, "bdot10k", Some("\"same\""));
        let url = serve_head_once("ETag: \"same\"\r\n");

        let (unchanged, remote) =
            source_unchanged("bdot10k", stored_etag(&conn, "bdot10k").as_deref(), &url);
        assert!(unchanged);
        assert_eq!(remote.as_deref(), Some("\"same\""));
    }

    #[test]
    fn source_unchanged_false_when_remote_etag_differs() {
        let conn = conn();
        insert_refresh_with_etag(&conn, "bdot10k", Some("\"old\""));
        let url = serve_head_once("ETag: \"new\"\r\n");

        let (unchanged, remote) =
            source_unchanged("bdot10k", stored_etag(&conn, "bdot10k").as_deref(), &url);
        assert!(!unchanged);
        assert_eq!(remote.as_deref(), Some("\"new\""));
    }

    #[test]
    fn source_unchanged_false_when_no_stored_etag() {
        let conn = conn();
        let url = serve_head_once("ETag: \"new\"\r\n");

        let (unchanged, remote) =
            source_unchanged("bdot10k", stored_etag(&conn, "bdot10k").as_deref(), &url);
        assert!(!unchanged);
        assert_eq!(remote.as_deref(), Some("\"new\""));
    }

    #[test]
    fn source_unchanged_false_when_server_offers_no_validator() {
        let conn = conn();
        insert_refresh_with_etag(&conn, "bdot10k", Some("\"old\""));
        let url = serve_head_once("");

        let (unchanged, remote) =
            source_unchanged("bdot10k", stored_etag(&conn, "bdot10k").as_deref(), &url);
        assert!(!unchanged);
        assert_eq!(remote, None);
    }

    #[test]
    fn source_unchanged_is_scoped_to_its_own_source() {
        let conn = conn();
        insert_refresh_with_etag(&conn, "egib", Some("\"same\""));
        let url = serve_head_once("ETag: \"same\"\r\n");

        // bdot10k has no stored etag of its own, so a match on egib's row
        // must not leak across sources.
        let (unchanged, remote) =
            source_unchanged("bdot10k", stored_etag(&conn, "bdot10k").as_deref(), &url);
        assert!(!unchanged);
        assert_eq!(remote.as_deref(), Some("\"same\""));
    }

    #[test]
    fn record_noop_refresh_writes_zeroed_row() {
        let conn = conn();
        record_noop_refresh(&conn, "bdot10k", Some("\"abc\"")).unwrap();

        let (source, etag, added, modified, removed): (String, String, i32, i32, i32) = conn
            .query_row(
                "SELECT source, source_etag, added, modified, removed FROM dataset_refreshes",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap();
        assert_eq!(source, "bdot10k");
        assert_eq!(etag, "\"abc\"");
        assert_eq!((added, modified, removed), (0, 0, 0));
    }

    #[test]
    fn record_noop_refresh_snapshot_ids_increment() {
        let conn = conn();
        record_noop_refresh(&conn, "bdot10k", None).unwrap();
        record_noop_refresh(&conn, "bdot10k", None).unwrap();

        let ids: Vec<i64> = {
            let mut stmt = conn
                .prepare("SELECT snapshot_id FROM dataset_refreshes ORDER BY snapshot_id")
                .unwrap();
            let r = stmt.query_map([], |r| r.get(0)).unwrap();
            r.map(|x| x.unwrap()).collect()
        };
        assert_eq!(ids, vec![1, 2]);
    }
}
