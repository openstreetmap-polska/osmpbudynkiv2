use std::sync::{Mutex, OnceLock};
use std::time::Instant;

use anyhow::{Context, Result};

use crate::cli::UpdateSource;
use crate::dataset::DatasetSpec;
use crate::server::jobs::{Job, JobContext};
use crate::utils::format_duration;

/// Serializes the database half of the three dataset refreshes against each
/// other.
///
/// The scheduler's supervisor only guarantees no overlap *per job*, so
/// without this all three could stage ~16M rows simultaneously against the
/// configured `memory_limit`. They are not latency-sensitive, so running
/// them one at a time costs nothing that matters.
///
/// **The download is not under it, and must not be.** A snapshot download is
/// network-bound and uses no DuckDB memory, and it is most of a refresh's
/// run: ~1 h for a 2 GB snapshot at the ~0.55 MB/s GUGiK serves each
/// connection (measured 2026-12-21). Under the lock, the second and third
/// sources' downloads queued behind the first one's whole refresh, on a
/// supervisor timeout clock that started at the scheduled tick, and BDOT10k
/// timed out four days running (2026-12-18..21) without reaching staging.
fn refresh_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

/// Background job that refreshes one government dataset from a fresh snapshot.
///
/// Runs [`crate::update::fetch`] (the HEAD check and the download) before
/// taking [`refresh_lock`] and [`crate::update::apply`] (stage, diff, apply)
/// under it, passing `&|| ctx.is_cancelled()` to both. The download polls it
/// per chunk, and `dataset::refresh` at well-defined points before its apply
/// transaction begins (see its doc comment), so a supervisor timeout on a
/// long-running refresh actually stops it instead of only being recorded
/// after the fact once the whole sequence has already run to completion on
/// its own.
pub struct DatasetUpdateJob {
    spec: &'static DatasetSpec,
    name: &'static str,
}

impl DatasetUpdateJob {
    pub fn new(spec: &'static DatasetSpec, name: &'static str) -> Self {
        Self { spec, name }
    }

    fn source(&self) -> UpdateSource {
        match self.spec.name {
            "bdot10k" => UpdateSource::Bdot10k { file: None },
            "egib" => UpdateSource::Egib { file: None },
            "prg" => UpdateSource::Prg {
                file: None,
                terc_file: None,
                coordinate_order: None,
            },
            other => unreachable!("unknown dataset spec {other}"),
        }
    }
}

impl Job for DatasetUpdateJob {
    fn name(&self) -> &'static str {
        self.name
    }

    fn run(&self, ctx: &JobContext) -> Result<()> {
        let is_cancelled = || ctx.is_cancelled();

        // The fetch first, outside the lock (see `refresh_lock`). It holds a
        // pool connection only for the one-row read of the stored validator,
        // never across the download.
        let stored_etag = {
            let conn = ctx
                .pool
                .get()
                .context("failed to acquire pool connection")?;
            crate::update::stored_etag(&conn, self.spec.name)
        };
        let fetch_started = Instant::now();
        let fetched = crate::update::fetch(
            self.source(),
            stored_etag.as_deref(),
            &ctx.config,
            &ctx.config.download_urls,
            false,
            &is_cancelled,
        )?;
        let fetch_elapsed = fetch_started.elapsed();

        // Poisoning only means a previous refresh panicked; the lock guards
        // memory headroom, not shared state, so recovering is correct.
        //
        // The wait is logged separately from the run, and so is the fetch.
        // All three refreshes start together and the supervisor's timeout
        // clock runs through both, so a job's duration alone cannot tell a
        // slow refresh from a slow download, or from one that sat behind
        // another source's apply until its own timeout cancelled it (bdot10k
        // and prg behind a 3 h EGIB apply, 2026-11-10).
        let queued = Instant::now();
        let _guard = refresh_lock().lock().unwrap_or_else(|e| e.into_inner());
        let waited = queued.elapsed();
        let started = Instant::now();

        let conn = ctx
            .pool
            .get()
            .context("failed to acquire pool connection")?;
        // DuckDB's per-tag memory on both sides of the refresh, read under
        // the lock so no other refresh can skew it. A day's pair of lines is
        // the time series `db_memory` exists for: a baseline creeping up from
        // one day to the next shows the retention, and the tag shows where
        // it is. Taken after a failure too, which is when it matters most.
        tracing::info!(
            job = self.name,
            fetched = %format_duration(fetch_elapsed),
            waited = %format_duration(waited),
            duckdb_memory = %crate::db_memory::summary_or_note(&conn),
            "DuckDB memory before refresh"
        );
        let result = crate::update::apply(&conn, fetched, &ctx.config, &is_cancelled);
        tracing::info!(
            job = self.name,
            ok = result.is_ok(),
            fetched = %format_duration(fetch_elapsed),
            waited = %format_duration(waited),
            elapsed = %format_duration(started.elapsed()),
            duckdb_memory = %crate::db_memory::summary_or_note(&conn),
            "DuckDB memory after refresh"
        );
        result
    }

    /// One key, matching what `update::dataset::refresh` (via
    /// `refresh_job_log_name`) reports under for this source. Not derived
    /// dynamically into a `&'static str` -- the three sources are fixed, so
    /// a match on `spec.name` is exhaustive and the parity test below pins
    /// it against the shared helper directly.
    fn log_keys(&self) -> &'static [&'static str] {
        match self.spec.name {
            "bdot10k" => &["update:bdot10k"],
            "egib" => &["update:egib"],
            "prg" => &["update:prg"],
            other => unreachable!("unknown dataset spec {other}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dataset::{BDOT10K, EGIB, PRG};

    #[test]
    fn name_is_the_registry_key_not_the_spec_name() {
        let job = DatasetUpdateJob::new(&BDOT10K, "bdot10k_update");
        assert_eq!(job.name(), "bdot10k_update");
    }

    #[test]
    fn source_maps_each_spec_to_its_update_source_variant() {
        let job = DatasetUpdateJob::new(&BDOT10K, "bdot10k_update");
        assert!(matches!(job.source(), UpdateSource::Bdot10k { file: None }));

        let job = DatasetUpdateJob::new(&EGIB, "egib_update");
        assert!(matches!(job.source(), UpdateSource::Egib { file: None }));

        let job = DatasetUpdateJob::new(&PRG, "prg_update");
        assert!(matches!(
            job.source(),
            UpdateSource::Prg {
                file: None,
                terc_file: None,
                coordinate_order: None
            }
        ));
    }

    #[test]
    fn log_keys_agree_with_the_shared_refresh_job_log_name_helper() {
        for (spec, registry_name) in [
            (&BDOT10K, "bdot10k_update"),
            (&EGIB, "egib_update"),
            (&PRG, "prg_update"),
        ] {
            let job = DatasetUpdateJob::new(spec, registry_name);
            let expected = crate::update::dataset::refresh_job_log_name(spec.name);
            assert_eq!(job.log_keys().to_vec(), vec![expected.as_str()]);
        }
    }

    /// The lock is a single process-wide `'static` instance shared across
    /// distinct `DatasetUpdateJob`s (rather than e.g. one per instance),
    /// which is what makes it able to serialize *different* sources against
    /// each other in the first place.
    #[test]
    fn refresh_lock_is_shared_across_all_dataset_jobs() {
        let a = refresh_lock();
        let b = refresh_lock();
        assert!(std::ptr::eq(a, b));
    }

    /// Proves the serialization actually happens: while one thread holds the
    /// lock (standing in for an in-flight refresh of, say, bdot10k), a
    /// concurrent attempt to acquire it (standing in for egib or prg's
    /// scheduled tick) must block rather than proceed. No network or DuckDB
    /// I/O involved — this isolates the mutex behavior `DatasetUpdateJob::run`
    /// relies on from everything else `run` does.
    #[test]
    fn refresh_lock_blocks_a_concurrent_acquisition() {
        use std::sync::mpsc;
        use std::time::Duration;

        let (holder_ready_tx, holder_ready_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();

        let holder = std::thread::spawn(move || {
            let _guard = refresh_lock().lock().unwrap_or_else(|e| e.into_inner());
            holder_ready_tx.send(()).unwrap();
            // Hold the lock until the main thread has observed contention.
            let _ = release_rx.recv();
        });

        holder_ready_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("holder thread never acquired the lock");

        // The lock is held by `holder`, so a non-blocking attempt must fail.
        assert!(
            refresh_lock().try_lock().is_err(),
            "expected the lock to be contended while another refresh holds it"
        );

        release_tx.send(()).unwrap();
        holder.join().unwrap();

        // Now that it's released, acquisition must succeed again.
        assert!(refresh_lock().try_lock().is_ok());
    }
}
