#![allow(
    clippy::module_name_repetitions,
    clippy::default_trait_access,
    clippy::future_not_send,
    clippy::too_many_lines
)]

use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use eyre::{Result, ensure};
use opendal::layers::{RetryLayer, TimeoutLayer};
use sqlx::PgPool;
use sqlx::types::chrono::Utc;
use tracing::info;

use rsync_core::logging::{LogFormat, LogTarget};
use rsync_core::logging::{init_color_eyre, init_logger};
use rsync_core::pg_lock::PgLock;
use rsync_core::s3::{S3Opts, build_operator_with_layers};

use crate::opts::Opts;
use crate::pg::{
    has_live_revision, hashes_to_remove_batch, known_hashes, mark_stale, remove_revisions,
};
use crate::s3::{bulk_delete_objs, list_orphans};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const STALE_REV_BATCH: usize = 8;
const SWEEP_MIN_AGE: Duration = Duration::from_secs(24 * 60 * 60);

mod opts;
mod pg;
mod s3;
#[cfg(test)]
mod tests;

#[tokio::main]
async fn main() -> Result<()> {
    init_color_eyre()?;
    init_logger(LogTarget::Stderr, LogFormat::Human);

    drop(dotenvy::dotenv());
    let opts = Opts::parse();
    let namespace = &opts.namespace;

    let pool = Arc::new(PgPool::connect(&opts.pg_url).await?);
    // Shared lock table structure to prevent schema changes.
    let system_lock = PgLock::new_shared("_system");
    let system_guard = system_lock.lock(pool.acquire().await?).await?;
    // Exclusively lock namespace to ensure only one write operation(fetch, migrate, gc) is running
    // on the namespace.
    let ns_lock = PgLock::new_exclusive(namespace);
    let mut ns_guard = ns_lock.lock(pool.acquire().await?).await?;

    let op = build_operator_with_layers(
        &S3Opts::from(&opts),
        TimeoutLayer::new()
            .with_timeout(Duration::from_secs(60))
            .with_io_timeout(Duration::from_secs(60)),
        RetryLayer::new().with_max_times(5).with_jitter(),
    )?;

    info!("marking stale indices...");
    let plan = mark_stale(namespace, opts.keep, opts.partial, ns_guard.conn()).await?;
    info!(
        stale_count = plan.stale_revs.len(),
        keep_count = plan.keep_revs.len(),
        "stale revisions to collect"
    );

    for batch in plan.stale_revs.chunks(STALE_REV_BATCH) {
        let hashes = hashes_to_remove_batch(batch, &plan.keep_revs, ns_guard.conn()).await?;
        if !hashes.is_empty() {
            bulk_delete_objs(&op, &opts, &hashes, &mut ns_guard).await?;
        }
        // Keep the metadata until deletion succeeds so a retry can find these keys.
        remove_revisions(batch, ns_guard.conn()).await?;
        info!(?batch, deleted = hashes.len(), "collected stale revisions");
    }

    if opts.sweep {
        ensure!(
            !opts.s3_prefix.is_empty(),
            "refuse to sweep without a prefix"
        );
        // Most likely the wrong database or namespace.
        ensure!(
            has_live_revision(namespace, ns_guard.conn()).await?,
            "refuse to sweep without a live revision"
        );

        info!("looking for orphaned objects...");
        // All stale revisions are gone and the namespace lock prevents new ones.
        let known = known_hashes(&plan.keep_revs, ns_guard.conn()).await?;
        let (orphans, bytes) =
            list_orphans(&op, &opts.s3_prefix, &known, Utc::now() - SWEEP_MIN_AGE).await?;
        bulk_delete_objs(&op, &opts, &orphans, &mut ns_guard).await?;
        info!(deleted = orphans.len(), bytes, "collected orphaned objects");
    }

    system_guard.unlock().await?;
    ns_guard.unlock().await?;

    Ok(())
}
