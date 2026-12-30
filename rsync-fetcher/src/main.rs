#![allow(
    clippy::module_name_repetitions,
    clippy::default_trait_access,
    clippy::future_not_send,
    clippy::too_many_lines,
    clippy::await_holding_lock
)]
// Note: ensure that lock guards crossing await points does not overlap

use std::sync::Arc;

use eyre::{Context, Result, bail};
use futures::FutureExt;
use futures::future::FusedFuture;
use sqlx::PgPool;
use tokio::sync::mpsc;
use tracing::{info, warn};

use rsync_core::logging::{LogFormat, LogTarget};
use rsync_core::logging::{init_color_eyre, init_logger};
use rsync_core::pg::{
    RevisionStatus, create_revision, ensure_repository, insert_task, publish_revision,
};
use rsync_core::pg_lock::PgLock;
use rsync_core::s3::{S3Opts, build_operator};
use rsync_core::utils::AbortJoinHandle;

use crate::pg::{
    analyse_objects, create_fl_table, drop_fl_table, insert_file_list_to_db, retire_newer_partials,
    update_parent_ids,
};
use crate::plan::{diff_and_apply, matches_latest_live_revision};
use crate::rsync::{TaskBuilders, finalize, start_handshake};
use crate::utils::{flatten_err, plan_stat, terminated};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod consts;
mod opts;
mod pg;
mod plan;
mod rsync;
#[cfg(test)]
mod tests;
mod utils;

#[tokio::main]
async fn main() -> Result<()> {
    init_color_eyre()?;
    init_logger(LogTarget::Stderr, LogFormat::Human);

    drop(dotenvy::dotenv());
    let (opts, rsync_opts) = opts::parse();
    let s3_opts = S3Opts::from(&opts);
    let namespace = &opts.namespace;

    let pool = Arc::new(PgPool::connect(&opts.pg_url).await?);
    let mut db_conn = pool.acquire().await?;
    // Shared lock table structure to prevent schema changes.
    let system_lock = PgLock::new_shared("_system");
    let system_guard = system_lock.lock(pool.acquire().await?).await?;
    // Exclusively lock namespace to ensure only one write operation(fetch, migrate, gc) is running
    // on the namespace.
    let ns_lock = PgLock::new_exclusive(namespace);
    let mut ns_guard = ns_lock.lock(pool.acquire().await?).await?;

    let s3 = build_operator(&s3_opts)?;

    let handshake = start_handshake(&opts.src).await?;
    let mut conn = handshake.finalize(&rsync_opts.filters).await?;

    info!("fetching file list from rsync server.");
    let file_list = Arc::new(conn.recv_file_list().await?);
    create_fl_table(namespace, &mut db_conn).await?;
    insert_file_list_to_db(namespace, &file_list, &mut db_conn).await?;

    info!("generating transfer plan.");
    ensure_repository(namespace, &mut db_conn).await?;
    if let Some(live_rev) = matches_latest_live_revision(namespace, &mut db_conn).await? {
        info!(
            revision = live_rev,
            "file list matches latest live revision; skipping no-op revision creation."
        );
        let stats = conn.finish_empty_transfer().await;
        retire_newer_partials(namespace, live_rev, ns_guard.conn()).await?;
        drop_fl_table(namespace, &mut db_conn).await?;
        system_guard.unlock().await?;
        ns_guard.unlock().await?;
        let stats = stats?;
        info!(?stats, "transfer stats");
        return Ok(());
    }
    let revision = create_revision(namespace, RevisionStatus::Partial, &mut db_conn).await?;
    // Run queries to
    // 1. diff files to be transferred
    // 2. copy unchanged entries from live indices to partial index
    // 3. copy directories and symlinks from file list to partial index.
    let (copied, mut transfer_items) = diff_and_apply(namespace, revision, &*pool).await?;
    if opts.no_delta {
        for item in &mut transfer_items {
            item.blake2b = None;
        }
    }
    info!(
        downloads=%transfer_items.len(),
        copied,
        "transfer plan generated."
    );

    let (pg_tx, pg_rx) = mpsc::channel(10240);
    let mut insert_handle = tokio::spawn({
        let pool = pool.clone();
        async move { insert_task(revision, pg_rx, &*pool).await }
    })
    .fuse();

    // Start the transfer. The transfer model is basically the same as the original rsync impl.
    let TaskBuilders {
        downloader,
        generator,
        receiver,
        uploader,
        progress,
    } = conn.into_task_builders(
        s3.clone(),
        opts.s3_prefix,
        pg_tx,
        file_list.clone(),
        &opts.tmp_path,
    )?;
    let stat = plan_stat(&file_list, &transfer_items);
    info!(?stat, "transfer plan stat.");
    progress.set_length(stat.total_bytes);
    let transfer_items = Arc::new(transfer_items);
    let sync = async {
        let transferred = tokio::try_join!(
            AbortJoinHandle::new(tokio::spawn({
                let transfer_items = transfer_items.clone();
                async move { downloader.tasks(&transfer_items).await }
            }))
            .map(flatten_err),
            AbortJoinHandle::new(tokio::spawn({
                let transfer_items = transfer_items.clone();
                async move { generator.generate_task(&transfer_items).await }
            }))
            .map(flatten_err),
            AbortJoinHandle::new(tokio::spawn(receiver.recv_task())).map(flatten_err),
            AbortJoinHandle::new(tokio::spawn(uploader.upload_tasks())).map(flatten_err),
        );

        // Even if the transfer failed: GC can only find uploaded objects through their metadata. An
        // insertion error comes first because it also fails the transfer.
        info!("waiting for database insertion to finish.");
        (&mut insert_handle).await??;
        let ((), mut generator, mut receiver, ()) = transferred?;

        progress.finalize().await?;
        let missing = transfer_items.len().saturating_sub(receiver.received());
        if missing > 0 {
            warn!(
                missing,
                "server did not send some listed files; publishing without them."
            );
        }

        info!("generating index for directory listing.");
        analyse_objects(&mut db_conn).await?;
        update_parent_ids(revision, &mut db_conn).await?;

        info!("committing transfer.");
        publish_revision(revision, ns_guard.conn())
            .await
            .context("failed to publish revision")?;

        // Finalize rsync connection.
        let stats = finalize(&mut *generator, &mut *receiver).await?;
        info!(?stats, "transfer stats");

        // Finalize db.
        drop_fl_table(namespace, &mut db_conn).await?;
        system_guard.unlock().await?;
        ns_guard.unlock().await?;

        Ok(())
    };

    // Tokio keeps its signal handlers installed for the life of the process.
    // Keep listening through publication, final rsync statistics and unlock.
    tokio::select! {
        result = sync => result,
        signal = terminated() => {
            // Dropping sync stops the producers. Drain queued metadata unless
            // another signal asks us to stop waiting for the database, too.
            if !insert_handle.is_terminated() {
                tokio::select! {
                    flushed = insert_handle => flushed??,
                    _ = terminated() => {}
                }
            }
            signal?;
            bail!("terminated by signal")
        }
    }
}
