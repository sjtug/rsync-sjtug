use std::time::Duration;

use eyre::Result;
use futures::{StreamExt, TryFutureExt, TryStreamExt, stream};
use indicatif::{ProgressBar, ProgressStyle};
use opendal::Operator;
use sqlx::PgConnection;

use rsync_core::pg_lock::PgLockGuard;
use rsync_core::utils::ToHex;

use crate::opts::Opts;

const ITER_BATCH: usize = 200;

const DELETE_CONN: usize = 4;

pub async fn bulk_delete_objs<C: AsMut<PgConnection>>(
    op: &Operator,
    opts: &Opts,
    hashes: &[[u8; 20]],
    lock: &mut PgLockGuard<'_, C>,
) -> Result<()> {
    let prefix = &opts.s3_prefix;

    let pb = ProgressBar::new(hashes.len() as u64);
    pb.set_style(
        ProgressStyle::with_template(
            "[{elapsed_precise}] [{wide_bar:.cyan/blue}] {pos}/{len} ({eta})",
        )
        .unwrap()
        .progress_chars("#>-"),
    );
    pb.enable_steady_tick(Duration::from_millis(100));

    for group in hashes.chunks(ITER_BATCH * DELETE_CONN) {
        // Without the lock, a new revision may already use these objects.
        lock.check().await?;
        stream::iter(group.chunks(ITER_BATCH).map(|chunk| {
            let keys = chunk
                .iter()
                .map(|hash| format!("{prefix}{:x}", hash.as_hex()));
            op.delete_iter(keys).inspect_ok(|()| {
                pb.inc(chunk.len() as u64);
            })
        }))
        .buffer_unordered(DELETE_CONN)
        .try_collect::<()>()
        .await?;
    }

    Ok(())
}
