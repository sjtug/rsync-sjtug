use std::collections::HashSet;
use std::time::Duration;

use eyre::Result;
use futures::{StreamExt, TryFutureExt, TryStreamExt, stream};
use indicatif::{ProgressBar, ProgressStyle};
use opendal::Operator;
use sqlx::PgConnection;
use sqlx::types::chrono::{DateTime, Utc};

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

/// List objects directly under `prefix` that are named by a hash not in `known` and were last
/// modified before `before`. Also returns their total size.
pub async fn list_orphans(
    op: &Operator,
    prefix: &str,
    known: &HashSet<[u8; 20]>,
    before: DateTime<Utc>,
) -> Result<(Vec<[u8; 20]>, u64)> {
    let mut orphans = vec![];
    let mut bytes = 0;
    let mut entries = op.lister(prefix).await?;
    while let Some(entry) = entries.try_next().await? {
        let meta = entry.metadata();
        let old = meta.last_modified().is_some_and(|time| time < before);
        if let Some(hash) = parse_hash(entry.name())
            && old
            && !known.contains(&hash)
        {
            orphans.push(hash);
            bytes += meta.content_length();
        }
    }
    Ok((orphans, bytes))
}

fn parse_hash(name: &str) -> Option<[u8; 20]> {
    let mut hash = [0; 20];
    if name.len() != 40 || !name.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    for (byte, digits) in hash.iter_mut().zip(name.as_bytes().chunks(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(digits).ok()?, 16).ok()?;
    }
    Some(hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn must_only_parse_object_names() {
        let hash = [0xab; 20];
        let name = format!("{:x}", hash.as_hex());
        assert_eq!(parse_hash(&name), Some(hash));
        for other in [&name[1..], &name.to_uppercase(), &format!("{name}/"), "a"] {
            assert_eq!(parse_hash(other), None, "{other}");
        }
    }
}
