use std::collections::HashSet;

use eyre::Result;
use futures::TryStreamExt;
use sqlx::{Acquire, Postgres};
use tracing::instrument;

use rsync_core::pg::RevisionStatus;

pub struct StalePlan {
    pub stale_revs: Vec<i32>,
    pub keep_revs: Vec<i32>,
}

/// Find distinct hashes in this batch not referenced by any retained revision.
///
/// # Errors
/// Returns error if db query fails.
#[instrument(skip(db))]
pub async fn hashes_to_remove_batch<'a>(
    batch: &[i32],
    keep_revs: &[i32],
    db: impl Acquire<'a, Database = Postgres>,
) -> Result<Vec<[u8; 20]>> {
    Ok(
        sqlx::query_file!("../sqls/hashes_to_remove.sql", batch, keep_revs)
            .map(|row| row.blake2b.try_into().expect("blake2b length"))
            .fetch_all(&mut *db.acquire().await?)
            .await?,
    )
}

/// Apply retention and return *all* stale revisions, including interrupted runs.
/// The caller must hold the namespace write lock until collection completes.
///
/// # Policy
/// 1. Remove all partial indices before the last live index.
/// 2. Keep at most `keep_partial` partial indices after the last live index.
/// 3. Keep at most `keep_live` live indices.
///
/// # Errors
/// Returns error if db query fails.
#[instrument(skip(db))]
pub async fn mark_stale<'a>(
    namespace: &str,
    keep_live: usize,
    keep_partial: usize,
    db: impl Acquire<'a, Database = Postgres>,
) -> Result<StalePlan> {
    struct Revision {
        revision: i32,
        status: RevisionStatus,
    }

    let mut tx = db.begin().await?;

    // The namespace lock serializes inserts. Lock only this repository's rows
    // while updating statuses, without blocking gateway reads or other writers.
    let revisions = sqlx::query_as!(
        Revision,
        r#"
        SELECT revision, status AS "status: _"
        FROM revisions
        WHERE repository in (SELECT id FROM repositories WHERE name = $1)
        ORDER BY revision DESC
        FOR UPDATE
        "#,
        namespace
    )
    .fetch_all(&mut *tx)
    .await?;

    let mut stale_revs = Vec::new();
    let mut keep_revs = Vec::new();
    let mut newly_stale = Vec::new();
    let mut live = 0;
    let mut partial = 0;
    for Revision { revision, status } in revisions {
        let keep = match status {
            RevisionStatus::Live => {
                live += 1;
                live <= keep_live
            }
            RevisionStatus::Partial => {
                partial += 1;
                live == 0 && partial <= keep_partial
            }
            RevisionStatus::Stale => false,
        };
        if keep {
            keep_revs.push(revision);
        } else {
            stale_revs.push(revision);
            if status != RevisionStatus::Stale {
                newly_stale.push(revision);
            }
        }
    }

    if !newly_stale.is_empty() {
        sqlx::query!(
            r#"
        UPDATE revisions
        SET status = $1
        WHERE revision = ANY($2::int[])
        "#,
            RevisionStatus::Stale as _,
            &newly_stale
        )
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;

    // Collect oldest first so interrupted runs don't starve old revisions.
    stale_revs.reverse();
    Ok(StalePlan {
        stale_revs,
        keep_revs,
    })
}

/// Remove given revisions.
///
/// # Errors
/// Returns error if db query fails.
pub async fn remove_revisions<'a>(
    stale_revs: &[i32],
    db: impl Acquire<'a, Database = Postgres>,
) -> Result<()> {
    sqlx::query!(
        r#"
        DELETE FROM revisions
        WHERE revision = ANY($1::int[])
    "#,
        &stale_revs
    )
    .execute(&mut *db.acquire().await?)
    .await?;
    Ok(())
}

/// Whether the namespace has a live revision.
///
/// # Errors
/// Returns error if db query fails.
pub async fn has_live_revision<'a>(
    namespace: &str,
    db: impl Acquire<'a, Database = Postgres>,
) -> Result<bool> {
    let latest = sqlx::query_file!("../sqls/latest_live_revision.sql", namespace)
        .fetch_optional(&mut *db.acquire().await?)
        .await?;
    Ok(latest.is_some())
}

/// Hashes referenced by the retained revisions of the namespace being swept.
///
/// # Errors
/// Returns error if db query fails.
pub async fn known_hashes<'a>(
    keep_revs: &[i32],
    db: impl Acquire<'a, Database = Postgres>,
) -> Result<HashSet<[u8; 20]>> {
    Ok(sqlx::query!(
        r#"
        SELECT DISTINCT blake2b AS "blake2b!"
        FROM objects
        WHERE revision = ANY($1::int[]) AND blake2b IS NOT NULL
        "#,
        keep_revs
    )
    .map(|row| <[u8; 20]>::try_from(row.blake2b).expect("blake2b length"))
    .fetch(&mut *db.acquire().await?)
    .try_collect()
    .await?)
}
