mod db_required {
    use std::collections::{BTreeMap, HashSet};

    use futures::TryStreamExt;
    use sqlx::types::chrono::Utc;
    use sqlx::{Acquire, PgPool, Postgres};

    use crate::pg::{hashes_to_remove_batch, known_hashes, mark_stale, remove_revisions};
    use rsync_core::metadata::Metadata;
    use rsync_core::pg::{
        RevisionStatus, change_revision_status, create_revision, ensure_repository,
    };
    use rsync_core::tests::{generate_random_namespace, insert_to_revision};

    async fn create_rev_live<'a>(
        namespace: &'a str,
        db: impl Acquire<'a, Database = Postgres>,
    ) -> i32 {
        let mut conn = db.acquire().await.unwrap();
        let rev = create_revision(namespace, RevisionStatus::Partial, &mut *conn)
            .await
            .unwrap();
        change_revision_status(rev, RevisionStatus::Live, Some(Utc::now()), &mut *conn)
            .await
            .unwrap();
        rev
    }

    async fn create_by_plan<'a>(
        plan: &'a [RevisionStatus],
        namespace: &'a str,
        db: impl Acquire<'a, Database = Postgres>,
    ) -> Vec<i32> {
        let mut conn = db.acquire().await.unwrap();
        let mut revs = vec![];
        for status in plan {
            let rev = if *status == RevisionStatus::Live {
                create_rev_live(namespace, &mut *conn).await
            } else {
                create_revision(namespace, *status, &mut *conn)
                    .await
                    .unwrap()
            };
            revs.push(rev);
        }

        revs
    }

    struct RevAndStatus {
        revision: i32,
        status: RevisionStatus,
    }

    async fn assert_revs(
        revs: &[i32],
        expected: &[RevisionStatus],
        namespace: &str,
        pool: &PgPool,
    ) {
        assert_eq!(
            revs.len(),
            expected.len(),
            "revs and expected must have the same length"
        );
        let mut actual_revs: BTreeMap<_, _> = sqlx::query_as!(
            RevAndStatus,
            r#"
SELECT revision, status as "status: _" from revisions
WHERE repository in (SELECT id FROM repositories WHERE name = $1)
    "#,
            namespace
        )
        .map(|r| (r.revision, r.status))
        .fetch(pool)
        .try_collect()
        .await
        .unwrap();

        let revs = revs.to_vec();
        for (idx, rev) in revs.iter().enumerate() {
            let status = actual_revs.remove(rev);
            assert_eq!(
                status,
                Some(expected[idx]),
                "revision {rev}({idx}) has unexpected status: expected {:?}, actual {status:?}",
                Some(expected[idx]),
            );
        }

        assert!(
            actual_revs.is_empty(),
            "unexpected revisions: {actual_revs:?}"
        );
    }

    #[sqlx::test(migrations = "../tests/migrations")]
    async fn must_mark_stale(pool: PgPool) {
        use RevisionStatus::*;

        let mut conn = pool.acquire().await.unwrap();

        for (before, live, partial, expected) in [
            // 1. must remove all partial indices before the last live index
            (
                &[Partial, Live, Partial, Live, Stale, Live, Partial][..],
                usize::MAX,
                usize::MAX,
                &[Stale, Live, Stale, Live, Stale, Live, Partial][..],
            ),
            // 2. must remove all partial indices after the last live index other than the last `keep_partial` partial indices
            (
                &[Partial, Live, Partial, Partial, Partial][..],
                usize::MAX,
                2,
                &[Stale, Live, Stale, Partial, Partial][..],
            ),
            // 3. must remove all live indices other than the last `keep_live` live indices
            (
                &[Live, Live, Stale, Live, Partial][..],
                2,
                usize::MAX,
                &[Stale, Live, Stale, Live, Partial][..],
            ),
            // 4. must run 3 after 2
            (
                &[Live, Live, Stale, Live, Partial][..],
                0,
                usize::MAX,
                &[Stale, Stale, Stale, Stale, Partial][..],
            ),
            // 5. must not remove partial when there's no live index
            (
                &[Partial, Stale, Partial, Partial][..],
                usize::MAX,
                usize::MAX,
                &[Partial, Stale, Partial, Partial][..],
            ),
        ] {
            let namespace = generate_random_namespace();
            ensure_repository(&namespace, &mut conn).await.unwrap();
            let revs = create_by_plan(before, &namespace, &pool).await;
            mark_stale(&namespace, live, partial, &pool).await.unwrap();
            assert_revs(&revs, expected, &namespace, &pool).await;
        }
    }

    #[sqlx::test(migrations = "../tests/migrations")]
    async fn resumes_collection_without_deleting_retained_hashes(pool: PgPool) {
        use RevisionStatus::*;
        use std::time::UNIX_EPOCH;

        let ns = generate_random_namespace();
        ensure_repository(&ns, &pool).await.unwrap();
        let revs = create_by_plan(&[Stale, Live, Live, Partial], &ns, &pool).await;
        let file = |name: &str, hash| {
            (
                name.as_bytes().to_vec(),
                Metadata::regular(1, UNIX_EPOCH, [hash; 20]),
            )
        };
        insert_to_revision(
            revs[0],
            &[file("a", 1), file("b", 2), file("c", 3), file("d", 3)],
            &pool,
        )
        .await;
        insert_to_revision(revs[1], &[file("old", 4)], &pool).await;
        insert_to_revision(revs[2], &[file("live", 1)], &pool).await;
        insert_to_revision(revs[3], &[file("partial", 2)], &pool).await;

        // Simulate an interruption after marking, then after the first batch.
        mark_stale(&ns, 1, 1, &pool).await.unwrap();
        let plan = mark_stale(&ns, 1, 1, &pool).await.unwrap();
        assert_eq!(plan.stale_revs, revs[..2]);
        let batch = &plan.stale_revs[..1];
        assert_eq!(
            hashes_to_remove_batch(batch, &plan.keep_revs, &pool)
                .await
                .unwrap(),
            [[3; 20]]
        );
        remove_revisions(batch, &pool).await.unwrap();

        let plan = mark_stale(&ns, 1, 1, &pool).await.unwrap();
        assert_eq!(plan.stale_revs, [revs[1]]);
        assert_eq!(
            hashes_to_remove_batch(&plan.stale_revs, &plan.keep_revs, &pool)
                .await
                .unwrap(),
            [[4; 20]]
        );
        remove_revisions(&plan.stale_revs, &pool).await.unwrap();
        assert_revs(&revs[2..], &[Live, Partial], &ns, &pool).await;
    }

    #[sqlx::test(migrations = "../tests/migrations")]
    async fn sweep_only_protects_hashes_in_the_selected_namespace(pool: PgPool) {
        use RevisionStatus::*;
        use std::time::UNIX_EPOCH;

        let ns = generate_random_namespace();
        let other = generate_random_namespace();
        ensure_repository(&ns, &pool).await.unwrap();
        ensure_repository(&other, &pool).await.unwrap();
        let revs = create_by_plan(&[Live, Partial], &ns, &pool).await;
        let unrelated = create_rev_live(&other, &pool).await;
        for (rev, hash) in [(revs[0], 1), (revs[1], 2), (unrelated, 3)] {
            insert_to_revision(
                rev,
                &[
                    (
                        b"file".to_vec(),
                        Metadata::regular(1, UNIX_EPOCH, [hash; 20]),
                    ),
                    (b"dir".to_vec(), Metadata::directory(0, UNIX_EPOCH)),
                ],
                &pool,
            )
            .await;
        }
        let plan = mark_stale(&ns, 1, 1, &pool).await.unwrap();
        assert_eq!(
            known_hashes(&plan.keep_revs, &pool).await.unwrap(),
            HashSet::from([[1; 20], [2; 20]])
        );
    }

    #[sqlx::test(migrations = "../tests/migrations")]
    async fn marking_does_not_wait_for_an_unrelated_writer(pool: PgPool) {
        let ns = generate_random_namespace();
        let other = generate_random_namespace();
        ensure_repository(&ns, &pool).await.unwrap();
        ensure_repository(&other, &pool).await.unwrap();
        let rev = create_rev_live(&ns, &pool).await;
        let mut writer = pool.begin().await.unwrap();
        create_rev_live(&other, &mut *writer).await;

        let mut gc = pool.begin().await.unwrap();
        sqlx::query("SET LOCAL lock_timeout = '1s'")
            .execute(&mut *gc)
            .await
            .unwrap();
        let plan = mark_stale(&ns, 0, 0, &mut *gc).await.unwrap();
        assert_eq!(plan.stale_revs, [rev]);
    }
}
