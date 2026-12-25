-- The receiver deduplicates filenames, and (revision, filename) is unique in objects.
-- Compare both directions: a deletion or a changed link can require a new revision
-- even when no regular file needs downloading.
WITH staged AS (
    SELECT filename, len, modify_time,
           CASE WHEN is_regular(mode) THEN 'regular'::filetype
                WHEN is_directory(mode) THEN 'directory'::filetype
                WHEN is_symlink(mode) THEN 'symlink'::filetype
           END AS type,
           CASE WHEN is_symlink(mode) THEN target END AS target
    FROM rsync_filelist
    WHERE is_regular(mode) OR is_directory(mode) OR is_symlink(mode)
-- Without MATERIALIZED, NOT EXISTS makes PG15 plan for a fast first row and scan all of `objects`:
-- 258k pages instead of 386 for an 8k-file repository (7M rows in total).
), live AS MATERIALIZED (
    SELECT filename, len, modify_time, type, target
    FROM objects
    WHERE revision = $1
)
SELECT NOT EXISTS (
    SELECT 1
    FROM staged AS s FULL JOIN live AS l USING (filename)
    WHERE s.filename IS NULL OR l.filename IS NULL
       OR (s.len, s.modify_time, s.type, s.target)
          IS DISTINCT FROM (l.len, l.modify_time, l.type, l.target)
);
