This directory contains a Dockerfile and a Nix build for PostgreSQL with pg_cron.

The Nix image stages the first setup in `$PGDATA/.init` and publishes `PG_VERSION` last.
If a restart encounters conflicting files from an earlier attempt, it preserves them in
`$PGDATA/.incomplete.*` and logs the path. Inspect these backups before removing them.

Run `postgres/test-init.sh IMAGE` against a locally loaded Nix image to test recovery in a disposable container.
