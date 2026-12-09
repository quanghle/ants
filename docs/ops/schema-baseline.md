# One-time schema upgrade from `c2cb765`

For the existing the server host deployment only: the source must be `c2cb765` with all four migrations applied.
Fresh databases need no manual steps. Earlier or differently migrated databases are not covered.

The new `migrations/0001_init.sql` creates exactly the application schema left by `0001`–`0004`. No application DDL
or data updates are needed on the live database. In particular, do not rerun the baseline `CREATE` statements or
cancel any current CI work. SQLx still requires a history change: remove the four old rows and record the new `0001`
as successful with its binary SHA-384 checksum. Deleting the history without inserting this row would make the new
binary run `CREATE TABLE` against existing tables.

## Prepare

1. Build and tag the candidate image from the exact release commit. Confirm `sha384sum migrations/0001_init.sql`
   in that checkout gives the checksum in the `INSERT` below; do not edit the migration file or substitute a
   different digest. Retain the `c2cb765` image and deployment configuration.
2. Stop the server and any other writers. Check the configured database target, including any `ANTHUB_DATABASE`
   override. Take a consistent backup of the data volume (including bare Git repos, CI logs and configuration) and
   database at the same outage point. For SQLite, include any WAL/SHM files in the volume snapshot or use
   `sqlite3 "$db" ".backup /path/outside-data/anthub-before.db"` for the database. For PostgreSQL, take a separate
   `pg_dump --format=custom` of the anthub database. Verify the backups before continuing.
3. Run only the SQL block for the configured backend, as a batch with stop-on-error. The transaction checks the
   complete old history, including all four checksums and success flags, before changing any row. A mismatch is a
   stop condition, not a reason to bypass the guard.

### SQLite

Save the block as `rebaseline.sql` and run `sqlite3 -batch -bail "$db" < rebaseline.sql`, with `db` set to the
absolute path of the existing database on the host.

```sql
BEGIN IMMEDIATE;
CREATE TEMP TABLE baseline_guard (verified BIGINT NOT NULL CHECK (verified = 1));
INSERT INTO baseline_guard
SELECT COUNT(*) = 4 AND COUNT(CASE WHEN success = TRUE AND lower(hex(checksum)) = CASE version
    WHEN 1 THEN '0df9c16122ffc1e6ba6a0336eb798dc9197c4e6187a5a7ce99e4c626a2c3edbf4e7d9856edd25cb11e8e1c72f6775290'
    WHEN 2 THEN '919ae79564827f3177ae37f05c3eaae5913bafabf8c85d2cb1f80ca22de72a1267919570b0d345d83aff4244d2ba62b2'
    WHEN 3 THEN '436501f45135a4b4593b65e7fddd1d1a115b6e4a14da44d6407eeeae06274220f97cb0b3117cbfb23449921e029411d9'
    WHEN 4 THEN 'f6cd329e6aff4b596e8f2f0b63b0d551c11959e2fb285c3121794dad4c1cc9fecf6d7de624458f569c2c8457d56d0382'
END THEN 1 END) = 4 FROM _sqlx_migrations;
DELETE FROM _sqlx_migrations;
INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
VALUES (1, 'init', TRUE,
    X'7a73b2957b3392130ccf3448e73f9fa3884915d5c9a03045ae61b430c49b55d8f4b4e6f5ec4559d4105769e9b8e6ecb9', -1);
COMMIT;
SELECT version, description, success, lower(hex(checksum)) FROM _sqlx_migrations;
```

### PostgreSQL

Save the block as `rebaseline.sql` and run `psql -X -v ON_ERROR_STOP=1 --dbname="$db" -f rebaseline.sql`, with
`db` set to the existing database's connection target. Use the same database and schema search path as the server.

```sql
BEGIN;
LOCK TABLE _sqlx_migrations IN ACCESS EXCLUSIVE MODE;
CREATE TEMP TABLE baseline_guard (verified BOOLEAN NOT NULL CHECK (verified)) ON COMMIT DROP;
INSERT INTO baseline_guard
SELECT COUNT(*) = 4 AND COUNT(CASE WHEN success = TRUE AND encode(checksum, 'hex') = CASE version
    WHEN 1 THEN '0df9c16122ffc1e6ba6a0336eb798dc9197c4e6187a5a7ce99e4c626a2c3edbf4e7d9856edd25cb11e8e1c72f6775290'
    WHEN 2 THEN '919ae79564827f3177ae37f05c3eaae5913bafabf8c85d2cb1f80ca22de72a1267919570b0d345d83aff4244d2ba62b2'
    WHEN 3 THEN '436501f45135a4b4593b65e7fddd1d1a115b6e4a14da44d6407eeeae06274220f97cb0b3117cbfb23449921e029411d9'
    WHEN 4 THEN 'f6cd329e6aff4b596e8f2f0b63b0d551c11959e2fb285c3121794dad4c1cc9fecf6d7de624458f569c2c8457d56d0382'
END THEN 1 END) = 4 FROM _sqlx_migrations;
DELETE FROM _sqlx_migrations;
INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
VALUES (1, 'init', TRUE,
    decode('7a73b2957b3392130ccf3448e73f9fa3884915d5c9a03045ae61b430c49b55d8f4b4e6f5ec4559d4105769e9b8e6ecb9', 'hex'), -1);
COMMIT;
SELECT version, description, success, encode(checksum, 'hex') FROM _sqlx_migrations;
```

## Start and verify

Confirm the SQL printed exactly one successful `1 / init` row with the new checksum. Start the candidate image
with the same volume and config. Check server logs for migration or startup errors. Before reopening writes, sign in
with existing credentials, run `anthub repo list`, fetch an existing repo, and inspect an existing pull request,
its CI log and the queue. After reopening writes, verify a test push, CI job and runner result on a disposable branch.

If rollback is needed before the history transaction commits, keep the old image and database. After commit,
stop the candidate and restore the pre-upgrade database and data volume together before restarting `c2cb765`.
Writes made after the backup will not be in the restored copy; preserve the failed deployment's data first if
any writes resumed. Do not start the old image against the rebased migration history.
