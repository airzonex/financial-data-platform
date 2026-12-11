# PostgreSQL backup and restore

## Scope

This procedure backs up the `financial` database on `fdp-storage`, including schemas, table data, sequences, ownership and permissions.

It does not back up PostgreSQL roles, MinIO objects, the Airflow metadata database, or deployment secrets.

Backups contain application data and must remain outside Git.

## Create a backup

From the laptop:

```bash
ssh fdp-storage \
  '/home/airat/fdp/deploy/storage/backup-postgres.sh'
```

The script creates a unique directory under:

```text
/home/airat/fdp/backups/postgres/
```

Successful backups contain:

- `financial.dump`: custom-format PostgreSQL archive.
- `contents.txt`: archive table of contents.
- `SHA256SUMS`: checksum for the archive.

The script prints `POSTGRES_BACKUP_COMPLETED` and the backup path only after all commands succeed.

A failed dump may leave a `.partial` file. Do not use an incomplete backup for restoration.

Reading the archive table of contents is a basic check; it does not replace a restore drill.

## Copy and verify

On the laptop, set the directory name printed by the backup script:

```bash
BACKUP_NAME=financial-20261210T170647Z-iJvK9R
```

Copy the backup:

```bash
install -d -m 0700 ~/fdp-backups/postgres

scp -pr \
  "fdp-storage:/home/airat/fdp/backups/postgres/$BACKUP_NAME" \
  ~/fdp-backups/postgres/
```

Verify the transferred archive:

```bash
(
  cd "$HOME/fdp-backups/postgres/$BACKUP_NAME"
  sha256sum -c SHA256SUMS
)
```

Expected result: `financial.dump: OK`.

The laptop copy protects against losing the storage VM. Because both copies reside on the same physical laptop, this does not protect against loss of the laptop or all its storage.

## Restore into a separate database

Run these commands on `fdp-storage` from `~/fdp/deploy/storage`.

Set the backup directory:

```bash
BACKUP_DIR="$HOME/fdp/backups/postgres/financial-20261210T170647Z-iJvK9R"
```

Verify its checksum:

```bash
(
  cd "$BACKUP_DIR"
  sha256sum -c SHA256SUMS
)
```

Create a new, empty database:

```bash
sudo -n docker compose exec -T postgres \
  createdb -U postgres \
  --template=template0 \
  --owner=fdp_app \
  financial_restore_drill
```

This command deliberately fails if `financial_restore_drill` already exists. For another drill, choose a new database name and use it in all subsequent commands.

Restore the archive:

```bash
sudo -n docker compose exec -T postgres \
  pg_restore -U postgres \
  --dbname=financial_restore_drill \
  --exit-on-error \
  --single-transaction \
  < "$BACKUP_DIR/financial.dump"
```

This restores into the drill database without modifying `financial`.

The `fdp_app` role must already exist. Our drill used the existing PostgreSQL cluster; recovery onto a fresh cluster also requires role provisioning.

## Verification

A successful restore command is followed by checks that:

- All eight application tables exist with the expected ownership.
- Restored table contents match the expected backup-time data.
- The three metadata sequences have the expected state.
- `fdp_app` can read the mart and insert a metadata row.
- A test insert is rolled back.

Compare sequence state before the test insert: PostgreSQL sequence increments are not undone by a transaction rollback.

For a direct comparison against the live database, pause scheduling and let active writers finish before taking the backup. Otherwise, later changes in the live database can legitimately differ from the restored snapshot.

## Completed drill: 2026-12-10

Backup: `financial-20261210T152307Z-qDMIKi`.

Verified:

- Archive checksum passed.
- Restore into `financial_restore_drill` completed.
- Contents of all eight application tables matched.
- All three metadata sequences matched before the test insert.
- `fdp_app` read 4,718 mart rows and inserted a metadata row.
- The test insert was rolled back.
- The copy transferred to the laptop passed checksum verification.

## Current limitations

Backups are currently run and copied manually. Automated scheduling, retention, failure alerts and storage on another physical machine are not yet configured.