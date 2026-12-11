# MinIO backup and restore

## Scope

The backup script copies current objects from the `raw` bucket into a local directory and generates a SHA-256 checksum manifest.

It preserves object paths and contents for our pipeline's key layout. It does not preserve object version history, all object metadata, bucket configuration, users, policies or credentials.

Backups must remain outside Git.

## Create a backup

Pause `financial_data_ssh` and wait for active jobs to finish. Do not start manual ETL jobs while copying the objects.

From the laptop:

```bash
ssh fdp-storage \
  '/home/airat/fdp/deploy/storage/backup-minio.sh'
```

The script creates a unique directory under:

```text
/home/airat/fdp/backups/minio/
```

A completed backup contains:

- `raw/`: copied objects, arranged by object key.
- `SHA256SUMS`: checksums of the copied files.

An `INCOMPLETE` marker remains if the script fails. Treat a backup as complete only when `SHA256SUMS` exists, `INCOMPLETE` is absent, and the script reports success.

The script currently rejects an empty backup because the deployed pipeline is expected to contain raw objects.

## Coordinate with PostgreSQL

For a coordinated backup pair, keep pipeline writes paused while running both backup scripts:

```bash
ssh fdp-storage \
  '/home/airat/fdp/deploy/storage/backup-minio.sh'
```

```bash
ssh fdp-storage \
  '/home/airat/fdp/deploy/storage/backup-postgres.sh'
```

Record both resulting directory paths together.

Unpause the DAG after both backups succeed. The scripts do not pause or resume Airflow automatically.

## Copy to the laptop

Set the backup directory name printed by the script:

```bash
BACKUP_NAME=raw-20261211T094956Z-2PJPMn
```

Copy it:

```bash
install -d -m 0700 ~/fdp-backups/minio

scp -pr \
  "fdp-storage:/home/airat/fdp/backups/minio/$BACKUP_NAME" \
  ~/fdp-backups/minio/
```

Verify the transferred files:

```bash
(
  set -e
  cd "$HOME/fdp-backups/minio/$BACKUP_NAME"
  test ! -e INCOMPLETE
  test -s SHA256SUMS
  sha256sum -c SHA256SUMS
)
```

Every listed file must report `OK`.

The laptop copy protects against losing the VM, but both copies still depend on the same physical laptop.

## Restore into a separate test bucket

Run on `fdp-storage`:

```bash
cd ~/fdp/deploy/storage
umask 077

MINIO_BACKUP_DIR="$HOME/fdp/backups/minio/raw-20261211T094956Z-2PJPMn"
```

Verify the backup before restoring:

```bash
(
  set -e
  cd "$MINIO_BACKUP_DIR"
  test ! -e INCOMPLETE
  test -s SHA256SUMS
  sha256sum -c SHA256SUMS
)
```

Continue only if verification succeeds.

Create a unique test bucket name and a local verification directory:

```bash
RESTORE_BUCKET="raw-restore-drill-$(date -u +%Y%m%d%H%M%S)"

VERIFY_DIR=$(mktemp -d \
  "$HOME/fdp/backups/minio/verify-XXXXXX")

printf 'Bucket: %s\nVerification directory: %s\n' \
  "$RESTORE_BUCKET" "$VERIFY_DIR"
```

Upload the backup and download the restored objects:

```bash
sudo -n docker compose run --rm --no-deps \
  --user "$(id -u):$(id -g)" \
  --volume "$MINIO_BACKUP_DIR:/backup:ro" \
  --volume "$VERIFY_DIR:/verify" \
  --env "RESTORE_BUCKET=$RESTORE_BUCKET" \
  --entrypoint /bin/sh \
  minio-init -ec '
    umask 077
    export MC_CONFIG_DIR=/tmp/mc-restore

    mc alias set storage http://minio:9000 \
      "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null

    mc mb "storage/$RESTORE_BUCKET"
    mc mirror /backup/raw "storage/$RESTORE_BUCKET"
    mc mirror "storage/$RESTORE_BUCKET" /verify/raw

    echo MINIO_RESTORE_COPY_COMPLETED
  '
```

The backup mount is read-only. Bucket creation fails if the target already exists. The production `raw` bucket is not modified.

Compare object paths and contents:

```bash
(
  set -euo pipefail
  cd "${VERIFY_DIR:?Set VERIFY_DIR first}"
  test -d raw

  find raw -type f -print0 |
    LC_ALL=C sort -z |
    xargs -0 -r sha256sum > SHA256SUMS

  diff -u "$MINIO_BACKUP_DIR/SHA256SUMS" SHA256SUMS

  echo MINIO_RESTORED_OBJECTS_MATCH
)
```

Matching manifests confirm identical file paths and contents, including no missing or extra files in the downloaded restore.

This drill uses administrator credentials. It does not verify application access to the restored bucket or recovery onto a new server.

## Completed drill: 2026-12-11

Coordinated backup pair:

- MinIO: `raw-20261211T083804Z-EpmrAu`.
- PostgreSQL: `financial-20261211T085528Z-TkzuzE`.

Verified:

- 52 raw objects were backed up.
- Objects were restored into a separate test bucket.
- Downloaded restored objects matched the backup manifest.
- The MinIO and PostgreSQL copies on the laptop passed checksum checks.

The reusable MinIO script was subsequently executed successfully, creating `raw-20261211T094956Z-2PJPMn`.

## Remaining work

- Back up configuration and credentials securely.
- Automate scheduling, retention and failure notifications.
- Store a backup copy on a separate physical device or remote system.
- Verify combined PostgreSQL and MinIO recovery with the application.