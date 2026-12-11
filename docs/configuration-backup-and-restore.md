# Storage and ETL configuration backup

## Scope

Configuration backups complement the PostgreSQL, MinIO and Airflow backups.

| VM | Included paths |
|---|---|
| Storage | `~/fdp/deploy/storage`, `~/fdp/postgres` |
| ETL | `~/fdp/config`, `~/fdp/bin`, `~/.ssh/authorized_keys` |

The archives contain credentials. They are compressed, not encrypted. Keep them outside Git and restrict access.

They do not include database data, MinIO objects, Docker images, system SSH/sudo configuration, or SSH host keys.

## Create backups

Keep deployment files and credentials unchanged while the scripts run.

From the laptop:

```bash
ssh fdp-storage \
  '/home/airat/fdp/deploy/storage/backup-config.sh'
```

```bash
ssh fdp-etl \
  '/home/airat/fdp/bin/backup-config.sh'
```

Each script creates a unique directory under `~/fdp/backups/config` containing:

- `config.tar.gz`
- `contents.txt`
- `SHA256SUMS`

An `INCOMPLETE` marker remains if execution fails. Use only backups whose script reported success and whose marker is absent.

## Copy and verify

Copy each backup directory to the laptop:

```bash
install -d -m 0700 ~/fdp-backups/config
```

For example:

```bash
scp -pr \
  fdp-storage:/home/airat/fdp/backups/config/storage-20261211T121533Z-QxplL3 \
  ~/fdp-backups/config/
```

```bash
scp -pr \
  fdp-etl:/home/airat/fdp/backups/config/etl-20261211T121541Z-LIsI54 \
  ~/fdp-backups/config/
```

Verify each transferred backup:

```bash
(
  set -e
  cd ~/fdp-backups/config/storage-20261211T121533Z-QxplL3
  test ! -e INCOMPLETE
  sha256sum -c SHA256SUMS
)
```

Repeat for the ETL backup directory.

Both should report `config.tar.gz: OK`.

## Test extraction

On the VM where the backup was created, set `CONFIG_BACKUP_DIR` to the selected backup directory.

Extract into a new private directory, not into the live home directory:

```bash
(
  set -euo pipefail
  umask 077

  cd "${CONFIG_BACKUP_DIR:?Set CONFIG_BACKUP_DIR first}"
  test ! -e INCOMPLETE
  sha256sum -c SHA256SUMS

  restore_dir=$(mktemp -d "$HOME/fdp/backups/config/restore-check-XXXXXX")
  tar -xzf config.tar.gz -C "$restore_dir"

  printf 'Extracted configuration: %s\n' "$restore_dir"
)
```

For storage, compare these extracted paths against their live equivalents:

- `fdp/deploy/storage`
- `fdp/postgres`

For ETL, compare:

- `fdp/config`
- `fdp/bin`
- `.ssh/authorized_keys`

Use `diff -qr` to compare directory entries and file contents without printing credentials. Differences are expected if live configuration has changed since the backup.

Content comparison does not verify ownership or permissions. Before deploying restored configuration, check these separately, including private environment files, SSH files and executable scripts.

Temporary extraction directories contain secrets and should be removed after verification. Preserve the original backup archives.

## Recovery prerequisites

### PostgreSQL

The inspected storage cluster contained:

- `postgres`: administrative login.
- `fdp_app`: application login without superuser, database creation, role creation or replication privileges.
- No role memberships for these accounts.

The storage `.env` preserves the configured passwords. `postgres-init/01-bootstrap.sh` defines the application role and grants.

The bootstrap also creates schemas and tables. It is intended for fresh installation and must not be blindly combined with a full database restore into the same initialized database.

For backup recovery, provision the required roles, create an empty target database, restore the dump, and verify database-level grants.

These configuration archives do not export live PostgreSQL role state. Changes made outside the bootstrap definitions require separate coverage.

### MinIO

The inspected application user was:

- User: `fdp_ingestion`
- Status: enabled
- Policy: `fdp-raw-access`
- Group memberships: none

The deployed policy matched the backed-up `raw-policy.json`. It permits listing, reading and writing within `raw`, but does not grant object deletion.

The storage `.env`, MinIO bootstrap script and policy file provide the intended application-account recreation path.

This inspection did not inventory every MinIO user, service account, policy or server setting. The archives are not a full IAM export.

Run bootstrap only against the intended recovery instance. It creates or changes access configuration and writes a temporary test object.

### ETL

Recovery requires:

- Docker Engine and the intended ETL image.
- Restored environment file, CA bundle and runner.
- Appropriate ownership and permissions.
- SSH authorization for the Airflow runner key.
- The required sudo permissions for Docker execution.
- Working storage endpoints.

The authorized-keys file is backed up, but system SSH configuration, sudo rules and SSH host keys are not.

If a replacement VM has a new SSH host key, verify its fingerprint before updating Airflow's `known_hosts`.

## Verified on 2026-12-11

Manual configuration backups:

- `storage-20261211T114224Z-ofCe1k`
- `etl-20261211T114250Z-OwMWXh`

Both passed checksum verification, extraction into private directories, content comparison with live configuration, and laptop transfer checks.

Reusable scripts subsequently created:

- `storage-20261211T121533Z-QxplL3`
- `etl-20261211T121541Z-LIsI54`

Both completed successfully, had no `INCOMPLETE` marker, and passed checksum verification after transfer to the laptop.

Fresh-instance service recovery and access recreation have not yet been tested.

## Related procedures

- [PostgreSQL backup and restore](postgres-backup-and-restore.md)
- [MinIO backup and restore](minio-backup-and-restore.md)
- [Airflow backup and restore](airflow-backup-and-restore.md)