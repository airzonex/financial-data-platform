# Combined PostgreSQL and MinIO recovery drill

## Purpose

This drill restores a coordinated PostgreSQL and MinIO backup pair into fresh containers and checks application access to the recovered data.

It uses the ETL application image to verify connections, raw-object references, dbt data tests and finalization of an already successful run.

The production-like VMs remain unchanged.

## Isolation

The recovery environment uses `deploy/recovery/compose.yml`:

- Compose project: `fdp-recovery`.
- Separate PostgreSQL and MinIO volumes.
- An internal Docker network.
- No published ports.
- Drill-only administrator and application credentials.
- No Airflow scheduler.
- Locally available images with `pull_policy: never`.

The ETL container connects to `postgres:5432` and `minio:9000` inside the recovery network.

Credentials are stored outside Git:

```text
~/fdp-recovery/recovery.env
```

Required variables:

```text
RECOVERY_POSTGRES_PASSWORD
RECOVERY_MINIO_PASSWORD
RECOVERY_APP_PASSWORD
RECOVERY_MINIO_APP_PASSWORD
```

Do not replace an existing environment file while reusing initialized volumes. Changing an environment variable does not automatically change a PostgreSQL role's stored password.

## Backup pair

The verified drill used:

| Component | Backup directory |
|---|---|
| PostgreSQL | `financial-20261211T085528Z-TkzuzE` |
| MinIO | `raw-20261211T083804Z-EpmrAu` |

Both backups were taken while pipeline writes were paused and copied to the laptop under `~/fdp-backups`.

Configuration archives were preserved separately. The drill recreated application access using the repository definitions and new drill credentials; it did not restore the complete VM configuration archives.

## Images

The storage images were tagged on `fdp-storage`, transferred using `docker image save` and `docker image load`, and compared by image ID.

| Recovery tag | Verified image ID |
|---|---|
| `fdp-recovery-postgres:20261211` | `sha256:40865bc877a289da75963d97d72b59633f639fc5af7a4e856bfa3714cae5b536` |
| `fdp-recovery-minio:20261211` | `sha256:7618b82bba99aadd77fcf59eb6cfd89b4b8b8e01ac796c474d57a1c1abf17e79` |
| `fdp-recovery-minio-client:20261211` | `sha256:9993a703492513597709da29160c05e7b9cfc2e4ad402568e431f7e6c9710b07` |

Application image:

```text
financial-etl:d4836be4941d
```

The application tag identifies the image used in the drill. Its image ID was not recorded in this procedure.

## Preparation

Run commands from the laptop repository directory.

Define a shortcut for the recovery Compose project:

```bash
recovery() {
  docker compose \
    --env-file "$HOME/fdp-recovery/recovery.env" \
    -f deploy/recovery/compose.yml \
    "$@"
}
```

The function exists only in the current shell session.

### Generate credentials for a new drill

Only run this when creating a new recovery environment. The command refuses to overwrite an existing environment file.

```bash
(
  set -euo pipefail
  umask 077

  install -d -m 0700 "$HOME/fdp-recovery"

  set -o noclobber
  {
    printf 'RECOVERY_POSTGRES_PASSWORD=%s\n' "$(openssl rand -hex 32)"
    printf 'RECOVERY_MINIO_PASSWORD=%s\n' "$(openssl rand -hex 32)"
    printf 'RECOVERY_APP_PASSWORD=%s\n' "$(openssl rand -hex 32)"
    printf 'RECOVERY_MINIO_APP_PASSWORD=%s\n' "$(openssl rand -hex 32)"
  } > "$HOME/fdp-recovery/recovery.env"
)
```

### Verify backups

```bash
(
  set -e
  cd ~/fdp-backups/postgres/financial-20261211T085528Z-TkzuzE
  sha256sum -c SHA256SUMS
)
```

```bash
(
  set -e
  cd ~/fdp-backups/minio/raw-20261211T083804Z-EpmrAu
  sha256sum --quiet -c SHA256SUMS
  echo MINIO_BACKUP_VERIFIED
)
```

Continue only if both checks pass.

### Start fresh services

```bash
recovery config --quiet
recovery up -d postgres minio
recovery ps -a
```

Wait until PostgreSQL is healthy. MinIO should be running, and the `minio-permissions` helper should have exited with code `0`.

The helper prepares ownership of the recovery MinIO volume for UID/GID `65532`.

These restoration steps require fresh volumes. Starting stopped containers does not clear an existing recovery database or bucket. If a target already contains data, stop and inspect it rather than blindly repeating restoration.

## Restore PostgreSQL

The normal PostgreSQL bootstrap is not mounted: it creates tables that would conflict with a full database restoration.

Create the application role before restoring objects owned by it:

```bash
recovery exec -T postgres \
  psql -X -U postgres -d financial \
  -v ON_ERROR_STOP=1 <<'SQL'
CREATE ROLE fdp_app
    LOGIN
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE
    NOREPLICATION;
SQL
```

Restore into the empty database:

```bash
recovery exec -T postgres \
  pg_restore -U postgres \
  --dbname=financial \
  --exit-on-error \
  --single-transaction \
  < "$HOME/fdp-backups/postgres/financial-20261211T085528Z-TkzuzE/financial.dump" \
  && echo FINANCIAL_DATABASE_RESTORED
```

Apply the intended grants and drill password:

```bash
recovery exec -T postgres \
  psql -X -U postgres -d financial \
  -v ON_ERROR_STOP=1 <<'SQL'
GRANT CONNECT, CREATE ON DATABASE financial TO fdp_app;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA public TO fdp_app;

\getenv app_password FDP_APP_PASSWORD
ALTER ROLE fdp_app PASSWORD :'app_password';
SQL
```

The Compose file supplies `FDP_APP_PASSWORD` from `RECOVERY_APP_PASSWORD`.

Inspect the restored data:

```bash
recovery exec -T postgres \
  psql -X -U postgres -d financial \
  -v ON_ERROR_STOP=1 <<'SQL'
SELECT schemaname, tablename, tableowner
FROM pg_tables
WHERE schemaname IN ('metadata', 'stg', 'int', 'marts')
ORDER BY schemaname, tablename;

SELECT id, pipeline_name, status, finished_at
FROM metadata.pipeline_runs
WHERE pipeline_name = 'financial_data'
  AND status = 'success'
ORDER BY id DESC
LIMIT 1;

SELECT COUNT(*) AS mart_rows,
       MIN(trade_date) AS first_date,
       MAX(trade_date) AS last_date
FROM marts.rgbi_keyrate;
SQL
```

## Restore MinIO objects

Set the backup path:

```bash
MINIO_BACKUP_DIR="$HOME/fdp-backups/minio/raw-20261211T083804Z-EpmrAu"
```

Create the bucket and upload the backup:

```bash
recovery run --rm --no-deps -T \
  --user "$(id -u):$(id -g)" \
  --volume "$MINIO_BACKUP_DIR:/backup:ro" \
  mc -ec '
    umask 077
    export MC_CONFIG_DIR=/tmp/mc-restore

    mc alias set storage http://minio:9000 \
      "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null

    mc mb storage/raw
    mc mirror /backup/raw storage/raw

    echo RECOVERY_MINIO_OBJECTS_RESTORED
  '
```

Bucket creation deliberately fails if `raw` already exists.

### Compare restored objects with the backup

Create a private verification directory:

```bash
umask 077
VERIFY_DIR=$(mktemp -d "$HOME/fdp-recovery/minio-check-XXXXXX")
```

Download the restored objects:

```bash
recovery run --rm --no-deps -T \
  --user "$(id -u):$(id -g)" \
  --volume "$VERIFY_DIR:/verify" \
  mc -ec '
    umask 077
    export MC_CONFIG_DIR=/tmp/mc-verify

    mc alias set storage http://minio:9000 \
      "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null

    mc mirror storage/raw /verify/raw
  '
```

Compare the complete manifests:

```bash
(
  set -euo pipefail
  cd "${VERIFY_DIR:?Set VERIFY_DIR first}"
  test -d raw

  find raw -type f -print0 |
    LC_ALL=C sort -z |
    xargs -0 -r sha256sum > SHA256SUMS

  diff -u "$MINIO_BACKUP_DIR/SHA256SUMS" SHA256SUMS

  echo RECOVERY_MINIO_OBJECTS_MATCH
)
```

Matching manifests verify paths and contents, including missing or extra files in the downloaded restore.

## Recreate MinIO application access

The recovery `mc` service mounts `deploy/storage/minio-init` at `/init` and supplies the drill application credentials.

Run the existing bootstrap against recovery MinIO:

```bash
recovery run --rm --no-deps -T \
  mc -ec '
    /bin/sh /init/bootstrap.sh
    echo RECOVERY_MINIO_ACCESS_READY
  '
```

This creates the `fdp_ingestion` user, applies `fdp-raw-access`, and tests application upload/download access.

The bootstrap removes its temporary test object using administrator credentials. The application policy does not grant deletion.

## Verify application connections

```bash
recovery run --rm --no-deps -T \
  etl python -m financial_data.cli check-connections
```

Expected:

```text
POSTGRES_OK user=fdp_app database=financial
MINIO_OK bucket=raw
CONNECTION_CHECK_PASSED
```

## Verify metadata references and object access

Run this read-only check using application credentials:

```bash
recovery run --rm --no-deps -T etl python - <<'PY'
import os

import psycopg
from minio import Minio

storage = Minio(
    os.environ["MINIO_ENDPOINT"],
    access_key=os.environ["MINIO_ACCESS_KEY"],
    secret_key=os.environ["MINIO_SECRET_KEY"],
    secure=False,
)

with psycopg.connect(
    host=os.environ["DBT_HOST"],
    port=int(os.environ["DBT_PORT"]),
    dbname=os.environ["DBT_DBNAME"],
    user=os.environ["DBT_USER"],
    password=os.environ["DBT_PASSWORD"],
) as conn:
    datasets = conn.execute(
        """
        SELECT id, dataset, minio_bucket, minio_prefix, objects_saved
        FROM metadata.dataset_runs
        WHERE status = 'success'
        ORDER BY id
        """
    ).fetchall()

if not datasets:
    raise SystemExit("No successful dataset runs found")

total_objects = 0

for run_id, dataset, bucket, prefix, expected_count in datasets:
    if not bucket or not prefix or expected_count is None:
        raise SystemExit(f"Missing raw-object metadata: dataset_run_id={run_id}")

    objects = list(storage.list_objects(
        bucket,
        prefix=f"{prefix.rstrip('/')}/",
        recursive=True,
    ))

    if len(objects) != expected_count:
        raise SystemExit(
            f"Object count mismatch: dataset_run_id={run_id} "
            f"expected={expected_count} actual={len(objects)}"
        )

    for obj in objects:
        response = storage.get_object(bucket, obj.object_name)
        try:
            bytes_read = 0
            for chunk in response.stream(64 * 1024):
                bytes_read += len(chunk)

            if bytes_read != obj.size:
                raise SystemExit(
                    f"Object size mismatch: dataset_run_id={run_id}"
                )
        finally:
            response.close()
            response.release_conn()

    total_objects += len(objects)
    print(
        f"DATASET_RAW_OK dataset_run_id={run_id} "
        f"dataset={dataset} objects={len(objects)}"
    )

print(
    f"RECOVERY_METADATA_OBJECTS_CHECK_PASSED "
    f"datasets={len(datasets)} objects={total_objects}"
)
PY
```

This checks successful dataset runs only. It does not validate the business contents of each source response.

## Verify dbt tests and finalization

For the recorded backup, the latest successful pipeline ID was `20`. Select the appropriate restored pipeline ID when using another backup.

Run dbt data tests:

```bash
recovery run --rm --no-deps -T \
  etl dbt test \
  --project-dir /app/dbt/financial_data \
  --profiles-dir /app/dbt/financial_data \
  --vars '{"pipeline_run_id": 20}'
```

The project requires `pipeline_run_id` during compilation, including when running `dbt test`.

These tests check the restored models without rebuilding them.

Run application finalization for the already successful pipeline:

```bash
recovery run --rm --no-deps -T \
  etl python -m financial_data.cli finalize \
  --pipeline-run-id 20
```

This exercises the application's repeated-finalization path against restored metadata.

## Verified results: 2026-12-11

| Check | Result |
|---|---|
| PostgreSQL restoration | Completed successfully |
| Application tables | All eight present, owned by `fdp_app` |
| Latest successful pipeline | `20` |
| Mart rows | `4,719` |
| Mart date range | `2014-01-09` through `2026-12-10` |
| MinIO restore comparison | All 52 object paths and contents matched |
| Application connections | PostgreSQL and MinIO checks passed |
| Metadata/object consistency | 20 successful dataset runs, 52 readable objects |
| dbt data tests | 4 passed |
| Repeated finalization | Pipeline 20 returned success |
| Key-rate watermark | `2026-12-11` |
| RGBI watermark | `2026-12-10` |

The dbt tests covered uniqueness and non-null trade dates in the two intermediate models. They are not exhaustive business-data validation.

## Stop the drill

```bash
recovery stop
```

This releases running-container resources while retaining containers and recovery volumes.

To resume:

```bash
recovery up -d postgres minio
```

Do not repeat database restoration or bucket creation against these already populated volumes.

## Limits

This drill demonstrates application-data recovery into fresh containers with recreated application access.

It does not demonstrate:

- Recovery after losing every image and backup on the laptop.
- New MOEX/CBR ingestion.
- A new pipeline's staging and dbt build.
- Full Airflow service recovery or scheduling.
- Restoration of all MinIO IAM state, object metadata or version history.
- Complete VM, SSH or sudo configuration recovery.
- Measured recovery-time or recovery-point objectives.

Airflow database restoration and archived Fernet key decryption were verified separately.

## Related procedures

- [PostgreSQL backup and restore](postgres-backup-and-restore.md)
- [MinIO backup and restore](minio-backup-and-restore.md)
- [Airflow backup and restore](airflow-backup-and-restore.md)
- [Configuration backup and restore](configuration-backup-and-restore.md)