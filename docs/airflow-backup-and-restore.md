# Airflow backup and restore

## Scope

The backup script creates:

- `airflow.dump`: a custom-format backup of the Airflow metadata database.
- `config.tar.gz`: deployment configuration, DAG files and SSH credentials.
- `SHA256SUMS`: checksums of both archives.
- `contents.txt`: database archive table of contents.
- `config-contents.txt`: configuration archive file listing.

The configuration archive includes:

- `deploy/airflow/.env`, including the configured Fernet key.
- `deploy/airflow/compose.yml`.
- `deploy/airflow/dags/`.
- `config/ssh/`.

Docker images, historical task-log files, PostgreSQL roles, and the financial application's PostgreSQL and MinIO data are not included.

The configuration archive contains secrets and an SSH private key. It is compressed, not encrypted. Keep backups outside Git and restrict access to them.

## Create a backup

From the laptop:

```bash
ssh fdp-airflow \
  '/home/airat/fdp/deploy/airflow/backup-airflow.sh'
```

The deployed script must reside beside `compose.yml` in
`~/fdp/deploy/airflow`.

Backups are created under:

```text
/home/airat/fdp/backups/airflow/
```

Successful execution prints:

```text
AIRFLOW_BACKUP_COMPLETED /home/airat/fdp/backups/airflow/airflow-...
```

A backup is complete only when both archives and `SHA256SUMS` exist, the `INCOMPLETE` marker is absent, and the script reports success.

If a command fails, the script stops and retains the incomplete backup for inspection.

Directories are created with private permissions; newly created backup files use mode `0600`.

### Consistency

Airflow can remain running while `pg_dump` takes a consistent database snapshot.

The database and configuration archives are created sequentially. Do not deploy DAG changes, edit configuration, or rotate credentials and Fernet keys during the backup.

This procedure does not create an atomic snapshot across the Airflow database, configuration files and external systems.

## Copy and verify

On the laptop, set the directory name printed by the script:

```bash
BACKUP_NAME=airflow-20261211T110222Z-AnL9nz
```

Copy the backup:

```bash
install -d -m 0700 ~/fdp-backups/airflow

scp -pr \
  "fdp-airflow:/home/airat/fdp/backups/airflow/$BACKUP_NAME" \
  ~/fdp-backups/airflow/
```

Verify the transferred archives:

```bash
(
  set -e
  cd "$HOME/fdp-backups/airflow/$BACKUP_NAME"

  test ! -e INCOMPLETE
  test -s SHA256SUMS
  sha256sum -c SHA256SUMS
)
```

Expected:

```text
airflow.dump: OK
config.tar.gz: OK
```

Checksums detect changes to the archives. They do not prove that the database can be restored or that archived credentials remain valid.

The laptop copy protects against losing the Airflow VM. Both copies still depend on the same physical laptop.

## Restore into an isolated drill database

Run on `fdp-airflow`:

```bash
cd ~/fdp/deploy/airflow

AIRFLOW_BACKUP_DIR="$HOME/fdp/backups/airflow/airflow-20261211T110222Z-AnL9nz"
```

Verify the backup:

```bash
(
  set -e
  cd "$AIRFLOW_BACKUP_DIR"

  test ! -e INCOMPLETE
  test -s SHA256SUMS
  sha256sum -c SHA256SUMS
)
```

Continue only if verification succeeds.

Create an empty database:

```bash
sudo -n docker compose exec -T postgres \
  createdb -U airflow \
  --template=template0 \
  --owner=airflow \
  airflow_restore_drill
```

This deliberately fails if the database already exists. For another drill, choose a new database name and use it throughout the procedure.

Restore the archive:

```bash
sudo -n docker compose exec -T postgres \
  pg_restore -U airflow \
  --dbname=airflow_restore_drill \
  --exit-on-error \
  --single-transaction \
  < "${AIRFLOW_BACKUP_DIR:?Set AIRFLOW_BACKUP_DIR first}/airflow.dump" \
  && echo AIRFLOW_DATABASE_RESTORED
```

The live `airflow` database remains unchanged.

The `airflow` PostgreSQL role already exists in this cluster. Recovery onto a new cluster also requires role provisioning.

Do not point a scheduler at the drill database. Its restored scheduling state could cause tasks to execute against real external systems.

## Inspect restored metadata

```bash
sudo -n docker compose exec -T postgres \
  psql -X -U airflow -d airflow_restore_drill \
  -v ON_ERROR_STOP=1 <<'SQL'
SELECT current_database();

SELECT version_num
FROM alembic_version;

SELECT COUNT(*) AS dag_runs
FROM dag_run;

SELECT COUNT(*) AS task_instances
FROM task_instance;

SELECT conn_id, conn_type, is_encrypted, is_extra_encrypted
FROM connection
ORDER BY conn_id;
SQL
```

These queries display connection identifiers and encryption flags, but not passwords, tokens or connection extras.

Counts depend on when the backup was taken. Do not expect every backup to contain the same number of runs or task instances.

## Verify the archived Fernet key

Airflow uses its Fernet key to encrypt stored connection passwords and extras. Restoring the database without a matching key can leave these credentials unreadable.

This check decrypts encrypted connection fields from the restored database using the archived configuration. It does not print or save decrypted values, contact external services, or start a scheduler.

### Prepare private drill files

```bash
umask 077

DRILL_DIR=$(mktemp -d \
  "$HOME/fdp/backups/airflow/decrypt-check-XXXXXX")
```

Extract the archived environment file without replacing the live one:

```bash
tar -xOf "${AIRFLOW_BACKUP_DIR:?}/config.tar.gz" \
  deploy/airflow/.env > "$DRILL_DIR/archived.env"
```

Export encrypted fields from the restored database:

```bash
sudo -n docker compose exec -T postgres \
  psql -X -U airflow -d airflow_restore_drill \
  -v ON_ERROR_STOP=1 -At \
  > "$DRILL_DIR/encrypted-fields.jsonl" <<'SQL'
SELECT json_build_object(
    'conn_id', conn_id,
    'field', 'password',
    'ciphertext', password
)
FROM connection
WHERE is_encrypted
UNION ALL
SELECT json_build_object(
    'conn_id', conn_id,
    'field', 'extra',
    'ciphertext', extra
)
FROM connection
WHERE is_extra_encrypted;
SQL
```

### Allow the Airflow container to read the ciphertext

Our Compose configuration runs Airflow with group ID `0`.

```bash
sudo -n chgrp 0 \
  "$DRILL_DIR" \
  "$DRILL_DIR/encrypted-fields.jsonl"

chmod 0750 "$DRILL_DIR"
chmod 0640 "$DRILL_DIR/encrypted-fields.jsonl"
```

Keep `archived.env` at mode `0600`. Compose reads that file on the host.

Use the configured Airflow container user. Overriding it with the host UID caused Python to fail to locate the installed `cryptography` package during the initial drill.

### Run the check

This uses the current Compose file with values from the archived environment file. It assumes the same Fernet configuration mapping as the deployed lab:

```text
AIRFLOW__CORE__FERNET_KEY: ${AIRFLOW_FERNET_KEY}
```

The image selected by the archived configuration must be available.

```bash
(
  unset AIRFLOW_FERNET_KEY

  sudo -n docker compose \
    --env-file "$DRILL_DIR/archived.env" \
    run --rm --no-deps -T \
    --volume "$DRILL_DIR:/drill:ro" \
    --entrypoint python \
    airflow-dag-processor - <<'PY'
import json
import os
from pathlib import Path

from cryptography.fernet import Fernet, MultiFernet

keys = os.environ["AIRFLOW__CORE__FERNET_KEY"].split(",")
fernet = MultiFernet([Fernet(key.strip().encode()) for key in keys])

checked = set()

for line in Path("/drill/encrypted-fields.jsonl").read_text().splitlines():
    record = json.loads(line)
    identity = (record["conn_id"], record["field"])

    try:
        fernet.decrypt(record["ciphertext"].encode())
    except Exception:
        raise SystemExit(
            f"DECRYPTION_FAILED connection={identity[0]} field={identity[1]}"
        ) from None

    checked.add(identity)
    print(f"DECRYPTION_OK connection={identity[0]} field={identity[1]}")

required = {
    ("fdp_etl_ssh", "extra"),
    ("fdp_telegram", "password"),
}

if not required.issubset(checked):
    raise SystemExit("Required encrypted connection fields were missing")

print(f"AIRFLOW_FERNET_RESTORE_CHECK_PASSED fields={len(checked)}")
PY
)
```

For the verified backup, the final output was:

```text
AIRFLOW_FERNET_RESTORE_CHECK_PASSED fields=2
```

This proves that the archived key decrypts the checked connection fields. It does not validate the Telegram token with Telegram, authenticate to ETL, check encrypted Airflow variables, or prove full Airflow service recovery.

The drill directory contains an extracted environment file with secrets. Keep it private and remove that temporary copy after the drill is complete. Retain the original backup archives.

## Completed drill: 2026-12-11

The manually created backup was:

```text
airflow-20261211T102300Z-hjYb26
```

Verified:

- Both archive checksums passed.
- The database restored into `airflow_restore_drill`.
- The restored database contained 10 DAG runs and 98 task instances.
- Connections `fdp_etl_ssh` and `fdp_telegram` were present.
- The archived Fernet key decrypted the SSH extras and Telegram password.
- Both archives passed checksum verification after transfer to the laptop.

The reusable script subsequently created:

```text
airflow-20261211T110222Z-AnL9nz
```

That backup completed without an `INCOMPLETE` marker, was copied to the laptop, and passed both archive checksum checks.

The manual backup was restore-tested. The script-generated backup was creation-, transfer- and checksum-tested.

## Remaining work

- Test complete service recovery in an isolated environment.
- Preserve or reproduce the required Docker images.
- Define historical task-log retention and recovery requirements.
- Automate backup scheduling, retention and failure notifications.
- Store a protected copy on another physical device or remote system.
- Define encrypted storage for backups containing credentials.