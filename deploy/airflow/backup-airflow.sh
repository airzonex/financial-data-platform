#!/usr/bin/env bash
set -euo pipefail
umask 077

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$script_dir"

# This script runs from ~/fdp/deploy/airflow on the Airflow VM.
fdp_root=$(cd ../.. && pwd)

for file in \
    .env \
    compose.yml \
    "$fdp_root/config/ssh/etl_runner" \
    "$fdp_root/config/ssh/known_hosts" \
    "$fdp_root/config/ssh/storage_monitor" \
    "$fdp_root/config/ssh/storage_monitor.pub" \
    "$fdp_root/config/ssh/storage_known_hosts" \
    dags/storage_backup_monitor_dag.py \
    dags/fdp_alerts.py
do
    if [[ -L "$file" || ! -f "$file" || ! -r "$file" || ! -s "$file" ]]; then
        printf 'Missing, empty, unreadable or linked file: %s\n' "$file" >&2
        exit 1
    fi
done

# tar preserves directory symlinks instead of archiving their contents.
for directory in dags "$fdp_root/config/ssh"; do
    if [[ -L "$directory" || ! -d "$directory" ]]; then
        printf 'Expected a real directory: %s\n' "$directory" >&2
        exit 1
    fi
done

backup_root="$HOME/fdp/backups/airflow"
install -d -m 0700 "$backup_root"

backup_dir=$(mktemp -d \
    "$backup_root/airflow-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")

touch "$backup_dir/INCOMPLETE"

printf 'Creating Airflow backup in %s\n' "$backup_dir"

sudo -n docker compose exec -T postgres \
    pg_dump -U airflow -d airflow \
    --format=custom \
    --lock-wait-timeout=30s \
    > "$backup_dir/airflow.dump.partial"

test -s "$backup_dir/airflow.dump.partial"

sudo -n docker compose exec -T postgres \
    pg_restore --list \
    < "$backup_dir/airflow.dump.partial" \
    > "$backup_dir/contents.txt"

mv "$backup_dir/airflow.dump.partial" \
    "$backup_dir/airflow.dump"

tar -czf "$backup_dir/config.tar.gz.partial" \
    -C "$fdp_root" \
    deploy/airflow/.env \
    deploy/airflow/compose.yml \
    deploy/airflow/dags \
    config/ssh

tar -tzf "$backup_dir/config.tar.gz.partial" \
    > "$backup_dir/config-contents.txt"

mv "$backup_dir/config.tar.gz.partial" \
    "$backup_dir/config.tar.gz"

(
    cd "$backup_dir"
    sha256sum airflow.dump config.tar.gz > SHA256SUMS.partial
    mv SHA256SUMS.partial SHA256SUMS
)

rm "$backup_dir/INCOMPLETE"

printf 'AIRFLOW_BACKUP_COMPLETED %s\n' "$backup_dir"