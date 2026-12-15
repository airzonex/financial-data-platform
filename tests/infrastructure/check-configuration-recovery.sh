#!/usr/bin/env bash
# Run from the repository root. No live credentials, Docker or sudo required.
set -euo pipefail
umask 077
source_root=$PWD
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
export HOME=$work
cd "$work"
mkdir -p bin .ssh fdp/deploy/{airflow/dags,storage/{minio-init,postgres-init}} \
    fdp/postgres/init fdp/config/ssh
cp "$source_root/deploy/storage/backup-config.sh" fdp/deploy/storage/
cp "$source_root/deploy/airflow/backup-airflow.sh" fdp/deploy/airflow/
storage=fdp/deploy/storage/backup-config.sh
airflow=fdp/deploy/airflow/backup-airflow.sh
bash -n "$storage"
bash -n "$airflow"
for f in .ssh/{authorized_keys,id_dummy} \
    fdp/deploy/storage/{.env,compose.yml,postgres-init/01-bootstrap.sh,minio-init/bootstrap.sh,minio-init/raw-policy.json} \
    fdp/postgres/init/{01-init.sql,02-metadata.sql,03-stg.sql} \
    fdp/deploy/airflow/{.env,compose.yml,dags/storage_backup_monitor_dag.py,dags/fdp_alerts.py} \
    fdp/config/ssh/{etl_runner,known_hosts,storage_monitor,storage_monitor.pub,storage_known_hosts}
do
    printf 'synthetic %s\n' "$f" > "$f"
done
cat > bin/sudo <<'MOCK'
#!/usr/bin/env bash
set -eu
touch "$HOME/mock-called"
case " $* " in
    *" pg_dump "*) echo synthetic-dump ;;
    *" pg_restore --list "*) grep -qx synthetic-dump && echo synthetic-list ;;
    *) exit 99 ;;
esac
MOCK
chmod 700 bin/sudo
export PATH="$work/bin:$PATH"
reject() {
    if bash "$1" >log 2>&1; then echo "Unexpected success: $1" >&2; exit 1; fi
    test ! -e mock-called
    test ! -e fdp/backups
}
for spec in "$storage:.ssh/authorized_keys" "$airflow:fdp/config/ssh/storage_monitor" \
    "$airflow:fdp/config/ssh/storage_monitor.pub" "$airflow:fdp/config/ssh/storage_known_hosts" \
    "$airflow:fdp/deploy/airflow/dags/storage_backup_monitor_dag.py" \
    "$airflow:fdp/deploy/airflow/dags/fdp_alerts.py"
do
    f=${spec#*:}
    mv "$f" original
    reject "${spec%%:*}"
    touch "$f"
    reject "${spec%%:*}"
    rm "$f"
    ln -s "$work/original" "$f"
    reject "${spec%%:*}"
    rm "$f"
    mv original "$f"
done
echo PREFLIGHT_REJECTIONS_OK
bash "$storage"
bash "$airflow"
test -e mock-called
for dir in fdp/backups/config/storage-* fdp/backups/airflow/airflow-*; do
    (cd "$dir" && test ! -e INCOMPLETE && sha256sum -c SHA256SUMS)
done
pg=(fdp/backups/config/storage-*/config.tar.gz)
af=(fdp/backups/airflow/airflow-*/config.tar.gz)
tar -tzf "$pg" > storage-list
test "$(grep '^\.ssh/' storage-list)" = ".ssh/authorized_keys"
tar -xOzf "$pg" .ssh/authorized_keys | cmp - .ssh/authorized_keys
for entry in config/ssh/{storage_monitor,storage_monitor.pub,storage_known_hosts} \
    deploy/airflow/dags/{storage_backup_monitor_dag.py,fdp_alerts.py}; do
    tar -xOzf "$af" "$entry" | cmp - "fdp/$entry"
done
echo CONFIGURATION_RECOVERY_CHECK_PASSED
