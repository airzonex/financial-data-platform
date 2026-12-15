#!/usr/bin/env bash
set -euo pipefail
umask 077

fdp_root="$HOME/fdp"

for file in \
    deploy/storage/.env \
    deploy/storage/compose.yml \
    deploy/storage/postgres-init/01-bootstrap.sh \
    deploy/storage/minio-init/bootstrap.sh \
    deploy/storage/minio-init/raw-policy.json \
    postgres/init/01-init.sql \
    postgres/init/02-metadata.sql \
    postgres/init/03-stg.sql
do
    if [[ ! -f "$fdp_root/$file" || ! -r "$fdp_root/$file" ]]; then
        printf 'Required file is missing or unreadable: %s\n' \
            "$fdp_root/$file" >&2
        exit 1
    fi
done

# Archive only the access rules. Never include the whole SSH directory.
keys="$HOME/.ssh/authorized_keys"
if [[ -L "$HOME/.ssh" || -L "$keys" || ! -f "$keys" || ! -r "$keys" || ! -s "$keys" ]]; then
    printf 'Missing, empty, unreadable or linked SSH access file: %s\n' "$keys" >&2
    exit 1
fi

backup_root="$fdp_root/backups/config"
install -d -m 0700 "$backup_root"

backup_dir=$(mktemp -d \
    "$backup_root/storage-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")

touch "$backup_dir/INCOMPLETE"
printf 'Creating storage configuration backup in %s\n' "$backup_dir"

tar -czf "$backup_dir/config.tar.gz.partial" \
    -C "$HOME" \
    fdp/deploy/storage \
    fdp/postgres \
    .ssh/authorized_keys

tar -tzf "$backup_dir/config.tar.gz.partial" \
    > "$backup_dir/contents.txt"

mv "$backup_dir/config.tar.gz.partial" \
    "$backup_dir/config.tar.gz"

(
    cd "$backup_dir"
    sha256sum config.tar.gz > SHA256SUMS.partial
    mv SHA256SUMS.partial SHA256SUMS
)

rm "$backup_dir/INCOMPLETE"
printf 'STORAGE_CONFIG_BACKUP_COMPLETED %s\n' "$backup_dir"