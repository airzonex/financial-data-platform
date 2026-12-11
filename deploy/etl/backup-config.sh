#!/usr/bin/env bash
set -euo pipefail
umask 077

for file in \
    "$HOME/fdp/config/etl.env" \
    "$HOME/fdp/config/certs/etl-ca-bundle.pem" \
    "$HOME/fdp/bin/run-etl.sh" \
    "$HOME/.ssh/authorized_keys"
do
    if [[ ! -f "$file" || ! -r "$file" ]]; then
        printf 'Required file is missing or unreadable: %s\n' \
            "$file" >&2
        exit 1
    fi
done

backup_root="$HOME/fdp/backups/config"
install -d -m 0700 "$backup_root"

backup_dir=$(mktemp -d \
    "$backup_root/etl-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")

touch "$backup_dir/INCOMPLETE"
printf 'Creating ETL configuration backup in %s\n' "$backup_dir"

tar -czf "$backup_dir/config.tar.gz.partial" \
    -C "$HOME" \
    fdp/config \
    fdp/bin \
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
printf 'ETL_CONFIG_BACKUP_COMPLETED %s\n' "$backup_dir"