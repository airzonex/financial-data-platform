#!/usr/bin/env bash
set -euo pipefail
umask 077

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$script_dir"

backup_root="$HOME/fdp/backups/minio"
install -d -m 0700 "$backup_root"

backup_dir=$(mktemp -d \
    "$backup_root/raw-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")

touch "$backup_dir/INCOMPLETE"

printf 'Creating MinIO backup in %s\n' "$backup_dir"

sudo -n docker compose run --rm --no-deps \
    --user "$(id -u):$(id -g)" \
    --volume "$backup_dir:/backup" \
    --entrypoint /bin/sh \
    minio-init -ec '
        umask 077
        export MC_CONFIG_DIR=/tmp/mc-backup

        mc alias set storage http://minio:9000 \
            "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null

        mc mirror storage/raw /backup/raw
    '

(
    cd "$backup_dir"
    test -d raw

    find raw -type f -print0 |
        LC_ALL=C sort -z |
        xargs -0 -r sha256sum > SHA256SUMS.partial

    # This deployed pipeline is expected to have raw objects.
    if [[ ! -s SHA256SUMS.partial ]]; then
        echo "No object files were backed up; inspect the source bucket." >&2
        exit 1
    fi

    mv SHA256SUMS.partial SHA256SUMS
)

rm "$backup_dir/INCOMPLETE"

printf 'MINIO_BACKUP_COMPLETED %s\n' "$backup_dir"