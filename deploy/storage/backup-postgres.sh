#!/usr/bin/env bash
set -euo pipefail
umask 077

# resolve compose.yml relative to this script
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$script_dir"

backup_root="$HOME/fdp/backups/postgres"
install -d -m 0700 "$backup_root"

backup_dir=$(mktemp -d \
    "$backup_root/financial-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")

printf 'Creating backup in %s\n' "$backup_dir"

sudo -n docker compose exec -T postgres \
    pg_dump -U postgres -d financial \
    --format=custom \
    --lock-wait-timeout=30s \
    > "$backup_dir/financial.dump.partial"

test -s "$backup_dir/financial.dump.partial"

sudo -n docker compose exec -T postgres \
    pg_restore --list \
    < "$backup_dir/financial.dump.partial" \
    > "$backup_dir/contents.txt"

mv "$backup_dir/financial.dump.partial" \
    "$backup_dir/financial.dump"

(
    cd "$backup_dir"
    sha256sum financial.dump > SHA256SUMS
)

printf 'POSTGRES_BACKUP_COMPLETED %s\n' "$backup_dir"
