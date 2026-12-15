#!/usr/bin/env bash
set -euo pipefail
umask 077

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$script_dir"

root="$HOME/fdp/backups"
install -d -m 0700 "$root/pairs"
exec 9>"$root/pairs/.lock"
if ! flock -n 9; then
    echo "Another paired backup is running." >&2
    exit 1
fi

# Compare row versions in one database snapshot per check. xmin changes
# when a row is updated, even if its status returns to the previous value.
metadata_state() {
    sudo -n docker compose exec -T postgres \
        psql -X -qAt -U postgres -d financial -v ON_ERROR_STOP=1 <<'SQL'
SELECT 'pipeline', id, xmin::text, status FROM metadata.pipeline_runs
UNION ALL
SELECT 'dataset', id, xmin::text, status FROM metadata.dataset_runs
UNION ALL
SELECT 'step', id, xmin::text, status FROM metadata.pipeline_steps
ORDER BY 1, 2;
SQL
}

pair=$(mktemp -d "$root/pairs/pair-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")
touch "$pair/INCOMPLETE"
trap 'printf "BACKUP_PAIR_FAILED %s\n" "$pair" >&2' EXIT
printf 'Creating backup pair in %s\n' "$pair"

metadata_state > "$pair/before.txt"
if [[ ! -s "$pair/before.txt" ]] || grep -q '^step|.*|running$' "$pair/before.txt"; then
    echo "No metadata returned or a pipeline step is running. Retry later." >&2
    exit 1
fi

# A successful child must produce exactly one completion marker.
backup_path() {
    local marker=$1 log=$2
    awk -v marker="$marker " '
        index($0, marker) {
            path = substr($0, index($0, marker) + length(marker))
            count++
        }
        END {
            if (count != 1 || !length(path)) exit 1
            print path
        }
    ' "$log"
}

./backup-postgres.sh > "$pair/postgres.log"
pg=$(backup_path POSTGRES_BACKUP_COMPLETED "$pair/postgres.log")
[[ "$pg" == "$root"/postgres/financial-* ]]
[[ -s "$pg/financial.dump" && ! -e "$pg/INCOMPLETE" ]]

./backup-minio.sh > "$pair/minio.log"
mo=$(backup_path MINIO_BACKUP_COMPLETED "$pair/minio.log")
[[ "$mo" == "$root"/minio/raw-* ]]
[[ -d "$mo/raw" && ! -e "$mo/INCOMPLETE" ]]

metadata_state > "$pair/after.txt"
if ! cmp -s "$pair/before.txt" "$pair/after.txt"; then
    echo "Pipeline metadata changed during backup. Retry during a quiet period." >&2
    exit 1
fi

for directory in "$pg" "$mo"; do
    (
        cd "$directory"
        test -s SHA256SUMS
        sha256sum --quiet -c SHA256SUMS
    )
done

# Store relative paths so the same layout works on the backup host.
printf '%s\n' "${pg#"$root"/}" "${mo#"$root"/}" > "$pair/members.txt"
rm "$pair/INCOMPLETE"
trap - EXIT
printf 'BACKUP_PAIR_COMPLETED %s\n' "$pair"
cat "$pair/members.txt"
