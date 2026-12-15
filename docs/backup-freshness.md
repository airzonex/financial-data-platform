# Storage backup freshness

The [Airflow monitor](../airflow/dags/storage_backup_monitor_dag.py) checks
whether a verified PostgreSQL and MinIO backup pair is less than 48 hours
old. It runs independently of the financial ETL DAG. The separate
[systemd failure alert](storage-backup-alerts.md) covers a backup job that
fails on the storage VM. Airflow can also report a missed backup or an
unreachable storage VM while the monitoring infrastructure is healthy.

## Schedule and alerts

The DAG `storage_backup_monitor` runs at minute 30 of each hour in
Europe/Samara. It permits one active run and disables catchup. Its single
task, `check_backup_freshness`, calls the storage checker through SSH.
It requests no PTY and pushes no XCom. Inspect the task log for the result.

The connection timeout is 10 seconds, the SSH command timeout is 60 seconds
and the Airflow execution timeout is two minutes per attempt. A nonzero
exit or SSH failure can trigger two retries, five minutes apart. The task
uses `notify_task_failure` from `fdp_alerts.py` for terminal failures.
A later hourly run can alert again if the condition persists.

A pair can cross the threshold just after a check. Allow up to another
hour for the next scheduled check, plus retries, execution and scheduling
delays. A manual backup can keep the inventory fresh even when the daily
timer is disabled. Airflow downtime or a paused monitor can suppress
alerts. Check timer and scheduler health separately.

## Investigate a notification

Open the linked task log through the Airflow UI. For a localhost link,
start the tunnel on the workstation and leave it open.

```bash
ssh -N -L 18081:127.0.0.1:8080 fdp-airflow
```

If SSH failed before the checker started, inspect connectivity, the
pinned host key and the scheduler's key mount. A failed connection leaves
backup age unknown. If the checker ran, use the result table below.

On `fdp-storage`, run as the backup owner. Keep
[backup_freshness.py](../deploy/storage/backup_freshness.py) beside the
deployed `retention.py`. Both use Python 3.12 and the standard library.

```bash
python3 -B ~/fdp/deploy/storage/backup_freshness.py
echo "Exit code: $?"
systemctl list-timers --all fdp-storage-backup.timer
sudo journalctl -u fdp-storage-backup.service -n 40 --no-pager
```

The check uses the UTC start timestamp in the newest completed active pair
name. The timestamp is a conservative estimate of snapshot age. Copying a
directory, updating its mtime or starting a failed backup cannot refresh it.
A completed manual backup counts. Two daily intervals (48 hours) is the
initial alert threshold. Exactly 48 hours is stale.

| Exit | Output | Operator response |
|---|---|---|
| 0 | BACKUP_FRESH | Check any nonzero incomplete count separately. |
| 1 | BACKUP_STALE or BACKUP_MISSING | Check the timer, last service logs and last successful pair. |
| 2 | BACKUP_CHECK_FAILED | Run the retention report locally. Check permissions, clock, manifests and pending purges. Invalid CLI arguments also return 2. |
| 75 | BACKUP_BUSY | Retry later. Investigate prolonged lock contention. |

The checker shares the [retention](backup-retention.md) lock and validates
checksums for all completed active and quarantined pairs. An invalid older
pair can prevent a freshness verdict. Only completed active pairs count
toward freshness. A missing root or lock indicates a check failure.

The shared lock can delay a scheduled backup by causing a lock conflict.
Measure runtime and schedule checks away from backup and maintenance windows.
Review the full scan cost as the inventory grows. See the
[scheduled backup runbook](scheduled-storage-backups.md) for recovery.

## Restore the monitoring connection

Keep the dedicated private key on `fdp-airflow` under
`~/fdp/config/ssh/storage_monitor` with mode 0600. The scheduler reads it
through the existing read-only mount. Keep the directory at mode 0700.
The matching public key belongs in the storage operator's
`~/.ssh/authorized_keys`. The lab uses this single-line entry with a
placeholder for the public key.

```text
from="192.168.122.7",restrict,command="/usr/bin/python3 -B /home/airat/fdp/deploy/storage/backup_freshness.py" ssh-ed25519 PUBLIC_KEY_DATA fdp-airflow-storage-monitor
```

Confirm the actual source address after a VM rebuild. Check that the same
public key has no unrestricted entry. Verify the storage host key through
a trusted administrative connection before updating the OpenSSH
`storage_known_hosts` file or the Airflow host key pin.

On `fdp-airflow`, use the dedicated identity to check the restriction.

```bash
ssh -T -i ~/fdp/config/ssh/storage_monitor \
  -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=yes \
  -o UserKnownHostsFile="$HOME/fdp/config/ssh/storage_known_hosts" \
  airat@192.168.122.214 whoami
```

Expect a checker result. If the command prints a username, stop and
inspect the key restrictions before enabling the DAG.

Configure `fdp_storage_monitor_ssh` as an SSH connection to
`airat@192.168.122.214` on port 22. Leave the password empty and replace
the host key placeholder with the verified storage server's public key.

```json
{
  "key_file": "/opt/airflow/ssh/storage_monitor",
  "look_for_keys": false,
  "no_host_key_check": false,
  "allow_host_key_change": false,
  "conn_timeout": 10,
  "host_key": "ssh-ed25519 STORAGE_HOST_PUBLIC_KEY_DATA"
}
```

Deploy the DAG and its existing helper `fdp_alerts.py` to
`~/fdp/deploy/airflow/dags/` on the Airflow VM. Check the Telegram
connection `fdp_telegram`, unpause the monitor and inspect a scheduled
run. Refresh the Airflow and storage configuration backups after
changing access credentials. Protect copies containing the SSH private key.

## Validation record

On 2026-12-15, the restricted key returned the checker output for both
`check-backup-freshness` and `whoami`. The Airflow task reported
`BACKUP_FRESH` for a pair aged 8,779 seconds with zero incomplete pairs.
An automatic scheduled run also succeeded.

A separate manual DAG, `storage_backup_monitor_drill`, used synthetic
Python failures and 15-second retry delays. The first task recovered on
attempt 2. The second exhausted three attempts. Telegram delivered the
failure alert for `exhaust_retries` with a link to attempt 3. The final
failed DAG state was intentional.

This drill exercised retries and the shared Telegram callback. It did
not simulate a storage outage or a stale inventory over SSH. The
[checker tests](../tests/unit/test_backup_freshness.py) cover stale,
missing, incomplete and corrupted inventories. The
[DAG tests](../tests/airflow/test_storage_backup_monitor.py) cover wiring.
