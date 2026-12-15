# Scheduled PostgreSQL and MinIO backups

On `fdp-storage`, the systemd timer starts a paired backup every day at 03:00 Europe/Samara (23:00 UTC on the preceding day), with one minute of scheduling accuracy. If the VM misses one or more scheduled runs, the persistent timer requests one catch-up run when activated again.

## Install or update

Deploy the three scripts and the two unit files from the repository root. The storage Compose deployment and its credentials must already be in place. The `airat` account needs noninteractive access to the Docker commands used by the scripts. Deploy while no backup is running.

```bash
ssh fdp-storage 'mkdir -p ~/fdp/deploy/storage/systemd'
scp deploy/storage/backup-{postgres,minio,pair}.sh fdp-storage:fdp/deploy/storage/
scp deploy/storage/systemd/fdp-storage-backup.{service,timer} fdp-storage:fdp/deploy/storage/systemd/
```

On `fdp-storage`, run the following as `airat` in Bash.

```bash
cd ~/fdp/deploy/storage
chmod 0755 backup-{postgres,minio,pair}.sh
sudo systemd-analyze verify systemd/fdp-storage-backup.{service,timer}
sudo install -o root -g root -m 0644 systemd/fdp-storage-backup.{service,timer} /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now fdp-storage-backup.timer
systemctl list-timers --all fdp-storage-backup.timer
```

Enable only the timer. The service runs once per activation and normally  returns to `inactive (dead)` on success.

## Verify a scheduled run

Run these commands on the storage VM. Compare the timer's LAST timestamp with the service start time and completion message for that run.

```bash
systemctl list-timers --all fdp-storage-backup.timer
sudo journalctl -u fdp-storage-backup.service --since '24 hours ago' --utc --no-pager
systemctl show fdp-storage-backup.service -p Result -p ExecMainStatus
```

A dash under LAST means no trigger is recorded. A manual service start can produce a successful backup even when LAST is empty. Look for `BACKUP_PAIR_COMPLETED`, `Result=success` and `ExecMainStatus=0` for the relevant execution. For a missed-run drill, check for one catch-up run after the VM starts following a missed 03:00 schedule.

## Select a recovery pair

Use the directory printed after `BACKUP_PAIR_COMPLETED`. All paths in `members.txt` are relative to `~/fdp/backups/`. Copy the pair directory and both listed member directories together, preserving that layout. Exclude pairs marked `INCOMPLETE`. Check both members' SHA-256 manifests again after copying. Retain the members for as long as the pair is needed.

The wrapper takes a local advisory lock, rejects outstanding running steps, dumps PostgreSQL, mirrors MinIO and compares pipeline, dataset and step row versions before and after the copies. It checks both members' checksums before marking the pair complete. This detects changes tracked by the ETL metadata protocol. The copies are taken at different times, so avoid direct writes or object cleanup during the backup. A restore drill is still needed to verify that the database references resolve to the restored objects.

See the [combined recovery drill](combined-recovery-drill.md).

## Troubleshoot failures

The service waits five minutes after a failure before retrying. The start limit allows three starts in a two-hour window, including manual starts. Each attempt has a 30-minute start timeout. Once rate-limited, the service needs another trigger after the window expires or an operator reset.

The backup service sends a Telegram notification when it enters the failed state after exhausting automatic retries. See [Storage backup failure alerts](storage-backup-alerts.md) for configuration, troubleshooting and recovery procedures.

Check the journal first. A lock conflict exits before creating a pair directory. For a running step, verify the worker state before considering recovery. For a changed metadata snapshot, retry during a quiet period. Inspect the pair's postgres.log and minio.log when present.

After resolving the cause, use the following commands for an immediate manual retry if the service has hit its start limit.

```bash
sudo systemctl reset-failed fdp-storage-backup.service
sudo systemctl start fdp-storage-backup.service
sudo journalctl -u fdp-storage-backup.service -n 30 --no-pager
```

## Validation record

On 2026-12-14 UTC a manual service start completed at 11:29:28. A deliberate lock conflict failed at 11:36:18. After lock release, systemd retried at 11:41:19 and the pair completed at 11:41:23. The timer was enabled at 11:44:44 with its first trigger due at 23:00 UTC.

### Persistent timer validation

On 2026-12-15, the storage VM started after the scheduled 03:00 Europe/Samara backup window had been missed.

The persistent systemd timer triggered a catch-up execution automatically after startup.

| Event | Time (UTC) |
|---|---|
| VM startup | 06:06:44 |
| Timer trigger | 06:07:58 |
| Backup service start | 06:09:11 |
| Backup completion | 06:10:08 |

The coordinated PostgreSQL and MinIO backup completed successfully without retries or manual intervention.

The retention planner subsequently validated all four backup pairs, including the newly created pair.

This drill confirmed missed-run recovery using `Persistent=true`.