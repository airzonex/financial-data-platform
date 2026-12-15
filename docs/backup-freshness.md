# Storage backup freshness

Run on fdp-storage as the backup owner. Keep backup_freshness.py beside
the deployed retention.py. Both scripts use Python 3.12 and the standard library.

```bash
python3 -B ~/fdp/deploy/storage/backup_freshness.py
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
Review the full scan cost as the inventory grows. No jobs or notifications
are configured by this command. An external scheduler must check the exit
status and handle an unreachable host separately. Monitor the timer directly
if immediate detection of a disabled timer is required.
