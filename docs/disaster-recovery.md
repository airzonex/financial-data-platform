# Disaster recovery

Use this guide when a VM, database or bucket is lost or damaged. For a single
interrupted task with healthy storage, use [interrupted task recovery](production-lab.md#recovering-an-interrupted-task).
For an overdue backup, start with [backup freshness](backup-freshness.md).

## 1. Contain the incident

Pause `financial_data_ssh` and prevent new manual runs. Check for active SSH
tasks, ETL containers and dbt queries. Pausing a DAG leaves running work in
progress. Keep the original hosts isolated from replacement services so that
only one deployment can write data.

Suspend the storage backup timer and any retention actions during restoration.
Check for an active backup before proceeding. Preserve the affected data,
logs and backup inventory. Use fresh volumes or isolated recovery targets.

## 2. Choose a recovery point

| Affected component | What to recover |
|---|---|
| Financial PostgreSQL or MinIO | A verified PostgreSQL and MinIO pair. Restore into isolation and reconcile both sides before replacing any healthy component. |
| ETL VM | Runner, environment, CA bundle, SSH access and the intended image. Leave healthy storage in place. |
| Airflow VM | Metadata dump, matching Fernet key, DAGs, SSH configuration and compatible Airflow image. Keep the scheduler stopped while reviewing restored state. |
| Entire deployment | Recover storage first, then ETL, then Airflow. |

For storage, choose the latest known-good pair from before the incident.
Follow [pair selection](scheduled-storage-backups.md#select-a-recovery-pair).
Preserve the pair directory and both paths in `members.txt`. Reject incomplete
copies and verify both checksum manifests after transfer. If a check fails,
preserve the evidence and evaluate an earlier pair.

The two copies are made sequentially. Metadata checks detect changes tracked
by the pipeline, but direct writes can escape those checks. Record the pair ID,
the last successful pipeline run and both dataset watermarks. Identify any
later work that might need replay.

## 3. Restore only affected components

1. **Storage.** Restore the [configuration and access rules](configuration-backup-and-restore.md).
   Provision the required roles and an empty database. Avoid creating application
   tables with the bootstrap script before loading the full [PostgreSQL dump](postgres-backup-and-restore.md).
   Restore [MinIO objects](minio-backup-and-restore.md) and recreate application access.
   Use the [combined drill](combined-recovery-drill.md) to check both stores together.
2. **ETL.** Restore the [runner and credentials](configuration-backup-and-restore.md#etl).
   Verify the image tag and storage endpoints before running `check-connections`.
   Confirm the expected database, application user and raw bucket.
3. **Airflow.** Follow [Airflow recovery](airflow-backup-and-restore.md).
   Verify connection decryption, SSH host fingerprints and the restricted
   monitoring key. Compare restored DAG runs and queued retries with financial
   metadata before starting the scheduler. The Airflow dump and storage pair
   may represent different times.
4. **Monitoring.** Rebuild [storage monitoring and alerts](configuration-backup-and-restore.md#restore-storage-monitoring-and-alerts)
   where needed. Keep schedules disabled until their targets are verified.

## 4. Decide whether to resume

Before enabling ingestion, confirm all applicable checks.

- [ ] The database and bucket point to the intended recovery environment.
- [ ] Table ownership, sequences, staging counts and mart date range are consistent with the chosen recovery point.
- [ ] Restored raw objects match the backup manifest and the expected dataset runs can read their objects.
- [ ] dbt tests pass using the restored successful pipeline ID in `--vars`. The ID from an earlier drill is specific to that backup.
- [ ] No prior worker or pending Airflow retry can duplicate the next run. Review any gap between upstream data availability and the restored watermarks.
- [ ] A new paired backup succeeds. Check the [timer](scheduled-storage-backups.md), [failure alerts](storage-backup-alerts.md) and [freshness monitor](backup-freshness.md) separately.

If a check fails, keep ingestion paused and investigate the mismatch. Preserve
the original recovery point. Once checks pass, supervise the first run and
verify its requested dates, row counts, watermarks and mart output before
allowing unattended operation.

## Evidence and limits

The December 11, 2026 combined drill restored PostgreSQL and MinIO in isolation.
The ETL check found 52 objects across 20 dataset runs. Four dbt tests passed.
The restored mart contained 4,719 rows. These figures describe that drill only.

On December 15, the three configuration archives matched their source files
and all four transferred payloads passed checksum verification. A complete
rebuild on clean VMs remains untested.

The daily backup schedule and 48-hour freshness threshold provide operational
checks. Actual data loss depends on the last usable recovery point. Recovery
time has yet to be measured for a full rebuild. Archive encryption and storage
on a separate physical device remain deferred. Loss of the laptop can affect
the VMs and every local backup copy.
