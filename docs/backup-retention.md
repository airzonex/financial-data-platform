# Backup retention and reversible quarantine

Use this runbook on `fdp-storage` to review coordinated PostgreSQL and MinIO
backups, remove an expired pair from the active inventory, or return it to
that inventory. **Quarantine preserves both backups and frees no disk space.**
The daily timer creates backups. Retention runs manually.

## Review the inventory

Run as `airat` with Python 3.12 on Linux. The
[retention script](../deploy/storage/retention.py) uses the standard library.
The following commands assume the [paired backup job](scheduled-storage-backups.md)
has already created the inventory and lock file.

```bash
RETENTION="$HOME/fdp/deploy/storage/retention.py"
ROOT="$HOME/fdp/backups"
python3 "$RETENTION" --root "$ROOT"
```

The default root is `~/fdp/backups`. For a drill, set `ROOT` to the isolated
drill directory before running any commands. Keep the same root throughout.
Running without an action prints a read-only report.

| Report entry | Meaning |
|---|---|
| `KEEP … reason=within_retention` | The pair is at most 14 days old. |
| `KEEP … reason=minimum_count` | Fewer than seven valid active pairs are strictly newer. |
| `WOULD_EXPIRE` | The pair is older than 14 days and has at least seven strictly newer valid active pairs. It is eligible for manual quarantine. |
| `REVIEW … reason=incomplete` | An active pair has an INCOMPLETE marker. Investigate before moving any pair. |
| `QUARANTINED` | The pair is already outside the active inventory. Both members are still verified. |

Age uses the UTC timestamp in the pair name. Exactly 14 days is still
protected. Ties at the seventh newest timestamp are preserved. Multiple
backups from one day count separately. The minimum protects older recovery
points after a long VM shutdown.

For example, the drill initially produced this summary.

```text
SUMMARY valid=8 keep=7 would_expire=1 review=0
```

Here, `valid` counts completed active pairs. Quarantined pairs appear on
separate lines and are excluded from the summary. Incomplete active pairs
count only toward `review`.

## Quarantine one pair

Choose a name from a current `WOULD_EXPIRE` line. Enter only the directory
name, without a path. Confirm that no restore or transfer depends on it.
The script rechecks eligibility under an exclusive lock.

```bash
read -r -p "Pair to quarantine: " PAIR
python3 "$RETENTION" --root "${ROOT:?}" --quarantine "${PAIR:?}"
```

Expect `QUARANTINED` followed by the pair name. Verify the resulting state.

```bash
test ! -e "$ROOT/pairs/$PAIR" &&
  test -d "$ROOT/quarantine/$PAIR" &&
  cat "$ROOT/quarantine/$PAIR/members.txt"
python3 "$RETENTION" --root "${ROOT:?}"
```

Only the pair metadata directory moves. Its manifest still lists the
PostgreSQL and MinIO paths relative to the backup root, in that order.

| Path under the root | Purpose |
|---|---|
| `pairs/.lock` | Shared coordination file for backup and retention |
| `pairs/pair-…/` | Active manifest, metadata snapshots and logs |
| `quarantine/pair-…/` | Quarantined manifest, metadata snapshots and logs |
| `postgres/financial-…/` | PostgreSQL dump and checksums |
| `minio/raw-…/` | Raw object tree and checksums |

Keep both member directories while the pair is quarantined. Standalone
backups, configuration archives and Airflow backups are outside this policy.

## Check the seven-day grace period

Each new quarantine records a UTC timestamp in
`quarantine/<pair>/quarantined_at.txt` after the directory move. Run the
read-only report again to see the GRACE line below each QUARANTINED line.

| State | Meaning |
|---|---|
| `ACTIVE` | Fewer than 168 hours have passed since quarantine. |
| `ELAPSED` | At least 168 hours have passed. The pair is still restorable. |
| `REVIEW` | The timestamp is missing or invalid. No deadline is inferred. |

The summary's review count covers incomplete active pairs only. Inspect
GRACE lines separately. The grace period is informational. Expiry never
deletes a pair or either backup.

Older quarantines and interruptions between the move and timestamp write
can leave a pair without a timestamp. Check its location and report first.
After investigation, restore it and quarantine it again if still eligible
to start a fresh grace period. Never backdate a missing timestamp.

Restoring a pair removes its regular timestamp file after the move.
If interrupted during cleanup, the active directory can retain stale
metadata. The next quarantine refuses to reuse it. Check the directory
location and inspect the reserved file before clearing a stale marker.
Investigate any symbolic link or unexpected file type separately.

## Preview purge eligibility

Run `python3 ~/fdp/deploy/storage/retention.py` on the storage VM.
The preview runs under the shared backup lock. It never removes files.

- `WOULD_EXPIRE` identifies an active pair eligible for reversible quarantine.
- `WOULD_PURGE` identifies a quarantined pair whose valid grace period
  has elapsed with at least seven strictly newer, valid active pairs still
  available. Equal timestamps and other quarantined pairs do not count.
- `PURGE_BLOCKED` gives the first blocking reason. A missing or invalid
  timestamp blocks that pair. An incomplete active inventory blocks all
  candidates. A checksum failure aborts the scan.
- `PURGE_SUMMARY` appears only when quarantine contains pairs. The final
  `SUMMARY` still describes the active inventory.

For example, if one of seven newer pairs becomes unavailable after quarantine,
the report can show both `GRACE ... ELAPSED` and
`PURGE_BLOCKED ... reason=insufficient_newer_pairs newer_active=6`.
The pair remains restorable. The preview does not verify off-host copies
or authorize manual deletion.

## Return a pair to the active inventory

Choose a name from a `QUARANTINED` line in the report.

```bash
read -r -p "Pair to restore: " PAIR
python3 "$RETENTION" --root "${ROOT:?}" --restore-pair "${PAIR:?}"
python3 "$RETENTION" --root "${ROOT:?}"
```

Expect `RESTORED` followed by the pair name. Its original creation time is
unchanged, so it may immediately appear as `WOULD_EXPIRE` again. This action
restores inventory membership only. For database and object recovery, see
the [combined recovery drill](combined-recovery-drill.md).

## Validation and failure handling

The planner takes a shared lock while reading the inventory. Quarantine and
restoration take an exclusive lock through validation and the directory
rename. The [backup wrapper](../deploy/storage/backup-pair.sh) takes the same
exclusive lock. Direct file operations can bypass this coordination.

For completed active and quarantined pairs, the script compares the saved
metadata snapshots, validates both manifest paths, checks for shared members
and recomputes SHA-256 checksums. This reads all covered data on each run.
A matching checksum alone cannot establish that a database dump will restore.

| Symptom | Operator action |
|---|---|
| `BUSY` | Wait for the competing operation to finish and retry. Leave the lock file in place. |
| `REVIEW` | Inspect the incomplete pair, its logs and the backup service journal. Any incomplete active pair blocks both moves. Preserve the marker for investigation. |
| `PLAN_ABORTED` | Read the error, check the selected root, pair state, manifests and files. A corrupt quarantined member can also block the inventory. Investigate discrepancies before retrying. |
| Interrupted move | Rerun the report and inspect both locations before retrying. A repeated request for an already moved pair is rejected. |

A successful report or move exits with code 0. A busy lock or handled validation
failure returns 1. Invalid CLI arguments return 2. A report containing
`REVIEW` entries can still exit successfully.

Keep `pairs/` and `quarantine/` on the same filesystem. The script uses a single
directory rename with no copy fallback. After a process interruption, expect
the pair in exactly one location. If both or neither exist, stop and investigate.
The drill did not test power-loss durability.

## Permanently purge one quarantined pair

**Irreversible.** Only proceed after confirming the exact root, pair, both
member paths, and an independent recovery copy. The script does not check
off-host backups. Run on a trusted local Linux filesystem with no nested
mounts or concurrent writers outside the backup lock. Keep all components
on one filesystem. Never edit a grace timestamp to make a real pair eligible.

1. Run the default report and find the exact `WOULD_PURGE` entry.
2. Review the selected pair's `members.txt` and check for other consumers
   of either backup outside the paired inventory.
3. For an approved purge, use `python3 "$RETENTION" --root "${ROOT:?}" --purge "${PAIR:?}"`.
   Both arguments are required. No timer runs this command.
4. Expect `PURGED` and the selected name. Verify the retained metadata,
   `completed_at.txt` and `purge.json` in `purged/<pair>/`. Run the report again.

The command repeats the eligibility and integrity checks under the exclusive
lock. It records a single pending operation in `purge-pending.json` before
removing any member files. PostgreSQL permits the dump, checksum manifest
and optional contents.txt. MinIO permits the manifest and raw tree.
Unexpected entries can prevent execution even after a positive preview.

### Interrupted purge

Deletion spans multiple operations. A failure can leave one or both members
partially removed. Once the journal exists, treat the pair as unavailable.
The planner and moves stop while a purge is pending. Scheduled backups can
still run after the process releases its lock.

Inspect the journal, remaining members and quarantine or audit directory.
Do not remove the journal or restore the pair by hand. If the operation is
correct, resolve any underlying failure and run
`python3 "$RETENTION" --root "${ROOT:?}" --resume-purge "${PAIR:?}"`
with the same root and name. This continues deletion. It cannot undo it.

Resume rechecks newer backups and validates the remaining files against
the recorded names, identities and hashes. Missing files are expected.
If the inventory has changed, investigate before proceeding. When no journal
remains, check for the completed receipt before attempting any new operation.
Process interruption tests do not establish power-loss safety.

## Drill record

On 2026-12-15, an isolated drill on `fdp-storage` used eight synthetic pairs.
The planner protected seven recent pairs and identified one 30-day-old pair.

- A recent pair was rejected with exit code 1.
- The expired pair moved into quarantine. Both payloads passed independent
  SHA-256 checks and the active inventory contained seven valid pairs.
- A repeated quarantine request was rejected with exit code 1.
- Restoration reproduced the original report byte for byte.
- A separate dry run against the lab inventory still reported four valid
  active pairs, all retained.

The drill tested filesystem and inventory behavior using synthetic payloads.
That VM drill covered reversible operations only. The purge preview drill
also passed on synthetic backups. Scheduled deletion remains disabled.

### Manual purge and interruption recovery

On 2026-12-15, two additional drills were completed on
`fdp-storage` using isolated synthetic backup inventories.

The normal purge drill verified that an eligible quarantined
pair could be permanently removed while preserving seven
newer valid pairs and producing an audit receipt.

The interruption recovery drill deliberately terminated the
purge subprocess with SIGKILL after the PostgreSQL backup
had been removed and before MinIO deletion began.

The drill verified that:

- The persistent deletion journal survived process termination.
- The MinIO backup remained intact.
- A recovery request for a different pair was rejected.
- The interrupted purge completed through `--resume-purge`.
- The final audit receipt matched the original journal.
- All seven protected backup pairs remained unchanged.

Both drills passed. A separate read-only inventory check
confirmed four valid backup pairs on the storage VM.

The drills covered process interruption. Power-loss recovery
and filesystem failure remain untested.

Permanent deletion requires explicit operator action.
Automatic purging remains disabled.
