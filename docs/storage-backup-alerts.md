# Storage backup failure alerts

The [scheduled PostgreSQL and MinIO backup](scheduled-storage-backups.md)
runs on `fdp-storage`. If the service enters a failed state, systemd starts
`fdp-storage-alert@failure.service` to send a Telegram message independently
of Airflow. The message includes the host, Samara time, unit name, service
result and a journal command.

## Respond to an alert

Run on `fdp-storage` as the backup operator.

```bash
sudo journalctl -u fdp-storage-backup.service \
  -u fdp-storage-alert@failure.service --since "3 hours ago" --no-pager
systemctl show fdp-storage-backup.service \
  -p Result -p ExecMainStatus -p NRestarts -p ActiveState
systemctl list-timers --all fdp-storage-backup.timer
df -h "$HOME/fdp/backups"
python3 "$HOME/fdp/deploy/storage/retention.py"
```

1. Find the first failing command in the journal. If the lock is busy,
   identify the competing operation and wait for it to finish. Leave the
   lock file in place. Check Docker service status, storage capacity and
   any incomplete pairs before retrying.
2. Check the last completed pair. The retention report verifies inventory
   integrity. A valid older pair can still be too old for recovery needs.
3. After resolving the cause, clear the start limit and run one backup
   during a quiet period. This creates a new pair.

```bash
sudo systemctl reset-failed fdp-storage-backup.service
sudo systemctl start fdp-storage-backup.service
sudo journalctl -u fdp-storage-backup.service -n 40 --no-pager
python3 "$HOME/fdp/deploy/storage/retention.py"
```

Confirm a new `BACKUP_PAIR_COMPLETED` entry, both member paths and a matching
valid pair in the report. Investigate any `REVIEW` or `PLAN_ABORTED` result
using [backup retention](backup-retention.md).

## Retry behavior and limits

The [backup service](../deploy/storage/systemd/fdp-storage-backup.service)
uses `Restart=on-failure`, a five-minute delay and a limit of three starts
in a two-hour window. Manual starts also consume this allowance. The
[drop-in](../deploy/storage/systemd/fdp-storage-backup.service.d/alerts.conf)
sets `RestartMode=direct` so automatic retries skip the intermediate
failed state. It registers the failure handler through `OnFailure=`.

With an unused allowance and immediate failures, three executions occur
at approximately 0, 5 and 10 minutes. At about 15 minutes systemd rejects
the next start and triggers the handler. Execution time and previous starts
affect this timeline. Check the journal for `Start request repeated too quickly`.
The reported service result can still be `exit-code`.

The handler makes one API request per invocation. It has no automatic retry
or alternate delivery channel. A stopped VM, disabled timer, missing backup,
or failed Telegram request can go unnoticed. Monitor backup age independently.

## Install on a new or rebuilt storage VM

The lab uses Ubuntu 24.04, systemd 255, Python 3.12 with timezone data
and outbound HTTPS to api.telegram.org. Start a conversation with the bot
and have its token and numeric chat ID available from a secure source.

From the repository root on the workstation, copy the deployment files.

```bash
scp deploy/storage/backup_alert.py deploy/storage/configure-telegram.sh \
  deploy/storage/systemd/fdp-storage-alert@.service \
  deploy/storage/systemd/fdp-storage-backup.service.d/alerts.conf \
  fdp-storage:/home/airat/fdp/deploy/storage/
ssh fdp-storage
```

On the VM, review the [setup script](../deploy/storage/configure-telegram.sh)
and run it interactively on first installation. It refuses to overwrite an
existing credential. Skip setup when updating the notifier with valid credentials.

```bash
cd "$HOME/fdp/deploy/storage"
sudo bash configure-telegram.sh
sudo stat -c '%A %U:%G %n' /etc/fdp /etc/fdp/telegram
```

Expect root ownership, directory mode `0700` and file mode `0600`.
The file stores the token and chat ID on separate lines in plaintext.
Keep it out of Git and logs. The storage configuration archive excludes
`/etc/fdp/telegram`. Recreate it from a secure source during recovery.
If the same bot is used by Airflow, coordinate token rotation with the
Airflow connection owner.

Install the [notifier](../deploy/storage/backup_alert.py) and the
[systemd template](../deploy/storage/systemd/fdp-storage-alert@.service).

```bash
sudo install -d -m 0755 /usr/local/lib/fdp
sudo install -o root -g root -m 0644 backup_alert.py /usr/local/lib/fdp/
sudo install -o root -g root -m 0644 fdp-storage-alert@.service /etc/systemd/system/
sudo systemd-analyze verify /etc/systemd/system/fdp-storage-alert@.service
sudo systemctl daemon-reload
```

### Test delivery before enabling the handler

The following command sends one labeled test message to the configured chat.

```bash
sudo systemctl start fdp-storage-alert@test.service
sudo journalctl -u fdp-storage-alert@test.service -n 10 --no-pager
```

Confirm `TELEGRAM_ALERT_SENT mode=test` and check the destination chat.
A successful oneshot service can show `inactive (dead)` afterward.
The template runs as a dynamic user and reads the systemd credential copy
through `CREDENTIALS_DIRECTORY`. Neither instance needs to be enabled.

### Connect the backup service

```bash
sudo install -d -m 0755 /etc/systemd/system/fdp-storage-backup.service.d
sudo install -o root -g root -m 0644 alerts.conf \
  /etc/systemd/system/fdp-storage-backup.service.d/alerts.conf
sudo systemd-analyze verify /etc/systemd/system/fdp-storage-backup.service \
  /etc/systemd/system/fdp-storage-alert@.service
sudo systemctl daemon-reload
systemctl show fdp-storage-backup.service -p OnFailure -p RestartMode \
  -p Restart -p RestartUSec -p StartLimitIntervalUSec -p StartLimitBurst
systemctl list-timers fdp-storage-backup.timer
```

Confirm `OnFailure=fdp-storage-alert@failure.service`, `RestartMode=direct`
and the original retry settings. The daily timer remains scheduled for
03:00 Europe/Samara. No timer restart is needed.

## Troubleshooting and rollback

- **Python reports permission denied.** Run
  `sudo namei -l /usr/local/lib/fdp/backup_alert.py`. Check that the dynamic
  user can traverse each parent directory and read the script. Use `0755`
  for the application directory and `0644` for the script. Keep the
  credential permissions unchanged.
- **TELEGRAM_ALERT_FAILED.** Check the credential location and format,
  bot access to the chat, DNS, CA certificates and outbound HTTPS. The
  notifier suppresses exception details because the URL contains the token.
  Avoid logging the request URL or printing the credential.
- **No message.** Check the failure instance journal and the effective
  `OnFailure` property. A successful retry should produce no notification.
  Use the test instance to check Telegram separately.

To disable this integration, move only its drop-in out of the active
configuration and reload systemd. The following leaves a disabled copy.

```bash
sudo mv -n /etc/systemd/system/fdp-storage-backup.service.d/alerts.conf \
  /etc/systemd/system/fdp-storage-backup.service.d/alerts.conf.disabled
sudo systemctl daemon-reload
systemctl show fdp-storage-backup.service -p OnFailure -p RestartMode
systemctl list-timers fdp-storage-backup.timer
```

If a disabled copy already exists, inspect both files before proceeding.
Removing the drop-in also restores the original restart mode.

## Validation record

On 2026-12-15 the lab used an isolated service with three-second retries,
three allowed starts in 60 seconds and the test notification instance.
Times below are UTC.

| Scenario | Observed result |
|---|---|
| Temporary failure | The first attempt failed at 11:51:45. The retry succeeded at 11:51:48. The test notifier had no journal entries during the drill. |
| Persistent failure | Attempts at 11:55:19, 11:55:22 and 11:55:25 failed. The next start was rejected at 11:55:28. One test API request succeeded at 11:55:29. |
| Real backup with the drop-in installed | The manual run completed from 12:02:30 to 12:02:34 with zero retries. The inventory contained five valid pairs and no review items. The failure notifier had no entries during the check. |

The drill exercised retry exhaustion through the test instance. The real
backup service was kept healthy. The failure message format was unit-tested
with mocked network access. Live failure-mode delivery remains unverified.
