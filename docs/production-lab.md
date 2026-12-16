# Production lab

This guide describes the existing three-VM deployment and its operating procedures. It is not yet a complete clean-machine provisioning guide.

## Topology

| VM | Lab address | Responsibilities |
|---|---|---|
| `fdp-airflow` | `192.168.122.7` | Airflow API, scheduler, DAG processor, and Airflow metadata PostgreSQL |
| `fdp-etl` | `192.168.122.241` | Versioned ETL containers executing Python jobs and dbt |
| `fdp-storage` | `192.168.122.214` | Application PostgreSQL database and MinIO |

These addresses belong to the local libvirt network. Adapt them when deploying elsewhere.

All three VMs run on one physical laptop. The lab demonstrates service separation and operational workflows, but does not provide high availability.

## Execution model

The `financial_data_ssh` DAG connects to the ETL VM through the `fdp_etl_ssh` Airflow connection.

Each SSH task invokes:

```text
/home/airat/fdp/bin/run-etl.sh IMAGE_TAG CLI_COMMAND [ARGUMENTS...]
```

The runner starts `financial-etl:IMAGE_TAG` with:

- Runtime configuration from `/home/airat/fdp/config/etl.env`.
- A read-only CA bundle mounted at `/app/certs/ca-bundle.pem`.
- `SSL_CERT_FILE` pointing to that bundle.
- `--pull=never`, requiring the image to exist on the ETL VM.
- `--rm`, removing the container after execution.

The ETL image runs as UID/GID `10001`. Application credentials are supplied at runtime rather than baked into it.

Airflow uses LocalExecutor. Its scheduler executes the SSH operators; the ETL workloads themselves run on `fdp-etl`.

The runner requires noninteractive sudo access to Docker. Docker access is privileged host access; this lab does not implement a narrowly restricted remote execution service.

## Configuration and persistent data

| Component | Configuration or storage |
|---|---|
| Application PostgreSQL | Database `financial`, application role `fdp_app` |
| PostgreSQL data | Docker volume `fdp-storage-postgres-data` |
| MinIO data | Host directory `/srv/fdp/minio` |
| Storage Compose settings | `~/fdp/deploy/storage/.env` |
| Airflow Compose settings | `~/fdp/deploy/airflow/.env` |
| Airflow database | Separate PostgreSQL service; Compose volume key `airflow-postgres` |
| Airflow DAGs | `~/fdp/deploy/airflow/dags/` |
| Airflow logs | `~/fdp/deploy/airflow/logs/` |
| Airflow SSH material | `/home/airat/fdp/config/ssh/` |
| ETL runtime settings | `/home/airat/fdp/config/etl.env` |

The Airflow metadata database is separate from application pipeline metadata stored in the `metadata` schema of the `financial` database.

The storage PostgreSQL service mounts the repository's `postgres/init` directory through a relative path. Preserve the repository directory layout when copying deployment files.

Database initialization scripts apply when initializing an empty database volume. Updating those files does not migrate an existing database.

MinIO runs as UID/GID `65532`. Its host data directory must exist and be writable by that identity.

Do not commit real environment files, private SSH keys, or passwords. Persist Airflow's Fernet key and other configured secrets across restarts.

## Environment files and credential mapping

Repository examples contain placeholders, not deployment credentials.

| Repository example | Deployment destination |
|---|---|
| `deploy/storage/.env.example` | `fdp-storage:~/fdp/deploy/storage/.env` |
| `deploy/etl/.env.example` | `fdp-etl:/home/airat/fdp/config/etl.env` |
| `deploy/airflow/.env.example` | `fdp-airflow:~/fdp/deploy/airflow/.env` |

Restrict the deployed files to their owner:

```bash
chmod 600 .env
```

For the ETL configuration:

```bash
chmod 600 /home/airat/fdp/config/etl.env
```

### Storage and ETL credentials

ETL settings must match the application credentials initialized on storage:

| ETL setting | Storage value |
|---|---|
| `DBT_HOST` | `STORAGE_BIND_IP` |
| `DBT_PORT` | Published PostgreSQL port, currently `5432` |
| `DBT_DBNAME` | `financial` |
| `DBT_USER` | `fdp_app` |
| `DBT_PASSWORD` | `FDP_APP_PASSWORD` |
| `MINIO_ENDPOINT` | `STORAGE_BIND_IP:9000` |
| `MINIO_ACCESS_KEY` | `MINIO_APP_USER` |
| `MINIO_SECRET_KEY` | `MINIO_APP_PASSWORD` |
| `MINIO_SECURE` | `false` for the current private-network HTTP endpoint |

Do not generate separate passwords for the ETL side. PostgreSQL and MinIO administrator credentials are not used by ETL jobs.

The `DBT_*` variables configure database access for the ETL application and dbt. `DBT_PROJECT_DIR` and `DBT_PROFILES_DIR` are supplied by the ETL image.

The HTTPS CA bundle used for external sources is independent of `MINIO_SECURE`. The current MinIO connection uses HTTP on the lab network.

### Airflow secrets

Airflow uses its own database credentials, separate from `fdp_app`.

For initial setup only, generate three independent values by running this command once for each of `AIRFLOW_DB_PASSWORD`, `AIRFLOW_API_SECRET_KEY`, and `AIRFLOW_JWT_SECRET`:

```bash
openssl rand -hex 32
```

Generate the Fernet key using the installed Airflow image on `fdp-airflow`:

```bash
sudo -n docker run --rm \
  --entrypoint python \
  financial-airflow:3.3.1-ssh.1 \
  -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())'
```

Save each value in the corresponding `.env` field. Do not include generated secrets in Git, screenshots, or shared command output.

Set `AIRFLOW_UID` to the deployment user's UID:

```bash
id -u
```

Keep existing secrets when updating an established deployment. Changing `.env` does not automatically rotate an existing PostgreSQL role password. Replacing the Fernet key without a rotation procedure can make stored Airflow connection secrets unreadable.

### Image references

Storage image tags in `.env.example` are candidates for initial setup. Resolve and record tested image digests in the deployed storage `.env`.

The example files alone do not reproduce the exact images used by an existing lab. Airflow and ETL image builds also depend on their base images and installed Python dependencies.

## SSH and TLS

Airflow uses a dedicated SSH key for the ETL connection. Only the scheduler service mounts the SSH directory.

Host-key verification is enabled. Verify the ETL server's host key through a trusted channel before configuring the connection.

The ETL CA bundle combines the image's public CA certificates with the additional trusted CA needed for the observed MOEX certificate chain. Obtain and verify additional CA certificates through a trusted channel. TLS verification remains enabled.

Changing the image does not automatically regenerate the externally mounted CA bundle.

## Schedule and incremental loading

The DAG runs daily at 10:00 in `Europe/Samara`:

```python
schedule="0 10 * * *"
catchup=False
max_active_runs=1
```

The default ETL image tag is pinned in the DAG's `etl_image_tag` parameter. Manual runs may override it with another image already installed on the ETL server.

Source request dates come from application watermarks, not Airflow data interval boundaries. A later successful run can retrieve data accumulated during downtime, subject to source availability.

Valid no-new-data runs preserve previous watermarks. An initial empty run retains null watermarks and the initial requested start date.

The laptop and VMs must be running for execution. The browser SSH tunnel is not required for scheduling.

## Deploy an ETL image

Run on the development machine from a clean, committed revision:

```bash
git status --short
ETL_TAG=$(git rev-parse --short=12 HEAD)
```

```bash
docker build -f Dockerfile.etl -t "financial-etl:$ETL_TAG" .
```

```bash
(
  set -o pipefail
  docker image save "financial-etl:${ETL_TAG:?Set ETL_TAG first}" |
    ssh fdp-etl 'sudo -n docker image load'
)
```

Verify connectivity:

```bash
ssh fdp-etl \
  "/home/airat/fdp/bin/run-etl.sh \
  ${ETL_TAG:?Set ETL_TAG first} check-connections"
```

This checks PostgreSQL and MinIO connectivity. A complete pipeline run also verifies external-source access and transformations.

Loading an image does not change which version Airflow uses. For a release, update the SSH DAG's default `etl_image_tag` to the verified tag, test and commit that DAG change, then deploy the DAG. Alternatively, supply the tag explicitly for a manual verification run.

Keep previous images available for rollback and existing runs. Do not overwrite a released image tag with different image contents.

## Deploy the SSH DAG

Let active DAG runs finish, then pause the DAG and confirm that no runs remain active before replacing its deployed definition. Pausing is not a mechanism for gracefully draining an active run.

From the development machine:

```bash
scp airflow/dags/financial_data_ssh_dag.py \
  fdp-airflow:/home/airat/fdp/deploy/airflow/dags/financial_data_ssh_dag.py
```

Check for import errors, verify the default image tag, and unpause the DAG. Inspect the next scheduled run in the UI.

Schedule-only changes do not require rebuilding the ETL image.

## Access the Airflow UI

From the development machine:

```bash
ssh -N -o ExitOnForwardFailure=yes \
  -L 18081:127.0.0.1:8080 fdp-airflow
```

Open http://localhost:18081 and log in using the configured FAB account.

The production lab uses FAB authentication. The local Compose deployment has separate authentication instructions.

## Inspect services

On `fdp-airflow`:

```bash
cd ~/fdp/deploy/airflow
sudo docker compose ps
sudo docker compose logs --tail=100 airflow-scheduler airflow-dag-processor
```

On `fdp-storage`:

```bash
cd ~/fdp/deploy/storage
sudo docker compose ps
sudo docker compose logs --tail=100 postgres minio
```

Application log messages written to stderr can appear as WARNING entries in Airflow's SSH logs even when their original severity is INFO. Check the task outcome and actual message before interpreting them as failures.

## Operations and recovery

### Recovering an interrupted task

Use this procedure when a worker has stopped but its step remains `running` in `metadata.pipeline_steps`.

A long-running task is not necessarily interrupted. Do not recover a step based only on its age.

#### 1. Prevent overlapping execution

Pause the DAG and coordinate recovery with anyone who can trigger tasks manually.

Pausing does not terminate tasks or containers already running. Before changing metadata, ensure that the affected Airflow task has stopped and will not launch another attempt during recovery. Check running, queued and retrying task instances.

Do not clear the task or trigger a replacement DAG run yet.

#### 2. Identify the exact step and worker

Record the pipeline ID, step ID, attempt ID, step name and current status from PostgreSQL.

For example, substituting the affected pipeline ID:

```sql
SELECT p.id AS pipeline_run_id,
       p.status AS pipeline_status,
       s.id AS step_id,
       s.step_name,
       s.status,
       s.attempt_id,
       s.attempt_count,
       s.started_at,
       s.finished_at,
       s.error
FROM metadata.pipeline_runs AS p
JOIN metadata.pipeline_steps AS s
  ON s.pipeline_run_id = p.id
WHERE p.id = <pipeline_run_id>
ORDER BY s.id;
```

On `fdp-etl`, list workers:

```bash
sudo -n docker ps --no-trunc \
  --filter "label=fdp.application=financial-data"
```

Also inspect unfiltered `docker ps` for containers created before labels were added or started outside `run-etl.sh`.

Inspect the candidate container's command and logs:

```bash
sudo -n docker inspect CONTAINER_ID \
  --format '{{json .Config.Cmd}}'

sudo -n docker logs --tail 100 CONTAINER_ID
```

Match the dataset or pipeline arguments and the logged attempt ID to the database record. Labels alone do not identify an attempt.

Save relevant logs before stopping the worker: containers launched with `--rm` disappear after they exit.

#### 3. Stop and verify the original worker

If the identified worker is still running, stop that specific container:

```bash
sudo -n docker stop CONTAINER_ID
```

Confirm it has exited or was automatically removed, and check that no replacement worker has started.

For dbt, also verify that no related database work remains active. An available advisory lock alone does not prove that a dbt subprocess or its PostgreSQL queries have stopped. If ownership of remaining work is unclear, investigate before recovery; do not terminate unrelated sessions.

Read the step metadata again. If it has become `success`, do not recover it. If it is already `error`, ordinary retry may be sufficient.

#### 4. Recover the exact running attempt

On `fdp-etl`, use an installed image containing `recover-step`:

```bash
/home/airat/fdp/bin/run-etl.sh IMAGE_TAG recover-step \
  --step-id STEP_ID \
  --attempt-id ATTEMPT_UUID \
  --reason "Explain the interruption and how worker shutdown was verified" \
  --worker-stopped
```

Replace all uppercase placeholders with verified values.

`--worker-stopped` is an operator declaration. It does not inspect or stop processes.

Recovery changes the matching `running` attempt to `error`. It does not start another attempt or increment `attempt_count`.

If recovery is rejected, inspect the current state and error. Do not bypass attempt checks or advisory locks with a manual SQL update.

#### 5. Retry within the original pipeline

After recovery, clear only the affected task instance in the original Airflow DAG run and resume scheduling. Include downstream failed or upstream-failed tasks only where required.

Preserve the original pipeline and dataset IDs. Do not create a new DAG run as a substitute for retrying the interrupted step.

Alternatively, rerun the original ETL command manually with the same IDs while Airflow execution remains controlled. Choose one retry path to avoid competing launches.

Verify that:

- The step ID is unchanged.
- The replacement attempt has a new attempt ID.
- `attempt_count` increases by one.
- The step completes successfully.
- Downstream processing and pipeline finalization complete.

For dbt recovery, finish the original pipeline before allowing another pipeline to build the shared models.

#### Recovery limitations

The current step record retains only the latest attempt. A retry clears the previous error; preserve incident evidence separately.

The completed container-interruption drill verifies recovery immediately after claiming a step. It does not establish recovery behavior for every possible interruption during external requests, staging writes or dbt execution.

### Interrupted-attempt recovery drill

A controlled recovery drill was completed on 2026-12-09 using ETL image `financial-etl:d4836be4941d`.

The worker created a step claim and then waited without calling external APIs, writing staging data or running dbt. Its container was terminated with SIGKILL after the claim had committed.

Observed results:

- The container exited with code 137.
- The step remained `running` in PostgreSQL.
- `recover-step`, supplied with the exact attempt ID, a reason and `--worker-stopped`, changed the step to `error`.
- Retrying reused the step ID, generated a new attempt ID and increased `attempt_count` from 1 to 2.
- The replacement attempt completed successfully.

The synthetic pipeline was closed with status `error` and an explanatory message because the metadata schema has no `cancelled` status. Its step metadata was retained.

This verifies recovery after interruption immediately following a claim. It does not verify interruption during ingestion, staging writes or dbt execution.

The `--worker-stopped` flag is an operator confirmation, not an automatic process check. Recovery requires confirming that the original worker and any remaining dbt work have stopped.

Only the current attempt is retained in `pipeline_steps`. Retrying clears the previous error, so the recovery reason is not a permanent audit trail.

### Telegram failure alerts

The financial SSH DAG configures `notify_task_failure` through task `default_args`. Alerts are sent when a task reaches the failed state after exhausting any configured retries.

The callback uses the Airflow connection `fdp_telegram`:

- Connection type: Telegram
- Host: destination chat ID
- Password: bot token

Credentials are configured separately in Airflow and must not be committed to Git.

The deployed Airflow image is `financial-airflow:3.3.1-ssh.2`, with Telegram provider 4.9.6. Both the DAG file and its helper, `fdp_alerts.py`, must be deployed to the Airflow DAG directory.

Alerts include the DAG ID, task ID, run ID, map index and task-log URL. Exception text is not included. Log links use the lab's configured Airflow address and require the laptop's SSH tunnel.

The manually triggered `telegram_alert_smoke` DAG verified delivery after its second failed attempt. Its failed status is intentional. Keep this DAG paused when it is not being used.

Callback errors should be investigated in the DAG processor logs. These alerts depend on Airflow and Telegram connectivity; they do not provide independent monitoring of a stopped VM or an unavailable Airflow deployment.

### Backup and restore

#### Component backups

- [PostgreSQL backup and restore](postgres-backup-and-restore.md) — database backups, restoration and data integrity verification.
- [MinIO backup and restore](minio-backup-and-restore.md) — raw-object backups, restoration and checksum verification.
- [Airflow backup and restore](airflow-backup-and-restore.md) — metadata database, configuration, SSH keys and Fernet recovery verification.
- [Storage and ETL configuration backup](configuration-backup-and-restore.md) — configuration archives and recovery prerequisites.

#### Backup automation

- [Scheduled PostgreSQL and MinIO backups](scheduled-storage-backups.md) — coordinated backups, metadata consistency checks, systemd scheduling and automatic retries.
- [Backup retention and reversible quarantine](backup-retention.md) — review retention decisions, quarantine expired pairs and restore th
em to the active inventory.

#### Disaster recovery

Start with the [disaster recovery overview](disaster-recovery.md) to choose a recovery point, restore services in order and verify readiness before resuming the schedule.

For a replacement VM, follow [configuration recovery](configuration-backup-and-restore.md#restore-storage-monitoring-and-alerts) to restore SSH access, rebuild systemd services and reconnect Telegram alerts. Keep scheduled work paused until the restored data and credentials have been checked.

- [Combined recovery drill](combined-recovery-drill.md) — isolated restoration of PostgreSQL and MinIO backups, cross-system consistency checks and application-level validation.

#### Backup failure alerts

- [Storage backup failure alerts](storage-backup-alerts.md) — Telegram notifications after automatic retries are exhausted.

#### Backup freshness monitoring

- [Backup freshness monitoring](backup-freshness.md) — Hourly backup validation through restricted SSH access with Airflow retries and Telegram failure notifications.

## Operational limitations

The VMs and laptop backup copies share one physical machine. Loss of that machine could destroy all copies. The archives contain credentials and private keys. Anyone with both the Airflow configuration and database dump may be able to decrypt stored connections.

Backup encryption, a copy on a separate physical device and a complete clean-VM recovery drill remain deferred. Component restore tests and the combined PostgreSQL and MinIO drill cover only part of that recovery process.

- Deployment currently uses manual image transfer and DAG copying.
- A killed process may leave a step marked `running`; safe operator recovery is follow-up work.
- Failure notifications and tested backup/restore procedures are not implemented yet.
- Ordinary incremental loading does not automatically retrieve corrections to dates before the watermark.
- Reverting an image or DAG does not undo database migrations or data changes.
- Avoid `docker compose down -v` on the lab: it removes Compose-managed volumes, including PostgreSQL data.
