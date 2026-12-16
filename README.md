# Financial Data Platform

A daily batch pipeline combines the Moscow Exchange government bond index (RGBI) with the Bank of Russia key rate in PostgreSQL. The resulting table, `marts.rgbi_keyrate`, lets analysts compare index closes with the key rate in effect on each trading date.

The sources update on different calendars. The pipeline tracks each dataset independently, so a new key rate can be loaded on a day when MOEX publishes no new close. Python stores the original responses in MinIO, and dbt builds the histories and mart in PostgreSQL.

[Run locally](#run-the-local-compose-deployment) · [Three-VM deployment](docs/production-lab.md) · [Tests](#tests) · [Disaster recovery](docs/disaster-recovery.md)

## Data product

After a successful run, query the application database to inspect the latest observations.

```sql
SELECT *
FROM marts.rgbi_keyrate
ORDER BY trade_date DESC
LIMIT 10;
```

The December 2026 recovery drill restored **4,719 mart rows** covering 2014-01-09 through 2026-12-10. The drill also checked 52 raw objects across 20 dataset runs and passed all four dbt data tests. See the [combined recovery drill](docs/combined-recovery-drill.md) for the procedure.

## Deployment modes

| Environment | Airflow DAG | Execution | Storage |
|---|---|---|---|
| Local Docker Compose | `financial_data` | Python jobs run in the Airflow environment | PostgreSQL and MinIO in the same Compose stack |
| Production lab | `financial_data_ssh` | Airflow starts versioned ETL containers over SSH | Dedicated storage VM running PostgreSQL and MinIO |

## Production lab architecture

Three Ubuntu VMs share one physical host. The diagram shows the daily data flow and the independent backup checks. Solid arrows show data or execution paths. Dotted arrows show monitoring and notifications.

```mermaid
flowchart TB
    SRC["MOEX JSON and CBR HTML"]
    subgraph A["fdp-airflow"]
        AF["Airflow scheduler"]
        META[("Airflow metadata")]
        AF --> META
    end
    subgraph E["fdp-etl"]
        RUN["SSH runner"] --> JOB["Python and dbt container"]
    end
    subgraph S["fdp-storage"]
        RAW[("MinIO raw bucket")]
        DB[("PostgreSQL financial")]
        BACK["Daily systemd backup"]
        PAIR["PostgreSQL and MinIO backup pair"]
        CHECK["Read-only freshness check"]
        RAW --> BACK
        DB --> BACK
        BACK --> PAIR
        CHECK -.-> PAIR
    end
    AF -->|SSH| RUN
    SRC -->|HTTPS responses| JOB
    JOB -->|Preserve responses| RAW
    RAW -->|Read for staging| JOB
    JOB -->|Stage, transform and track runs| DB
    AF -.->|Hourly SSH check| CHECK
    AF -.->|Task failure| TG["Telegram"]
    BACK -.->|Backup failure| TG
```

The [production lab runbook](docs/production-lab.md) covers deployment, credentials, SSH, TLS and service checks. The VMs share the same hardware, so a host failure can affect all three services and the laptop backup copies.

## How a run works

1. **Prepare.** Airflow schedules the SSH pipeline at 10:00 Europe/Samara. The ETL CLI creates or reuses the pipeline run and determines a start date for each source.
2. **Ingest.** Python stores the original MOEX and CBR responses in MinIO under attempt-specific prefixes. Operators can inspect the exact input to a load.
3. **Stage.** Loaders parse the objects and store source values as text in `stg.rgbi_history` and `stg.keyrate_history`. Each row carries its dataset run ID.
4. **Transform.** dbt converts source values into typed histories in `int`, fills gaps in the key rate series and builds `marts.rgbi_keyrate`.
5. **Finalize.** The pipeline reads the maximum processed dates from the intermediate histories and records each dataset's watermark and the pipeline result.

## Incremental processing

Each dataset starts at `2014-01-01`. Once it has a successful watermark, the next request starts one calendar day after that watermark.

For example, pipeline run 18 on December 9, 2026 staged zero rows for both sources. The existing histories determined the next request dates.

| Dataset | Rows staged | Preserved watermark | Next requested start |
|---|---:|---|---|
| RGBI | 0 | 2026-12-08 | 2026-12-09 |
| Key rate | 0 | 2026-12-09 | 2026-12-10 |

A valid empty MOEX response still produces a raw object. CBR rows older than the requested start are filtered out during staging. The loader distinguishes a valid empty response from missing or malformed source data.

dbt retains eligible history when a run has no new rows. If the first run is empty, the watermark stays null and the next request starts at the initial date. Corrections to older dates require explicit reprocessing.

## Retries and idempotency

The SSH pipeline uses a request key derived from the Airflow DAG ID and run ID. Repeating `start-run` with the same request key returns the existing pipeline run.

Dataset preparation reuses the dataset run already associated with that pipeline and dataset.

Each step claim has an attempt ID.

- A completed step returns its stored result. A running step rejects another claim.
- A failed step can be claimed again with a new attempt ID and a separate raw object prefix.
- Staging commits its rows, recorded counts and successful step completion in one PostgreSQL transaction.
- A PostgreSQL advisory lock serializes cooperating dbt builds and finalization. An unfinished build from another pipeline blocks the next build until the original pipeline is resolved.

These guarantees cover the SSH DAG's CLI jobs. Clearing every task in a completed DAG run falls outside this retry procedure.

A killed worker can leave a step marked `running`. Before using `recover-step`, confirm that the original worker and any dbt work have stopped. The operator supplies the step ID, attempt ID and recovery reason, then retries within the original pipeline. See [interrupted task recovery](docs/production-lab.md#recovering-an-interrupted-task).

## Operations and recovery

| Operational question | Mechanism and runbook |
|---|---|
| Did a task exhaust its retries? | [Telegram task alerts](docs/production-lab.md#telegram-failure-alerts) identify the DAG, task and run and link to the logs. |
| Did the backup job fail? | [systemd failure alerts](docs/storage-backup-alerts.md) send Telegram notifications independently of Airflow. |
| Was a backup missed? | The [hourly Airflow monitor](docs/backup-freshness.md) uses restricted SSH access to check for a verified pair less than 48 hours old. |
| Which backups belong together? | A [daily systemd timer](docs/scheduled-storage-backups.md) starts a PostgreSQL dump and MinIO mirror at 03:00 Europe/Samara. The job compares pipeline metadata before and after the copies and records both paths. |
| Which pairs can expire? | The [manual retention tool](docs/backup-retention.md) defaults to a dry run. The policy protects recent pairs for 14 days and keeps at least seven valid pairs when available. Quarantine is reversible. |
| How do I restore service? | The [disaster recovery overview](docs/disaster-recovery.md) covers recovery point selection, restoration order and checks before resuming ingestion. |

The storage copies are taken sequentially. Direct writes outside the pipeline can escape the metadata checks. Backup encryption, separate physical storage and a full rebuild on clean VMs remain deferred.

## Application pipeline metadata

The application database tracks pipeline runs, step attempts and dataset watermarks separately from Airflow's scheduler metadata.

<details>
<summary>Application metadata tables and columns</summary>


### `metadata.pipeline_runs`

Tracks the lifecycle of a complete pipeline execution.

| Column | Description |
|---|---|
| `id` | Pipeline run identifier |
| `pipeline_name` | Pipeline name |
| `started_at` | Start timestamp |
| `finished_at` | Completion timestamp |
| `status` | `running`, `success`, `error` |
| `error` | Error message, if any |
| `request_key` | Request identifier, unique within a pipeline name, used to reuse a pipeline run |

### `metadata.pipeline_steps`

Tracks execution status and metrics of individual pipeline steps.

| Column | Description |
|---|---|
| `id` | Pipeline step identifier |
| `pipeline_run_id` | Pipeline run identifier |
| `step_name` | Pipeline step name |
| `step_type` | Pipeline step type - `ingestion`, `staging`, `transformation` |
| `started_at` | Start timestamp |
| `finished_at` | Completion timestamp |
| `status` | `running`, `success`, `error` |
| `records_in` | Records in, if any |
| `records_out` | Records out, if any |
| `error` | Error message, if any |
| `attempt_id` | Identifier of the current or most recent claimed attempt |
| `attempt_count` | Number of claimed attempts |

### `metadata.dataset_runs`

Tracks the state of a specific dataset load and its incremental watermark.

| Column | Description |
|---|---|
| `id` | Dataset run identifier |
| `pipeline_run_id` | Pipeline run identifier |
| `dataset` | Dataset name |
| `requested_start` | Requested start of source data |
| `actual_max_date` | Successful watermark, preserved for an empty run, or null if no history exists |
| `records_loaded` | Records loaded count |
| `status` | `running`, `success`, `error` |
| `minio_bucket` | MinIO bucket with raw responses |
| `minio_prefix` | MinIO prefix with raw responses |
| `objects_saved` | Number of loaded raw objects |

</details>

## Data lineage

`metadata.dataset_runs.id` identifies each dataset load. Raw object locations are recorded in metadata, staging rows carry that identifier as `run_id`, and intermediate models expose it as `source_run_id`.

The current mart does not expose source run identifiers directly. Its values can be traced through the intermediate models and dataset metadata.

## Project structure

| Path | Purpose |
|---|---|
| `src/financial_data/` | ETL CLI, jobs, clients, loaders, metadata operations, and locking |
| `airflow/dags/financial_data_dag.py` | Original local Compose DAG |
| `airflow/dags/financial_data_ssh_dag.py` | Production-lab SSH DAG |
| `airflow/dags/storage_backup_monitor_dag.py` | Hourly backup freshness monitor |
| `deploy/recovery/` | Isolated recovery environment |
| `dbt/financial_data/` | dbt models, source definitions, macros, and profiles |
| `postgres/init/` | Application schema initialization |
| `minio/init/` | Original local Compose bucket initialization |
| `deploy/storage/` | Storage services, bootstrap, backups, retention and monitoring |
| `deploy/etl/` | ETL runner and example runtime configuration |
| `deploy/airflow/` | Lab Airflow image, Compose configuration, and environment example |
| `docs/production-lab.md` | Lab architecture and operating procedures |
| `requirements/airflow-dev.txt` | Separate Airflow development dependencies |
| `tests/unit/` | ETL and operational tooling tests |
| `tests/integration/` | Database and object-storage integration tests |
| `tests/e2e/` | Pipeline tests using real storage and dbt |
| `tests/airflow/` | SSH DAG structure and configuration tests |
| `tests/etl_fixtures.py` | Shared ETL test fixtures |
| `tests/config.py` | Test infrastructure configuration |
| `Dockerfile.etl` | Standalone ETL image |
| `Dockerfile` | Original local deployment image |
| `docker-compose.yml` | Original single-machine deployment |
| `.github/workflows/ci.yml` | ETL, Airflow, and Compose validation jobs |

## Tests

### Test levels

* **Unit tests** — test individual components in isolation, using mocks where needed.
* **Integration tests** — test metadata operations, staging, and storage against real PostgreSQL and MinIO where applicable.
* **End-to-end tests** — exercise ingestion, staging, dbt transformations, and finalization using real PostgreSQL and MinIO, while external MOEX/CBR responses are mocked.
* **Airflow DAG tests** — validate task dependencies, configuration and failure callbacks without executing remote jobs.

Integration and end-to-end tests require PostgreSQL and MinIO test services configured through `tests/config.py`. Their fixtures clear test data, so they must not use the production-lab database or bucket.

### ETL tests

Activate the ETL environment so that subprocesses can find the `dbt` executable on `PATH`. From the repository root, create the environment once if needed.

```bash
python3.12 -m venv .venv
```

```bash
source .venv/bin/activate
python -m pip install -e ".[dev]"
command -v dbt
python -m pytest -q tests/unit/
python -m pytest -q tests/integration/
python -m pytest -q tests/e2e/
```

### Airflow tests

Use a separate Python 3.12 environment for Airflow dependencies.

```bash
python3.12 -m venv .venv-airflow
```

```bash
.venv-airflow/bin/python -m pip install \
  -r requirements/airflow-dev.txt \
  pytest \
  --constraint \
  "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.1/constraints-3.12.txt"
```

```bash
.venv-airflow/bin/python -m pytest -q tests/airflow/
```

## Continuous integration

[GitHub Actions](.github/workflows/ci.yml) runs Ruff, mypy, unit, integration and end-to-end tests, plus Airflow DAG tests in a separate environment. The Compose smoke test builds the local images, starts the services and checks initialization, PostgreSQL, MinIO and Airflow readiness.

The lab has also completed manual and scheduled runs against the live sources. CI uses mocked source responses in the end-to-end tests.

## Local Compose Airflow connections

Create these connections for the local `financial_data` DAG.

| Connection ID | Type | Purpose |
|---|---|---|
| `financial_postgres` | PostgreSQL | Project PostgreSQL database |
| `financial_minio` | Generic | MinIO object storage |

Keep runtime credentials outside Git.

## Run the local Compose deployment

Use the `financial_data` DAG for local runs. Leave `financial_data_ssh` and `storage_backup_monitor` paused unless their remote hosts and connections have been configured.

The local deployment does not currently include the additional MOEX CA-bundle configuration used by the production lab. Depending on the certificate chain presented by MOEX, local ingestion may fail TLS verification. Do not disable certificate verification to bypass this.

Clone the repository.

```bash
git clone https://github.com/airzonex/financial-data-platform.git fin_market_data_platform
cd fin_market_data_platform
```

Create the Airflow volume directories as your local user.

```bash
mkdir -p airflow/logs airflow/plugins airflow/config
```

Copy the environment file and set `AIRFLOW_UID` to your local user ID.

```bash
cp .env.example .env
sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$(id -u)/" .env
```

The values provided in `.env.example` are intended for local development only and must not be used in production.

Start the infrastructure.

```bash
docker compose up -d --build
```

After the services have started, retrieve the generated Airflow password.

```bash
docker compose exec airflow-api-server \
    cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Open the Airflow UI using the port configured in `.env`.

```text
http://localhost:<AIRFLOW_PORT>
```

Use the generated login details.

- Username: the value of `AIRFLOW_ADMIN_USERNAME` in `.env`.
- Password: the generated value for that user in `/opt/airflow/simple_auth_manager_passwords.json.generated`.

The `admin` value in the Simple Auth Manager configuration specifies a role.

Before triggering the DAG, create both connections in the Airflow UI.

**Airflow UI → Admin → Connections → Add Connection**

### `financial_postgres`

| Field | Value |
|---|---|
| Connection Id | `financial_postgres` |
| Connection Type | `PostgreSQL` |
| Host | `postgres` |
| Database | Value of `POSTGRES_DB` in `.env` |
| Login | Value of `POSTGRES_USER` in `.env` |
| Password | Value of `POSTGRES_PASSWORD` in `.env` |
| Port | `5432` |

The connection uses the Docker Compose service name `postgres` as the host because Airflow runs inside the Docker Compose network.

### `financial_minio`

| Field                 | Value                                   |
| --------------------- | --------------------------------------- |
| Connection Id         | `financial_minio`                       |
| Connection Type       | `Generic`                               |
| Host                  | `minio`                                 |
| Port                  | `9000`                                  |
| Login                 | Value of `MINIO_ROOT_USER` in `.env` |
| Password              | Value of `MINIO_ROOT_PASSWORD` in `.env` |

The connection uses the Docker Compose service name `minio` as the host because Airflow runs inside the same Docker Compose network.

The credentials above are local development credentials defined by the Docker Compose environment. They must not be used in production.

After creating both connections, verify the pipeline.

1. Trigger the `financial_data` DAG
2. Monitor pipeline execution in Airflow
3. Inspect raw data in MinIO and transformed data in PostgreSQL

For the separate three-VM deployment, see [Production lab](docs/production-lab.md).
