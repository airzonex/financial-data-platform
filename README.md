# Financial Data Platform

End-to-end Data Engineering pet project for collecting, storing, transforming and analyzing CBR key rate and MOEX RGBI market data.

The project demonstrates a production-oriented batch data pipeline with incremental ingestion, raw data preservation, metadata-driven processing, data lineage, dbt transformations, orchestration with Airflow, automated testing and Docker-based infrastructure.

## Deployment modes

The project supports two deployment modes:

| Mode | Orchestration | Execution | Storage |
|---|---|---|---|
| Local Docker Compose | `financial_data` DAG | Application code runs in the Airflow environment | PostgreSQL and MinIO in the local Compose stack |
| Production lab | `financial_data_ssh` DAG | Airflow launches versioned ETL containers on a separate server over SSH | PostgreSQL and MinIO on a dedicated storage VM |

See [Production lab](docs/production-lab.md) for topology, deployment procedures, scheduling, and operational limitations.

The production lab uses three local virtual machines:

- `fdp-airflow`: Airflow orchestration and its own metadata database.
- `fdp-etl`: Docker-based Python and dbt job execution.
- `fdp-storage`: application PostgreSQL database and MinIO raw storage.

The lab demonstrates separation of services, deployment versions, runtime credentials, and failure handling. All three VMs share one physical host; this is not a highly available deployment.

## Architecture

```mermaid
flowchart TB
    SOURCES["MOEX and CBR"]

    subgraph ORCH["fdp-airflow"]
        AF["Airflow"]
        ADB[("Airflow metadata PostgreSQL")]
        AF --> ADB
    end

    subgraph EXEC["fdp-etl"]
        RUNNER["SSH runner"]
        ETL["Versioned Python and dbt container"]
        RUNNER --> ETL
    end

    subgraph STORAGE["fdp-storage"]
        RAW[("MinIO raw responses")]
        DB[("PostgreSQL: metadata, stg, int, marts")]
    end

    AF -->|"SSH commands"| RUNNER
    SOURCES -->|"HTTPS responses"| ETL
    ETL -->|"Save raw responses"| RAW
    RAW -->|"Read for staging"| ETL
    ETL -->|"Load, transform, track state"| DB
```

## Stack

* Python
* Apache Airflow
* PostgreSQL
* MinIO/S3
* dbt
* Docker Compose
* pytest
* Ruff
* mypy
* GitHub Actions

## What this project demonstrates

* Batch ingestion from external APIs
* Incremental data loading
* Raw data preservation
* Metadata-driven watermarks
* Idempotent staging
* Separation of pipeline and dataset state
* Dataset lineage from raw objects through intermediate models
* dbt-based transformations
* Airflow orchestration
* Unit, integration and end-to-end testing
* Docker-based local infrastructure
* CI validation of both application code and runtime infrastructure

## Data flow

1. Airflow orchestrates pipeline and dataset creation; in the SSH deployment, these operations execute through the ETL CLI on `fdp-etl`
2. Metadata determines the requested source start date using the last successfully processed watermark
3. Python ingestion retrieves data from the MOEX and CBR APIs
4. Raw HTTP responses are stored unchanged in MinIO
5. Staging loaders parse the raw responses and load source values into PostgreSQL staging tables
6. dbt transforms source values into typed intermediate models and data marts
7. The actual maximum successfully processed date is determined from the typed intermediate layer
8. Dataset watermarks and pipeline execution state are finalized in metadata

## Key design decisions

### Raw data preservation

Raw API responses are stored unchanged in MinIO.

This keeps the original source representation available for debugging, reprocessing and future transformation changes without requesting the source API again.

### Staging layer

The PostgreSQL staging layer preserves source values as text.

Parsing and loading are separated from business transformations, while source-level values remain close to their original representation.

### Transformation layer

Type conversion, gap filling and business transformations are handled by dbt.

This keeps Python ingestion focused on data acquisition and Airflow focused on orchestration.

### Separation of responsibilities

The pipeline separates three responsibilities:

* **Python** - source access, raw ingestion and staging
* **dbt** - type conversion and transformations
* **Airflow** - orchestration and pipeline execution

This prevents the orchestration layer from containing dataset-specific transformation logic.

## Incremental processing

Incremental ingestion uses metadata-driven watermarks.

For a new dataset:

```text
requested_start = 2014-01-01
```

For subsequent runs:

```text
requested_start = last_successful_actual_max_date + 1 day
```

The watermark is based on the maximum date successfully processed by the transformation layer rather than simply the date requested from the source API.

This ensures that the next incremental load starts from data that was actually processed successfully.

## No-new-data handling

A successful run does not necessarily advance a dataset watermark.

- A valid empty MOEX response is preserved as a raw object and stages zero rows.
- CBR can return rows older than the requested start date. The staging job filters those rows out.
- Missing or malformed source data is not automatically treated as a valid empty response.
- A dataset with zero eligible rows preserves its previous successful watermark.
- If no previous watermark exists, it remains null and the next request retains the initial start date of `2014-01-01`.
- dbt retains eligible historical data when the current dataset run is empty.

Incremental requests begin after the last successful watermark. Corrections to older source dates therefore require an explicit reprocessing strategy; ordinary incremental runs do not automatically retrieve them.

## Retries and idempotency

The SSH pipeline uses a request key derived from the Airflow DAG ID and run ID. Repeating `start-run` with the same request key returns the existing pipeline run.

Dataset preparation reuses the dataset run already associated with that pipeline and dataset.

Processing steps use attempt identifiers:

- A completed step returns its stored result without repeating work.
- A failed step can be claimed again with a new attempt identifier.
- A step already marked `running` rejects another claim.
- Ingestion writes raw objects under an attempt-specific prefix.
- Staging row changes, recorded counts, and successful step completion are committed in one database transaction.

A PostgreSQL advisory lock serializes cooperating dbt builds and finalization operations. An unfinished dbt build belonging to another pipeline also blocks a new build until the original pipeline is resolved.

These guarantees apply to the CLI jobs used by the SSH DAG. They do not imply that clearing every task in a completed DAG run is supported.

A process killed before recording its result may leave a step marked `running`. An operator recovery procedure for interrupted attempts is planned.

## Application pipeline metadata

The ETL jobs record application execution state in three PostgreSQL tables: `metadata.pipeline_runs`, `metadata.pipeline_steps`, and `metadata.dataset_runs`.

These tables are separate from Airflow's own metadata database.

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
| `actual_max_date` | Successful watermark; preserved for an empty run, or null if no history exists |
| `records_loaded` | Records loaded count |
| `status` | `running`, `success`, `error` |
| `minio_bucket` | MinIO bucket with raw responses |
| `minio_prefix` | MinIO prefix with raw responses |
| `objects_saved` | Number of loaded raw objects |

## Data lineage

`metadata.dataset_runs.id` identifies each dataset load. Raw object locations are recorded in metadata, staging rows carry that identifier as `run_id`, and intermediate models expose it as `source_run_id`.

The current mart does not expose source run identifiers directly. Its values can be traced through the intermediate models and dataset metadata.

## Project structure

| Path | Purpose |
|---|---|
| `src/financial_data/` | ETL CLI, jobs, clients, loaders, metadata operations, and locking |
| `airflow/dags/financial_data_dag.py` | Original local Compose DAG |
| `airflow/dags/financial_data_ssh_dag.py` | Production-lab SSH DAG |
| `dbt/financial_data/` | dbt models, source definitions, macros, and profiles |
| `postgres/init/` | Application schema initialization |
| `minio/init/` | Original local Compose bucket initialization |
| `deploy/storage/` | Lab storage Compose configuration and bootstrap scripts |
| `deploy/etl/` | ETL runner and example runtime configuration |
| `deploy/airflow/` | Lab Airflow image, Compose configuration, and environment example |
| `docs/production-lab.md` | Lab architecture and operating procedures |
| `requirements/airflow-dev.txt` | Separate Airflow development dependencies |
| `tests/unit/` | ETL unit tests |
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

The project includes unit, integration, and end-to-end tests.

### Test levels

* **Unit tests** — test individual components in isolation, using mocks where needed.
* **Integration tests** — test metadata operations, staging, and storage against real PostgreSQL and MinIO where applicable.
* **End-to-end tests** — exercise ingestion, staging, dbt transformations, and finalization using real PostgreSQL and MinIO, while external MOEX/CBR responses are mocked.
* **Airflow DAG tests** — validate the SSH DAG's tasks, dependencies, and configuration without executing remote jobs.

Integration and end-to-end tests require PostgreSQL and MinIO test services configured through `tests/config.py`. Their fixtures clear test data, so they must not use the production-lab database or bucket.

### ETL tests

In the ETL development environment:

```bash
python -m pip install -e ".[dev]"
python -m pytest -q tests/unit/
python -m pytest -q tests/integration/
python -m pytest -q tests/e2e/
```

### Airflow tests

Use a separate Python 3.12 environment:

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

These tests inspect the SSH DAG without executing remote ETL jobs.

## Continuous integration

GitHub Actions validates both the application code and the Docker-based runtime environment.

The CI pipeline runs:

* Ruff linting
* mypy type checking
* unit tests
* integration tests
* end-to-end tests
* Docker Compose configuration validation
* Docker image builds
* Docker Compose runtime smoke tests
* PostgreSQL readiness checks
* MinIO readiness checks
* Airflow API and service checks
* Airflow DAG tests in a separate dependency environment

The Docker Compose smoke test verifies that the complete local infrastructure can be built, initialized and started successfully.

## Local Compose Airflow connections

The local `financial_data` DAG uses the following Airflow Connections:

| Connection ID | Type | Purpose |
|---|---|---|
| `financial_postgres` | PostgreSQL | Project PostgreSQL database |
| `financial_minio` | Generic | MinIO object storage |

Credentials are intentionally not stored in the repository.

## Run the local Compose deployment

This deployment runs the original `financial_data` DAG.

The shared DAG directory also contains `financial_data_ssh`, which requires the separate production-lab SSH connection and ETL server. Do not enable it in the local deployment unless those dependencies have been configured.

CI verifies local service startup. The production-lab SSH pipeline has additionally been verified through complete manual and scheduled runs against the external sources.

The local deployment does not currently include the additional MOEX CA-bundle configuration used by the production lab. Depending on the certificate chain presented by MOEX, local ingestion may fail TLS verification. Do not disable certificate verification to bypass this.

Clone the repository:

```bash
git clone <repository-url> fin_market_data_platform
cd fin_market_data_platform
```

Create host directories for Airflow volumes, so they are owned by your user rather than root:

```bash
mkdir -p airflow/logs airflow/plugins airflow/config
```

Copy the environment file and set `AIRFLOW_UID` to your local user ID:

```bash
cp .env.example .env
sed -i "s/^AIRFLOW_UID=.*/AIRFLOW_UID=$(id -u)/" .env
```

The values provided in `.env.example` are intended for local development only and must not be used in production.

Start the infrastructure:

```bash
docker compose up -d --build
```

After the services have started, retrieve the generated Airflow password:

```bash
docker compose exec airflow-api-server \
    cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Open the Airflow UI at:

```text
http://localhost:<AIRFLOW_PORT>
```

Log in using:

- Username: the value of `AIRFLOW_ADMIN_USERNAME` in `.env`.
- Password: the generated value for that user in `/opt/airflow/simple_auth_manager_passwords.json.generated`.

The `admin` value in the Simple Auth Manager configuration is a role, not a password.

Before triggering the `financial_data` DAG, create Airflow Connections described above.

Open:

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

Once the connections are created:

1. Trigger the `financial_data` DAG
2. Monitor pipeline execution in Airflow
3. Inspect raw data in MinIO and transformed data in PostgreSQL

For the separate three-VM deployment, see [Production lab](docs/production-lab.md).
