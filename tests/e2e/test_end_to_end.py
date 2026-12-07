import json
import subprocess
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import Mock, patch
from uuid import uuid4

import psycopg
import pytest
from config import (
    MINIO_ACCESS_KEY,
    MINIO_BUCKET,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
    TEST_DB_CONN_STR,
)

from financial_data.config import PIPELINE_NAME as APP_PIPELINE_NAME
from financial_data.ingestion import CbrKeyrateIngestion, MoexRgbiIngestion
from financial_data.jobs import (
    build_dbt,
    finalize_pipeline,
    ingest_dataset,
    stage_dataset,
)
from financial_data.metadata_repo import MetadataRepository
from financial_data.runtime import RuntimeSettings
from financial_data.sources import MoexPage
from financial_data.staging import (
    KeyrateStagingLoader,
    RgbiStagingLoader,
    StagingMetrics,
)
from financial_data.storage import MinioStorage
from financial_data.transformation import (
    DatasetRunFinalizer,
    KeyrateWatermarkProvider,
    RgbiWatermarkProvider,
)
from minio import Minio

KEYRATE_DATASET = 'keyrate'
RGBI_DATASET = 'rgbi'

DBT_PROJECT_DIR = (
    Path(__file__).resolve().parents[2]
    / 'dbt'
    / 'financial_data'
)


@pytest.fixture
def e2e_cbr_client(
    cbr_client
) -> Mock:
    cbr_client.fetch_cbr_page.return_value = b"""
    <html>
        <body>
            <table>
                <tr>
                    <th>Date</th>
                    <th>Key Rate</th>
                </tr>
                <tr>
                    <td>01.01.2026</td>
                    <td>16,00</td>
                </tr>
                <tr>
                    <td>02.01.2026</td>
                    <td>16,50</td>
                </tr>
                <tr>
                    <td>03.01.2026</td>
                    <td>17,00</td>
                </tr>
            </table>
        </body>
    </html>
    """
    return cbr_client

@pytest.fixture
def e2e_moex_client(
    moex_client
) -> Mock:

    def _get_rgbi_page(**kwargs) -> MoexPage:
        start = kwargs['start']

        trade_date = f"2025-06-0{start + 1}"
        close = 100 + start
        index = start

        data = {
            "history": {
                "columns": ["BOARDID", "SECID", "TRADEDATE", "CLOSE", "CURRENCYID"], 
                "data": [
                    ["SNDX", "RGBI", trade_date, close, "RUB"],
                ]
            },
            "history.cursor": {
	            "columns": ["INDEX", "TOTAL", "PAGESIZE"], 
	            "data": [
		            [index, 3, 1]
	            ]
            }
        }

        raw = json.dumps(data).encode()

        return MoexPage(
            raw=raw,
            data=data
        )

    moex_client.fetch_rgbi_page.side_effect = _get_rgbi_page

    return moex_client

@pytest.fixture
def e2e_storage() -> MinioStorage:
    return MinioStorage(
        endpoint=MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY
    )

@pytest.fixture
def e2e_repository() -> MetadataRepository:
    return MetadataRepository(TEST_DB_CONN_STR)

@pytest.fixture(scope='session')
def e2e_minio_client() -> Minio:
    client = Minio(
        endpoint=MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False
    )

    if not client.bucket_exists(MINIO_BUCKET):
        client.make_bucket(MINIO_BUCKET)

    return client

@pytest.fixture(autouse=True)
def cleanup_test_objects(
    e2e_minio_client: Minio,
) -> Iterator[None]:
    yield

    for object in e2e_minio_client.list_objects(
        bucket_name=MINIO_BUCKET,
        recursive=True
    ):
        e2e_minio_client.remove_object(
            bucket_name=MINIO_BUCKET,
            object_name=object.object_name
        )

@pytest.fixture(autouse=True)
def clear_repository(ensure_test_database) -> Iterator[None]:

    def _truncata_tables() -> None:
        with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
            cur.execute(
                """
                    TRUNCATE
                        metadata.pipeline_steps,
                        metadata.dataset_runs,
                        metadata.pipeline_runs
                    RESTART IDENTITY
                    """
            )

    _truncata_tables()
    yield
    _truncata_tables()

@pytest.fixture(autouse=True)
def clear_staging(ensure_test_database) -> Iterator[None]:

    def _truncate_tables() -> None:
        with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
            cur.execute(
                """
                    TRUNCATE
                        stg.rgbi_history,
                        stg.keyrate_history
                    """
            )

    _truncate_tables()
    yield
    _truncate_tables()

@pytest.fixture
def dbt_profiles_dir(tmp_path: Path) -> Path:
    profiles_dir = tmp_path / 'dbt'
    profiles_dir.mkdir()

    profiles_file = profiles_dir / 'profiles.yml'

    profiles_file.write_text(
        """
financial_data:
  target: test
  outputs:
    test:
      type: postgres
      host: localhost
      port: 5433
      user: airflow
      password: airflow
      dbname: financial_test
      schema: public
      threads: 4
""".strip()
    )
    return profiles_dir


def create_completed_companion_run(dataset_name: str) -> int:
    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        row = conn.execute(
            """
            INSERT INTO metadata.pipeline_runs (
                pipeline_name, status, finished_at
            )
            VALUES (%s, 'success', now())
            RETURNING id
            """,
            (APP_PIPELINE_NAME,),
        ).fetchone()
        assert row is not None
        pipeline_id = row[0]

        max_date = (
            date(2026, 1, 3)
            if dataset_name == "rgbi"
            else date(2025, 6, 3)
        )

        row = conn.execute(
            """
            INSERT INTO metadata.dataset_runs (
                pipeline_run_id, dataset, requested_start,
                status, actual_max_date, records_loaded
            )
            VALUES (%s, %s, %s, 'success', %s, 3)
            RETURNING id
            """,
            (pipeline_id, dataset_name, max_date.replace(day=1), max_date),
        ).fetchone()
        assert row is not None
        dataset_id = row[0]

        conn.execute(
            """
            INSERT INTO metadata.pipeline_steps(
                pipeline_run_id, step_name, step_type,
                status, records_out, finished_at
            )
            VALUES (%s, %s, 'staging', 'success', 3, now())
            """,
            (pipeline_id, f"staging_{dataset_name}"),
        )

    return dataset_id


def test_keyrate_pipeline_end_to_end(
    e2e_repository: MetadataRepository,
    e2e_cbr_client: Mock,
    e2e_storage: MinioStorage,
    dbt_profiles_dir: Path
) -> None:
    """
    End to end keyrate pipeline happy path
    """
    pipeline = e2e_repository.create_pipeline_run(APP_PIPELINE_NAME)

    requested_start = e2e_repository.determine_date_start(KEYRATE_DATASET)

    run_id = e2e_repository.create_dataset_run(
        pipeline_run_id=pipeline.pipeline_run_id,
        dataset=KEYRATE_DATASET,
        requested_start=requested_start
    )

    ing_step_id = e2e_repository.start_pipeline_step(
        pipeline_run_id=pipeline.pipeline_run_id,
        step_name='ingestion_keyrate',
        step_type='ingestion'
    )

    ingestion = CbrKeyrateIngestion(
        client=e2e_cbr_client,
        storage=e2e_storage,
        bucket=MINIO_BUCKET
    )

    ing_metrics = ingestion.run(
        run_id=run_id,
        run_date=pipeline.pipeline_run_date
    )

    e2e_repository.finish_pipeline_step(
        step_id=ing_step_id,
        status='success'
    )

    e2e_repository.add_ingestion_metrics(ing_metrics)

    objects = list(
        e2e_storage.list_objects(
            bucket=MINIO_BUCKET,
            prefix=ing_metrics.objects_prefix
        )
    )

    assert objects == [f'{ing_metrics.objects_prefix}/part-0000.html']

    stg_step_id = e2e_repository.start_pipeline_step(
        pipeline_run_id=pipeline.pipeline_run_id,
        step_name='staging_keyrate',
        step_type='staging'
    )

    loader = KeyrateStagingLoader(
        run_id=run_id,
        storage=e2e_storage,
        bucket=ing_metrics.bucket,
        prefix=ing_metrics.objects_prefix,
        db_conn_str=TEST_DB_CONN_STR
    )

    stg_metrics = loader.load()

    e2e_repository.finish_pipeline_step(
        step_id=stg_step_id,
        status='success',
        records_out=stg_metrics.records_loaded
    )

    e2e_repository.add_staging_metrics(staging_result=stg_metrics)

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT run_id, trade_date, keyrate
                  FROM stg.keyrate_history
                 ORDER BY trade_date
                """
        )
        rows = cur.fetchall()

    assert rows == [
        (run_id, '01.01.2026', '16,00'),
        (run_id, '02.01.2026', '16,50'),
        (run_id, '03.01.2026', '17,00')
    ]

    companion_run_id = create_completed_companion_run("rgbi")

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.executemany(
            """
                INSERT INTO stg.rgbi_history(
                    run_id,
                    trade_date,
                    close,
                    currency_id)
                VALUES (%s, %s, %s, %s)
                """,
            [
                (companion_run_id, '2026-01-01', '100', 'RUB'),
                (companion_run_id, '2026-01-02', '101', 'RUB'),
                (companion_run_id, '2026-01-03', '102', 'RUB'),
            ]
        )

    dbt_step_id = e2e_repository.start_pipeline_step(
        pipeline_run_id=pipeline.pipeline_run_id,
        step_name='dbt_build',
        step_type='transformation'
    )

    subprocess.run(
        [
            'dbt',
            'build',
            '--project-dir',
            str(DBT_PROJECT_DIR),
            '--profiles-dir',
            str(dbt_profiles_dir),
            "--vars",
            json.dumps({
                "pipeline_run_id": pipeline.pipeline_run_id,
            })
        ],
        check=True
    )

    e2e_repository.finish_pipeline_step(
        step_id=dbt_step_id,
        status='success',
    )

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT source_run_id, trade_date, keyrate
                  FROM int.keyrate_history
                 ORDER BY trade_date
                """
        )
        int_rows = cur.fetchall()

        cur.execute(
            """
                SELECT trade_date, rgbi_close, keyrate
                  FROM marts.rgbi_keyrate
                 ORDER BY trade_date
                """
        )
        mart_rows = cur.fetchall()

    assert int_rows == [
        (run_id, date(2026, 1, 1), 16.00),
        (run_id, date(2026, 1, 2), 16.50),
        (run_id, date(2026, 1, 3), 17.00),
    ]

    assert mart_rows == [
        (date(2026, 1, 1), 100, 16.00),
        (date(2026, 1, 2), 101, 16.50),
        (date(2026, 1, 3), 102, 17.00),
    ]

    finalizer = DatasetRunFinalizer(
        repository=e2e_repository,
        providers={
            'keyrate': KeyrateWatermarkProvider(
                connection_str=TEST_DB_CONN_STR,
                run_id=run_id
            )
        }
    )

    finalizer.finalize(
        dataset_runs={
            'keyrate': run_id
        }
    )

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT actual_max_date
                  FROM metadata.dataset_runs
                 WHERE id = %s
                """,
            (run_id,)
        )
        max_date = cur.fetchone()[0]

    assert max_date == date(2026, 1, 3)

    e2e_repository.finish_pipeline_run(pipeline.pipeline_run_id)

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT status, finished_at
                  FROM metadata.pipeline_runs
                 WHERE id = %s
                """,
            (pipeline.pipeline_run_id,)
        )
        status, finished_at = cur.fetchone()[:2]

    assert status == 'success'
    assert finished_at is not None

def test_rgbi_pipeline_end_to_end(
    e2e_repository: MetadataRepository,
    e2e_moex_client: Mock,
    e2e_storage: MinioStorage,
    dbt_profiles_dir: Path
) -> None:
    """
    End to end rgbi pipeline happy path
    """
    pipeline = e2e_repository.create_pipeline_run(APP_PIPELINE_NAME)

    requested_start = e2e_repository.determine_date_start(RGBI_DATASET)

    run_id = e2e_repository.create_dataset_run(
        pipeline_run_id=pipeline.pipeline_run_id,
        dataset=RGBI_DATASET,
        requested_start=requested_start
    )

    ing_step_id = e2e_repository.start_pipeline_step(
        pipeline_run_id=pipeline.pipeline_run_id,
        step_name='ingestion_rgbi',
        step_type='ingestion'
    )

    ingestion = MoexRgbiIngestion(
        client=e2e_moex_client,
        storage=e2e_storage,
        bucket=MINIO_BUCKET
    )

    ing_metrics = ingestion.run(
        run_id=run_id,
        run_date=pipeline.pipeline_run_date
    )

    e2e_repository.finish_pipeline_step(
        step_id=ing_step_id,
        status='success'
    )

    e2e_repository.add_ingestion_metrics(ing_metrics)

    objects = list(
        e2e_storage.list_objects(
            bucket=MINIO_BUCKET,
            prefix=ing_metrics.objects_prefix
        )
    )

    assert objects == [
        f'{ing_metrics.objects_prefix}/part-0000.json',
        f'{ing_metrics.objects_prefix}/part-0001.json',
        f'{ing_metrics.objects_prefix}/part-0002.json',
    ]

    stg_step_id = e2e_repository.start_pipeline_step(
        pipeline_run_id=pipeline.pipeline_run_id,
        step_name='staging_rgbi',
        step_type='staging'
    )

    loader = RgbiStagingLoader(
        run_id=run_id,
        storage=e2e_storage,
        bucket=ing_metrics.bucket,
        prefix=ing_metrics.objects_prefix,
        db_conn_str=TEST_DB_CONN_STR
    )

    stg_metrics = loader.load()

    e2e_repository.finish_pipeline_step(
        step_id=stg_step_id,
        status='success',
        records_out=stg_metrics.records_loaded
    )

    e2e_repository.add_staging_metrics(staging_result=stg_metrics)

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT run_id, trade_date, close, currency_id
                  FROM stg.rgbi_history
                 ORDER BY trade_date
                """
        )
        rows = cur.fetchall()

    assert rows == [
        (run_id, '2025-06-01', '100', 'RUB'),
        (run_id, '2025-06-02', '101', 'RUB'),
        (run_id, '2025-06-03', '102', 'RUB')
    ]

    companion_run_id = create_completed_companion_run("keyrate")

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.executemany(
            """
                INSERT INTO stg.keyrate_history(
                    run_id,
                    trade_date,
                    keyrate)
                VALUES (%s, %s, %s)
                """,
            [
                (companion_run_id, '01.06.2025', '16,00'),
                (companion_run_id, '02.06.2025', '16,50'),
                (companion_run_id, '03.06.2025', '17,00'),
            ]
        )

    dbt_step_id = e2e_repository.start_pipeline_step(
        pipeline_run_id=pipeline.pipeline_run_id,
        step_name='dbt_build',
        step_type='transformation'
    )

    subprocess.run(
        [
            'dbt',
            'build',
            '--project-dir',
            str(DBT_PROJECT_DIR),
            '--profiles-dir',
            str(dbt_profiles_dir),
            "--vars",
            json.dumps({
                "pipeline_run_id": pipeline.pipeline_run_id,
            }),
        ],
        check=True
    )

    e2e_repository.finish_pipeline_step(
        step_id=dbt_step_id,
        status='success',
    )

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT source_run_id, trade_date, rgbi_close, currency_id
                  FROM int.rgbi_history
                 ORDER BY trade_date
                """
        )
        int_rows = cur.fetchall()

        cur.execute(
            """
                SELECT trade_date, rgbi_close, keyrate
                  FROM marts.rgbi_keyrate
                 ORDER BY trade_date
                """
        )
        mart_rows = cur.fetchall()

    assert int_rows == [
        (run_id, date(2025, 6, 1), 100, 'RUB'),
        (run_id, date(2025, 6, 2), 101, 'RUB'),
        (run_id, date(2025, 6, 3), 102, 'RUB'),
    ]

    assert mart_rows == [
        (date(2025, 6, 1), 100, 16.00),
        (date(2025, 6, 2), 101, 16.50),
        (date(2025, 6, 3), 102, 17.00),
    ]

    finalizer = DatasetRunFinalizer(
        repository=e2e_repository,
        providers={
            'rgbi': RgbiWatermarkProvider(
                connection_str=TEST_DB_CONN_STR,
                run_id=run_id
            )
        }
    )

    finalizer.finalize(
        dataset_runs={
            'rgbi': run_id
        }
    )

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT actual_max_date
                  FROM metadata.dataset_runs
                 WHERE id = %s
                """,
            (run_id,)
        )
        max_date = cur.fetchone()[0]

    assert max_date == date(2025, 6, 3)

    e2e_repository.finish_pipeline_run(pipeline.pipeline_run_id)

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT status, finished_at
                  FROM metadata.pipeline_runs
                 WHERE id = %s
                """,
            (pipeline.pipeline_run_id,)
        )
        status, finished_at = cur.fetchone()[:2]

    assert status == 'success'
    assert finished_at is not None


def test_finalization_allows_next_pipeline_build(
    e2e_repository: MetadataRepository,
    dbt_profiles_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = e2e_repository

    monkeypatch.setenv("DBT_PROJECT_DIR", str(DBT_PROJECT_DIR))
    monkeypatch.setenv("DBT_PROFILES_DIR", str(dbt_profiles_dir))

    # only the settings object is mocked
    # database operations and dbt execution are real
    settings = Mock(spec=RuntimeSettings)
    settings.database_conninfo.return_value = TEST_DB_CONN_STR

    first = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-handoff-first-{uuid4()}",
    )
    second = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-handoff-second-{uuid4()}",
    )

    def prepare_staged_inputs(
        pipeline_id: int,
        first_day: int,
    ) -> None:
        for dataset_name in ("rgbi", "keyrate"):
            dataset = repo.prepare_dataset_run(
                pipeline_id,
                dataset_name,
            )

            # seed the starting state for the transformation test
            with psycopg.connect(TEST_DB_CONN_STR) as conn:
                if dataset_name == "rgbi":
                    conn.execute(
                        """
                        INSERT INTO stg.rgbi_history
                            (run_id, trade_date, close, currency_id)
                        VALUES
                            (%s, %s, '100', 'RUB'),
                            (%s, %s, '101', 'RUB')
                        """,
                        (
                            dataset.run_id,
                            date(2026, 1, first_day).isoformat(),
                            dataset.run_id,
                            date(2026, 1, first_day + 1).isoformat(),
                        ),
                    )
                else:
                    conn.execute(
                        """
                        INSERT INTO stg.keyrate_history
                            (run_id, trade_date, keyrate)
                        VALUES
                            (%s, %s, '16.00'),
                            (%s, %s, '16.50')
                        """,
                        (
                            dataset.run_id,
                            date(2026, 1, first_day).strftime("%d.%m.%Y"),
                            dataset.run_id,
                            date(2026, 1, first_day + 1).strftime("%d.%m.%Y"),
                        )
                    )

            ingestion_step = repo.start_pipeline_step(
                pipeline_id,
                f"ingestion_{dataset_name}",
                "ingestion",
            )
            repo.finish_pipeline_step(
                ingestion_step,
                status="success",
            )

            staging_step = repo.start_pipeline_step(
                pipeline_id,
                f"staging_{dataset_name}",
                "staging",
            )
            repo.add_staging_metrics(
                StagingMetrics(
                    run_id=dataset.run_id,
                    records_loaded=2,
                )
            )
            repo.finish_pipeline_step(
                staging_step,
                status="success",
                records_out=2,
            )

    def read_pipeline_state(pipeline_id: int):
        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            return conn.execute(
                """
                SELECT status, finished_at
                FROM metadata.pipeline_runs
                WHERE id = %s
                """,
                (pipeline_id,),
            ).fetchone()

    # A builds real models covering January 1-2
    prepare_staged_inputs(first.pipeline_run_id, first_day=1)

    unrelated = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-unrelated-staging-{uuid4()}",
    )
    prepare_staged_inputs(
        unrelated.pipeline_run_id,
        first_day=20,
    )

    build_dbt(first.pipeline_run_id, settings)

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        model_ranges = conn.execute(
            """
            SELECT 'rgbi', MIN(trade_date), MAX(trade_date)
            FROM int.rgbi_history

            UNION ALL

            SELECT 'keyrate', MIN(trade_date), MAX(trade_date)
            FROM int.keyrate_history

            ORDER BY 1
            """
        ).fetchall()

    assert model_ranges == [
        ("keyrate", date(2026, 1, 1), date(2026, 1, 2)),
        ("rgbi", date(2026, 1, 1), date(2026, 1, 2)),
    ]

    # B cannot build until A has finalized
    with pytest.raises(ValueError, match="unfinalized dbt build"):
        build_dbt(second.pipeline_run_id, settings)

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        claim_count = conn.execute(
            """
            SELECT COUNT(*)
            FROM metadata.pipeline_steps
            WHERE pipeline_run_id = %s
              AND step_name = 'dbt_build'
            """,
            (second.pipeline_run_id,),
        ).fetchone()

    assert claim_count == (0,)

    first_watermarks = finalize_pipeline(
        first.pipeline_run_id,
        settings,
    )
    assert first_watermarks == {
        "rgbi": "2026-01-02",
        "keyrate": "2026-01-02",
    }

    first_state = read_pipeline_state(first.pipeline_run_id)
    assert first_state is not None
    assert first_state[0] == "success"
    assert first_state[1] is not None

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        datasets = conn.execute(
            """
            SELECT dataset, status, actual_max_date
            FROM metadata.dataset_runs
            WHERE pipeline_run_id = %s
            ORDER BY dataset
            """,
            (first.pipeline_run_id,),
        ).fetchall()

    assert datasets == [
        ("keyrate", "success", date(2026, 1, 2)),
        ("rgbi", "success", date(2026, 1, 2)),
    ]

    # B now stages January 3-4 and successfully rebuilds the shared models
    prepare_staged_inputs(second.pipeline_run_id, first_day=3)
    build_dbt(second.pipeline_run_id, settings)

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        model_counts = conn.execute(
            """
            SELECT 'rgbi', COUNT(*), MIN(trade_date), MAX(trade_date)
            FROM int.rgbi_history

            UNION ALL

            SELECT 'keyrate', COUNT(*), MIN(trade_date), MAX(trade_date)
            FROM int.keyrate_history

            ORDER BY 1
            """
        ).fetchall()

    assert model_counts == [
        ('keyrate', 4, date(2026, 1, 1), date(2026, 1, 4)),
        ('rgbi', 4, date(2026, 1, 1), date(2026, 1, 4)),
    ]

    second_watermarks = finalize_pipeline(
        second.pipeline_run_id,
        settings,
    )
    assert second_watermarks == {
        "rgbi": "2026-01-04",
        "keyrate": "2026-01-04",
    }

    # A's repeat returns its saved watermarks even after B rebuilt models
    assert finalize_pipeline(
        first.pipeline_run_id,
        settings,
    ) == first_watermarks

    assert read_pipeline_state(first.pipeline_run_id) == first_state


@pytest.mark.parametrize(
    "empty_dataset",
    ["rgbi", "keyrate", "both"],
    ids=[
        "empty-rgbi",
        "older-keyrate-response",
        "both-datasets-empty",
    ],
)
def test_empty_dataset_preserves_history_and_watermark(
    e2e_repository: MetadataRepository,
    e2e_storage: MinioStorage,
    dbt_profiles_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    empty_dataset: str,
) -> None:
    repo = e2e_repository

    monkeypatch.setenv("DBT_PROJECT_DIR", str(DBT_PROJECT_DIR))
    monkeypatch.setenv("DBT_PROFILES_DIR", str(dbt_profiles_dir))

    # jobs normally use the application's raw bucket
    # we will route this test through the bucket managed by our test fixtures
    monkeypatch.setattr(
        "financial_data.jobs.MINIO_RAW_BUCKET",
        MINIO_BUCKET,
    )

    settings = Mock(spec=RuntimeSettings)
    settings.database_conninfo.return_value = TEST_DB_CONN_STR
    settings.create_storage.return_value = e2e_storage

    def run_inputs(
        pipeline_id: int,
        rgbi_rows: list,
        keyrate_rows: list[tuple[str, str]],
        expected_counts: dict[str, int],
    ) -> dict[str, int]:
        payload = {
            "history": {
                "columns": ["TRADEDATE", "CLOSE", "CURRENCYID"],
                "data": rgbi_rows,
            },
            "history.cursor": {
                "columns": ["INDEX", "TOTAL", "PAGESIZE"],
                "data": [[0, len(rgbi_rows), 100]],
            },
        }

        page = MoexPage(
            raw=json.dumps(payload).encode("utf-8"),
            data=payload,
        )

        html_rows = "".join(
            f"<tr><td>{trade_date}</td><td>{keyrate}</td></tr>"
            for trade_date, keyrate in keyrate_rows
        )
        html = (
            "<table>"
            "<tr><th>Date</th><th>Key Rate</th></tr>"
            f"{html_rows}"
            "</table>"
        ).encode()

        dataset_ids = {}

        with (
            patch("financial_data.jobs.MoexClient") as moex_client,
            patch("financial_data.jobs.CbrClient") as cbr_client,
        ):
            moex_client.return_value.fetch_rgbi_page.return_value = page
            cbr_client.return_value.fetch_cbr_page.return_value = html

            for dataset_name, expected_count in expected_counts.items():
                dataset = repo.prepare_dataset_run(
                    pipeline_id,
                    dataset_name,
                )
                dataset_ids[dataset_name] = dataset.run_id

                ingestion = ingest_dataset(dataset.run_id, settings)
                assert ingestion.objects_saved == 1

                staged = stage_dataset(dataset.run_id, settings)
                assert staged.records_loaded == expected_count

            moex_client.return_value.fetch_rgbi_page.assert_called_once_with(
                start=0
            )
            cbr_client.return_value.fetch_cbr_page.assert_called_once_with()

        return dataset_ids

    # First run establishes real history for both datasets.
    first = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-empty-{empty_dataset}-initial-{uuid4()}",
    )

    first_ids = run_inputs(
        first.pipeline_run_id,
        rgbi_rows=[
            ["2026-01-01", 100, "RUB"],
            ["2026-01-02", 101, "RUB"],
        ],
        keyrate_rows=[
            ("01.01.2026", "16.00"),
            ("02.01.2026", "16.50"),
        ],
        expected_counts={"rgbi": 2, "keyrate": 2},
    )

    build_dbt(first.pipeline_run_id, settings)

    assert finalize_pipeline(first.pipeline_run_id, settings) == {
        "rgbi": "2026-01-02",
        "keyrate": "2026-01-02",
    }

    # one or both datasets have no eligible new rows
    second = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-empty-{empty_dataset}-next-{uuid4()}",
    )

    expected_counts = {
        "rgbi": 0 if empty_dataset in ("rgbi", "both") else 1,
        "keyrate": 0 if empty_dataset in ("keyrate", "both") else 1,
    }

    second_ids = run_inputs(
        second.pipeline_run_id,
        rgbi_rows=(
            []
            if empty_dataset in ("rgbi", "both")
            else [["2026-01-03", 102, "RUB"]]
        ),
        keyrate_rows=(
            [("02.01.2026", "16.50")]
            if empty_dataset in ("keyrate", "both")
            else [("03.01.2026", "17.00")]
        ),
        expected_counts=expected_counts,
    )

    expected_dates = {
        "rgbi": date(2026, 1, 2 + expected_counts["rgbi"]),
        "keyrate": date(2026, 1, 2 + expected_counts["keyrate"]),
    }

    build_dbt(second.pipeline_run_id, settings)

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        rgbi_history = conn.execute(
            """
            SELECT trade_date, rgbi_close, source_run_id
            FROM int.rgbi_history
            ORDER BY trade_date
            """
        ).fetchall()

        keyrate_history = conn.execute(
            """
            SELECT trade_date, keyrate, source_run_id
            FROM int.keyrate_history
            ORDER BY trade_date
            """
        ).fetchall()

        mart_range = conn.execute(
            """
            SELECT COUNT(*), MIN(trade_date), MAX(trade_date)
            FROM marts.rgbi_keyrate
            """
        ).fetchone()

        staging_counts = conn.execute(
            """
            SELECT 'rgbi', COUNT(*)
            FROM stg.rgbi_history
            WHERE run_id = %s

            UNION ALL

            SELECT 'keyrate', COUNT(*)
            FROM stg.keyrate_history
            WHERE run_id = %s
            """,
            (second_ids["rgbi"], second_ids["keyrate"]),
        ).fetchall()

    expected_rgbi_history = [
        (date(2026, 1, 1), 100, first_ids["rgbi"]),
        (date(2026, 1, 2), 101, first_ids["rgbi"]),
    ]
    expected_keyrate_history = [
        (date(2026, 1, 1), 16, first_ids["keyrate"]),
        (date(2026, 1, 2), 16.5, first_ids["keyrate"]),
    ]

    if expected_counts["rgbi"]:
        expected_rgbi_history.append(
            (date(2026, 1, 3), 102, second_ids["rgbi"]),
        )

    if expected_counts["keyrate"]:
        expected_keyrate_history.append(
            (date(2026, 1, 3), 17, second_ids["keyrate"]),
        )

    assert rgbi_history == expected_rgbi_history
    assert keyrate_history == expected_keyrate_history

    assert mart_range == (
        2, date(2026, 1, 1), date(2026, 1, 2)
    )
    assert dict(staging_counts) == expected_counts

    expected_watermarks = {
        dataset: watermark.isoformat()
        for dataset, watermark in expected_dates.items()
    }

    assert finalize_pipeline(
        second.pipeline_run_id,
        settings,
    ) == expected_watermarks

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        dataset_states = conn.execute(
            """
            SELECT dataset, status, records_loaded, actual_max_date
            FROM metadata.dataset_runs
            WHERE pipeline_run_id = %s
            ORDER BY dataset
            """,
            (second.pipeline_run_id,),
        ).fetchall()

        original_state = conn.execute(
            """
            SELECT status, finished_at
            FROM metadata.pipeline_runs
            WHERE id = %s
            """,
            (second.pipeline_run_id,),
        ).fetchone()

    assert dataset_states == [
        (
            dataset,
            "success",
            expected_counts[dataset],
            expected_dates[dataset],
        )
        for dataset in ("keyrate", "rgbi")
    ]
    assert original_state is not None
    assert original_state[0] == "success"
    assert original_state[1] is not None

    assert finalize_pipeline(
        second.pipeline_run_id,
        settings,
    ) == expected_watermarks

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        repeated_state = conn.execute(
            """
            SELECT status, finished_at
            FROM metadata.pipeline_runs
            WHERE id = %s
            """,
            (second.pipeline_run_id,),
        ).fetchone()

    assert repeated_state == original_state

    # Verify the actual preparation path for the next pipeline.
    third = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-empty-{empty_dataset}-following-{uuid4()}",
    )

    next_rgbi = repo.prepare_dataset_run(
        third.pipeline_run_id,
        "rgbi",
    )
    next_keyrate = repo.prepare_dataset_run(
        third.pipeline_run_id,
        "keyrate",
    )

    assert next_rgbi.requested_start == (
        expected_dates["rgbi"] + timedelta(days=1)
    )
    assert next_keyrate.requested_start == (
        expected_dates["keyrate"] + timedelta(days=1)
    )


def test_initial_empty_pipeline_preserves_initial_start(
    e2e_repository: MetadataRepository,
    e2e_storage: MinioStorage,
    dbt_profiles_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = e2e_repository

    monkeypatch.setenv("DBT_PROJECT_DIR", str(DBT_PROJECT_DIR))
    monkeypatch.setenv("DBT_PROFILES_DIR", str(dbt_profiles_dir))
    monkeypatch.setattr(
        "financial_data.jobs.MINIO_RAW_BUCKET",
        MINIO_BUCKET,
    )

    settings = Mock(spec=RuntimeSettings)
    settings.database_conninfo.return_value = TEST_DB_CONN_STR
    settings.create_storage.return_value = e2e_storage

    pipeline = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-initial-empty-{uuid4()}",
    )

    payload = {
        "history": {
            "columns": ["TRADEDATE", "CLOSE", "CURRENCYID"],
            "data": [],
        },
        "history.cursor": {
            "columns": ["INDEX", "TOTAL", "PAGESIZE"],
            "data": [[0, 0, 100]],
        },
    }
    page = MoexPage(
        raw=json.dumps(payload).encode("utf-8"),
        data=payload,
    )

    # synthetic response: valid data older than the initial start
    html = b"""
    <table>
        <tr><th>Date</th><th>Key Rate</th></tr>
        <tr><td>31.12.2013</td><td>5.50</td></tr>
    </table>
    """

    with(
        patch("financial_data.jobs.MoexClient") as moex_client,
        patch("financial_data.jobs.CbrClient") as cbr_client,
    ):
        moex_client.return_value.fetch_rgbi_page.return_value = page
        cbr_client.return_value.fetch_cbr_page.return_value = html

        for dataset_name in ("rgbi", "keyrate"):
            dataset = repo.prepare_dataset_run(
                pipeline.pipeline_run_id,
                dataset_name,
            )
            assert dataset.requested_start == date(2014, 1, 1)

            ingestion = ingest_dataset(dataset.run_id, settings)
            assert ingestion.objects_saved == 1

            staged = stage_dataset(dataset.run_id, settings)
            assert staged.records_loaded == 0

        moex_client.return_value.fetch_rgbi_page.assert_called_once_with(
            start=0,
        )
        cbr_client.return_value.fetch_cbr_page.assert_called_once_with()

    # real dbt execution must also work without historical rows
    build_dbt(pipeline.pipeline_run_id, settings)

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        table_counts = conn.execute(
            """
            SELECT 'stg.rgbi_history', COUNT(*)
            FROM stg.rgbi_history
            UNION ALL
            SELECT 'stg.keyrate_history', COUNT(*)
            FROM stg.keyrate_history
            UNION ALL
            SELECT 'int.rgbi_history', COUNT(*)
            FROM int.rgbi_history
            UNION ALL
            SELECT 'int.keyrate_history', COUNT(*)
            FROM int.keyrate_history
            UNION ALL
            SELECT 'marts.rgbi_keyrate', COUNT(*)
            FROM marts.rgbi_keyrate
            """
        ).fetchall()

    assert dict(table_counts) == {
        "stg.rgbi_history": 0,
        "stg.keyrate_history": 0,
        "int.rgbi_history": 0,
        "int.keyrate_history": 0,
        "marts.rgbi_keyrate": 0,
    }

    expected_watermarks = {"rgbi": None, "keyrate": None}

    assert finalize_pipeline(
        pipeline.pipeline_run_id,
        settings,
    ) == expected_watermarks

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        dataset_states = conn.execute(
            """
            SELECT dataset, status, records_loaded, actual_max_date
            FROM metadata.dataset_runs
            WHERE pipeline_run_id = %s
            ORDER BY dataset
            """,
            (pipeline.pipeline_run_id,),
        ).fetchall()

        original_state = conn.execute(
            """
            SELECT status, finished_at
            FROM metadata.pipeline_runs
            WHERE id = %s
            """,
            (pipeline.pipeline_run_id,),
        ).fetchone()

    assert dataset_states == [
        ("keyrate", "success", 0, None),
        ("rgbi", "success", 0, None)
    ]
    assert original_state is not None
    assert original_state[0] == "success"
    assert original_state[1] is not None

    # finalization must remain repeatable with null watermarks
    assert finalize_pipeline(
        pipeline.pipeline_run_id,
        settings,
    ) == expected_watermarks

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        repeated_state = conn.execute(
            """
            SELECT status, finished_at
            FROM metadata.pipeline_runs
            WHERE id = %s
            """,
            (pipeline.pipeline_run_id,),
        ).fetchone()

    assert repeated_state == original_state

    following = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-after-initial-empty-{uuid4()}",
    )

    for dataset_name in ("rgbi", "keyrate"):
        dataset = repo.prepare_dataset_run(
            following.pipeline_run_id,
            dataset_name,
        )
        assert dataset.requested_start == date(2014, 1, 1)