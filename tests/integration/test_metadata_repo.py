import subprocess
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path
from typing import Literal
from unittest.mock import Mock, patch
from uuid import uuid4

import psycopg
import pytest
from config import TEST_DB_CONN_STR

from financial_data.config import PIPELINE_NAME as APP_PIPELINE_NAME
from financial_data.ingestion import IngestionMetrics
from financial_data.jobs import build_dbt, ingest_dataset, stage_dataset
from financial_data.locking import DbtBuildBusyError, dbt_build_lock
from financial_data.metadata_repo import MetadataRepository, PipelineInfo
from financial_data.runtime import RuntimeSettings
from financial_data.staging import KeyrateStagingLoader, StagingMetrics
from financial_data.storage import MinioStorage

PIPELINE_NAME = 'financial_test'


@pytest.fixture(autouse=True)
def clear_metadata_tables(ensure_test_database) -> Iterator[None]:
    """
    фикстура чистит таблицы из metadata перед и после каждого теста
    """

    def _truncate_tables():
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

    _truncate_tables()
    yield
    _truncate_tables()


def test_create_pipeline_run(metadata_repo) -> None:
    """
    Pipeline run успешно создается
    """
    result = metadata_repo.create_pipeline_run(PIPELINE_NAME)

    assert isinstance(result, PipelineInfo)
    assert result.pipeline_run_id > 0
    assert result.pipeline_run_date is not None

def test_create_pipeline_run_persists_data(metadata_repo) -> None:
    """
    Pipeline run успешно создается с корректными pipeline_name и status
    """
    pipeline_run = metadata_repo.create_pipeline_run(PIPELINE_NAME)

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT pipeline_name, status
                  FROM metadata.pipeline_runs
                 WHERE id = %s
                """,
            (pipeline_run.pipeline_run_id,)
        )
        result = cur.fetchone()

    assert result == (PIPELINE_NAME, 'running')

def test_create_dataset_run(metadata_repo) -> None:
    """
    Dataset run успешно создается с корректными ipeline_run_id, dataset, requested_start и status 
    """
    pipeline = metadata_repo.create_pipeline_run(PIPELINE_NAME)

    requested_start = date(2014, 1, 1)

    run_id = metadata_repo.create_dataset_run(
        pipeline_run_id=pipeline.pipeline_run_id,
        dataset='rgbi',
        requested_start=requested_start
    )

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT pipeline_run_id, dataset, requested_start, status
                  FROM metadata.dataset_runs
                 WHERE id = %s
                """,
            (run_id,)
        )
        result = cur.fetchone()

    assert result == (
        pipeline.pipeline_run_id,
        'rgbi',
        requested_start,
        'running'
    )

def test_determine_date_start_returns_default_for_new_dataset(metadata_repo) -> None:
    """
    determine_date_start возвращает дефолтную дату, если в dataset_runs нет датасета
    """
    result = metadata_repo.determine_date_start('rgbi')

    assert result == date(2014, 1, 1)

def test_determine_date_start_returns_day_after_last_success(metadata_repo) -> None:
    """
    determine_date_start возвращает actual_max_date + 1 day
    """
    pipeline = metadata_repo.create_pipeline_run(PIPELINE_NAME)

    run_id = metadata_repo.create_dataset_run(
        pipeline_run_id=pipeline.pipeline_run_id,
        dataset='rgbi',
        requested_start=date(2014, 1, 1)
    )

    metadata_repo.finish_dataset_run(
        run_id=run_id,
        actual_max_date=date(2026, 9, 10)
    )

    result = metadata_repo.determine_date_start('rgbi')

    assert result == date(2026, 9, 11)

def test_determine_date_start_ignores_failed_runs(metadata_repo) -> None:
    """
    determine_date_start игнорирует dataset runs в статусе error
    """
    pipeline = metadata_repo.create_pipeline_run(PIPELINE_NAME)

    run_id = metadata_repo.create_dataset_run(
        pipeline_run_id=pipeline.pipeline_run_id,
        dataset='rgbi',
        requested_start=date(2014, 1, 1)
    )

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                UPDATE metadata.dataset_runs
                   SET status = 'error',
                       actual_max_date = now()
                 WHERE id = %s
                """,
            (run_id,)
        )

    result = metadata_repo.determine_date_start('rgbi')

    assert result == date(2014, 1, 1)

def test_finish_pipeline_step_success(metadata_repo):
    """
    finish_pipeline_step happy path
    """
    pipeline = metadata_repo.create_pipeline_run(PIPELINE_NAME)

    step_id = metadata_repo.start_pipeline_step(
        pipeline_run_id=pipeline.pipeline_run_id,
        step_name='ingestion_rgbi',
        step_type='ingestion'
    )

    metadata_repo.finish_pipeline_step(
        step_id=step_id,
        status='success',
        records_in=100,
        records_out=95
    )

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT status, records_in, records_out, error, finished_at
                  FROM metadata.pipeline_steps
                 WHERE id = %s
                """,
            (step_id,)
        )
        result = cur.fetchone()

    assert result[0] == 'success'
    assert result[1] == 100
    assert result[2] == 95
    assert result[3] is None
    assert result[4] is not None

@pytest.mark.parametrize(
    ('status'),
    [
        ('success'),
        ('error')
    ]
)
def test_finish_pipeline_step_cannot_finish_not_running_step(metadata_repo, status) -> None:
    """
    finish_pipeline_step raises ValueError когда пытаешься завершить step не в статусе running
    """
    pipeline = metadata_repo.create_pipeline_run(PIPELINE_NAME)

    step_id = metadata_repo.start_pipeline_step(
        pipeline_run_id=pipeline.pipeline_run_id,
        step_name='ingestion_rgbi',
        step_type='ingestion'
    )

    metadata_repo.finish_pipeline_step(
        step_id=step_id,
        status=status
    )

    with pytest.raises(ValueError):
        metadata_repo.finish_pipeline_step(
            step_id=step_id,
            status=status
        )

def test_finish_pipeline_run_is_success_when_all_steps_succeed(metadata_repo) -> None:
    """
    finish_pipeline_run завершается со статусом success, если все steps завершились success 
    """
    pipeline = metadata_repo.create_pipeline_run(PIPELINE_NAME)

    step1 = metadata_repo.start_pipeline_step(
        pipeline_run_id=pipeline.pipeline_run_id,
        step_name='ingestion_rgbi',
        step_type='ingestion'
    )

    step2 = metadata_repo.start_pipeline_step(
        pipeline_run_id=pipeline.pipeline_run_id,
        step_name='staging_rgbi',
        step_type='staging'
    )

    metadata_repo.finish_pipeline_step(step1, 'success')
    metadata_repo.finish_pipeline_step(step2, 'success')

    metadata_repo.finish_pipeline_run(pipeline.pipeline_run_id)

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT status, error, finished_at
                  FROM metadata.pipeline_runs
                 WHERE id = %s
                """,
            (pipeline.pipeline_run_id,)
        )
        res = cur.fetchone()

    assert res[0] == 'success'
    assert res[1] == ''
    assert res[2] is not None

def test_finish_pipeline_run_error_if_step_fails(metadata_repo) -> None:
    """
    finish_pipeline_run завершается с error если хотя бы один step завершился c error
    """
    pipeline = metadata_repo.create_pipeline_run(PIPELINE_NAME)

    success_step = metadata_repo.start_pipeline_step(
        pipeline.pipeline_run_id,
        'ingestion_rgbi',
        'ingestion'
    )

    error_step = metadata_repo.start_pipeline_step(
        pipeline.pipeline_run_id,
        'staging_rgbi',
        'staging'
    )

    metadata_repo.finish_pipeline_step(
        step_id=success_step,
        status='success'
    )

    metadata_repo.finish_pipeline_step(
        step_id=error_step,
        status='error',
        error='staging error'
    )

    metadata_repo.finish_pipeline_run(pipeline.pipeline_run_id)

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT status, error, finished_at
                  FROM metadata.pipeline_runs
                 WHERE id = %s
                """,
            (pipeline.pipeline_run_id,)
        )
        res = cur.fetchone()

    assert res[0] == 'error'
    assert res[1] == 'staging error'
    assert res[2] is not None

def test_finish_pipeline_run_is_running_when_step_is_running(metadata_repo) -> None:
    """
    finish_pipeline_run завершает run со статусом running, если какой то из steps в running
    """
    pipeline = metadata_repo.create_pipeline_run(PIPELINE_NAME)

    metadata_repo.start_pipeline_step(
        pipeline.pipeline_run_id,
        'ingestion_rgbi',
        'ingestion'
    )

    metadata_repo.finish_pipeline_run(pipeline.pipeline_run_id)

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT status, finished_at
                  FROM metadata.pipeline_runs
                 WHERE id = %s
                """,
            (pipeline.pipeline_run_id,)
        )
        res = cur.fetchone()

    assert res[0] == 'running'
    assert res[1] is not None

def test_finish_pipeline_run_raises_when_no_steps(metadata_repo) -> None:
    """
    finish_pipeline_run райзит ValueError если не нашел pipeline steps 
    """
    pipeline = metadata_repo.create_pipeline_run(PIPELINE_NAME)

    with pytest.raises(
        ValueError,
        match=f'Pipeline run {pipeline.pipeline_run_id} was not finished, no pipeline steps found'
    ):
        metadata_repo.finish_pipeline_run(pipeline.pipeline_run_id)

def test_add_ingestion_metrics(metadata_repo) -> None:
    """
    add_ingestion_metrics happy path
    """
    bucket = 'raw'
    prefix = '/moex/rgbi/ingestion_date=2026-09-10/run_id=1'
    objects_cnt = 15

    pipeline = metadata_repo.create_pipeline_run(PIPELINE_NAME)

    run_id = metadata_repo.create_dataset_run(
        pipeline_run_id=pipeline.pipeline_run_id,
        dataset='rgbi',
        requested_start=date(2014, 1, 1)
    )

    metrics = IngestionMetrics(
        run_id=run_id,
        bucket=bucket,
        objects_prefix=prefix,
        objects_saved=objects_cnt
    )

    metadata_repo.add_ingestion_metrics(metrics)

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT minio_bucket, minio_prefix, objects_saved
                  FROM metadata.dataset_runs
                 WHERE id = %s
                """,
            (run_id,)
        )
        res = cur.fetchone()

    assert res[0] == bucket
    assert res[1] == prefix
    assert res[2] == objects_cnt

def test_add_ingestion_metrics_raises_when_no_dataset_run(metadata_repo) -> None:
    """
    add_ingestion_metrics райзит ValueError если не нашел dataset run
    """
    run_id = 999999

    metrics = IngestionMetrics(
        run_id=run_id,
        bucket='raw',
        objects_prefix='/moex/some/prefix',
        objects_saved=1
    )

    with pytest.raises(
        ValueError,
        match=f'Metrics for {run_id} dataset run were not added'
    ):
        metadata_repo.add_ingestion_metrics(metrics)

def test_add_staging_metrics(metadata_repo) -> None:
    """
    add_staging_metrics happy path
    """
    loaded = 100

    pipeline = metadata_repo.create_pipeline_run(PIPELINE_NAME)

    run_id = metadata_repo.create_dataset_run(
        pipeline_run_id=pipeline.pipeline_run_id,
        dataset='rgbi',
        requested_start=date(2026, 1, 1)
    )

    metrics = StagingMetrics(
        run_id=run_id,
        records_loaded=loaded
    )

    metadata_repo.add_staging_metrics(metrics)

    with psycopg.connect(TEST_DB_CONN_STR) as conn, conn.cursor() as cur:
        cur.execute(
            """
                SELECT records_loaded
                  FROM metadata.dataset_runs
                 WHERE id = %s
                """,
            (run_id,)
        )
        res = cur.fetchone()

    assert res[0] == loaded

def test_add_staging_metrics_raises_when_no_dataset_run(metadata_repo) -> None:
    """
    add_staging_metrics райзит ValueError если не находит dataset run
    """
    run_id = 999999

    metrics = StagingMetrics(
        run_id=run_id,
        records_loaded=150
    )

    with pytest.raises(
        ValueError,
        match=f'Metrics for {run_id} dataset run were not added'
    ):
        metadata_repo.add_staging_metrics(metrics)


@pytest.mark.parametrize("concurrent", [False, True])
def test_request_key_creates_one_pipeline_run(concurrent: bool) -> None:
    request_key = f"test-{uuid4()}"
    repository = MetadataRepository(TEST_DB_CONN_STR)

    def start():
        return repository.get_or_create_pipeline_run(
            pipeline_name=PIPELINE_NAME,
            request_key=request_key,
        )

    try:
        if concurrent:
            with ThreadPoolExecutor(max_workers=2) as executor:
                futures = [executor.submit(start) for _ in range(2)]
                results = [future.result() for future in futures]
        else:
            results = [start(), start()]

        assert results[0] == results[1]

        with (
            psycopg.connect(TEST_DB_CONN_STR) as conn,
            conn.cursor() as cur,
        ):
            cur.execute(
                """
                SELECT COUNT(*)
                FROM metadata.pipeline_runs
                WHERE pipeline_name = %s
                  AND request_key = %s
                """,
                (PIPELINE_NAME, request_key),
            )
            assert cur.fetchone() == (1,)
    finally:
        with (
            psycopg.connect(TEST_DB_CONN_STR) as conn,
            conn.cursor() as cur,
        ):
            cur.execute(
                """
                DELETE FROM metadata.pipeline_runs
                WHERE pipeline_name = %s
                  AND request_key = %s
                """,
                (PIPELINE_NAME, request_key),
            )


def test_step_claim_retry_and_completed_step() -> None:
    repository = MetadataRepository(TEST_DB_CONN_STR)
    pipeline = repository.get_or_create_pipeline_run(
        pipeline_name=PIPELINE_NAME,
        request_key=f"test-claim-{uuid4()}",
    )
    pipeline_id = pipeline.pipeline_run_id

    try:
        first = repository.claim_pipeline_step(
            pipeline_id,
            "ingestion_rgbi",
            "ingestion",
        )

        assert not first.already_completed
        assert first.attempt_id is not None

        # a running step cannot be claimed again
        with pytest.raises(ValueError, match="already running"):
            repository.claim_pipeline_step(
                pipeline_id,
                "ingestion_rgbi",
                "ingestion",
            )

        # simulate the first attempt reporting failure
        repository.finish_claimed_step(
            step_id=first.step_id,
            attempt_id=first.attempt_id,
            status="error",
            error="Temporary source failure",
        )

        second = repository.claim_pipeline_step(
            pipeline_id,
            "ingestion_rgbi",
            "ingestion",
        )

        assert second.step_id == first.step_id
        assert second.attempt_id is not None
        assert second.attempt_id != first.attempt_id
        assert not second.already_completed

        # the old attempt cannot complete or fail the new attempt
        stale_statuses: tuple[
            Literal["success", "error"], ...
        ] = ("success", "error")

        for stale_status in stale_statuses:
            with pytest.raises(ValueError, match="not running under"):
                repository.finish_claimed_step(
                    step_id=first.step_id,
                    attempt_id=first.attempt_id,
                    status=stale_status,
                )

        # rejected updates must leave the new attempt unchanged
        with(
            psycopg.connect(TEST_DB_CONN_STR) as conn,
            conn.cursor() as cur,
        ):
            cur.execute(
                """
                SELECT status, attempt_id, attempt_count, finished_at
                FROM metadata.pipeline_steps
                WHERE id = %s
                """,
                (second.step_id,),
            )
            assert cur.fetchone() == (
                'running',
                second.attempt_id,
                2,
                None,
            )

        repository.finish_claimed_step(
            step_id=second.step_id,
            attempt_id=second.attempt_id,
            status="success",
        )

        completed = repository.claim_pipeline_step(
            pipeline_id,
            "ingestion_rgbi",
            "ingestion",
        )

        assert completed.step_id == first.step_id
        assert completed.already_completed
        assert completed.attempt_id is None

        with (
            psycopg.connect(TEST_DB_CONN_STR) as conn,
            conn.cursor() as cur,
        ):
            cur.execute(
                """
                SELECT status, attempt_count
                FROM metadata.pipeline_steps
                WHERE id = %s
                """,
                (first.step_id,),
            )
            assert cur.fetchone() == ("success", 2)

    finally:
        with (
            psycopg.connect(TEST_DB_CONN_STR) as conn,
            conn.cursor() as cur,
        ):
            cur.execute(
                """
                DELETE FROM metadata.pipeline_steps
                WHERE pipeline_run_id = %s
                """,
                (pipeline_id,),
            )
            cur.execute(
                """
                DELETE FROM metadata.pipeline_runs WHERE id = %s
                """,
                (pipeline_id,),
            )


def test_ingestion_completion_is_atomic_and_rejects_stale_attempt() -> None:
    repository = MetadataRepository(TEST_DB_CONN_STR)
    pipeline = repository.get_or_create_pipeline_run(
        pipeline_name=PIPELINE_NAME,
        request_key=f"test-ingestion-completion-{uuid4()}",
    )
    pipeline_id = pipeline.pipeline_run_id

    try:
        dataset_id = repository.create_dataset_run(
            pipeline_run_id=pipeline_id,
            dataset="rgbi",
            requested_start=date(2014, 1, 1),
        )

        first = repository.claim_pipeline_step(
            pipeline_id,
            "ingestion_rgbi",
            "ingestion",
        )
        assert first.attempt_id is not None

        repository.finish_claimed_step(
            step_id=first.step_id,
            attempt_id=first.attempt_id,
            status="error",
            error="Temporary failure",
        )

        second = repository.claim_pipeline_step(
            pipeline_id,
            "ingestion_rgbi",
            "ingestion",
        )
        assert second.attempt_id is not None

        valid_result = IngestionMetrics(
            run_id=dataset_id,
            bucket="raw",
            objects_prefix=f"test/attempt_id={second.attempt_id}",
            objects_saved=2,
        )

        # as old attempt cannot publish its result
        with pytest.raises(ValueError, match="not running"):
            repository.complete_ingestion(
                step_id=first.step_id,
                attempt_id=first.attempt_id,
                result=valid_result,
            )

        # a mismatched dataset must roll back the step's success update
        invalid_result = IngestionMetrics(
            run_id=-1,
            bucket="raw",
            objects_prefix="test/invalid",
            objects_saved=2,
        )

        with pytest.raises(ValueError, match="does not match"):
            repository.complete_ingestion(
                step_id=second.step_id,
                attempt_id=second.attempt_id,
                result=invalid_result,
            )

        with (
            psycopg.connect(TEST_DB_CONN_STR) as conn,
            conn.cursor() as cur,
        ):
            cur.execute(
                """
                SELECT status, finished_at
                FROM metadata.pipeline_steps
                WHERE id = %s
                """,
                (second.step_id,),
            )
            assert cur.fetchone() == ('running', None)

            cur.execute(
                """
                SELECT minio_bucket, minio_prefix, objects_saved
                FROM metadata.dataset_runs
                WHERE id = %s
                """,
                (dataset_id,),
            )
            assert cur.fetchone() == (None, None, None)

        repository.complete_ingestion(
            step_id=second.step_id,
            attempt_id=second.attempt_id,
            result=valid_result,
        )

        with (
            psycopg.connect(TEST_DB_CONN_STR) as conn,
            conn.cursor() as cur,
        ):
            cur.execute(
                """
                SELECT s.status,
                       d.minio_bucket,
                       d.minio_prefix,
                       d.objects_saved
                FROM metadata.pipeline_steps s
                JOIN metadata.dataset_runs d
                  ON s.pipeline_run_id = d.pipeline_run_id
                WHERE s.id = %s
                  AND d.id = %s
                """,
                (second.step_id, dataset_id),
            )
            assert cur.fetchone() == (
                "success",
                valid_result.bucket,
                valid_result.objects_prefix,
                valid_result.objects_saved
            )

    finally:
        with(
            psycopg.connect(TEST_DB_CONN_STR) as conn,
            conn.cursor() as cur,
        ):
            cur.execute(
                """
                DELETE FROM metadata.pipeline_steps
                WHERE pipeline_run_id = %s
                """,
                (pipeline_id,),
            )
            cur.execute(
                """
                DELETE FROM metadata.dataset_runs
                WHERE pipeline_run_id = %s
                """,
                (pipeline_id,),
            )
            cur.execute(
                """
                DELETE FROM metadata.pipeline_runs
                WHERE id = %s
                """,
                (pipeline_id,),
            )


def test_ingestion_job_retries_failed_attempt() -> None:
    repo = MetadataRepository(TEST_DB_CONN_STR)

    settings = Mock(spec=RuntimeSettings)
    settings.database_conninfo.return_value = TEST_DB_CONN_STR

    pipeline = repo.get_or_create_pipeline_run(
        PIPELINE_NAME,
        f"test-ingestion-retry-{uuid4()}",
    )
    pipeline_id = pipeline.pipeline_run_id

    attempted_prefixes: list[str] = []

    try:
        dataset = repo.prepare_dataset_run(pipeline_id, "keyrate")
        dataset_id = dataset.run_id

        def simulate_ingestion(
            *args,
            attempt_id,
            **kwargs,
        ) -> IngestionMetrics:
            prefix = (
                f"cbr/keyrate/run_id={dataset_id}"
                f"/attempt_id={attempt_id}"
            )
            attempted_prefixes.append(prefix)

            if len(attempted_prefixes) == 1:
                raise RuntimeError("Simulated ingestion failure")

            return IngestionMetrics(
                run_id=dataset_id,
                bucket="raw",
                objects_prefix=prefix,
                objects_saved=1,
            )

        with (
            patch("financial_data.jobs.CbrClient"),
            patch(
                "financial_data.jobs.CbrKeyrateIngestion.run",
                side_effect=simulate_ingestion,
            ) as ingestion_run,
        ):
            # first attempt fails
            with pytest.raises(
                RuntimeError,
                match="Simulated ingestion failure",
            ):
                ingest_dataset(dataset_id, settings)

            with psycopg.connect(TEST_DB_CONN_STR) as conn:
                failed_step = conn.execute(
                    """
                    SELECT status, attempt_id, attempt_count, error
                    FROM metadata.pipeline_steps
                    WHERE pipeline_run_id = %s
                      AND step_name = 'ingestion_keyrate'
                    """,
                    (pipeline_id,),
                ).fetchone()

                unpublished = conn.execute(
                    """
                    SELECT minio_bucket, minio_prefix, objects_saved
                    FROM metadata.dataset_runs
                    WHERE id = %s
                    """,
                    (dataset_id,),
                ).fetchone()

            assert failed_step is not None
            assert failed_step[0] == "error"
            assert failed_step[1] is not None
            assert failed_step[2] == 1
            assert "Simulated ingestion failure" in failed_step[3]
            assert unpublished == (None, None, None)

            # retry succeeds under a new attempt
            result = ingest_dataset(dataset_id, settings)

            with psycopg.connect(TEST_DB_CONN_STR) as conn:
                completed_step = conn.execute(
                    """
                    SELECT status, attempt_id, attempt_count, error
                    FROM metadata.pipeline_steps
                    WHERE pipeline_run_id = %s
                        AND step_name = 'ingestion_keyrate'
                    """,
                    (pipeline_id,),
                ).fetchone()

            assert completed_step is not None
            assert completed_step[0] == "success"
            assert completed_step[1] != failed_step[1]
            assert completed_step[2] == 2
            assert completed_step[3] is None

            assert len(attempted_prefixes) == 2
            assert attempted_prefixes[0] != attempted_prefixes[1]
            assert result.objects_prefix == attempted_prefixes[1]
            assert repo.get_completed_ingestion(dataset_id) == result

            # repeating a completed operation reuses its result
            repeated_result = ingest_dataset(dataset_id, settings)

            assert repeated_result == result
            assert ingestion_run.call_count == 2

    finally:
        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            conn.execute(
                """
                DELETE FROM metadata.pipeline_steps
                WHERE pipeline_run_id = %s
                """,
                (pipeline_id,),
            )
            conn.execute(
                """
                DELETE FROM metadata.dataset_runs
                WHERE pipeline_run_id = %s
                """,
                (pipeline_id,),
            )
            conn.execute(
                "DELETE FROM metadata.pipeline_runs WHERE id = %s",
                (pipeline_id,),
            )


@pytest.mark.parametrize("fail_after_write", [False, True])
@pytest.mark.parametrize("row_count", [0, 1])
def test_complete_staging_is_atomic(
    fail_after_write: bool,
    row_count: int,
) -> None:
    repo = MetadataRepository(TEST_DB_CONN_STR)
    pipeline = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-staging-atomic-{uuid4()}"
    )
    pipeline_id = pipeline.pipeline_run_id
    dataset_id = None

    try:
        dataset = repo.prepare_dataset_run(pipeline_id, "keyrate")
        dataset_id = dataset.run_id

        claim = repo.claim_pipeline_step(
            pipeline_id,
            "staging_keyrate",
            "staging",
        )
        assert claim.attempt_id is not None

        # existing rows must survive if replacement fails
        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            conn.execute(
                """
                INSERT INTO stg.keyrate_history
                    (run_id, trade_date, keyrate)
                VALUES (%s, '01.01.2026', '16.00')
                """,
                (dataset_id,),
            )

        loader = KeyrateStagingLoader(
            run_id=dataset_id,
            storage=Mock(spec=MinioStorage),
            bucket="raw",
            prefix="test",
            db_conn_str=TEST_DB_CONN_STR,
        )
        rows = (
            [(dataset_id, "02.01.2026", "16.50")]
            if row_count == 1
            else []
        )

        def write_rows(cur):
            result = loader.write_rows(cur, rows)

            if fail_after_write:
                raise RuntimeError("Failure after staging write")

            return result

        if fail_after_write:
            with pytest.raises(
                RuntimeError,
                match="Failure after staging write"
            ):
                repo.complete_staging(
                    claim.step_id,
                    claim.attempt_id,
                    dataset_id,
                    write_rows,
                )

        else:
            result = repo.complete_staging(
                claim.step_id,
                claim.attempt_id,
                dataset_id,
                write_rows,
            )
            assert result == StagingMetrics(
                run_id=dataset_id,
                records_loaded=row_count,
            )

            assert repo.get_completed_staging(dataset_id) == result

        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            stored_rows = conn.execute(
                """
                SELECT trade_date, keyrate
                FROM stg.keyrate_history
                WHERE run_id = %s
                """,
                (dataset_id,),
            ).fetchall()

            metadata = conn.execute(
                """
                SELECT d.records_loaded, s.status, s.records_out
                FROM metadata.dataset_runs d
                JOIN metadata.pipeline_steps s
                  ON d.pipeline_run_id = s.pipeline_run_id
                 AND s.step_name = 'staging_keyrate'
                WHERE d.id = %s
                """,
                (dataset_id,),
            ).fetchone()

        if fail_after_write:
            assert stored_rows == [("01.01.2026", "16.00")]
            assert metadata == (None, "running", None)
        else:
            expected_rows = [
                (trade_date, keyrate)
                for _, trade_date, keyrate in rows
            ]

            assert stored_rows == expected_rows
            assert metadata == (row_count, "success", row_count)

    finally:
        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            if dataset_id is not None:
                conn.execute(
                    "DELETE FROM stg.keyrate_history WHERE run_id = %s",
                    (dataset_id,),
                )

            conn.execute(
                """
                DELETE FROM metadata.pipeline_steps
                WHERE pipeline_run_id = %s
                """,
                (pipeline_id,),
            )
            conn.execute(
                """
                DELETE FROM metadata.dataset_runs
                WHERE pipeline_run_id = %s
                """,
                (pipeline_id,),
            )
            conn.execute(
                "DELETE FROM metadata.pipeline_runs WHERE id = %s",
                (pipeline_id,),
            )


def test_complete_staging_rejects_stale_attempt() -> None:
    repo = MetadataRepository(TEST_DB_CONN_STR)
    pipeline = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-staging-stale-attempt-{uuid4()}",
    )
    pipeline_id = pipeline.pipeline_run_id

    try:
        dataset = repo.prepare_dataset_run(pipeline_id, "keyrate")

        first_claim = repo.claim_pipeline_step(
            pipeline_run_id=pipeline_id,
            step_name="staging_keyrate",
            step_type="staging",
        )
        assert first_claim.attempt_id is not None

        repo.finish_claimed_step(
            step_id=first_claim.step_id,
            attempt_id=first_claim.attempt_id,
            status="error",
            error="Simulated first-attempt failure",
        )

        second_claim = repo.claim_pipeline_step(
            pipeline_run_id=pipeline_id,
            step_name="staging_keyrate",
            step_type="staging",
        )
        assert second_claim.attempt_id is not None
        assert second_claim.step_id == first_claim.step_id
        assert second_claim.attempt_id != first_claim.attempt_id

        write_rows = Mock(
            side_effect=AssertionError(
                "A stale attempt must not execute the writer"
            )
        )

        with pytest.raises(ValueError, match="not running under attempt"):
            repo.complete_staging(
                step_id=first_claim.step_id,
                attempt_id=first_claim.attempt_id,
                dataset_run_id=dataset.run_id,
                write_rows=write_rows,
            )

        write_rows.assert_not_called()

        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            step = conn.execute(
                """
                SELECT status,
                       attempt_id,
                       attempt_count,
                       records_out,
                       finished_at,
                       error
                FROM metadata.pipeline_steps
                WHERE id = %s
                """,
                (second_claim.step_id,),
            ).fetchone()

            dataset_metrics = conn.execute(
                """
                SELECT records_loaded
                FROM metadata.dataset_runs
                WHERE id = %s
                """,
                (dataset.run_id,),
            ).fetchone()

        assert step == (
            "running",
            second_claim.attempt_id,
            2,
            None,
            None,
            None,
        )
        assert dataset_metrics == (None,)

    finally:
        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            conn.execute(
                """
                DELETE FROM metadata.pipeline_steps
                WHERE pipeline_run_id = %s
                """,
                (pipeline_id,),
            )
            conn.execute(
                """
                DELETE FROM metadata.dataset_runs
                WHERE pipeline_run_id = %s
                """,
                (pipeline_id,),
            )
            conn.execute(
                "DELETE FROM metadata.pipeline_runs WHERE id = %s",
                (pipeline_id,),
            )


def test_staging_job_retries_failed_attempt() -> None:
    repo = MetadataRepository(TEST_DB_CONN_STR)
    pipeline = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-staging-job-retry-{uuid4()}",
    )
    pipeline_id = pipeline.pipeline_run_id
    dataset_id = None

    try:
        dataset = repo.prepare_dataset_run(pipeline_id, "keyrate")
        dataset_id = dataset.run_id
        prefix = f"test/keyrate/run_id={dataset_id}"

        # set up a successfully completed ingestion
        ingestion_claim = repo.claim_pipeline_step(
            pipeline_run_id=pipeline_id,
            step_name="ingestion_keyrate",
            step_type="ingestion",
        )
        assert ingestion_claim.attempt_id is not None

        repo.complete_ingestion(
            step_id=ingestion_claim.step_id,
            attempt_id=ingestion_claim.attempt_id,
            result=IngestionMetrics(
                run_id=dataset_id,
                bucket="raw",
                objects_prefix=prefix,
                objects_saved=1,
            )
        )

        storage = Mock(spec=MinioStorage)

        # each attempt needs a fresh iterator
        storage.list_objects.side_effect = lambda **kwargs: iter(
            [f"{prefix}/part-0000.html"]
        )
        storage.get.return_value = b"""
            <table>
                <tr><th>Date</th><th>Key Rate</th></tr>
                <tr><td>01.01.2026</td><td>16.00</td></tr>
                <tr><td>02.01.2026</td><td>16.50</td></tr>
            </table>
        """

        settings = Mock(spec=RuntimeSettings)
        settings.database_conninfo.return_value = TEST_DB_CONN_STR
        settings.create_storage.return_value = storage

        original_write_rows = KeyrateStagingLoader.write_rows

        def write_then_fail(loader, cur, rows):
            original_write_rows(loader, cur, rows)
            raise RuntimeError("Simulate failure after staging write")

        # first attempt: actual inserts happen, then the transaction fails
        with (
            patch.object(
                KeyrateStagingLoader,
                "write_rows",
                new=write_then_fail,
            ),
            pytest.raises(
                RuntimeError,
                match="Simulate failure after staging write",
            )
        ):
            stage_dataset(dataset_id, settings)

        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            failed_step = conn.execute(
                """
                SELECT status, attempt_id, attempt_count, error
                FROM metadata.pipeline_steps
                WHERE pipeline_run_id = %s
                  AND step_name = 'staging_keyrate'
                """,
                (pipeline_id,),
            ).fetchone()

            stored_count = conn.execute(
                """
                SELECT COUNT(*)
                FROM stg.keyrate_history
                WHERE run_id = %s
                """,
                (dataset_id,),
            ).fetchone()

            dataset_metrics = conn.execute(
                """
                SELECT records_loaded
                FROM metadata.dataset_runs
                WHERE id = %s
                """,
                (dataset_id,),
            ).fetchone()

        assert failed_step is not None
        assert failed_step[0] == "error"
        assert failed_step[1] is not None
        assert failed_step[2] == 1
        assert "Simulate failure after staging write" in failed_step[3]
        assert stored_count == (0,)
        assert dataset_metrics == (None,)

        # second attempt: the original writer is restored
        result = stage_dataset(dataset_id, settings)

        assert result == StagingMetrics(
            run_id=dataset_id,
            records_loaded=2,
        )
        assert repo.get_completed_staging(dataset_id) == result

        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            completed_step = conn.execute(
                """
                SELECT status, attempt_id, attempt_count,
                       records_out, finished_at, error
                FROM metadata.pipeline_steps
                WHERE pipeline_run_id = %s
                  AND step_name = 'staging_keyrate'
                """,
                (pipeline_id,),
            ).fetchone()

            stored_rows = conn.execute(
                """
                SELECT trade_date, keyrate
                FROM stg.keyrate_history
                WHERE run_id = %s
                """,
                (dataset_id,)
            ).fetchall()

        assert completed_step is not None
        assert completed_step[0] == "success"
        assert completed_step[1] != failed_step[1]
        assert completed_step[2] == 2
        assert completed_step[3] == 2
        assert completed_step[4] is not None
        assert completed_step[5] is None

        assert stored_rows == [
            ("01.01.2026", "16.00"),
            ("02.01.2026", "16.50"),
        ]

        # third call: reuse the saved result without reading or writing
        storage.reset_mock()
        settings.create_storage.reset_mock()

        with patch.object(
            KeyrateStagingLoader,
            "write_rows",
            side_effect=AssertionError(
                "Completed staging must not write again"
            ),
        ) as writer:
            repeated_result = stage_dataset(dataset_id, settings)

        assert repeated_result == result
        settings.create_storage.assert_not_called()
        storage.list_objects.assert_not_called()
        storage.get.assert_not_called()
        writer.assert_not_called()

        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            repeated_step = conn.execute(
                """
                SELECT status, attempt_id, attempt_count,
                       records_out, finished_at, error
                FROM metadata.pipeline_steps
                WHERE pipeline_run_id = %s
                  AND step_name = 'staging_keyrate'
                """,
                (pipeline_id,),
            ).fetchone()

            assert repeated_step == completed_step

    finally:
        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            if dataset_id is not None:
                conn.execute(
                    "DELETE FROM stg.keyrate_history WHERE run_id = %s",
                    (dataset_id,),
                )

            conn.execute(
                """
                DELETE FROM metadata.pipeline_steps
                WHERE pipeline_run_id = %s
                """,
                (pipeline_id,),
            )
            conn.execute(
                """
                DELETE FROM metadata.dataset_runs
                WHERE pipeline_run_id = %s
                """,
                (pipeline_id,),
            )
            conn.execute(
                "DELETE FROM metadata.pipeline_runs WHERE id = %s",
                (pipeline_id,),
            )


@pytest.mark.parametrize(
    "step_status",
    ["running", "error", "success"],
)
def test_unfinalized_dbt_build_blocks_other_pipeline(
    step_status: str,
) -> None:
    repo = MetadataRepository(TEST_DB_CONN_STR)
    pipeline_ids: list[int] = []

    try:
        first = repo.get_or_create_pipeline_run(
            APP_PIPELINE_NAME,
            f"test-build-owner-{uuid4()}",
        )
        pipeline_ids.append(first.pipeline_run_id)

        second = repo.get_or_create_pipeline_run(
            APP_PIPELINE_NAME,
            f"test-build-contender-{uuid4()}",
        )
        pipeline_ids.append(second.pipeline_run_id)

        # a pipeline without a dbt step does not block another build
        repo.require_no_other_unfinalized_dbt_build(
            second.pipeline_run_id
        )

        claim = repo.claim_pipeline_step(
            pipeline_run_id=first.pipeline_run_id,
            step_name="dbt_build",
            step_type="transformation",
        )
        assert claim.attempt_id is not None

        if step_status == "error":
            repo.finish_claimed_step(
                step_id=claim.step_id,
                attempt_id=claim.attempt_id,
                status="error",
                error="Simulated build failure",
            )
        elif step_status == "success":
            repo.finish_claimed_step(
                step_id=claim.step_id,
                attempt_id=claim.attempt_id,
                status="success",
            )

        # the owner can proceed with its own recovery
        repo.require_no_other_unfinalized_dbt_build(
            first.pipeline_run_id
        )

        # another pipeline must wait for recovery/finalization
        with pytest.raises(ValueError, match="unfinalized dbt build"):
            repo.require_no_other_unfinalized_dbt_build(
                second.pipeline_run_id
            )

        # construct finalized metadata to test this guard's release
        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            conn.execute(
                """
                UPDATE metadata.pipeline_steps
                SET status = 'success',
                    finished_at = now(),
                    error = NULL
                WHERE id = %s
                """,
                (claim.step_id,),
            )
            conn.execute(
                """
                UPDATE metadata.pipeline_runs
                SET status = 'success',
                    finished_at = now()
                WHERE id = %s
                """,
                (first.pipeline_run_id,),
            )

        repo.require_no_other_unfinalized_dbt_build(
            second.pipeline_run_id
        )

    finally:
        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            for pipeline_id in pipeline_ids:
                conn.execute(
                    """
                    DELETE FROM metadata.pipeline_steps
                    WHERE pipeline_run_id = %s
                    """,
                    (pipeline_id,),
                )
                conn.execute(
                    """
                    DELETE FROM metadata.pipeline_runs
                    WHERE id = %s
                    """,
                    (pipeline_id,),
                )


def test_build_dbt_rejection_does_not_create_claim() -> None:
    repo = MetadataRepository(TEST_DB_CONN_STR)
    pipeline_ids: list[int] = []

    settings = Mock(spec=RuntimeSettings)
    settings.database_conninfo.return_value = TEST_DB_CONN_STR

    try:
        owner = repo.get_or_create_pipeline_run(
            APP_PIPELINE_NAME,
            f"test-dbt-owner-{uuid4()}",
        )
        pipeline_ids.append(owner.pipeline_run_id)

        contender = repo.get_or_create_pipeline_run(
            APP_PIPELINE_NAME,
            f"test-dbt-contender-{uuid4()}",
        )
        pipeline_ids.append(contender.pipeline_run_id)

        def assert_contender_has_no_claim() -> None:
            with psycopg.connect(TEST_DB_CONN_STR) as conn:
                row = conn.execute(
                    """
                    SELECT COUNT(*)
                    FROM metadata.pipeline_steps
                    WHERE pipeline_run_id = %s
                      AND step_name = 'dbt_build'
                    """,
                    (contender.pipeline_run_id,),
                ).fetchone()

            assert row == (0,)

        with patch("financial_data.jobs.subprocess.run") as run:
            #another real database session holds the shared lock
            with (
                dbt_build_lock(TEST_DB_CONN_STR),
                pytest.raises(DbtBuildBusyError),
            ):
                build_dbt(contender.pipeline_run_id, settings)

            assert_contender_has_no_claim()
            run.assert_not_called()

            # the lock is now free, but the owner has a failed build
            claim = repo.claim_pipeline_step(
                pipeline_run_id=owner.pipeline_run_id,
                step_name="dbt_build",
                step_type="transformation",
            )
            assert claim.attempt_id is not None

            repo.finish_claimed_step(
                step_id=claim.step_id,
                attempt_id=claim.attempt_id,
                status="error",
                error="Simulated owner build failure",
            )

            with pytest.raises(
                ValueError,
                match="unfinalized dbt build",
            ):
                build_dbt(contender.pipeline_run_id, settings)

            assert_contender_has_no_claim()
            run.assert_not_called()

            # the rejected call must release its advisory lock
            with dbt_build_lock(TEST_DB_CONN_STR):
                # no phantom claim from the contender blocks the owner
                repo.require_no_other_unfinalized_dbt_build(
                    owner.pipeline_run_id
                )

            # rejection must not change the owner's failed attempt
            with psycopg.connect(TEST_DB_CONN_STR) as conn:
                owner_step = conn.execute(
                    """
                    SELECT status, attempt_id, attempt_count, error
                    FROM metadata.pipeline_steps
                    WHERE id = %s
                    """,
                    (claim.step_id,),
                ).fetchone()

            assert owner_step == (
                "error",
                claim.attempt_id,
                1,
                "Simulated owner build failure",
            )

    finally:
        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            for pipeline_id in pipeline_ids:
                conn.execute(
                    """
                    DELETE FROM metadata.pipeline_steps
                    WHERE pipeline_run_id = %s
                    """,
                    (pipeline_id,),
                )
                conn.execute(
                    """
                    DELETE FROM metadata.pipeline_runs
                    WHERE id = %s
                    """,
                    (pipeline_id,),
                )


def test_build_dbt_retries_and_reuses_completed_result(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = MetadataRepository(TEST_DB_CONN_STR)

    settings = Mock(spec=RuntimeSettings)
    settings.database_conninfo.return_value = TEST_DB_CONN_STR

    # the subprocess is mocked; these files only satisfy existence checks
    (tmp_path / "dbt_project.yml").write_text(
        "name: financial_data\n",
        encoding="utf-8",
    )
    (tmp_path / "profiles.yml").write_text(
        "{}\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("DBT_PROJECT_DIR", str(tmp_path))
    monkeypatch.setenv("DBT_PROFILES_DIR", str(tmp_path))

    pipeline = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-dbt-job-retry-{uuid4()}",
    )
    pipeline_id = pipeline.pipeline_run_id

    try:
        # construct metadata representing two successfully staged datasets
        for dataset_name in ("rgbi", "keyrate"):
            dataset = repo.prepare_dataset_run(
                pipeline_id,
                dataset_name,
            )
            repo.add_staging_metrics(
                StagingMetrics(
                    run_id=dataset.run_id,
                    records_loaded=2,
                )
            )

            staging_claim = repo.claim_pipeline_step(
                pipeline_run_id=pipeline_id,
                step_name=f"staging_{dataset_name}",
                step_type="staging",
            )
            assert staging_claim.attempt_id is not None

            repo.finish_claimed_step(
                step_id=staging_claim.step_id,
                attempt_id=staging_claim.attempt_id,
                status="success",
                records_out=2,
            )

        def read_build_step():
            with psycopg.connect(TEST_DB_CONN_STR) as conn:
                return conn.execute(
                    """
                    SELECT status, attempt_id, attempt_count,
                           finished_at, error
                    FROM metadata.pipeline_steps
                    WHERE pipeline_run_id = %s
                      AND step_name = 'dbt_build'
                    """,
                    (pipeline_id,),
                ).fetchone()

        executions = 0

        def simulate_dbt(command, **kwargs):
            nonlocal executions
            executions += 1

            # another session must not acquire the lock during execution
            with (
                pytest.raises(DbtBuildBusyError),
                dbt_build_lock(TEST_DB_CONN_STR),
            ):
                pytest.fail("Build executed without holding the lock")

            if executions == 1:
                raise subprocess.CalledProcessError(
                    returncode=1,
                    cmd=command,
                )

            return subprocess.CompletedProcess(
                args=command,
                returncode=0,
            )

        with patch(
            "financial_data.jobs.subprocess.run",
            side_effect=simulate_dbt,
        ) as run:
            # first attempt fails
            with pytest.raises(subprocess.CalledProcessError):
                build_dbt(pipeline_id, settings)

            failed_step = read_build_step()

            assert failed_step is not None
            assert failed_step[0] == "error"
            assert failed_step[1] is not None
            assert failed_step[2] == 1
            assert failed_step[3] is not None
            assert failed_step[4]

            # the lock must be released after failure
            with dbt_build_lock(TEST_DB_CONN_STR):
                pass

            # the same pipeline can retry its own failed build
            build_dbt(pipeline_id, settings)

            completed_step = read_build_step()

            assert completed_step is not None
            assert completed_step[0] == "success"
            assert completed_step[1] != failed_step[1]
            assert completed_step[2] == 2
            assert completed_step[3] is not None
            assert completed_step[4] is None

            # a repeat returns without launching dbt again
            build_dbt(pipeline_id, settings)

            assert run.call_count == 2
            assert read_build_step() == completed_step

        # successful execution and completed-result reuse also release it
        with dbt_build_lock(TEST_DB_CONN_STR):
            pass

    finally:
        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            conn.execute(
                """
                DELETE FROM metadata.pipeline_steps
                WHERE pipeline_run_id = %s
                """,
                (pipeline_id,),
            )
            conn.execute(
                """
                DELETE FROM metadata.dataset_runs
                WHERE pipeline_run_id = %s
                """,
                (pipeline_id,),
            )
            conn.execute(
                "DELETE FROM metadata.pipeline_runs WHERE id = %s",
                (pipeline_id,),
            )


@pytest.mark.parametrize(
    (
        "records_loaded",
        "records_out",
        "staging_status",
        "expected_error",
    ),
    [
        (0, 0, "success", None),
        (2, 2, "success", None),
        (None, 0, "success", "Inconsistent staging metrics"),
        (-1, -1, "success", "Inconsistent staging metrics"),
        (0, 1, "success", "Inconsistent staging metrics"),
        (0, None, "success", "Inconsistent staging metrics"),
        (0, 0, "error", "must be success"),
        (0, 0, "running", "must be success"),
    ],
)
def test_dbt_readiness_checks_staging_metrics(
    records_loaded: int | None,
    records_out: int | None,
    staging_status: str,
    expected_error: str | None,
) -> None:
    repo = MetadataRepository(TEST_DB_CONN_STR)

    pipeline = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-dbt-readiness-{uuid4()}",
    )
    pipeline_id = pipeline.pipeline_run_id

    for dataset_name in ("rgbi", "keyrate"):
        dataset = repo.prepare_dataset_run(
            pipeline_id,
            dataset_name,
        )

        claim = repo.claim_pipeline_step(
            pipeline_run_id=pipeline_id,
            step_name=f"staging_{dataset_name}",
            step_type="staging",
        )

        # create metadata states directly, including invalid ones,
        # to test the readiness guard independently
        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            conn.execute(
                """
                UPDATE metadata.dataset_runs
                SET records_loaded = %s
                WHERE id = %s
                """,
                (records_loaded, dataset.run_id),
            )

            conn.execute(
                """
                UPDATE metadata.pipeline_steps
                SET status = %s,
                    records_out = %s
                WHERE id = %s
                """,
                (staging_status, records_out, claim.step_id),
            )

    if expected_error is None:
        repo.require_ready_for_dbt(pipeline_id)
    else:
        with pytest.raises(ValueError, match=expected_error):
            repo.require_ready_for_dbt(pipeline_id)


@pytest.mark.parametrize(
    "previous_date",
    [None, date(2026, 11, 30)],
    ids=["no-previous-watermark", "existing-watermark"],
)
def test_finalize_empty_pipeline_preserves_watermarks(
    previous_date: date | None,
) -> None:
    repo = MetadataRepository(TEST_DB_CONN_STR)

    def seed_successful_history(watermark: date) -> None:
        previous = repo.get_or_create_pipeline_run(
            APP_PIPELINE_NAME,
            f"test-empty-history-{uuid4()}",
        )

        for dataset_name in ("rgbi", "keyrate"):
            dataset = repo.prepare_dataset_run(
                previous.pipeline_run_id,
                dataset_name,
            )

            with psycopg.connect(TEST_DB_CONN_STR) as conn:
                conn.execute(
                    """
                    UPDATE metadata.dataset_runs
                    SET status = 'success',
                        records_loaded = 1,
                        actual_max_date = %s
                    WHERE id = %s
                    """,
                    (watermark, dataset.run_id),
                )

        with psycopg.connect(TEST_DB_CONN_STR) as conn:
            conn.execute(
                """
                UPDATE metadata.pipeline_runs
                SET status = 'success',
                    finished_at = now()
                WHERE id = %s
                """,
                (previous.pipeline_run_id,),
            )

    if previous_date is not None:
        seed_successful_history(previous_date)

    pipeline = repo.get_or_create_pipeline_run(
        APP_PIPELINE_NAME,
        f"test-empty-finalize-{uuid4()}",
    )
    pipeline_id = pipeline.pipeline_run_id

    requested_starts = {}

    for dataset_name in ("rgbi", "keyrate"):
        dataset = repo.prepare_dataset_run(
            pipeline_id,
            dataset_name,
        )
        requested_starts[dataset_name] = dataset.requested_start

        repo.add_staging_metrics(
            StagingMetrics(
                run_id=dataset.run_id,
                records_loaded=0,
            )
        )

    # seed completed steps to isolate finalization behavior
    for step_name, step_type in (
        ("ingestion_rgbi", "ingestion"),
        ("ingestion_keyrate", "ingestion"),
        ("staging_rgbi", "staging"),
        ("staging_keyrate", "staging"),
        ("dbt_build", "transformation"),
    ):
        claim = repo.claim_pipeline_step(
            pipeline_id,
            step_name,
            step_type,
        )
        assert claim.attempt_id is not None

        repo.finish_claimed_step(
            step_id=claim.step_id,
            attempt_id=claim.attempt_id,
            status="success",
            records_out=0,
        )

    expected = {
        "rgbi": previous_date,
        "keyrate": previous_date,
    }

    assert repo.finalize_successful_pipeline(pipeline_id) == expected

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        original_pipeline = conn.execute(
            """
            SELECT status, finished_at
            FROM metadata.pipeline_runs
            WHERE id = %s
            """,
            (pipeline_id,),
        ).fetchone()

        datasets = conn.execute(
            """
            SELECT dataset, status, records_loaded, actual_max_date
            FROM metadata.dataset_runs
            WHERE pipeline_run_id = %s
            ORDER BY dataset
            """,
            (pipeline_id,),
        ).fetchall()

    assert original_pipeline is not None
    assert original_pipeline[0] == "success"
    assert original_pipeline[1] is not None
    assert datasets == [
        ("keyrate", "success", 0, previous_date),
        ("rgbi", "success", 0, previous_date),
    ]

    for dataset_name, requested_start in requested_starts.items():
        assert repo.determine_date_start(dataset_name) == requested_start

    # later history must not change this completed run's saved result
    seed_successful_history(date(2026, 12, 10))

    assert repo.finalize_successful_pipeline(pipeline_id) == expected

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        repeated_pipeline = conn.execute(
            """
            SELECT status, finished_at
            FROM metadata.pipeline_runs
            WHERE id = %s
            """,
            (pipeline_id,),
        ).fetchone()

    assert repeated_pipeline == original_pipeline


@pytest.mark.parametrize(
    ("step_name", "step_type"),
    [
        ("ingestion_rgbi", "ingestion"),
        ("staging_rgbi", "staging"),
        ("dbt_build", "transformation"),
    ],
)
def test_recovery_allows_retry_and_rejects_stale_attempt(
    step_name,
    step_type,
) -> None:
    repo = MetadataRepository(TEST_DB_CONN_STR)
    pipeline = repo.get_or_create_pipeline_run(
        PIPELINE_NAME,
        f"test-recovery-{uuid4()}",
    )

    first = repo.claim_pipeline_step(
        pipeline.pipeline_run_id,
        step_name=step_name,
        step_type=step_type,
    )
    assert first.attempt_id is not None

    repo.recover_interrupted_step(
        step_id=first.step_id,
        attempt_id=first.attempt_id,
        reason="Test worker has been stopped",
    )

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        recovered = conn.execute(
            """
            SELECT status, attempt_id, attempt_count,
                   finished_at, error
            FROM metadata.pipeline_steps
            WHERE id = %s
            """,
            (first.step_id,),
        ).fetchone()

    assert recovered is not None
    assert recovered[:3] == ("error", first.attempt_id, 1)
    assert recovered[3] is not None
    assert recovered[4] == (
        "Operator recovery: Test worker has been stopped"
    )

    second = repo.claim_pipeline_step(
        pipeline.pipeline_run_id,
        step_name=step_name,
        step_type=step_type,
    )

    assert second.step_id == first.step_id
    assert second.attempt_id is not None
    assert second.attempt_id != first.attempt_id
    assert not second.already_completed

    # a repeated command targeting the old attempt must fail
    with pytest.raises(ValueError, match="is not running under"):
        repo.recover_interrupted_step(
            step_id=first.step_id,
            attempt_id=first.attempt_id,
            reason="Repeated recovery command",
        )

    # the old worker cannot complete the replacement attempt eather
    with pytest.raises(ValueError, match="is not running under"):
        repo.finish_claimed_step(
            step_id=first.step_id,
            attempt_id=first.attempt_id,
            status="success",
        )

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        current = conn.execute(
            """
            SELECT status, attempt_id, attempt_count,
                   finished_at, error
            FROM metadata.pipeline_steps
            WHERE id = %s
            """,
            (second.step_id,),
        ).fetchone()

    assert current == (
        "running",
        second.attempt_id,
        2,
        None,
        None,
    )


def test_recovery_rejects_completed_step() -> None:
    repo = MetadataRepository(TEST_DB_CONN_STR)
    pipeline = repo.get_or_create_pipeline_run(
        PIPELINE_NAME,
        f"test-recovery-completed-{uuid4()}",
    )
    claim = repo.claim_pipeline_step(
        pipeline.pipeline_run_id,
        step_name="ingestion_rgbi",
        step_type="ingestion",
    )
    assert claim.attempt_id is not None

    repo.finish_claimed_step(
        step_id=claim.step_id,
        attempt_id=claim.attempt_id,
        status="success",
    )

    query = """
        SELECT status, attempt_id, attempt_count, finished_at, error
        FROM metadata.pipeline_steps
        WHERE id = %s
    """

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        before = conn.execute(query, (claim.step_id,)).fetchone()

    assert before is not None
    assert before[0] == "success"
    assert before[3] is not None

    with pytest.raises(ValueError, match="is not running under"):
        repo.recover_interrupted_step(
            step_id=claim.step_id,
            attempt_id=claim.attempt_id,
            reason="This step must remain unchanged"
        )

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        after = conn.execute(query, (claim.step_id,)).fetchone()

    assert before == after


def test_recovery_rejects_when_dbt_lock_is_held() -> None:
    repo = MetadataRepository(TEST_DB_CONN_STR)
    pipeline = repo.get_or_create_pipeline_run(
        PIPELINE_NAME,
        f"test-recovery-lock-{uuid4()}",
    )
    claim = repo.claim_pipeline_step(
        pipeline.pipeline_run_id,
        step_name="dbt_build",
        step_type="transformation",
    )
    assert claim.attempt_id is not None

    with (
        dbt_build_lock(TEST_DB_CONN_STR),
        pytest.raises(
            DbtBuildBusyError,
            match="Another financial dbt build",
        ),
    ):
        repo.recover_interrupted_step(
            step_id=claim.step_id,
            attempt_id=claim.attempt_id,
            reason="Recovery must not proceed",
        )

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        state = conn.execute(
            """
            SELECT status, attempt_id, attempt_count,
                   finished_at, error
            FROM metadata.pipeline_steps
            WHERE id = %s
            """,
            (claim.step_id,),
        ).fetchone()

    assert state == (
        "running",
        claim.attempt_id,
        1,
        None,
        None,
    )

    # once the lock is released, the same recovery can proceed
    repo.recover_interrupted_step(
        step_id=claim.step_id,
        attempt_id=claim.attempt_id,
        reason="Test worker has been stopped",
    )

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        recovered = conn.execute(
            """
            SELECT status
            FROM metadata.pipeline_steps
            WHERE id = %s
            """,
            (claim.step_id,),
        ).fetchone()

    assert recovered == ("error",)


@pytest.mark.parametrize("reason", ["", "   ", "\n\t"])
def test_recovery_rejects_empty_reason(reason: str) -> None:
    repo = MetadataRepository(TEST_DB_CONN_STR)
    pipeline = repo.get_or_create_pipeline_run(
        PIPELINE_NAME,
        f"test-recovery-empty-reason-{uuid4()}",
    )
    claim = repo.claim_pipeline_step(
        pipeline.pipeline_run_id,
        step_name="staging_rgbi",
        step_type="staging",
    )
    assert claim.attempt_id is not None

    with pytest.raises(
        ValueError,
        match="Recovery reason must not be empty",
    ):
        repo.recover_interrupted_step(
            step_id=claim.step_id,
            attempt_id=claim.attempt_id,
            reason=reason,
        )

    with psycopg.connect(TEST_DB_CONN_STR) as conn:
        state = conn.execute(
            """
            SELECT status, attempt_id, attempt_count,
                   finished_at, error
            FROM metadata.pipeline_steps
            WHERE id = %s
            """,
            (claim.step_id,),
        ).fetchone()

    assert state == (
        "running",
        claim.attempt_id,
        1,
        None,
        None,
    )
