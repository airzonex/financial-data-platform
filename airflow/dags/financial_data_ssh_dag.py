import base64
import json
import shlex
from datetime import date, timedelta

import pendulum
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.sdk import DAG, Param, task
from fdp_alerts import notify_task_failure


@task(multiple_outputs=False)
def parse_pipeline_info(encoded_stdout: str) -> dict:
    stdout = base64.b64decode(
        encoded_stdout,
        validate=True,
    ).decode("utf-8")

    result = json.loads(stdout)

    if not isinstance(result, dict):
        raise TypeError("Expected a JSON object from start-run")

    pipeline_run_id = result.get("pipeline_run_id")

    if type(pipeline_run_id) is not int:
        raise TypeError("Expected pipeline_run_id as an integer")

    if pipeline_run_id <= 0:
        raise ValueError("Expected a positive pipeline_run_id")

    pipeline_run_date = result.get("pipeline_run_date")

    if not isinstance(pipeline_run_date, str):
        raise TypeError("Expected pipeline_run_date as a string")

    date.fromisoformat(pipeline_run_date)

    request_key = result.get("request_key")

    if not isinstance(request_key, str):
        raise TypeError("Expected request_key as a string")

    if not request_key:
        raise ValueError("Expected a non-empty request_key")

    return result


@task(multiple_outputs=False)
def parse_dataset_info(
    encoded_stdout: str,
    pipeline_info: dict,
    expected_dataset: str,
) -> dict:
    stdout = base64.b64decode(
        encoded_stdout,
        validate=True,
    ).decode("utf-8")

    result = json.loads(stdout)

    if not isinstance(result, dict):
        raise TypeError("Expected a JSON object from prepare-dataset")

    for field in ("pipeline_run_id", "dataset_run_id"):
        value = result.get(field)

        if type(value) is not int:
            raise TypeError(f"Expected {field} as an integer")

        if value <= 0:
            raise ValueError(f"Expected a positive {field}")

    if result["pipeline_run_id"] != pipeline_info["pipeline_run_id"]:
        raise ValueError("Dataset belongs to different pipeline")

    if result.get("dataset") != expected_dataset:
        raise ValueError("Unexpected dataset in prepare-dataset response")

    requested_start = result.get("requested_start")

    if not isinstance(requested_start, str):
        raise TypeError("Expected requested_start as a string")

    date.fromisoformat(requested_start)

    return result


with DAG(
    dag_id="financial_data_ssh",
    description="Run the financial pipeline on the ETL server via SSH",
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Samara"),
    schedule="0 10 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["fdp", "ssh"],
    user_defined_filters={
        "shellquote": shlex.quote,
    },
    params={
        "etl_image_tag": Param(
            default="d4836be4941d",
            type="string",
            pattern="^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$",
            title="ETL image tag",
            description="An existing financial-etl image tag on fdp-etl",
        ),
    },
    default_args={
        "on_failure_callback": notify_task_failure,
    }
) as dag:
    start_run = SSHOperator(
        task_id="start_run",
        ssh_conn_id="fdp_etl_ssh",
        command=(
            "/home/airat/fdp/bin/run-etl.sh "
            "{{ params.etl_image_tag | shellquote }} "
            "start-run --request-key "
            "{{ (dag.dag_id ~ ':' ~ run_id) | shellquote }}"
        ),
        conn_timeout=10,
        cmd_timeout=120,
        execution_timeout=timedelta(minutes=3),
        get_pty=False,
        do_xcom_push=True,
        retries=1,
        retry_delay=timedelta(seconds=30),
    )

    pipeline_info = parse_pipeline_info(start_run.output)

    dataset_infos = {}

    for dataset in ("rgbi", "keyrate"):
        prepare_dataset = SSHOperator(
            task_id=f"prepare_{dataset}",
            ssh_conn_id="fdp_etl_ssh",
            command=(
                "/home/airat/fdp/bin/run-etl.sh "
                "{{ params.etl_image_tag | shellquote }} "
                "prepare-dataset --pipeline-run-id "
                "{{ ti.xcom_pull(task_ids='parse_pipeline_info')"
                "['pipeline_run_id'] | string | shellquote }} "
                f"--dataset {dataset}"
            ),
            conn_timeout=10,
            cmd_timeout=120,
            execution_timeout=timedelta(minutes=3),
            get_pty=False,
            do_xcom_push=True,
            retries=1,
            retry_delay=timedelta(seconds=30),
        )

        pipeline_info >> prepare_dataset

        dataset_infos[dataset] = parse_dataset_info.override(
            task_id=f"parse_{dataset}_info",
        )(
            encoded_stdout=prepare_dataset.output,
            pipeline_info=pipeline_info,
            expected_dataset=dataset,
        )

    ingestion_tasks = {}

    for dataset in ("rgbi", "keyrate"):
        dataset_id_template = (
            "{{ ti.xcom_pull(task_ids='parse_"
            + dataset
            + "_info')['dataset_run_id'] | string | shellquote }}"
        )

        ingest = SSHOperator(
            task_id=f"ingest_{dataset}",
            ssh_conn_id="fdp_etl_ssh",
            command=(
                "/home/airat/fdp/bin/run-etl.sh "
                "{{ params.etl_image_tag | shellquote }} "
                "ingest --dataset-run-id "
                + dataset_id_template
            ),
            conn_timeout=10,
            cmd_timeout=600,
            execution_timeout=timedelta(minutes=12),
            get_pty=False,
            do_xcom_push=False,
            retries=1,
            retry_delay=timedelta(minutes=1),
        )

        dataset_infos[dataset] >> ingest
        ingestion_tasks[dataset] = ingest

    staging_tasks = {}

    for dataset in ("rgbi", "keyrate"):
        dataset_id_template = (
            "{{ ti.xcom_pull(task_ids='parse_"
            + dataset
            + "_info')['dataset_run_id'] | string | shellquote }}"
        )

        stage = SSHOperator(
            task_id=f"stage_{dataset}",
            ssh_conn_id="fdp_etl_ssh",
            command=(
                "/home/airat/fdp/bin/run-etl.sh "
                "{{ params.etl_image_tag | shellquote }} "
                "stage --dataset-run-id "
                + dataset_id_template
            ),
            conn_timeout=10,
            cmd_timeout=600,
            execution_timeout=timedelta(minutes=12),
            get_pty=False,
            do_xcom_push=False,
            retries=1,
            retry_delay=timedelta(minutes=1),
        )

        ingestion_tasks[dataset] >> stage
        staging_tasks[dataset] = stage

    pipeline_id_template = (
        "{{ ti.xcom_pull(task_ids='parse_pipeline_info')"
        "['pipeline_run_id'] | string | shellquote }}"
    )

    dbt_build = SSHOperator(
        task_id="dbt_build",
        ssh_conn_id="fdp_etl_ssh",
        command=(
            "/home/airat/fdp/bin/run-etl.sh "
            "{{ params.etl_image_tag | shellquote }} "
            "dbt-build --pipeline-run-id "
            + pipeline_id_template
        ),
        conn_timeout=10,
        cmd_timeout=600,
        execution_timeout=timedelta(minutes=12),
        get_pty=False,
        do_xcom_push=False,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    finalize = SSHOperator(
        task_id="finalize",
        ssh_conn_id="fdp_etl_ssh",
        command=(
            "/home/airat/fdp/bin/run-etl.sh "
            "{{ params.etl_image_tag | shellquote }} "
            "finalize --pipeline-run-id "
            + pipeline_id_template
        ),
        conn_timeout=10,
        cmd_timeout=600,
        execution_timeout=timedelta(minutes=12),
        get_pty=False,
        do_xcom_push=False,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    [staging_tasks["rgbi"], staging_tasks["keyrate"]] >> dbt_build
    dbt_build >> finalize