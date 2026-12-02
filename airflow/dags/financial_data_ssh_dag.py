import base64
import json
import shlex
from datetime import date, timedelta

import pendulum
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.sdk import DAG, Param, task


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


with DAG(
    dag_id="financial_data_ssh",
    description="Run the financial pipeline on the ETL server via SSH",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["fdp", "ssh"],
    user_defined_filters={
        "shellquote": shlex.quote,
    },
    params={
        "etl_image_tag": Param(
            type="string",
            pattern="^[a-zA-A0-9_][a-zA-Z0-9_.-]{0,127}$",
            title="ETL image tag",
            description="An existing financial-etl image tag on fdp-etl",
        ),
    },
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