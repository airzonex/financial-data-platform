from datetime import timedelta

import pendulum
from airflow.sdk import DAG, Param
from airflow.providers.ssh.operators.ssh import SSHOperator


with DAG(
    dag_id='fdp_etl_connection_check',
    description='Check ETL container access to PostgreSQL and MinIO via SSH',
    start_date=pendulum.datetime(2026, 1, 1, tz='UTC'),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=['fdp', 'infrastructure'],
    params={
        'etl_image_tag': Param(
            type='string',
            pattern='^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$',
            title='ETL image tag',
            description='An existing financial-etl image tag on fdp-etl',
        ),
    },
) as dag:
    check_connections = SSHOperator(
        task_id='check_connections',
        ssh_conn_id='fdp_etl_ssh',
        command=(
            "/home/airat/fdp/bin/run-etl.sh "
            "'{{ params.etl_image_tag }}' "
            "check-connections"
        ),
        conn_timeout=10,
        cmd_timeout=120,
        execution_timeout=timedelta(minutes=3),
        get_pty=False,
        do_xcom_push=False,
        retries=0,
    )