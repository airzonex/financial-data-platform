"""Check storage backup freshness independently of the financial ETL DAG."""

from datetime import timedelta

import pendulum
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.sdk import DAG
from fdp_alerts import notify_task_failure

with DAG(
    dag_id="storage_backup_monitor",
    description="Check the latest verified PostgreSQL and MinIO backup pair",
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Samara"),
    schedule="30 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["fdp", "monitoring", "backups"],
) as dag:
    # The storage server forces this key to run backup_freshness.py.
    check_backup_freshness = SSHOperator(
        task_id="check_backup_freshness",
        ssh_conn_id="fdp_storage_monitor_ssh",
        command="check-backup-freshness",
        conn_timeout=10,
        cmd_timeout=60,
        execution_timeout=timedelta(minutes=2),
        retries=2,
        retry_delay=timedelta(minutes=5),
        on_failure_callback=notify_task_failure,
        get_pty=False,
        do_xcom_push=False,
    )
