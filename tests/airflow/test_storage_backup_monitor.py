from datetime import timedelta

from airflow.providers.ssh.operators.ssh import SSHOperator
from fdp_alerts import notify_task_failure
from storage_backup_monitor_dag import dag


def test_monitor_schedule() -> None:
    assert dag.dag_id == "storage_backup_monitor"
    assert dag.timezone.name == "Europe/Samara"
    assert dag.schedule == "30 * * * *"
    assert dag.catchup is False
    assert dag.max_active_runs == 1


def test_monitor_uses_restricted_connection() -> None:
    assert set(dag.task_ids) == {"check_backup_freshness"}
    task = dag.get_task("check_backup_freshness")
    assert isinstance(task, SSHOperator)
    assert task.ssh_conn_id == "fdp_storage_monitor_ssh"
    assert task.command == "check-backup-freshness"
    assert task.get_pty is False
    assert task.do_xcom_push is False
    assert not task.skip_on_exit_code


def test_monitor_retry_and_timeout_settings() -> None:
    task = dag.get_task("check_backup_freshness")
    assert task.conn_timeout == 10
    assert task.cmd_timeout == 60
    assert task.execution_timeout == timedelta(minutes=2)
    assert task.retries == 2
    assert task.retry_delay == timedelta(minutes=5)


def test_monitor_failure_notification() -> None:
    task = dag.get_task("check_backup_freshness")
    assert task.on_failure_callback == [notify_task_failure]
    assert not task.on_retry_callback
