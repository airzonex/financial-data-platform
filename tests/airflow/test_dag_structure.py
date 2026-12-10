import re
from datetime import date

from airflow.providers.ssh.operators.ssh import SSHOperator
from fdp_alerts import notify_task_failure
from test_utils import load_dag

dag = load_dag()

EXPECTED_TASKS = {
    "start_run",
    "parse_pipeline_info",
    "prepare_rgbi",
    "prepare_keyrate",
    "parse_rgbi_info",
    "parse_keyrate_info",
    "ingest_rgbi",
    "ingest_keyrate",
    "stage_rgbi",
    "stage_keyrate",
    "dbt_build",
    "finalize",
}

EXPECTED_DEPENDENCIES = {
    ("start_run", "parse_pipeline_info"),
    ("parse_pipeline_info", "prepare_rgbi"),
    ("parse_pipeline_info", "prepare_keyrate"),
    ("parse_pipeline_info", "parse_rgbi_info"),
    ("parse_pipeline_info", "parse_keyrate_info"),
    ("prepare_rgbi", "parse_rgbi_info"),
    ("prepare_keyrate", "parse_keyrate_info"),
    ("parse_rgbi_info", "ingest_rgbi"),
    ("parse_keyrate_info", "ingest_keyrate"),
    ("ingest_rgbi", "stage_rgbi"),
    ("ingest_keyrate", "stage_keyrate"),
    ("stage_rgbi", "dbt_build"),
    ("stage_keyrate", "dbt_build"),
    ("dbt_build", "finalize"),
}

SSH_TASKS = {
    "start_run",
    "prepare_rgbi",
    "prepare_keyrate",
    "ingest_rgbi",
    "ingest_keyrate",
    "stage_rgbi",
    "stage_keyrate",
    "dbt_build",
    "finalize",
}


def test_dag_contains_expected_tasks() -> None:
    assert set(dag.task_ids) == EXPECTED_TASKS


def test_dag_dependencies() -> None:
    actual_dependencies = {
        (upstream.task_id, task.task_id)
        for task in dag.tasks
        for upstream in task.upstream_list
    }

    assert actual_dependencies == EXPECTED_DEPENDENCIES


def test_finalize_requires_successful_upstream() -> None:
    finalize = dag.get_task("finalize")

    assert finalize.trigger_rule == "all_success"
    assert finalize.upstream_task_ids == {"dbt_build"}

    dbt_build = dag.get_task("dbt_build")

    assert dbt_build.trigger_rule == "all_success"
    assert dbt_build.upstream_task_ids == {
        "stage_rgbi",
        "stage_keyrate",
    }


def test_dag_configuration() -> None:
    assert dag.dag_id == "financial_data_ssh"
    assert dag.start_date is not None
    assert dag.timezone.name == "Europe/Samara"
    assert (
        dag.start_date.astimezone(dag.timezone).date()
        == date(2026, 1, 1)
    )
    assert dag.catchup is False
    assert dag.schedule == "0 10 * * *"
    assert dag.max_active_runs == 1

    image_tag = dag.params["etl_image_tag"]

    assert isinstance(image_tag, str)
    assert re.fullmatch(r"[0-9a-f]{12}", image_tag) is not None


def test_etl_tasks_use_ssh() -> None:
    actual_ssh_tasks = {
        task.task_id
        for task in dag.tasks
        if isinstance(task, SSHOperator)
    }

    assert actual_ssh_tasks == SSH_TASKS

    for task_id in SSH_TASKS:
        task = dag.get_task(task_id)

        assert isinstance(task, SSHOperator)
        assert task.ssh_conn_id == "fdp_etl_ssh"
        assert task.get_pty is False


def test_metadata_commands_publish_stdout_to_xcom() -> None:
    expected_xcom_tasks = {
        "start_run",
        "prepare_rgbi",
        "prepare_keyrate",
    }

    for task_id in SSH_TASKS:
        task = dag.get_task(task_id)

        assert task.do_xcom_push == (
            task_id in expected_xcom_tasks
        )


def test_all_tasks_have_failure_callback() -> None:
    assert dag.tasks

    for task in dag.tasks:
        assert task.on_failure_callback == [
            notify_task_failure
        ], task.task_id