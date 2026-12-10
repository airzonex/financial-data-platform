from datetime import timedelta

import pendulum
from airflow.sdk import DAG, task
from fdp_alerts import notify_task_failure

with DAG(
    dag_id="telegram_alert_smoke",
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Samara"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["operations", "alerts", "smoke-test"],
) as dag:

    @task(
        retries=1,
        retry_delay=timedelta(seconds=30),
        on_failure_callback=notify_task_failure,
    )
    def fail_deliberately() -> None:
        raise RuntimeError("Intentional failure to test Telegram alerts")

    fail_deliberately()