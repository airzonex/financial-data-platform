from airflow.providers.telegram.hooks.telegram import TelegramHook


def notify_task_failure(context) -> None:
    ti = context["ti"]

    message = (
        "FDP task failed\n"
        f"DAG: {ti.dag_id}\n"
        f"Task: {ti.task_id}\n"
        f"Run: {ti.run_id}\n"
        f"Map index: {ti.map_index}\n"
        f"Logs: {ti.log_url}"
    )

    hook = TelegramHook(telegram_conn_id="fdp_telegram")
    hook.send_message(
        api_params={
            "text": message,
            "parse_mode": None,
            "disable_web_page_preview": True,
            "connect_timeout": 10,
            "read_timeout": 15,
            "write_timeout": 15,
            "pool_timeout": 10,
        }
    )