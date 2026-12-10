from types import SimpleNamespace
from unittest.mock import patch

from fdp_alerts import notify_task_failure


def test_failure_alert_contains_task_identity() -> None:
    ti = SimpleNamespace(
        dag_id="financial_data_ssh",
        task_id="ingest_rgbi",
        run_id="manual__2026-12-10T12:00:00+00:00",
        map_index=-1,
        log_url="http://localhost:18081/example-task-log",
    )

    context = {
        "ti": ti,
        "exception": RuntimeError("sensitive exception details"),
    }

    with patch("fdp_alerts.TelegramHook") as hook_class:
        notify_task_failure(context)

    hook_class.assert_called_once_with(
        telegram_conn_id="fdp_telegram",
    )
    hook_class.return_value.send_message.assert_called_once()

    params = (
        hook_class.return_value.send_message.call_args.kwargs["api_params"]
    )
    text = params["text"]

    assert f"DAG: {ti.dag_id}" in text
    assert f"Task: {ti.task_id}" in text
    assert f"Run: {ti.run_id}" in text
    assert "Map index: -1" in text
    assert f"Logs: {ti.log_url}" in text

    assert "sensitive exception details" not in text
    assert params["parse_mode"] is None
    assert params["disable_web_page_preview"] is True