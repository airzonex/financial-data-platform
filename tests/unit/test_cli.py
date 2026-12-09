import json
from unittest.mock import patch
from uuid import UUID

import pytest

from financial_data.cli import main
from financial_data.locking import DbtBuildBusyError

RECOVERY_ATTEMPT_ID = UUID("e1850485-7094-4adf-956f-cfd38d70419d")


def recovery_arguments() -> list[str]:
    return [
        "financial_data.cli",
        "recover-step",
        "--step-id", "42",
        "--attempt-id", str(RECOVERY_ATTEMPT_ID),
        "--reason", "  Confirmed container stopped  ",
        "--worker-stopped",
    ]


def test_recovery_cli_calls_repository(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr("sys.argv", recovery_arguments())

    with (
        patch("financial_data.cli.RuntimeSettings") as settings_class,
        patch("financial_data.cli.MetadataRepository") as repo_class,
    ):
        settings_class.from_env.return_value.database_conninfo.return_value = (
            "test-connection"
        )

        main()

        repo_class.assert_called_once_with("test-connection")
        repo_class.return_value.recover_interrupted_step.assert_called_once_with(
            step_id=42,
            attempt_id=RECOVERY_ATTEMPT_ID,
            reason="Confirmed container stopped",
        )

    assert json.loads(capsys.readouterr().out) == {
        "step_id": 42,
        "attempt_id": str(RECOVERY_ATTEMPT_ID),
        "status": "error",
        "action": "recovered",
    }


@pytest.mark.parametrize(
    "missing_option",
    ["--step-id", "--attempt-id", "--reason", "--worker-stopped"],
)
def test_recovery_cli_requires_arguments(
    missing_option: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    arguments = recovery_arguments()
    index = arguments.index(missing_option)

    if missing_option == "--worker-stopped":
        del arguments[index]
    else:
        del arguments[index:index + 2]

    monkeypatch.setattr("sys.argv", arguments)

    with (
        patch("financial_data.cli.RuntimeSettings") as settings_class,
        patch("financial_data.cli.MetadataRepository") as repo_class,
        pytest.raises(SystemExit) as exc,
    ):
        main()

    assert exc.value.code == 2
    settings_class.from_env.assert_not_called()
    repo_class.assert_not_called()


@pytest.mark.parametrize(
    ("option", "value"),
    [
        ("--step-id", "0"),
        ("--step-id", "-1"),
        ("--attempt-id", "not-a-uuid"),
        ("--reason", " \t "),
    ],
)
def test_recovery_cli_rejects_invalid_argument(
    option: str,
    value: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    arguments = recovery_arguments()
    arguments[arguments.index(option) + 1] = value
    monkeypatch.setattr("sys.argv", arguments)

    with (
        patch("financial_data.cli.RuntimeSettings") as settings_class,
        patch("financial_data.cli.MetadataRepository") as repo_class,
        pytest.raises(SystemExit) as exc,
    ):
        main()

    assert exc.value.code == 2
    settings_class.from_env.assert_not_called()
    repo_class.assert_not_called()


@pytest.mark.parametrize(
    "failure",
    [
        ValueError("Step 42 is not running under the requested attempt"),
        DbtBuildBusyError("Another financial dbt build holds the lock"),
    ]
)
def test_recovery_cli_propagates_repository_error(
    failure: Exception,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr("sys.argv", recovery_arguments())

    with (
        patch("financial_data.cli.RuntimeSettings") as settings_class,
        patch("financial_data.cli.MetadataRepository") as repo_class,
    ):
        settings_class.from_env.return_value.database_conninfo.return_value = (
            "test-connection"
        )

        repo = repo_class.return_value
        repo.recover_interrupted_step.side_effect = failure

        with pytest.raises(type(failure)) as exc:
            main()

        assert exc.value == failure

        repo.recover_interrupted_step.assert_called_once_with(
            step_id=42,
            attempt_id=RECOVERY_ATTEMPT_ID,
            reason="Confirmed container stopped",
        )

    assert capsys.readouterr().out == ""