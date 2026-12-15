import io
import json
import os
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from deploy.storage import backup_alert as alert


class BackupAlertTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.file = Path(temp.name) / "telegram"
        self.file.write_text("123:dummy_token\n-456\n", encoding="ascii")
        self.enterContext(patch.dict(os.environ, CREDENTIALS_DIRECTORY=temp.name))
        self.enterContext(patch("sys.argv", ["backup_alert.py", "test"]))
        self.client = self.enterContext(patch.object(alert, "HTTPSConnection")).return_value
        self.response = self.client.getresponse.return_value
        self.response.status = 200
        self.response.read.return_value = b'{"ok":true}'

    def test_test_message(self) -> None:
        self.assertEqual(alert.main(), 0)
        method, path, body, _ = self.client.request.call_args.args
        self.assertEqual((method, path), ("POST", "/bot123:dummy_token/sendMessage"))
        self.assertEqual(json.loads(body)["chat_id"], "-456")
        self.assertIn("alert test", json.loads(body)["text"])
        self.client.close.assert_called_once()

    def test_failure_message(self) -> None:
        with patch.dict(os.environ, MONITOR_SERVICE_RESULT="start-limit-hit"):
            text = alert.message("failure")
        self.assertIn("start-limit-hit", text)
        self.assertIn(alert.UNIT, text)
        self.assertNotIn("dummy_token", text)

    def check_failure(self) -> None:
        with redirect_stderr(io.StringIO()) as errors:
            self.assertEqual(alert.main(), 1)
        self.assertEqual(errors.getvalue(), "TELEGRAM_ALERT_FAILED\n")

    def test_invalid_credentials(self) -> None:
        self.file.write_text("invalid\n456\n", encoding="ascii")
        self.check_failure()
        self.client.request.assert_not_called()

    def test_missing_credentials(self) -> None:
        self.file.unlink()
        self.check_failure()
        self.client.request.assert_not_called()

    def test_rejected_request(self) -> None:
        self.response.status = 401
        self.check_failure()

    def test_negative_api_result(self) -> None:
        self.response.read.return_value = b'{"ok":false}'
        self.check_failure()

    def test_network_error_hides_secret(self) -> None:
        self.client.request.side_effect = TimeoutError("123:dummy_token")
        self.check_failure()
        self.client.close.assert_called_once()
