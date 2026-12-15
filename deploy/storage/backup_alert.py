"""Send one explicit test or storage backup failure alert via Telegram."""
import argparse
import json
import os
import re
import socket
import sys
from datetime import datetime
from http.client import HTTPException, HTTPSConnection
from pathlib import Path
from zoneinfo import ZoneInfo

UNIT = "fdp-storage-backup.service"


def message(mode: str) -> str:
    now = datetime.now(ZoneInfo("Europe/Samara"))
    title = "FDP backup alert test" if mode == "test" else "FDP storage backup failed"
    lines = [title, f"Host: {socket.gethostname()}", f"Time: {now:%Y-%m-%d %H:%M:%S %z}"]
    if mode == "failure":
        result = os.environ.get("MONITOR_SERVICE_RESULT", "unknown")
        lines.extend([f"Service: {UNIT}", f"Result: {result}", f"journalctl -u {UNIT} -n 40"])
    return "\n".join(lines)


def send(text: str) -> None:
    path = Path(os.environ["CREDENTIALS_DIRECTORY"]) / "telegram"
    token, chat = path.read_text(encoding="ascii").splitlines()
    if not re.fullmatch(r"[0-9]+:[A-Za-z0-9_-]+", token) or not re.fullmatch(r"-?[0-9]+", chat):
        raise ValueError("Invalid credentials")
    data = json.dumps({"chat_id": chat, "text": text}).encode()
    client = HTTPSConnection("api.telegram.org", timeout=15)
    try:
        client.request("POST", f"/bot{token}/sendMessage", data, {"Content-Type": "application/json"})
        response = client.getresponse()
        if response.status != 200:
            raise ValueError("Request rejected")
        result = json.loads(response.read(65536))
        if not isinstance(result, dict) or result.get("ok") is not True:
            raise ValueError("Message rejected")
    finally:
        client.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("test", "failure"))
    mode = parser.parse_args().mode
    try:
        send(message(mode))
    except (OSError, KeyError, ValueError, HTTPException, RecursionError):
        # The request path contains the secret. Never log the exception or response.
        print("TELEGRAM_ALERT_FAILED", file=sys.stderr)
        return 1
    print(f"TELEGRAM_ALERT_SENT mode={mode}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
