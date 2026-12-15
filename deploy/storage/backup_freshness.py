"""Report the age of the newest verified active PostgreSQL and MinIO pair."""

import argparse
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

if __package__:
    from .retention import backup_lock, discover_pairs
else:
    from retention import backup_lock, discover_pairs

MAX_AGE = timedelta(hours=48)


def check(root: Path, now: datetime | None = None) -> tuple[int, str]:
    try:
        with backup_lock(root, exclusive=False):
            active, review, _ = discover_pairs(root, now or datetime.now(UTC))
            checked_at = now or datetime.now(UTC)
    except BlockingIOError:
        return 75, "BACKUP_BUSY retry_later"
    except (OSError, ValueError, OverflowError):
        return 2, "BACKUP_CHECK_FAILED inspect_inventory"

    if not active:
        return 1, f"BACKUP_MISSING incomplete={len(review)}"

    newest = max(active, key=lambda pair: (pair.created_at, pair.name))
    age = checked_at - newest.created_at
    if age < timedelta(0):
        return 2, "BACKUP_CHECK_FAILED clock_changed"
    details = (
        f"pair={newest.name} age_seconds={int(age.total_seconds())} "
        f"limit_seconds={int(MAX_AGE.total_seconds())} incomplete={len(review)}"
    )
    if age >= MAX_AGE:
        return 1, f"BACKUP_STALE {details}"
    return 0, f"BACKUP_FRESH {details}"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--root", type=Path, default=Path.home() / "fdp/backups")
    code, message = check(parser.parse_args().root)
    print(message, file=sys.stderr if code else sys.stdout)
    return code


if __name__ == "__main__":
    sys.exit(main())
