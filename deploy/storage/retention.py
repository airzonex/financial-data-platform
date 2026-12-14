"""Read-only planner for the backup-pair.sh layout (Linux, Python 3.12)."""

import argparse
import fcntl
import hashlib
import re
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import Enum
from pathlib import Path

AGE = timedelta(days=14)
MIN_PAIRS = 7
SUFFIX = r"([0-9]{8}T[0-9]{6}Z)-[A-Za-z0-9]{6}"


@dataclass(frozen=True)
class BackupPair:
    name: str
    created_at: datetime
    postgres: Path
    minio: Path


class Reason(Enum):
    WITHIN_RETENTION = "within_retention"
    MINIMUM_COUNT = "minimum_count"
    EXPIRED = "expired"


@dataclass(frozen=True)
class RetentionDecision:
    pair: BackupPair
    reason: Reason


def timestamp(name: str, prefix: str) -> datetime:
    match = re.fullmatch(re.escape(prefix) + SUFFIX, name)
    if not match:
        raise ValueError(f"Unexpected backup name {name!r}")
    return datetime.fromisoformat(match[1])


def directory(path: Path) -> Path:
    if path.is_symlink() or not path.is_dir():
        raise ValueError(f"Expected a real directory at {path}")
    return path


def regular(path: Path) -> Path:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"Expected a regular file at {path}")
    return path


def incomplete(path: Path) -> bool:
    marker = path / "INCOMPLETE"
    return marker.is_symlink() or marker.exists()


def verify_member(member: Path, *, postgres: bool) -> None:
    if incomplete(member):
        raise ValueError(f"Incomplete member {member}")
    if postgres:
        dump = regular(member / "financial.dump")
        if not dump.stat().st_size:
            raise ValueError(f"Empty dump {dump}")
        files = {"financial.dump": dump}
    else:
        files = {}
        pending = [directory(member / "raw")]
        while pending:
            for entry in pending.pop().iterdir():
                if entry.is_dir():
                    pending.append(directory(entry))
                else:
                    files[str(entry.relative_to(member))] = regular(entry)

    # Only open paths found in the validated tree, never arbitrary manifest paths.
    lines = regular(member / "SHA256SUMS").read_text(encoding="utf-8").splitlines()
    if not lines:
        raise ValueError(f"Empty checksum manifest in {member}")
    for line in lines:
        match = re.fullmatch(r"([0-9a-f]{64})  (.+)", line)
        if not match or match[2] not in files:
            raise ValueError(f"Invalid, duplicate or missing checksum target in {member}")
        path = files.pop(match[2])
        with path.open("rb") as stream:
            actual = hashlib.file_digest(stream, "sha256").hexdigest()
        if actual != match[1]:
            raise ValueError(f"Checksum mismatch for {path}")
    if files:
        raise ValueError(f"Files missing from checksum manifest in {member}")


def validate_pair(
    root: Path, pair: Path, seen: set[str], created: datetime
) -> BackupPair:
    before = regular(pair / "before.txt").read_bytes()
    if not before or before != regular(pair / "after.txt").read_bytes():
        raise ValueError(f"Invalid metadata snapshots in {pair}")
    lines = regular(pair / "members.txt").read_text(encoding="utf-8").splitlines()
    if len(lines) != 2:
        raise ValueError(f"Expected two members in {pair}")
    for name, prefix in zip(lines, ("postgres/financial-", "minio/raw-"), strict=True):
        timestamp(name, prefix)
        if name in seen:
            raise ValueError(f"Shared backup member {name}")
        seen.add(name)
        member = root / name
        directory(member.parent)
        verify_member(directory(member), postgres=prefix.startswith("postgres/"))
    return BackupPair(pair.name, created, root / lines[0], root / lines[1])


def discover_pairs(root: Path, now: datetime) -> tuple[list[BackupPair], list[str]]:
    """Read the inventory under the backup lock and separate incomplete pairs."""
    pairs = directory(directory(root) / "pairs")
    valid = []
    review = []
    seen: set[str] = set()
    with regular(pairs / ".lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        for pair in sorted(pairs.iterdir(), reverse=True):
            if pair.name == ".lock":
                continue
            created = timestamp(pair.name, "pair-")
            if incomplete(directory(pair)):
                review.append(pair.name)
                continue
            if created > now:
                raise ValueError(f"Future timestamp in {pair}")
            valid.append(validate_pair(root, pair, seen, created))
    return valid, review


def calculate_retention(
    pairs: Sequence[BackupPair], now: datetime
) -> list[RetentionDecision]:
    """Evaluate validated pairs in newest-first order without filesystem access."""
    ordered = sorted(pairs, key=lambda p: (p.created_at, p.name), reverse=True)
    # Keep every pair tied with the seventh newest timestamp.
    cutoff = ordered[MIN_PAIRS - 1].created_at if len(ordered) >= MIN_PAIRS else None
    decisions = []
    for pair in ordered:
        if now - pair.created_at <= AGE:
            reason = Reason.WITHIN_RETENTION
        elif cutoff is None or pair.created_at >= cutoff:
            reason = Reason.MINIMUM_COUNT
        else:
            reason = Reason.EXPIRED
        decisions.append(RetentionDecision(pair, reason))
    return decisions


def format_report(
    decisions: Sequence[RetentionDecision], review: Sequence[str]
) -> list[str]:
    results = []
    eligible = 0
    for decision in decisions:
        name = decision.pair.name
        if decision.reason is Reason.EXPIRED:
            results.append(f"WOULD_EXPIRE {name}")
            eligible += 1
        else:
            results.append(f"KEEP {name} reason={decision.reason.value}")
    results.extend(f"REVIEW {name} reason=incomplete" for name in review)
    results.append(
        f"SUMMARY valid={len(decisions)} keep={len(decisions) - eligible} "
        f"would_expire={eligible} review={len(review)}"
    )
    return results


def plan(root: Path, now: datetime) -> list[str]:
    valid, review = discover_pairs(root, now)
    decisions = calculate_retention(valid, now)
    return format_report(decisions, review)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.home() / "fdp/backups")
    args = parser.parse_args()
    try:
        results = plan(args.root, datetime.now(UTC))
    except BlockingIOError:
        print("BUSY backup lock held, retry later", file=sys.stderr)
        return 1
    except (OSError, ValueError) as error:
        print(f"PLAN_ABORTED {error}", file=sys.stderr)
        return 1
    print(f"DRY_RUN days={AGE.days} minimum_pairs={MIN_PAIRS}")
    print(*results, sep="\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
