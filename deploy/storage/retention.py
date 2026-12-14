"""Read-only planner for the backup-pair.sh layout (Linux, Python 3.12)."""

import argparse
import fcntl
import hashlib
import re
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

AGE = timedelta(days=14)
MIN_PAIRS = 7
SUFFIX = r"([0-9]{8}T[0-9]{6}Z)-[A-Za-z0-9]{6}"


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


def validate_pair(root: Path, pair: Path, seen: set[str]) -> None:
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


def plan(root: Path, now: datetime) -> list[str]:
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
                review.append(f"REVIEW {pair.name} reason=incomplete")
                continue
            if created > now:
                raise ValueError(f"Future timestamp in {pair}")
            validate_pair(root, pair, seen)
            valid.append((created, pair.name))

    # Names sort by UTC timestamp. Equal timestamps never count as newer.
    results = []
    eligible = 0
    for created, name in valid:
        if now - created <= AGE:
            results.append(f"KEEP {name} reason=within_retention")
        elif len(valid) <= MIN_PAIRS or valid[MIN_PAIRS - 1][0] <= created:
            results.append(f"KEEP {name} reason=minimum_count")
        else:
            results.append(f"WOULD_EXPIRE {name}")
            eligible += 1
    results.extend(review)
    results.append(
        f"SUMMARY valid={len(valid)} keep={len(valid) - eligible} "
        f"would_expire={eligible} review={len(review)}"
    )
    return results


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
    print("DRY_RUN days=14 minimum_pairs=7")
    print(*results, sep="\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
