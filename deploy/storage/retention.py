"""Plan retention, quarantine, restore or manually purge one pair. Default is read-only."""

import argparse
import fcntl
import hashlib
import json
import os
import re
import sys
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import Enum
from pathlib import Path
from tempfile import NamedTemporaryFile

AGE = timedelta(days=14)
MIN_PAIRS = 7
QUARANTINE_GRACE = timedelta(days=7)
STAMP = "quarantined_at.txt"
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
    root: Path, pair: Path, seen: set[str], created: datetime, *, verify: bool = True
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
        if verify:
            verify_member(directory(member), postgres=prefix.startswith("postgres/"))
    return BackupPair(pair.name, created, root / lines[0], root / lines[1])


@contextmanager
def backup_lock(root: Path, *, exclusive: bool) -> Iterator[None]:
    pairs = directory(directory(root) / "pairs")
    mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
    with regular(pairs / ".lock").open("rb") as lock:
        fcntl.flock(lock, mode | fcntl.LOCK_NB)
        yield


def discover_pairs(
    root: Path, now: datetime, *, resuming: str | None = None
) -> tuple[list[BackupPair], list[str], list[BackupPair]]:
    """Caller holds the lock. Check references across both directories."""
    if resuming is None and pending_purge(root):
        raise ValueError("Pending purge, inspect purge-pending.json before resuming")
    valid: list[BackupPair] = []
    review: list[str] = []
    quarantined: list[BackupPair] = []
    seen: set[str] = set()
    names: set[str] = set()
    for folder, target in (("pairs", valid), ("quarantine", quarantined)):
        parent = root / folder
        if folder == "quarantine" and not parent.is_symlink() and not parent.exists():
            continue
        for pair in sorted(directory(parent).iterdir(), reverse=True):
            if folder == "pairs" and pair.name == ".lock":
                continue
            if folder == "quarantine" and pair.name == resuming:
                continue
            created = timestamp(pair.name, "pair-")
            if pair.name in names:
                raise ValueError(f"Duplicate pair in both directories: {pair.name}")
            names.add(pair.name)
            if incomplete(directory(pair)):
                if folder == "quarantine":
                    raise ValueError(f"Incomplete quarantined pair {pair.name}")
                review.append(pair.name)
                continue
            if created > now:
                raise ValueError(f"Future timestamp in {pair}")
            target.append(validate_pair(root, pair, seen, created))
    return valid, review, quarantined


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


class GraceIssue(Enum):
    INVALID = "invalid_timestamp"
    MISSING = "missing_timestamp"


@dataclass(frozen=True)
class GracePeriod:
    started: datetime
    deadline: datetime


def read_grace(held: Path, pair: BackupPair, now: datetime) -> GracePeriod | GraceIssue:
    """Only a complete, canonical UTC timestamp can establish elapsed time."""
    marker = held / STAMP
    if marker.is_symlink():
        return GraceIssue.INVALID
    if not marker.exists():
        return GraceIssue.MISSING
    if not marker.is_file():
        return GraceIssue.INVALID
    try:
        raw = marker.read_bytes()
        started = datetime.fromisoformat(raw.decode("ascii").strip())
        if started.tzinfo is None or started.utcoffset() != timedelta(0):
            return GraceIssue.INVALID
        if raw != (started.isoformat() + "\n").encode("ascii"):
            return GraceIssue.INVALID
        if started <= pair.created_at + AGE or started > now:
            return GraceIssue.INVALID
        deadline = started + QUARANTINE_GRACE
    except (ValueError, OverflowError):
        return GraceIssue.INVALID
    return GracePeriod(started, deadline)


def format_grace(grace: GracePeriod | GraceIssue, now: datetime) -> str:
    if isinstance(grace, GraceIssue):
        return f"REVIEW reason={grace.value}"
    state = "ELAPSED" if now >= grace.deadline else "ACTIVE"
    return (
        f"{state} started={grace.started.isoformat()} "
        f"ends={grace.deadline.isoformat()}"
    )


def purge_blocker(
    grace: GracePeriod | GraceIssue,
    now: datetime,
    newer_active: int,
    *,
    incomplete: bool,
) -> str | None:
    """A valid grace marker already proves the pair exceeded AGE at quarantine."""
    if isinstance(grace, GraceIssue):
        return grace.value
    if incomplete:
        return "incomplete_inventory"
    if now < grace.deadline:
        return "grace_active"
    if newer_active < MIN_PAIRS:
        return "insufficient_newer_pairs"
    return None


def plan(root: Path, now: datetime) -> list[str]:
    with backup_lock(root, exclusive=False):
        valid, review, quarantined = discover_pairs(root, now)
        held_report = []
        eligible = 0
        for pair in quarantined:
            held = root / "quarantine" / pair.name
            grace = read_grace(held, pair, now)
            newer = sum(active.created_at > pair.created_at for active in valid)
            blocker = purge_blocker(grace, now, newer, incomplete=bool(review))
            held_report.append(f"QUARANTINED {pair.name}")
            held_report.append(f"GRACE {pair.name} {format_grace(grace, now)}")
            if blocker is None:
                eligible += 1
                held_report.append(f"WOULD_PURGE {pair.name} newer_active={newer}")
            else:
                held_report.append(
                    f"PURGE_BLOCKED {pair.name} reason={blocker} newer_active={newer}"
                )
        if quarantined:
            held_report.append(
                f"PURGE_SUMMARY quarantined={len(quarantined)} "
                f"would_purge={eligible} blocked={len(quarantined) - eligible}"
            )
    decisions = calculate_retention(valid, now)
    report = format_report(decisions, review)
    return held_report + report


def record_quarantine(held: Path, started: datetime) -> None:
    # A short write or interruption leaves an absent or invalid marker for review.
    with (held / STAMP).open("xb") as stream:
        stream.write((started.astimezone(UTC).isoformat() + "\n").encode("ascii"))
        stream.flush()
        os.fsync(stream.fileno())


def move_pair(
    root: Path, name: str, now: datetime | None = None, *, restore: bool
) -> str:
    """Move only the pair directory. Both payloads stay in their original paths."""
    timestamp(name, "pair-")
    fixed_time = now
    if now is None:
        now = datetime.now(UTC)
    if now.utcoffset() is None:
        raise ValueError("Expected timezone-aware time")
    with backup_lock(root, exclusive=True):
        valid, review, quarantined = discover_pairs(root, now)
        if review:
            raise ValueError("Review incomplete pairs before moving any pair")

        active = root / "pairs" / name
        held = root / "quarantine" / name
        if restore:
            if not any(pair.name == name for pair in quarantined):
                raise ValueError(f"Pair is not quarantined: {name}")
            source, destination = held, active
        else:
            decisions = calculate_retention(valid, now)
            if not any(
                d.pair.name == name and d.reason is Reason.EXPIRED for d in decisions
            ):
                raise ValueError(f"Pair is not eligible: {name}")
            held.parent.mkdir(mode=0o700, exist_ok=True)
            source, destination = active, held

        # A single rename is atomic on the same filesystem. Never fall back to copying.
        if destination.is_symlink() or destination.exists():
            raise ValueError(f"Destination already exists: {destination}")
        marker = active / STAMP
        if not restore and (marker.is_symlink() or marker.exists()):
            raise ValueError(f"Review stale quarantine metadata in {active}")
        source.rename(destination)
        if restore:
            # Only the reserved metadata file is removed. Never follow a symlink.
            if marker.is_file() and not marker.is_symlink():
                marker.unlink()
            return f"RESTORED {name}"

        # Sample the live clock after the rename, not before checksum validation.
        try:
            record_quarantine(held, fixed_time or datetime.now(UTC))
        except OSError as error:
            raise ValueError(f"Pair moved to {held}, verify timestamp: {error}") from error
        return f"QUARANTINED {name}"


PENDING = "purge-pending.json"


def pending_purge(root: Path) -> bool:
    pending = root / PENDING
    return pending.is_symlink() or pending.exists()


def sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish(path: Path, data: bytes) -> None:
    """Publish a complete file without replacing an earlier record."""
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            os.link(temp, path)
            sync_directory(path.parent)
        finally:
            temp.unlink()


def fingerprint(path: Path) -> str:
    with regular(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def inventory(member: Path, *, postgres: bool) -> dict[str, str]:
    """Record identities and hashes. Only inspected filesystem paths can be removed."""
    directory(member.parent)
    if not member.is_symlink() and not member.exists():
        return {}
    entries = {}
    pending = [directory(member)]
    while pending:
        path = pending.pop()
        relative = path.relative_to(member)
        if path.is_symlink() or path.is_mount():
            raise ValueError(f"Unsafe purge entry: {path}")
        if relative.parts:
            allowed = {"financial.dump", "contents.txt"} if postgres else {"raw"}
            if relative.parts[0] not in allowed | {"SHA256SUMS"}:
                raise ValueError(f"Unexpected purge entry: {path}")
        info = path.stat()
        identity = f"{info.st_dev}:{info.st_ino}"
        if path.is_dir():
            if relative.parts and (postgres or relative.parts[0] != "raw"):
                raise ValueError(f"Unexpected directory: {path}")
            pending.extend(path.iterdir())
            entries[str(relative)] = f"dir:{identity}"
        else:
            entries[str(relative)] = f"file:{identity}:{fingerprint(path)}"
    return entries


def remove_entries(member: Path, entries: dict[str, str]) -> None:
    # Only use keys from the current scan, never paths loaded from JSON.
    for key in sorted(entries, key=lambda k: len(Path(k).parts), reverse=True):
        path = member / key
        if entries[key].startswith("dir:"):
            path.rmdir()
        else:
            path.unlink()
    if entries:
        sync_directory(member.parent)


def purge_candidate(
    root: Path, folder: Path, now: datetime, *, resume: bool
) -> BackupPair:
    name = folder.name
    created = timestamp(name, "pair-")
    active, review, others = discover_pairs(root, now, resuming=name if resume else None)
    if review:
        raise ValueError("Purge blocked: incomplete_inventory")
    if resume:
        seen = set()
        for item in (*active, *others):
            if item.name == name:
                raise ValueError("Pending pair is active")
            for path in (item.postgres, item.minio):
                seen.add(str(path.relative_to(root)))
        pair = validate_pair(root, folder, seen, created, verify=False)
    else:
        pair = next(item for item in others if item.name == name)
    if incomplete(folder):
        raise ValueError("Incomplete purge metadata")
    grace = read_grace(folder, pair, now)
    newer = sum(item.created_at > pair.created_at for item in active)
    reason = purge_blocker(grace, now, newer, incomplete=False)
    if reason:
        raise ValueError(f"Purge blocked: {reason}")
    return pair


def validate_remaining(
    record: dict, metadata: dict[str, str], paths: list[str], scans: list[dict[str, str]]
) -> None:
    if record.get("metadata") != metadata or record.get("members") != paths:
        raise ValueError("Purge metadata changed")
    saved = record.get("inventory")
    if not isinstance(saved, list) or len(saved) != 2:
        raise ValueError("Invalid purge inventory")
    for scan, original in zip(scans, saved, strict=True):
        if not isinstance(original, dict) or not scan.items() <= original.items():
            raise ValueError("Backup changed since purge began")


def finish_purge(journal: Path, folder: Path, done: Path) -> None:
    if folder != done:
        folder.rename(done)
        sync_directory(done.parent)
        sync_directory(folder.parent)
    finished = done / "completed_at.txt"
    if finished.exists() or finished.is_symlink():
        regular(finished)
    else:
        publish(finished, (datetime.now(UTC).isoformat() + "\n").encode())
    journal.rename(done / "purge.json")
    sync_directory(done)
    sync_directory(journal.parent)


def purge_locations(root: Path, name: str, *, resume: bool) -> tuple[Path, Path]:
    held = directory(root / "quarantine") / name
    archive = root / "purged"
    if archive.exists() or archive.is_symlink():
        directory(archive)
    done = archive / name
    if held.is_symlink() or done.is_symlink() or held.exists() == done.exists():
        raise ValueError("Expected exactly one quarantine or audit directory")
    folder = directory(held if held.exists() else done)
    if not resume and folder != held:
        raise ValueError("Pair already purged")
    finished = folder / "completed_at.txt"
    if folder == held and (finished.is_symlink() or finished.exists()):
        raise ValueError("Unexpected completion marker")
    receipt = folder / "purge.json"
    if receipt.is_symlink() or receipt.exists():
        raise ValueError("Unexpected purge receipt")
    for path in (folder, archive):
        if path.exists() and (path.stat().st_dev != root.stat().st_dev or path.is_mount()):
            raise ValueError(f"Expected backup filesystem at {path}")
    return folder, done


def purge_pair(root: Path, name: str, *, resume: bool = False) -> str:
    """Permanently remove one eligible pair's payloads. Keep its metadata."""
    timestamp(name, "pair-")
    with backup_lock(root, exclusive=True):
        now = datetime.now(UTC)
        journal = root / PENDING
        if resume:
            record = json.loads(regular(journal).read_bytes())
            if not isinstance(record, dict) or record.get("pair") != name:
                raise ValueError("Pending purge does not match the requested pair")
        elif pending_purge(root):
            raise ValueError("Resolve the pending purge first")
        folder, done = purge_locations(root, name, resume=resume)
        pair = purge_candidate(root, folder, now, resume=resume)
        metadata = {
            key: fingerprint(folder / key)
            for key in ("members.txt", "before.txt", "after.txt", STAMP)
        }
        members = [pair.postgres, pair.minio]
        paths = [str(path.relative_to(root)) for path in members]
        scans = [inventory(pair.postgres, postgres=True), inventory(pair.minio, postgres=False)]
        if resume:
            validate_remaining(record, metadata, paths, scans)
            if folder == done and any(scans):
                raise ValueError("Unexpected payload after archival")
        else:
            if not all(scans):
                raise ValueError("Missing purge payload")
            done.parent.mkdir(mode=0o700, exist_ok=True)
            record = {
                "pair": name, "started_at": now.isoformat(), "members": paths,
                "metadata": metadata, "inventory": scans,
            }
            publish(journal, json.dumps(record, sort_keys=True).encode())
        for member, scan in zip(members, scans, strict=True):
            remove_entries(member, scan)
        finish_purge(journal, folder, done)
        return f"PURGED {name}"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--root", type=Path, help="Backup root (required for purge)")
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("--quarantine", metavar="PAIR", help="Move one expired pair out of the active inventory")
    actions.add_argument("--restore-pair", metavar="PAIR", help="Return one quarantined pair to the active inventory")
    actions.add_argument("--purge", metavar="PAIR", help="Permanently delete eligible payloads")
    actions.add_argument("--resume-purge", metavar="PAIR", help="Finish an interrupted purge")
    args = parser.parse_args()
    try:
        now = datetime.now(UTC)
        if args.purge is not None or args.resume_purge is not None:
            if args.root is None:
                parser.error("--purge and --resume-purge require --root")
            resume = args.resume_purge is not None
            name = args.resume_purge if resume else args.purge
            print(purge_pair(args.root, name, resume=resume))
            return 0
        root = args.root or Path.home() / "fdp/backups"
        if args.quarantine is not None or args.restore_pair is not None:
            restore = args.restore_pair is not None
            name = args.restore_pair if restore else args.quarantine
            print(move_pair(root, name, restore=restore))
            return 0
        results = plan(root, now)
    except BlockingIOError:
        print("BUSY backup lock held, retry later", file=sys.stderr)
        return 1
    except (OSError, ValueError) as error:
        action = "PURGE" if args.purge is not None or args.resume_purge is not None else "PLAN"
        print(f"{action}_ABORTED {error}", file=sys.stderr)
        return 1
    print(f"DRY_RUN days={AGE.days} minimum_pairs={MIN_PAIRS}")
    print(*results, sep="\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
