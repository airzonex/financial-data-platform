import hashlib
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from deploy.storage.backup_freshness import check
from deploy.storage.retention import backup_lock

NOW = datetime(2026, 12, 15, 12, tzinfo=UTC)


class BackupFreshnessTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root / "pairs").mkdir()
        (self.root / "pairs/.lock").touch()

    def pair(self, hours: int) -> Path:
        stamp = NOW - timedelta(hours=hours)
        key = f"{stamp:%Y%m%dT%H%M%SZ}-abc123"
        pair = self.root / "pairs" / f"pair-{key}"
        pair.mkdir()
        for name in ("before.txt", "after.txt"):
            (pair / name).write_bytes(b"step|1|5|success\n")
        members = (f"postgres/financial-{key}", f"minio/raw-{key}")
        (pair / "members.txt").write_text("\n".join(members) + "\n", encoding="ascii")
        files = ("financial.dump", "raw/moex/part-0000.json")
        for member, filename in zip(members, files, strict=True):
            path = self.root / member / filename
            path.parent.mkdir(parents=True)
            path.write_bytes(b"synthetic")
            digest = hashlib.sha256(b"synthetic").hexdigest()
            (self.root / member / "SHA256SUMS").write_text(
                f"{digest}  {filename}\n", encoding="ascii"
            )
        return pair

    def test_empty(self) -> None:
        self.assertEqual(check(self.root, NOW), (1, "BACKUP_MISSING incomplete=0"))

    def test_boundary(self) -> None:
        self.pair(48)
        self.assertEqual(check(self.root, NOW - timedelta(seconds=1))[0], 0)
        code, message = check(self.root, NOW)
        self.assertEqual(code, 1)
        self.assertIn("BACKUP_STALE", message)

    def test_newest_completed_pair(self) -> None:
        newest = self.pair(6)
        self.pair(80)
        (self.pair(1) / "INCOMPLETE").touch()
        code, message = check(self.root, NOW)
        self.assertEqual(code, 0)
        self.assertIn(f"BACKUP_FRESH pair={newest.name} age_seconds=21600", message)
        self.assertIn("incomplete=1", message)

    def test_incomplete_cannot_mask_stale(self) -> None:
        self.pair(50)
        (self.pair(2) / "INCOMPLETE").touch()
        self.assertEqual(check(self.root, NOW)[0], 1)

    def test_quarantine_excluded(self) -> None:
        pair = self.pair(1)
        (self.root / "quarantine").mkdir()
        pair.rename(self.root / "quarantine" / pair.name)
        self.assertEqual(check(self.root, NOW)[0], 1)

    def test_future_timestamp(self) -> None:
        self.pair(-1)
        self.assertEqual(check(self.root, NOW)[0], 2)

    def test_checksum_error(self) -> None:
        self.pair(1)
        next(self.root.glob("postgres/*/financial.dump")).write_bytes(b"changed")
        self.assertEqual(check(self.root, NOW)[0], 2)

    def test_pending_purge(self) -> None:
        (self.root / "purge-pending.json").touch()
        self.assertEqual(check(self.root, NOW)[0], 2)

    def test_busy(self) -> None:
        with backup_lock(self.root, exclusive=True):
            self.assertEqual(check(self.root, NOW)[0], 75)

    def test_read_only(self) -> None:
        self.pair(2)

        def snapshot() -> dict[Path, bytes | None]:
            return {
                p: p.read_bytes() if p.is_file() else None
                for p in self.root.rglob("*")
            }

        before = snapshot()
        self.assertEqual(check(self.root, NOW)[0], 0)
        self.assertEqual(snapshot(), before)
