import fcntl
import hashlib
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from deploy.storage.retention import plan

NOW = datetime(2026, 12, 14, 12, tzinfo=UTC)


class RetentionTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.pairs = self.root / "pairs"
        self.pairs.mkdir()
        (self.pairs / ".lock").touch()

    def pair(self, days: int, serial: int = 0) -> Path:
        stamp = NOW - timedelta(days=days)
        key = f"{stamp:%Y%m%dT%H%M%SZ}-{serial:06d}"
        pair = self.pairs / f"pair-{key}"
        pair.mkdir()
        for filename in ("before.txt", "after.txt"):
            (pair / filename).write_bytes(b"step|1|5|success\n")
        members = [f"postgres/financial-{key}", f"minio/raw-{key}"]
        (pair / "members.txt").write_text("\n".join(members) + "\n", encoding="utf-8")
        for member, filename in zip(members, ("financial.dump", "raw/a/b"), strict=True):
            path = self.root / member / filename
            path.parent.mkdir(parents=True)
            path.write_bytes(b"content")
            digest = hashlib.sha256(b"content").hexdigest()
            (self.root / member / "SHA256SUMS").write_text(
                f"{digest}  {filename}\n", encoding="utf-8"
            )
        return pair

    def test_inventory(self) -> None:
        for i in range(3):
            self.pair(0, i)
        (self.root / "minio/verify-example").mkdir()
        (self.root / "postgres/financial-manual").mkdir()
        self.assertEqual(plan(self.root, NOW)[-1], "SUMMARY valid=3 keep=3 would_expire=0 review=0")

    def test_boundary_and_no_deletion(self) -> None:
        for i in range(7):
            self.pair(i)
        oldest = self.pair(14)
        self.assertIn("would_expire=0", plan(self.root, NOW)[-1])
        self.assertIn("would_expire=1", plan(self.root, NOW + timedelta(seconds=1))[-1])
        self.assertTrue(oldest.exists())

    def test_minimum_and_incomplete(self) -> None:
        for i in range(7):
            self.pair(30 + i)
        (self.pair(1) / "INCOMPLETE").touch()
        self.assertIn("keep=7 would_expire=0 review=1", plan(self.root, NOW)[-1])

    def test_equal_timestamps(self) -> None:
        for i in range(8):
            self.pair(20, i)
        self.assertIn("keep=8", plan(self.root, NOW)[-1])

    def test_busy(self) -> None:
        with (self.pairs / ".lock").open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            with self.assertRaises(BlockingIOError):
                plan(self.root, NOW)

    def test_traversal(self) -> None:
        (self.pair(1) / "members.txt").write_bytes(b"postgres/financial-../../bad\nminio/raw-x\n")
        with self.assertRaises(ValueError):
            plan(self.root, NOW)

    def test_bad_checksum(self) -> None:
        self.pair(1)
        next(self.root.glob("postgres/*/financial.dump")).write_bytes(b"bad")
        with self.assertRaisesRegex(ValueError, "Checksum mismatch"):
            plan(self.root, NOW)

    def test_duplicate_reference(self) -> None:
        original = self.pair(1) / "members.txt"
        (self.pair(2) / "members.txt").write_bytes(original.read_bytes())
        with self.assertRaisesRegex(ValueError, "Shared"):
            plan(self.root, NOW)

    def test_symlink(self) -> None:
        self.pair(1)
        next(self.root.glob("minio/*/raw")).joinpath("link").symlink_to(self.root)
        with self.assertRaises(ValueError):
            plan(self.root, NOW)

    def test_unlisted_object(self) -> None:
        self.pair(1)
        next(self.root.glob("minio/*/raw")).joinpath("extra").touch()
        with self.assertRaisesRegex(ValueError, "missing from checksum"):
            plan(self.root, NOW)

    def test_snapshots(self) -> None:
        (self.pair(1) / "after.txt").write_bytes(b"changed")
        with self.assertRaises(ValueError):
            plan(self.root, NOW)
