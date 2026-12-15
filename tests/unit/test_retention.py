import fcntl
import hashlib
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from deploy.storage.retention import move_pair, plan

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

    def expired_pair(self) -> Path:
        for i in range(7):
            self.pair(i)
        return self.pair(30)

    def test_quarantine_round_trip(self) -> None:
        pair = self.expired_pair()
        members = (pair / "members.txt").read_text(encoding="utf-8").splitlines()
        original = plan(self.root, NOW)
        self.assertFalse((self.root / "quarantine").exists())
        move_pair(self.root, pair.name, NOW, restore=False)
        self.assertFalse(pair.exists())
        self.assertTrue(all((self.root / member).is_dir() for member in members))
        report = plan(self.root, NOW)
        self.assertIn(f"QUARANTINED {pair.name}", report)
        self.assertIn("valid=7 keep=7 would_expire=0", report[-1])
        move_pair(self.root, pair.name, NOW, restore=True)
        self.assertEqual(plan(self.root, NOW), original)

    def test_protect_minimum(self) -> None:
        pair = self.pair(30)
        with self.assertRaisesRegex(ValueError, "not eligible"):
            move_pair(self.root, pair.name, NOW, restore=False)
        self.assertTrue(pair.exists())

    def test_protect_recent(self) -> None:
        self.expired_pair()
        pair = self.pair(14)
        with self.assertRaisesRegex(ValueError, "not eligible"):
            move_pair(self.root, pair.name, NOW, restore=False)

    def test_review_blocks_move(self) -> None:
        pair = self.expired_pair()
        (self.pair(10) / "INCOMPLETE").touch()
        with self.assertRaisesRegex(ValueError, "incomplete"):
            move_pair(self.root, pair.name, NOW, restore=False)
        self.assertTrue(pair.exists())

    def test_shared_lock_blocks_move(self) -> None:
        pair = self.expired_pair()
        with (self.pairs / ".lock").open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_SH)
            with self.assertRaises(BlockingIOError):
                move_pair(self.root, pair.name, NOW, restore=False)

    def test_quarantine_symlink(self) -> None:
        pair = self.expired_pair()
        (self.root / "quarantine").symlink_to(self.root)
        with self.assertRaises(ValueError):
            move_pair(self.root, pair.name, NOW, restore=False)
        self.assertTrue(pair.exists())

    def test_interruption_before_rename(self) -> None:
        pair = self.expired_pair()
        original = plan(self.root, NOW)
        with patch.object(Path, "rename", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            move_pair(self.root, pair.name, NOW, restore=False)
        self.assertEqual(plan(self.root, NOW), original)

    def test_interruption_after_rename(self) -> None:
        pair = self.expired_pair()
        rename = Path.rename

        def interrupted(source: Path, destination: Path) -> None:
            rename(source, destination)
            raise KeyboardInterrupt

        with patch.object(Path, "rename", interrupted), self.assertRaises(KeyboardInterrupt):
            move_pair(self.root, pair.name, NOW, restore=False)
        self.assertIn(f"QUARANTINED {pair.name}", plan(self.root, NOW))
        move_pair(self.root, pair.name, NOW, restore=True)
        self.assertTrue(pair.exists())

    def test_duplicate_pair_cannot_replace_destination(self) -> None:
        pair = self.expired_pair()
        (self.root / "quarantine" / pair.name).mkdir(parents=True)
        with self.assertRaisesRegex(ValueError, "Duplicate pair"):
            move_pair(self.root, pair.name, NOW, restore=False)
        self.assertTrue(pair.exists())

    def test_quarantine_member_reuse(self) -> None:
        pair = self.expired_pair()
        manifest = (pair / "members.txt").read_bytes()
        move_pair(self.root, pair.name, NOW, restore=False)
        (self.pair(8) / "members.txt").write_bytes(manifest)
        with self.assertRaisesRegex(ValueError, "Shared backup member"):
            plan(self.root, NOW)
