import fcntl
import hashlib
import json
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from deploy.storage.retention import move_pair, plan, purge_pair, remove_entries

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

    def held_pair(self) -> Path:
        pair = self.expired_pair()
        move_pair(self.root, pair.name, NOW, restore=False)
        return self.root / "quarantine" / pair.name

    def test_grace_boundary(self) -> None:
        held = self.held_pair()
        deadline = NOW + timedelta(days=7)
        before = plan(self.root, deadline - timedelta(microseconds=1))
        self.assertIn(f"GRACE {held.name} ACTIVE", before[1])
        self.assertIn(f"ends={deadline.isoformat()}", before[1])
        self.assertIn(f"GRACE {held.name} ELAPSED", plan(self.root, deadline)[1])
        self.assertTrue(held.exists())

    def test_legacy_pair_has_no_inferred_deadline(self) -> None:
        held = self.held_pair()
        stamp = held / "quarantined_at.txt"
        stamp.unlink()
        report = plan(self.root, NOW + timedelta(days=90))
        self.assertIn("REVIEW reason=missing_timestamp", report[1])
        self.assertFalse(stamp.exists())
        move_pair(self.root, held.name, NOW, restore=True)
        self.assertTrue((self.pairs / held.name).is_dir())

    def test_invalid_quarantine_time_requires_review(self) -> None:
        held = self.held_pair()
        for value in (
            b"", b"bad", b"\xff", b"2026-12-10T12:00:00+00:00",
            b"2026-12-10T12:00:00\n", b"2026-12-10T12:00:00+03:00\n",
            b"2026-12-15T12:00:00+00:00\n", b"2026-11-14T12:00:00+00:00\n",
        ):
            with self.subTest(value=value):
                (held / "quarantined_at.txt").write_bytes(value)
                self.assertIn("REVIEW reason=invalid_timestamp", plan(self.root, NOW)[1])

    def test_requarantine_restarts_grace(self) -> None:
        held = self.held_pair()
        later = NOW + timedelta(days=10)
        move_pair(self.root, held.name, later, restore=True)
        self.assertFalse((self.pairs / held.name / "quarantined_at.txt").exists())
        move_pair(self.root, held.name, later, restore=False)
        self.assertIn(f"ACTIVE started={later.isoformat()}", plan(self.root, later)[1])

    def test_interrupted_timestamp_write(self) -> None:
        pair = self.expired_pair()
        with (
            patch("deploy.storage.retention.record_quarantine", side_effect=KeyboardInterrupt),
            self.assertRaises(KeyboardInterrupt),
        ):
            move_pair(self.root, pair.name, NOW, restore=False)
        self.assertIn("REVIEW reason=missing_timestamp", plan(self.root, NOW)[1])
        move_pair(self.root, pair.name, NOW, restore=True)
        self.assertTrue(pair.is_dir())

    def test_timestamp_symlink_is_not_trusted(self) -> None:
        held = self.held_pair()
        stamp = held / "quarantined_at.txt"
        target = self.root / "other"
        stamp.rename(target)
        stamp.symlink_to(target)
        self.assertIn("REVIEW reason=invalid_timestamp", plan(self.root, NOW)[1])

    def test_stale_active_marker_blocks_move(self) -> None:
        pair = self.expired_pair()
        (pair / "quarantined_at.txt").touch()
        with self.assertRaisesRegex(ValueError, "stale quarantine metadata"):
            move_pair(self.root, pair.name, NOW, restore=False)
        self.assertTrue(pair.exists())

    def test_purge_preview_boundary_and_no_changes(self) -> None:
        held = self.held_pair()
        deadline = NOW + timedelta(days=7)

        def snapshot() -> dict[Path, bytes | None]:
            return {
                p: p.read_bytes() if p.is_file() else None
                for p in self.root.rglob("*")
            }

        before = snapshot()
        early = plan(self.root, deadline - timedelta(microseconds=1))
        self.assertIn(
            f"PURGE_BLOCKED {held.name} reason=grace_active newer_active=7", early
        )
        report = plan(self.root, deadline)
        self.assertIn(f"WOULD_PURGE {held.name} newer_active=7", report)
        self.assertIn("PURGE_SUMMARY quarantined=1 would_purge=1 blocked=0", report)
        self.assertEqual(snapshot(), before)

    def test_purge_excludes_ties_and_other_quarantines(self) -> None:
        held = self.held_pair()
        other = self.pair(20)
        move_pair(self.root, other.name, NOW, restore=False)
        max(self.pairs.glob("pair-*")).rename(self.root / "aside")
        self.pair(30, serial=1)
        report = plan(self.root, NOW + timedelta(days=8))
        self.assertIn(
            f"PURGE_BLOCKED {held.name} reason=insufficient_newer_pairs newer_active=6",
            report,
        )
        self.assertIn("PURGE_SUMMARY quarantined=2 would_purge=0 blocked=2", report)

    def test_purge_blocked_by_incomplete_inventory(self) -> None:
        held = self.held_pair()
        (self.pair(10) / "INCOMPLETE").touch()
        report = plan(self.root, NOW + timedelta(days=8))
        self.assertIn(
            f"PURGE_BLOCKED {held.name} reason=incomplete_inventory newer_active=7",
            report,
        )

    def test_purge_requires_valid_marker(self) -> None:
        held = self.held_pair()
        marker = held / "quarantined_at.txt"
        marker.unlink()
        for reason in ("missing_timestamp", "invalid_timestamp"):
            report = plan(self.root, NOW + timedelta(days=90))
            self.assertIn(
                f"PURGE_BLOCKED {held.name} reason={reason} newer_active=7", report
            )
            marker.write_bytes(b"bad")

    def test_purge_aborts_on_damaged_active_backup(self) -> None:
        self.held_pair()
        latest = max((self.root / "postgres").glob("financial-*"))
        (latest / "financial.dump").write_bytes(b"corrupt")
        with self.assertRaises(ValueError):
            plan(self.root, NOW + timedelta(days=8))

    def test_purge_summary_omitted_without_quarantine(self) -> None:
        self.expired_pair()
        self.assertFalse(any("PURGE" in line for line in plan(self.root, NOW)))

    def purge_fixture(self) -> tuple[Path, Path, Path]:
        held = self.held_pair()
        clock = patch("deploy.storage.retention.datetime", wraps=datetime)
        clock.start().now.return_value = NOW + timedelta(days=8)
        self.addCleanup(clock.stop)
        pg, mo = (held / "members.txt").read_text(encoding="utf-8").splitlines()
        return held, self.root / pg, self.root / mo

    def test_purge_receipt_and_repeated_request(self) -> None:
        held, pg, mo = self.purge_fixture()
        (pg / "contents.txt").write_bytes(b"archive listing")
        standalone = self.root / "postgres" / "standalone"
        standalone.write_bytes(b"untouched")
        self.assertEqual(purge_pair(self.root, held.name), f"PURGED {held.name}")
        self.assertFalse(any(path.exists() for path in (held, pg, mo)))
        audit = self.root / "purged" / held.name
        data = json.loads((audit / "purge.json").read_bytes())
        self.assertEqual(data["pair"], held.name)
        self.assertEqual(data["members"], [str(p.relative_to(self.root)) for p in (pg, mo)])
        self.assertTrue((audit / "completed_at.txt").is_file())
        self.assertFalse((self.root / "purge-pending.json").exists())
        self.assertIn("valid=7 keep=7", plan(self.root, NOW)[-1])
        with self.assertRaises(ValueError):
            purge_pair(self.root, held.name)
        self.assertEqual(standalone.read_bytes(), b"untouched")

    def test_purge_checks_grace_and_lock(self) -> None:
        held, pg, mo = self.purge_fixture()
        with (self.pairs / ".lock").open("rb") as stream:
            fcntl.flock(stream, fcntl.LOCK_SH)
            with self.assertRaises(BlockingIOError):
                purge_pair(self.root, held.name)
        (held / "quarantined_at.txt").write_text(
            (NOW + timedelta(days=6)).isoformat() + "\n", encoding="ascii"
        )
        with self.assertRaisesRegex(ValueError, "grace_active"):
            purge_pair(self.root, held.name)
        self.assertTrue(pg.exists() and mo.exists())

    def test_purge_refuses_extra_entries(self) -> None:
        held, pg, mo = self.purge_fixture()
        (pg / "extra").write_bytes(b"keep")
        with self.assertRaisesRegex(ValueError, "Unexpected purge entry"):
            purge_pair(self.root, held.name)
        (pg / "extra").unlink()
        (pg / "contents.txt").symlink_to(mo / "SHA256SUMS")
        with self.assertRaisesRegex(ValueError, "Unsafe purge entry"):
            purge_pair(self.root, held.name)
        self.assertFalse((self.root / "purge-pending.json").exists())

    def interrupt_purge(self, name: str) -> None:
        with (
            patch("deploy.storage.retention.remove_entries", side_effect=InterruptedError),
            self.assertRaises(InterruptedError),
        ):
            purge_pair(self.root, name)
        self.assertTrue((self.root / "purge-pending.json").is_file())

    def test_pending_blocks_other_actions(self) -> None:
        held, pg, mo = self.purge_fixture()
        self.interrupt_purge(held.name)
        with self.assertRaisesRegex(ValueError, "Pending purge"):
            plan(self.root, NOW)
        with self.assertRaisesRegex(ValueError, "Pending purge"):
            move_pair(self.root, held.name, NOW, restore=True)
        with self.assertRaisesRegex(ValueError, "does not match"):
            purge_pair(self.root, max(self.pairs.glob("pair-*")).name, resume=True)
        self.assertTrue(pg.exists() and mo.exists())

    def test_resume_rechecks_minimum(self) -> None:
        held, pg, mo = self.purge_fixture()
        self.interrupt_purge(held.name)
        max(self.pairs.glob("pair-*")).rename(self.root / "aside")
        with self.assertRaisesRegex(ValueError, "insufficient_newer_pairs"):
            purge_pair(self.root, held.name, resume=True)
        self.assertTrue(pg.exists() and mo.exists())

    def test_resume_rejects_modified_file(self) -> None:
        held, pg, mo = self.purge_fixture()
        self.interrupt_purge(held.name)
        (mo / "raw/a/b").write_bytes(b"replacement")
        with self.assertRaisesRegex(ValueError, "Backup changed"):
            purge_pair(self.root, held.name, resume=True)
        self.assertTrue(pg.exists() and mo.exists())

    def test_resume_after_partial_deletion(self) -> None:
        held, pg, mo = self.purge_fixture()

        def interrupt(member: Path, entries: dict[str, str]) -> None:
            if member == mo:
                (mo / "raw/a/b").unlink()
                raise InterruptedError
            remove_entries(member, entries)

        with (
            patch("deploy.storage.retention.remove_entries", side_effect=interrupt),
            self.assertRaises(InterruptedError),
        ):
            purge_pair(self.root, held.name)
        self.assertFalse(pg.exists())
        self.assertTrue(mo.exists())
        purge_pair(self.root, held.name, resume=True)
        self.assertFalse(mo.exists())
        self.assertIn("valid=7 keep=7", plan(self.root, NOW)[-1])

    def test_resume_after_metadata_rename(self) -> None:
        held, _, _ = self.purge_fixture()
        with (
            patch("deploy.storage.retention.publish", side_effect=InterruptedError)
            as publish,
            self.assertRaises(InterruptedError),
        ):
            # First interrupt before journal publication.
            purge_pair(self.root, held.name)
        self.assertEqual(publish.call_count, 1)
        self.assertFalse((self.root / "purge-pending.json").exists())
        self.interrupt_purge(held.name)
        with (
            patch("deploy.storage.retention.publish", side_effect=InterruptedError),
            self.assertRaises(InterruptedError),
        ):
            purge_pair(self.root, held.name, resume=True)
        self.assertFalse(held.exists())
        purge_pair(self.root, held.name, resume=True)
        self.assertTrue((self.root / "purged" / held.name / "purge.json").is_file())
