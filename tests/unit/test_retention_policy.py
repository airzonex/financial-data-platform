from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest import TestCase

from deploy.storage.retention import BackupPair, Reason, calculate_retention

NOW = datetime(2026, 12, 14, 12, tzinfo=UTC)


def make_pair(number: int, age: int) -> BackupPair:
    return BackupPair(
        name=f"pair-{number}",
        created_at=NOW - timedelta(days=age),
        postgres=Path(f"postgres/financial-{number}"),
        minio=Path(f"minio/raw-{number}"),
    )


class RetentionPolicyTests(TestCase):
    def test_empty(self) -> None:
        self.assertEqual(calculate_retention([], NOW), [])

    def test_unsorted_input_preserves_members(self) -> None:
        oldest = make_pair(8, 30)
        pairs = [oldest, *(make_pair(i, i) for i in range(7))]
        decisions = calculate_retention(pairs, NOW)
        self.assertEqual(decisions[-1].reason, Reason.EXPIRED)
        self.assertEqual(decisions[-1].pair, oldest)
        self.assertEqual(pairs[0], oldest)

    def test_age_boundary(self) -> None:
        pairs = [make_pair(i, i) for i in range(7)] + [make_pair(7, 14)]
        self.assertEqual(calculate_retention(pairs, NOW)[-1].reason, Reason.WITHIN_RETENTION)
        later = NOW + timedelta(seconds=1)
        self.assertEqual(calculate_retention(pairs, later)[-1].reason, Reason.EXPIRED)

    def test_fewer_than_seven_old_pairs(self) -> None:
        decisions = calculate_retention([make_pair(1, 90)], NOW)
        self.assertEqual(decisions[0].reason, Reason.MINIMUM_COUNT)

    def test_tie_at_seventh_position(self) -> None:
        ages = [1, 2, 3, 4, 5, 6, 20, 20, 21]
        pairs = [make_pair(i, age) for i, age in enumerate(ages)]
        decisions = calculate_retention(pairs, NOW)
        self.assertEqual(
            [d.reason for d in decisions[6:]],
            [Reason.MINIMUM_COUNT, Reason.MINIMUM_COUNT, Reason.EXPIRED],
        )
