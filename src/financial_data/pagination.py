from dataclasses import dataclass
from typing import Self


@dataclass(frozen=True, slots=True)
class MoexCursor:
    index: int
    total: int
    page_size: int

    def __post_init__(self) -> None:
        for name, value in (
            ("index", self.index),
            ("total", self.total),
            ("page_size", self.page_size),
        ):
            if type(value) is not int:
                raise TypeError(f"Expected MOEX {name} as an integer")

        if self.index < 0:
            raise ValueError("MOEX cursor index cannot be negative")

        if self.total < 0:
            raise ValueError("MOEX total cannot be negative")

        if self.page_size <= 0:
            raise ValueError("MOEX page size must be positive")

        if self.total == 0 and self.index != 0:
            raise ValueError("Empty MOEX result requires zero index")

        if self.total > 0 and self.index >= self.total:
            raise ValueError("MOEX cursor index exceeds available records")

    @classmethod
    def from_response(
        cls,
        response: dict[str, object],
        *,
        response_block: str,
        expected_start: int,
    ) -> Self:
        cursor_name = f"{response_block}.cursor"

        if cursor_name not in response:
            raise ValueError(f"Missing MOEX cursor: {cursor_name}")

        block = response[cursor_name]

        if not isinstance(block, dict):
            raise TypeError("Expected MOEX cursor as a dictionary")

        columns = block.get("columns")
        data = block.get("data")

        if columns != ["INDEX", "TOTAL", "PAGESIZE"]:
            raise ValueError("Unexpected MOEX cursor columns")

        if not isinstance(data, list):
            raise TypeError("Expected MOEX cursor data as a list")

        if len(data) != 1:
            raise ValueError("Expected exactly one MOEX cursor row")

        row = data[0]

        if not isinstance(row, list):
            raise TypeError("Expected MOEX cursor row as a list")

        if len(row) != 3:
            raise ValueError("Expected three MOEX cursor values")

        cursor = cls(
            index=row[0],
            total=row[1],
            page_size=row[2],
        )

        if cursor.index != expected_start:
            raise ValueError(
                f"MOEX cursor offset mismatch: "
                f"expected {expected_start}, got {cursor.index}"
            )

        return cursor

    @property
    def expected_rows(self) -> int:
        return min(self.page_size, self.total - self.index)

    @property
    def next_start(self) -> int | None:
        offset = self.index + self.page_size

        if offset >= self.total:
            return None

        return offset