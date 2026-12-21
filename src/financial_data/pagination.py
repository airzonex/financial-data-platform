from dataclasses import dataclass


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

    @property
    def expected_rows(self) -> int:
        return min(self.page_size, self.total - self.index)

    @property
    def next_start(self) -> int | None:
        offset = self.index + self.page_size

        if offset >= self.total:
            return None

        return offset