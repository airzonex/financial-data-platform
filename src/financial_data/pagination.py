from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date
from typing import Self

from financial_data.datasets import (
    DateStrategy,
    LoadStrategy,
    MoexDatasetConfig,
    PaginationStrategy,
)
from financial_data.sources import MoexClient, MoexPage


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

    def validate_row_count(self, actual_rows: int) -> None:
        if actual_rows != self.expected_rows:
            raise ValueError(
                f"Unexpected MOEX page row count at offset {self.index}: "
                f"expected {self.expected_rows}, got {actual_rows}"
            )


def validate_response_block(
    response: object,
    config: MoexDatasetConfig,
 ) -> tuple[list[str], list[list[object]]]:
    if not isinstance(response, dict):
        raise TypeError("Expected MOEX response as a dictionary")

    block_name = config.response_block

    if block_name not in response:
        raise ValueError(f"Missing MOEX response block: {block_name}")

    block = response[block_name]

    if not isinstance(block, dict):
        raise TypeError(f"Expected MOEX {block_name} as a dictionary")

    columns = block.get("columns")
    rows = block.get("data")

    if not isinstance(columns, list):
        raise TypeError(f"Expected MOEX {block_name}.columns as a list")

    if not all(
        isinstance(column, str) and column.strip()
        for column in columns
    ):
        raise ValueError("Invalid MOEX column name")

    if len(columns) != len(set(columns)):
        raise ValueError("Duplicate MOEX column names")

    missing = config.required_columns.difference(columns)

    if missing:
        raise ValueError(
            f"Missing required MOEX columns: {sorted(missing)}"
        )

    if not isinstance(rows, list):
        raise TypeError(f"Expected MOEX {block_name}.data as a list")

    for index, row in enumerate(rows):
        if not isinstance(row, list):
            raise TypeError(f"Expected MOEX row {index} as a list")

        if len(row) != len(columns):
            raise ValueError(
                f"MOEX row {index} does not match column count: "
                f"expected {len(columns)}, got {len(row)}"
            )

    return columns, rows


def validate_trade_dates(
    columns: list[str],
    rows: list[list[object]],
    config: MoexDatasetConfig,
    *,
    request_date: date | None,
) -> None:
    strategy = config.date_strategy

    if strategy is DateStrategy.NONE:
        if request_date is not None:
            raise ValueError("Dataset does not support a request date")
        return

    if strategy is not DateStrategy.FROM and strategy is not DateStrategy.DAILY:
        raise ValueError(f"Unsupported date strategy: {strategy!r}")

    if request_date is None:
        raise ValueError("Dataset requires a request date")

    if "TRADEDATE" not in columns:
        raise ValueError("Missing TRADEDATE column")

    date_index = columns.index("TRADEDATE")

    for index, row in enumerate(rows):
        value = row[date_index]

        if not isinstance(value, str):
            raise TypeError(
                f"Expected TRADEDATE as a string in row {index}"
            )

        try:
            trade_date = date.fromisoformat(value)
        except ValueError as exc:
            raise ValueError(
                f"Invalid TRADEDATE in row {index}: {value!r}"
            ) from exc

        if trade_date.isoformat() != value:
            raise ValueError(
                f"Invalid TRADEDATE format in row {index}: {value!r}"
            )

        if strategy is DateStrategy.FROM and trade_date < request_date:
            raise ValueError(
                f"TRADEDATE precedes requested start in row {index}: "
                f"{trade_date} < {request_date}"
            )

        elif strategy is DateStrategy.DAILY and trade_date != request_date:
            raise ValueError(
                f"Unexpected TRADEDATE in row {index}: "
                f"expected {request_date}, got {trade_date}"
            )


class MoexPaginator:
    def __init__(
        self,
        client: MoexClient,
        config: MoexDatasetConfig,
    ) -> None:
        self.client = client
        self.config = config

    @staticmethod
    def _validate_cursor_consistency(
        first: MoexCursor,
        current: MoexCursor,
    ) -> None:
        if current.total != first.total:
            raise ValueError(
                f"MOEX total changed during pagination: "
                f"expected {first.total}, got {current.total}"
            )

        if current.page_size != first.page_size:
            raise ValueError(
                f"MOEX page size changed during pagination: "
                f"expected {first.page_size}, got {current.page_size}"
            )

    def iter_pages(
        self,
        *,
        request_date: date | None = None,
    ) -> Iterator[MoexPage]:
        start = 0
        first_cursor: MoexCursor | None = None

        while True:
            page = self.client.fetch_page(
                self.config,
                request_date=request_date,
                start=start,
            )

            columns, rows = validate_response_block(
                page.data,
                self.config,
            )

            validate_trade_dates(
                columns,
                rows,
                self.config,
                request_date=request_date,
            )

            if self.config.pagination_strategy is PaginationStrategy.NONE:
                cursor_name = f"{self.config.response_block}.cursor"

                if cursor_name in page.data:
                    raise ValueError(
                        f"Unexpected cursor for unpaginated dataset: "
                        f"{self.config.name}"
                    )

                if self.config.load_strategy is LoadStrategy.SNAPSHOT and not rows:
                    raise ValueError(
                        f"Empty MOEX snapshot: {self.config.name}"
                    )

                yield page
                return

            if self.config.pagination_strategy is not PaginationStrategy.CURSOR:
                raise ValueError("Unsupported pagination strategy")

            cursor = MoexCursor.from_response(
                page.data,
                response_block=self.config.response_block,
                expected_start=start,
            )

            cursor.validate_row_count(len(rows))

            if first_cursor is None:
                first_cursor = cursor
            else:
                self._validate_cursor_consistency(
                    first_cursor,
                    cursor,
                )

            yield page

            next_start = cursor.next_start

            if next_start is None:
                return

            start = next_start
