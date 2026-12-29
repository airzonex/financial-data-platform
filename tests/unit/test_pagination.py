from dataclasses import replace
from datetime import date

import pytest

from financial_data.datasets import (
    MOEX_SECURITIES_CONFIG,
    MOEX_SHARES_DAILY_CONFIG,
    RGBI_CONFIG,
    MoexDatasetConfig,
)
from financial_data.pagination import (
    MoexCursor,
    validate_response_block,
    validate_trade_dates,
)


@pytest.mark.parametrize(
    ("index", "total", "page_size", "expected_rows", "next_start"),
    [
        pytest.param(0, 513, 100, 100, 100, id="first-page"),
        pytest.param(100, 513, 100, 100, 200, id="middle-page"),
        pytest.param(400, 513, 100, 100, 500, id="penultimate-page"),
        pytest.param(500, 513, 100, 13, None, id="partial-last-page"),
        pytest.param(0, 0, 100, 0, None, id="empty-result"),
        pytest.param(0, 1, 100, 1, None, id="single-record"),
        pytest.param(0, 50, 100, 50, None, id="single-partial-page"),
        pytest.param(0, 100, 100, 100, None, id="exactly-one-page"),
        pytest.param(0, 101, 100, 100, 100, id="one-extra-record"),
        pytest.param(100, 101, 100, 1, None, id="last-single-record"),
        pytest.param(400, 500, 100, 100, None, id="exact-last-page"),
    ],
)
def test_cursor_pagination(
    index: int,
    total: int,
    page_size: int,
    expected_rows: int,
    next_start: int | None,
) -> None:
    cursor = MoexCursor(
        index=index,
        total=total,
        page_size=page_size,
    )

    assert cursor.expected_rows == expected_rows
    assert cursor.next_start == next_start


@pytest.mark.parametrize(
    ("index", "total", "page_size", "error"),
    [
        pytest.param(
            -1, 513, 100,
            "MOEX cursor index cannot be negative",
            id="negative-index",
        ),
        pytest.param(
            0, -1, 100,
            "MOEX total cannot be negative",
            id="negative-total",
        ),
        pytest.param(
            0, 513, 0,
            "MOEX page size must be positive",
            id="zero-page-size",
        ),
        pytest.param(
            0, 513, -100,
            "MOEX page size must be positive",
            id="negative-page-size",
        ),
        pytest.param(
            100, 0, 100,
            "Empty MOEX result requires zero index",
            id="empty-result-with-offset",
        ),
        pytest.param(
            513, 513, 100,
            "MOEX cursor index exceeds available records",
            id="index-equals-total",
        ),
        pytest.param(
            600, 513, 100,
            "MOEX cursor index exceeds available records",
            id="index-exceeds-total",
        ),
    ],
)
def test_cursor_rejects_invalid_values(
    index: int,
    total: int,
    page_size: int,
    error: str,
) -> None:
    with pytest.raises(ValueError, match=error):
        MoexCursor(index, total, page_size)


@pytest.mark.parametrize(
    ("index", "total", "page_size"),
    [
        pytest.param("0", 513, 100, id="string-index"),
        pytest.param(0, "513", 100, id="string-total"),
        pytest.param(0, 513, "100", id="string-page-size"),
        pytest.param(0.0, 513, 100, id="float-index"),
        pytest.param(0, None, 100, id="null-total"),
        pytest.param(False, 513, 100, id="boolean-index"),
        pytest.param(0, True, 100, id="boolean-total"),
        pytest.param(0, 513, True, id="boolean-page-size"),
    ],
)
def test_cursor_rejects_invalid_types(
    index: object,
    total: object,
    page_size: object,
) -> None:
    with pytest.raises(TypeError, match="Expected MOEX"):
        MoexCursor(index, total, page_size)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("response_block", "index", "total", "page_size"),
    [
        pytest.param("history", 0, 513, 100, id="first-page"),
        pytest.param("history", 100, 513, 100, id="middle-page"),
        pytest.param("history", 500, 513, 100, id="last-page"),
        pytest.param("history", 0, 0, 100, id="empty-result"),
        pytest.param("other", 0, 200, 50, id="custom-block"),
    ],
)
def test_cursor_from_response(
    response_block: str,
    index: int,
    total: int,
    page_size: int,
) -> None:
    response: dict[str, object] = {
        f"{response_block}.cursor": {
            "columns": ["INDEX", "TOTAL", "PAGESIZE"],
            "data": [[index, total, page_size]],
        }
    }

    cursor = MoexCursor.from_response(
        response,
        response_block=response_block,
        expected_start=index,
    )

    assert cursor == MoexCursor(index, total, page_size)


@pytest.mark.parametrize(
    ("response", "error_type", "message"),
    [
        pytest.param(
            {},
            ValueError,
            "Missing MOEX cursor",
            id="missing-cursor",
        ),
        pytest.param(
            {"history.cursor": None},
            TypeError,
            "Expected MOEX cursor as a dictionary",
            id="null-cursor",
        ),
        pytest.param(
            {"history.cursor": []},
            TypeError,
            "Expected MOEX cursor as a dictionary",
            id="cursor-is-list",
        ),
        pytest.param(
            {"history.cursor": {}},
            ValueError,
            "Unexpected MOEX cursor columns",
            id="missing-columns",
        ),
        pytest.param(
            {
                "history.cursor": {
                    "columns": ["INDEX", "PAGESIZE", "TOTAL"],
                    "data": [[0, 100, 513]],
                }
            },
            ValueError,
            "Unexpected MOEX cursor columns",
            id="reordered-columns",
        ),
        pytest.param(
            {
                "history.cursor": {
                    "columns": ["INDEX", "TOTAL"],
                    "data": [[0, 513]],
                }
            },
            ValueError,
            "Unexpected MOEX cursor columns",
            id="incomplete-columns",
        ),
    ],
)
def test_cursor_rejects_malformed_block(
    response: dict[str, object],
    error_type: type[Exception],
    message: str,
) -> None:
    with pytest.raises(error_type, match=message):
        MoexCursor.from_response(
            response,
            response_block="history",
            expected_start=0,
        )


@pytest.mark.parametrize(
    ("data", "error_type", "message"),
    [
        pytest.param(
            None,
            TypeError,
            "Expected MOEX cursor data as a list",
            id="null-data",
        ),
        pytest.param(
            {},
            TypeError,
            "Expected MOEX cursor data as a list",
            id="data-is-dictionary",
        ),
        pytest.param(
            [],
            ValueError,
            "Expected exactly one MOEX cursor row",
            id="empty-data",
        ),
        pytest.param(
            [[0, 513, 100], [100, 513, 100]],
            ValueError,
            "Expected exactly one MOEX cursor row",
            id="multiple-rows",
        ),
        pytest.param(
            [None],
            TypeError,
            "Expected MOEX cursor row as a list",
            id="null-row",
        ),
        pytest.param(
            [[0, 513]],
            ValueError,
            "Expected three MOEX cursor values",
            id="too-few-values",
        ),
        pytest.param(
            [[0, 513, 100, 42]],
            ValueError,
            "Expected three MOEX cursor values",
            id="too-many-values",
        ),
        pytest.param(
            [["0", 513, 100]],
            TypeError,
            "Expected MOEX index as an integer",
            id="invalid-index-type",
        ),
        pytest.param(
            [[0, 513, 0]],
            ValueError,
            "MOEX page size must be positive",
            id="invalid-page-size",
        ),
    ],
)
def test_cursor_rejects_malformed_data(
    data: object,
    error_type: type[Exception],
    message: str,
) -> None:
    response: dict[str, object] = {
        "history.cursor": {
            "columns": ["INDEX", "TOTAL", "PAGESIZE"],
            "data": data,
        }
    }

    with pytest.raises(error_type, match=message):
        MoexCursor.from_response(
            response,
            response_block="history",
            expected_start=0,
        )


@pytest.mark.parametrize(
    ("expected_start", "actual_start"),
    [
        pytest.param(100, 0, id="repeated-first-page"),
        pytest.param(100, 200, id="skipped-page"),
        pytest.param(200, 100, id="previous-page"),
    ],
)
def test_cursor_rejects_offset_mismatch(
    expected_start: int,
    actual_start: int,
) -> None:
    response: dict[str, object] = {
        "history.cursor": {
            "columns": ["INDEX", "TOTAL", "PAGESIZE"],
            "data": [[actual_start, 513, 100]],
        }
    }

    with pytest.raises(ValueError, match="MOEX cursor offset mismatch"):
        MoexCursor.from_response(
            response,
            response_block="history",
            expected_start=expected_start,
        )


@pytest.mark.parametrize(
    "config",
    [
        pytest.param(RGBI_CONFIG, id="rgbi"),
        pytest.param(MOEX_SECURITIES_CONFIG, id="securities"),
        pytest.param(MOEX_SHARES_DAILY_CONFIG, id="shares-daily"),
    ],
)
def test_validate_response_block(
    config: MoexDatasetConfig,
) -> None:
    columns = sorted(config.required_columns)
    rows = [[None] * len(columns)]

    response = {
        config.response_block: {
            "columns": columns,
            "data": rows,
        }
    }

    actual_columns, actual_rows = validate_response_block(
        response,
        config,
    )

    assert actual_columns == columns
    assert actual_rows == rows


def test_validate_response_accepts_extra_columns() -> None:
    columns = ["TRADEDATE", "CLOSE", "CURRENCYID", "EXTRA"]
    rows = [["2026-12-17", 120.5, "SUR", 42]]

    response = {
        "history": {
            "columns": columns,
            "data": rows,
        }
    }

    actual_columns, actual_rows = validate_response_block(
        response,
        RGBI_CONFIG,
    )

    assert actual_columns == columns
    assert actual_rows == rows


def test_validate_response_accepts_reordered_columns() -> None:
    columns = ["CURRENCYID", "CLOSE", "TRADEDATE"]
    rows = [["SUR", 120.5, "2026-12-17"]]

    response = {
        "history": {
            "columns": columns,
            "data": rows,
        }
    }

    actual_columns, actual_rows = validate_response_block(
        response,
        RGBI_CONFIG,
    )

    assert actual_columns == columns
    assert actual_rows == rows


def test_validate_response_accepts_empty_rows() -> None:
    columns = ["TRADEDATE", "CLOSE", "CURRENCYID"]

    response = {
        "history": {
            "columns": columns,
            "data": [],
        }
    }

    actual_columns, actual_rows = validate_response_block(
        response,
        RGBI_CONFIG,
    )

    assert actual_columns == columns
    assert actual_rows == []


@pytest.mark.parametrize(
    ("response", "error_type", "message"),
    [
        pytest.param(
            None,
            TypeError,
            "Expected MOEX response as a dictionary",
            id="null-response",
        ),
        pytest.param(
            [],
            TypeError,
            "Expected MOEX response as a dictionary",
            id="response-is-list",
        ),
        pytest.param(
            {},
            ValueError,
            "Missing MOEX response block",
            id="missing-block",
        ),
        pytest.param(
            {"history": None},
            TypeError,
            "Expected MOEX history as a dictionary",
            id="null-block",
        ),
        pytest.param(
            {"history": []},
            TypeError,
            "Expected MOEX history as a dictionary",
            id="block-is-list",
        ),
        pytest.param(
            {"history": {}},
            TypeError,
            r"Expected MOEX history\.columns as a list",
            id="missing-columns",
        ),
    ],
)
def test_validate_response_rejects_malformed_block(
    response: object,
    error_type: type[Exception],
    message: str,
) -> None:
    with pytest.raises(error_type, match=message):
        validate_response_block(response, RGBI_CONFIG)


@pytest.mark.parametrize(
    ("columns", "error_type", "message"),
    [
        pytest.param(
            None,
            TypeError,
            r"Expected MOEX history\.columns as a list",
            id="null-columns",
        ),
        pytest.param(
            "TRADEDATE",
            TypeError,
            r"Expected MOEX history\.columns as a list",
            id="columns-as-string",
        ),
        pytest.param(
            [],
            ValueError,
            "Missing required MOEX columns",
            id="empty-columns",
        ),
        pytest.param(
            ["TRADEDATE", "CLOSE"],
            ValueError,
            "Missing required MOEX columns",
            id="missing-required-column",
        ),
        pytest.param(
            ["TRADEDATE", "CLOSE", "CURRENCYID", "CLOSE"],
            ValueError,
            "Duplicate MOEX column names",
            id="duplicate-column",
        ),
        pytest.param(
            ["TRADEDATE", "CLOSE", "CURRENCYID", None],
            ValueError,
            "Invalid MOEX column name",
            id="null-column-name",
        ),
        pytest.param(
            ["TRADEDATE", "CLOSE", "CURRENCYID", ""],
            ValueError,
            "Invalid MOEX column name",
            id="empty-column-name",
        ),
        pytest.param(
            ["TRADEDATE", "CLOSE", "CURRENCYID", "   "],
            ValueError,
            "Invalid MOEX column name",
            id="whitespace-column-name",
        ),
        pytest.param(
            ["TRADEDATE", "CLOSE", "CURRENCYID", 42],
            ValueError,
            "Invalid MOEX column name",
            id="numeric-column-name",
        ),
    ],
)
def test_validate_response_rejects_invalid_columns(
    columns: object,
    error_type: type[Exception],
    message: str,
) -> None:
    response = {
        "history": {
            "columns": columns,
            "data": [],
        }
    }

    with pytest.raises(error_type, match=message):
        validate_response_block(response, RGBI_CONFIG)


@pytest.mark.parametrize(
    ("rows", "error_type", "message"),
    [
        pytest.param(
            None,
            TypeError,
            r"Expected MOEX history\.data as a list",
            id="null-data",
        ),
        pytest.param(
            {},
            TypeError,
            r"Expected MOEX history\.data as a list",
            id="data-as-dictionary",
        ),
        pytest.param(
            [None],
            TypeError,
            "Expected MOEX row 0 as a list",
            id="null-row",
        ),
        pytest.param(
            [{"CLOSE": 120.5}],
            TypeError,
            "Expected MOEX row 0 as a list",
            id="row-as-dictionary",
        ),
        pytest.param(
            [["2026-12-17", 120.5]],
            ValueError,
            "MOEX row 0 does not match column count",
            id="too-few-values",
        ),
        pytest.param(
            [["2026-12-17", 120.5, "SUR", 42]],
            ValueError,
            "MOEX row 0 does not match column count",
            id="too-many-values",
        ),
        pytest.param(
            [
                ["2026-12-17", 120.5, "SUR"],
                ["2026-12-18", 121.2],
            ],
            ValueError,
            "MOEX row 1 does not match column count",
            id="invalid-second-row",
        ),
    ],
)
def test_validate_response_rejects_invalid_rows(
    rows: object,
    error_type: type[Exception],
    message: str,
) -> None:
    response = {
        "history": {
            "columns": ["TRADEDATE", "CLOSE", "CURRENCYID"],
            "data": rows,
        }
    }

    with pytest.raises(error_type, match=message):
        validate_response_block(response, RGBI_CONFIG)


@pytest.mark.parametrize(
    ("config", "request_date", "trade_dates"),
    [
        pytest.param(
            RGBI_CONFIG,
            date(2026, 12, 14),
            ["2026-12-14"],
            id="from-exact-start",
        ),
        pytest.param(
            RGBI_CONFIG,
            date(2026, 12, 14),
            ["2026-12-15", "2026-12-16"],
            id="from-later-dates",
        ),
        pytest.param(
            RGBI_CONFIG,
            date(2026, 12, 14),
            ["2026-12-14", "2026-12-15", "2026-12-16"],
            id="from-multiple-dates",
        ),
        pytest.param(
            MOEX_SHARES_DAILY_CONFIG,
            date(2026, 12, 17),
            ["2026-12-17", "2026-12-17"],
            id="daily-same-date",
        ),
        pytest.param(
            RGBI_CONFIG,
            date(2026, 12, 14),
            [],
            id="from-empty-response",
        ),
        pytest.param(
            MOEX_SHARES_DAILY_CONFIG,
            date(2026, 12, 13),
            [],
            id="daily-empty-response",
        ),
    ],
)
def test_validate_trade_dates_accepts_valid_dates(
    config: MoexDatasetConfig,
    request_date: date,
    trade_dates: list[str],
) -> None:
    columns = ["SECID", "TRADEDATE"]

    rows: list[list[object]] = [
        ["TEST", value] for value in trade_dates
    ]

    validate_trade_dates(
        columns,
        rows,
        config,
        request_date=request_date,
    )


@pytest.mark.parametrize(
    ("config", "trade_dates", "message"),
    [
        pytest.param(
            RGBI_CONFIG,
            ["2026-12-16"],
            "TRADEDATE precedes requested start",
            id="from-earlier-date",
        ),
        pytest.param(
            RGBI_CONFIG,
            ["2026-12-17", "2026-12-16"],
            "TRADEDATE precedes requested start in row 1",
            id="from-invalid-second-row",
        ),
        pytest.param(
            MOEX_SHARES_DAILY_CONFIG,
            ["2026-12-16"],
            "Unexpected TRADEDATE",
            id="daily-earlier-date",
        ),
        pytest.param(
            MOEX_SHARES_DAILY_CONFIG,
            ["2026-12-18"],
            "Unexpected TRADEDATE",
            id="daily-later-date",
        ),
        pytest.param(
            MOEX_SHARES_DAILY_CONFIG,
            ["2026-12-17", "2026-12-18"],
            "Unexpected TRADEDATE in row 1",
            id="daily-mixed-dates",
        ),
    ],
)
def test_validate_trade_dates_rejects_unexpected_dates(
    config: MoexDatasetConfig,
    trade_dates: list[str],
    message: str,
) -> None:
    columns = ["SECID", "TRADEDATE"]

    rows: list[list[object]] = [
        ["TEST", value] for value in trade_dates
    ]

    with pytest.raises(ValueError, match=message):
        validate_trade_dates(
            columns,
            rows,
            config,
            request_date=date(2026, 12, 17),
        )


@pytest.mark.parametrize(
    ("value", "error_type", "message"),
    [
        pytest.param(
            None,
            TypeError,
            "Expected TRADEDATE as a string",
            id="null-date",
        ),
        pytest.param(
            20261217,
            TypeError,
            "Expected TRADEDATE as a string",
            id="integer-date",
        ),
        pytest.param(
            True,
            TypeError,
            "Expected TRADEDATE as a string",
            id="boolean-date",
        ),
        pytest.param(
            "",
            ValueError,
            "Invalid TRADEDATE",
            id="empty-date",
        ),
        pytest.param(
            "invalid",
            ValueError,
            "Invalid TRADEDATE",
            id="invalid-string",
        ),
        pytest.param(
            "2026-02-30",
            ValueError,
            "Invalid TRADEDATE",
            id="impossible-date",
        ),
        pytest.param(
            "17.12.2026",
            ValueError,
            "Invalid TRADEDATE",
            id="incorrect-format",
        ),
        pytest.param(
            "20261217",
            ValueError,
            "Invalid TRADEDATE format",
            id="compact-iso-date",
        ),
        pytest.param(
            "2026-12-17T10:00:00",
            ValueError,
            "Invalid TRADEDATE",
            id="timestamp",
        ),
    ],
)
def test_validate_trade_dates_rejects_malformed_dates(
    value: object,
    error_type: type[Exception],
    message: str,
) -> None:
    with pytest.raises(error_type, match=message):
        validate_trade_dates(
            ["TRADEDATE"],
            [[value]],
            MOEX_SHARES_DAILY_CONFIG,
            request_date=date(2026, 12, 17),
        )


def test_snapshot_skips_trade_date_validation() -> None:
    validate_trade_dates(
        ["SECID", "BOARDID"],
        [["SBER", "TQBR"]],
        MOEX_SECURITIES_CONFIG,
        request_date=None,
    )


def test_snapshot_rejects_request_date() -> None:
    with pytest.raises(
        ValueError,
        match="Dataset does not support a request date",
    ):
        validate_trade_dates(
            ["SECID", "BOARDID"],
            [["SBER", "TQBR"]],
            MOEX_SECURITIES_CONFIG,
            request_date=date(2026, 12, 17),
        )


@pytest.mark.parametrize(
    "config",
    [
        pytest.param(RGBI_CONFIG, id="rgbi"),
        pytest.param(MOEX_SHARES_DAILY_CONFIG, id="shares-daily"),
    ],
)
def test_trade_dates_require_request_date(
    config: MoexDatasetConfig,
) -> None:
    with pytest.raises(ValueError, match="Dataset requires a request date"):
        validate_trade_dates(
            ["TRADEDATE"],
            [],
            config,
            request_date=None,
        )


def test_trade_dates_require_tradedate_column() -> None:
    with pytest.raises(ValueError, match="Missing TRADEDATE column"):
        validate_trade_dates(
            ["SECID", "CLOSE"],
            [["SBER", 320.5]],
            MOEX_SHARES_DAILY_CONFIG,
            request_date=date(2026, 12, 17),
        )


@pytest.mark.parametrize(
    "strategy",
    ["none", "from", "daily", "unknown"],
)
def test_trade_dates_reject_invalid_strategy(
    strategy: str,
) -> None:
    config = replace(
        RGBI_CONFIG,
        date_strategy=strategy,  # type: ignore[arg-type]
    )

    with pytest.raises(ValueError, match="Unsupported date strategy"):
        validate_trade_dates(
            ["TRADEDATE"],
            [],
            config,
            request_date=None,
        )


@pytest.mark.parametrize(
    ("index", "total", "page_size", "actual_rows"),
    [
        pytest.param(0, 513, 100, 100, id="first-page"),
        pytest.param(200, 513, 100, 100, id="middle-page"),
        pytest.param(500, 513, 100, 13, id="partial-last-page"),
        pytest.param(400, 500, 100, 100, id="exact-last-page"),
        pytest.param(0, 50, 100, 50, id="single-page"),
        pytest.param(0, 1, 100, 1, id="single-record"),
        pytest.param(0, 0, 100, 0, id="empty-result"),
    ],
)
def test_cursor_accepts_expected_row_count(
    index: int,
    total: int,
    page_size: int,
    actual_rows: int,
) -> None:
    cursor = MoexCursor(index, total, page_size)

    cursor.validate_row_count(actual_rows)


@pytest.mark.parametrize(
    ("index", "total", "page_size", "actual_rows"),
    [
        pytest.param(0, 513, 100, 99, id="incomplete-first-page"),
        pytest.param(200, 513, 100, 75, id="incomplete-middle-page"),
        pytest.param(200, 513, 100, 0, id="empty-middle-page"),
        pytest.param(0, 513, 100, 101, id="oversized-page"),
        pytest.param(500, 513, 100, 12, id="incomplete-last-page"),
        pytest.param(500, 513, 100, 14, id="oversized-last-page"),
        pytest.param(0, 50, 100, 49, id="incomplete-single-page"),
        pytest.param(0, 0, 100, 1, id="unexpected-record"),
        pytest.param(0, 1, 100, 0, id="missing-single-record"),
    ],
)
def test_cursor_rejects_unexpected_row_count(
    index: int,
    total: int,
    page_size: int,
    actual_rows: int,
) -> None:
    cursor = MoexCursor(index, total, page_size)

    with pytest.raises(
        ValueError,
        match="Unexpected MOEX page row count",
    ):
        cursor.validate_row_count(actual_rows)