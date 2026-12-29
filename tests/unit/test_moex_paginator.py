import json
from datetime import date
from unittest.mock import Mock, call

import httpx
import pytest

from financial_data.datasets import (
    MOEX_SECURITIES_CONFIG,
    MOEX_SHARES_DAILY_CONFIG,
    RGBI_CONFIG,
    MoexDatasetConfig,
)
from financial_data.pagination import MoexPaginator
from financial_data.sources import MoexClient, MoexPage


def make_rgbi_page(
    *,
    index: int,
    total: int,
    page_size: int,
    dates: list[str],
) -> MoexPage:
    data = {
        "history": {
            "columns": ["TRADEDATE", "CLOSE", "CURRENCYID"],
            "data": [
                [trade_date, 120.5, "SUR"]
                for trade_date in dates
            ],
        },
        "history.cursor": {
            "columns": ["INDEX", "TOTAL", "PAGESIZE"],
            "data": [[index, total, page_size]],
        },
    }

    return MoexPage(
        raw=json.dumps(data).encode("utf-8"),
        data=data,
    )


def make_securities_page(
    *,
    security_ids: list[str],
    include_cursor: bool = False,
) -> MoexPage:
    columns = sorted(MOEX_SECURITIES_CONFIG.required_columns)

    rows = []

    for security_id in security_ids:
        record = {
            "SECID": security_id,
            "BOARDID": "TQBR",
        }

        rows.append([
            record.get(column)
            for column in columns
        ])

    data = {
        "securities": {
            "columns": columns,
            "data": rows,
        },
    }

    if include_cursor:
        data["securities.cursor"] = {
            "columns": ["INDEX", "TOTAL", "PAGESIZE"],
            "data": [[0, len(rows), 100]],
        }

    return MoexPage(
        raw=json.dumps(data).encode("utf-8"),
        data=data,
    )


def test_paginator_is_lazy() -> None:
    client = Mock(spec=MoexClient)

    paginator = MoexPaginator(client, RGBI_CONFIG)

    pages = paginator.iter_pages(
        request_date=date(2026, 12, 14),
    )

    client.fetch_page.assert_not_called()

    assert iter(pages) is pages


def test_paginator_single_page() -> None:
    client = Mock(spec=MoexClient)

    page = make_rgbi_page(
        index=0,
        total=2,
        page_size=100,
        dates=["2026-12-14", "2026-12-15"],
    )

    client.fetch_page.return_value = page

    paginator = MoexPaginator(client, RGBI_CONFIG)

    result = list(
        paginator.iter_pages(
            request_date=date(2026, 12, 14),
        )
    )

    assert result == [page]

    client.fetch_page.assert_called_once_with(
        RGBI_CONFIG,
        request_date=date(2026, 12, 14),
        start=0,
    )


def test_paginator_multiple_pages() -> None:
    client = Mock(spec=MoexClient)

    request_date = date(2026, 12, 14)

    first = make_rgbi_page(
        index=0,
        total=5,
        page_size=2,
        dates=["2026-12-14", "2026-12-15"],
    )

    second = make_rgbi_page(
        index=2,
        total=5,
        page_size=2,
        dates=["2026-12-16", "2026-12-17"],
    )

    third = make_rgbi_page(
        index=4,
        total=5,
        page_size=2,
        dates=["2026-12-18"],
    )

    client.fetch_page.side_effect = [first, second, third]

    paginator = MoexPaginator(client, RGBI_CONFIG)

    result = list(
        paginator.iter_pages(request_date=request_date)
    )

    assert result == [first, second, third]

    assert client.fetch_page.call_args_list == [
        call(RGBI_CONFIG, request_date=request_date, start=0),
        call(RGBI_CONFIG, request_date=request_date, start=2),
        call(RGBI_CONFIG, request_date=request_date, start=4),
    ]


def test_paginator_fetches_one_page_per_iteration() -> None:
    client = Mock(spec=MoexClient)

    first = make_rgbi_page(
        index=0,
        total=3,
        page_size=2,
        dates=["2026-12-14", "2026-12-15"],
    )

    second = make_rgbi_page(
        index=2,
        total=3,
        page_size=2,
        dates=["2026-12-16"],
    )

    client.fetch_page.side_effect = [first, second]

    paginator = MoexPaginator(client, RGBI_CONFIG)

    pages = paginator.iter_pages(
        request_date=date(2026, 12, 14),
    )

    assert client.fetch_page.call_count == 0

    assert next(pages) is first
    assert client.fetch_page.call_count == 1

    assert next(pages) is second
    assert client.fetch_page.call_count == 2

    with pytest.raises(StopIteration):
        next(pages)

    assert client.fetch_page.call_count == 2


def test_paginator_stops_when_consumer_breaks() -> None:
    client = Mock(spec=MoexClient)

    first = make_rgbi_page(
        index=0,
        total=1000,
        page_size=2,
        dates=["2026-12-14", "2026-12-15"],
    )

    client.fetch_page.return_value = first

    paginator = MoexPaginator(client, RGBI_CONFIG)

    for page in paginator.iter_pages(
        request_date=date(2026, 12, 14),
    ):
        assert page is first
        break

    client.fetch_page.assert_called_once()


def test_paginator_returns_single_snapshot() -> None:
    client = Mock(spec=MoexClient)

    page = make_securities_page(
        security_ids=["SBER", "GAZP", "ABIO"],
    )

    client.fetch_page.return_value = page

    paginator = MoexPaginator(
        client,
        MOEX_SECURITIES_CONFIG,
    )

    result = list(paginator.iter_pages())

    assert result == [page]

    client.fetch_page.assert_called_once_with(
        MOEX_SECURITIES_CONFIG,
        request_date=None,
        start=0,
    )


def test_paginator_rejects_empty_snapshot() -> None:
    client = Mock(spec=MoexClient)

    client.fetch_page.return_value = make_securities_page(
        security_ids=[],
    )

    paginator = MoexPaginator(
        client,
        MOEX_SECURITIES_CONFIG,
    )

    with pytest.raises(ValueError, match="Empty MOEX snapshot"):
        next(paginator.iter_pages())

    client.fetch_page.assert_called_once()


def test_paginator_rejects_unexpected_snapshot_cursor() -> None:
    client = Mock(spec=MoexClient)

    client.fetch_page.return_value = make_securities_page(
        security_ids=["SBER", "GAZP"],
        include_cursor=True,
    )

    paginator = MoexPaginator(
        client,
        MOEX_SECURITIES_CONFIG,
    )

    with pytest.raises(
        ValueError,
        match="Unexpected cursor for unpaginated dataset",
    ):
        next(paginator.iter_pages())

    client.fetch_page.assert_called_once()


@pytest.mark.parametrize(
    "config",
    [
        pytest.param(RGBI_CONFIG, id="rgbi"),
        pytest.param(MOEX_SHARES_DAILY_CONFIG, id="shares-daily"),
    ],
)
def test_paginator_accepts_empty_history(
    config: MoexDatasetConfig,
) -> None:
    client = Mock(spec=MoexClient)

    request_date = date(2026, 12, 13)

    data = {
        "history": {
            "columns": sorted(config.required_columns),
            "data": [],
        },
        "history.cursor": {
            "columns": ["INDEX", "TOTAL", "PAGESIZE"],
            "data": [[0, 0, 100]],
        },
    }

    page = MoexPage(
        raw=json.dumps(data).encode("utf-8"),
        data=data,
    )

    client.fetch_page.return_value = page

    paginator = MoexPaginator(client, config)

    result = list(
        paginator.iter_pages(request_date=request_date)
    )

    assert result == [page]

    client.fetch_page.assert_called_once_with(
        config,
        request_date=request_date,
        start=0,
    )


def test_paginator_rejects_empty_page_with_positive_total() -> None:
    client = Mock(spec=MoexClient)

    client.fetch_page.return_value = make_rgbi_page(
        index=0,
        total=513,
        page_size=100,
        dates=[],
    )

    paginator = MoexPaginator(client, RGBI_CONFIG)

    with pytest.raises(
        ValueError,
        match="Unexpected MOEX page row count",
    ):
        next(
            paginator.iter_pages(
                request_date=date(2026, 12, 14),
            )
        )

    client.fetch_page.assert_called_once()


@pytest.mark.parametrize(
    ("index", "total", "page_size", "row_count", "message"),
    [
        pytest.param(
            2, 7, 2, 2,
            "MOEX total changed during pagination",
            id="total-increased",
        ),
        pytest.param(
            2, 5, 2, 2,
            "MOEX total changed during pagination",
            id="total-decreased",
        ),
        pytest.param(
            2, 6, 1, 1,
            "MOEX page size changed during pagination",
            id="page-size-decreased",
        ),
        pytest.param(
            2, 6, 3, 3,
            "MOEX page size changed during pagination",
            id="page-size-increased",
        ),
        pytest.param(
            0, 6, 2, 2,
            "MOEX cursor offset mismatch",
            id="repeated-page",
        ),
        pytest.param(
            4, 6, 2, 2,
            "MOEX cursor offset mismatch",
            id="skipped-page",
        ),
        pytest.param(
            2, 6, 2, 1,
            "Unexpected MOEX page row count",
            id="incomplete-page",
        ),
    ],
)
def test_paginator_rejects_inconsistent_second_page(
    index: int,
    total: int,
    page_size: int,
    row_count: int,
    message: str,
) -> None:
    client = Mock(spec=MoexClient)

    request_date = date(2026, 12, 14)

    first = make_rgbi_page(
        index=0,
        total=6,
        page_size=2,
        dates=["2026-12-14", "2026-12-15"],
    )

    second = make_rgbi_page(
        index=index,
        total=total,
        page_size=page_size,
        dates=[
            "2026-12-16",
            "2026-12-17",
            "2026-12-18",
        ][:row_count],
    )

    client.fetch_page.side_effect = [first, second]

    paginator = MoexPaginator(client, RGBI_CONFIG)

    pages = paginator.iter_pages(request_date=request_date)

    assert next(pages) is first

    with pytest.raises(ValueError, match=message):
        next(pages)

    assert client.fetch_page.call_args_list == [
        call(RGBI_CONFIG, request_date=request_date, start=0),
        call(RGBI_CONFIG, request_date=request_date, start=2),
    ]


def test_paginator_propagates_network_failure() -> None:
    client = Mock(spec=MoexClient)

    request_date = date(2026, 12, 14)

    first = make_rgbi_page(
        index=0,
        total=6,
        page_size=2,
        dates=["2026-12-14", "2026-12-15"],
    )

    error = httpx.ReadTimeout("MOEX request timed out")

    client.fetch_page.side_effect = [first, error]

    paginator = MoexPaginator(client, RGBI_CONFIG)

    pages = paginator.iter_pages(request_date=request_date)

    assert next(pages) is first

    with pytest.raises(httpx.ReadTimeout) as exc_info:
        next(pages)

    assert exc_info.value is error

    assert client.fetch_page.call_args_list == [
        call(RGBI_CONFIG, request_date=request_date, start=0),
        call(RGBI_CONFIG, request_date=request_date, start=2),
    ]


def test_paginator_rejects_invalid_date_on_second_page() -> None:
    client = Mock(spec=MoexClient)

    first = make_rgbi_page(
        index=0,
        total=4,
        page_size=2,
        dates=["2026-12-14", "2026-12-15"],
    )

    second = make_rgbi_page(
        index=2,
        total=4,
        page_size=2,
        dates=["2026-12-16", "2026-12-13"],
    )

    client.fetch_page.side_effect = [first, second]

    paginator = MoexPaginator(client, RGBI_CONFIG)

    pages = paginator.iter_pages(
        request_date=date(2026, 12, 14),
    )

    assert next(pages) is first

    with pytest.raises(
        ValueError,
        match="TRADEDATE precedes requested start",
    ):
        next(pages)

    assert client.fetch_page.call_count == 2


def test_paginator_rejects_missing_column_on_second_page() -> None:
    client = Mock(spec=MoexClient)

    first = make_rgbi_page(
        index=0,
        total=4,
        page_size=2,
        dates=["2026-12-14", "2026-12-15"],
    )

    data = {
        "history": {
            "columns": ["TRADEDATE", "CLOSE"],
            "data": [
                ["2026-12-16", 120.5],
                ["2026-12-17", 121.2],
            ],
        },
        "history.cursor": {
            "columns": ["INDEX", "TOTAL", "PAGESIZE"],
            "data": [[2, 4, 2]],
        },
    }

    second = MoexPage(
        raw=json.dumps(data).encode("utf-8"),
        data=data,
    )

    client.fetch_page.side_effect = [first, second]

    paginator = MoexPaginator(client, RGBI_CONFIG)

    pages = paginator.iter_pages(
        request_date=date(2026, 12, 14),
    )

    assert next(pages) is first

    with pytest.raises(
        ValueError,
        match="Missing required MOEX columns",
    ):
        next(pages)

    assert client.fetch_page.call_count == 2
