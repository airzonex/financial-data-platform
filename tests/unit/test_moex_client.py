from datetime import date
from json import JSONDecodeError
from unittest.mock import call, patch

import httpx
import pytest

from financial_data.datasets import (
    MOEX_SECURITIES_CONFIG,
    MOEX_SHARES_DAILY_CONFIG,
    RGBI_CONFIG,
    MoexDatasetConfig,
)
from financial_data.sources import MoexClient


@pytest.mark.parametrize(
    ("config", "request_date", "start", "limit", "expected_params"),
    [
        pytest.param(
            RGBI_CONFIG,
            date(2026, 12, 14),
            0,
            None,
            {"from": "2026-12-14", "start": "0"},
            id="rgbi-first-page",
        ),
        pytest.param(
            RGBI_CONFIG,
            date(2026, 12, 14),
            100,
            50,
            {"from": "2026-12-14", "start": "100", "limit": "50"},
            id="rgbi-with-limit",
        ),
        pytest.param(
            MOEX_SECURITIES_CONFIG,
            None,
            0,
            None,
            {"iss.only": "securities"},
            id="securities-snapshot",
        ),
        pytest.param(
            MOEX_SHARES_DAILY_CONFIG,
            date(2026, 12, 17),
            0,
            None,
            {"date": "2026-12-17", "start": "0"},
            id="shares-first-page",
        ),
        pytest.param(
            MOEX_SHARES_DAILY_CONFIG,
            date(2026, 12, 17),
            100,
            None,
            {"date": "2026-12-17", "start": "100"},
            id="shares-second-page",
        ),
    ],
)
def test_fetch_page_sends_correct_request(
    config: MoexDatasetConfig,
    request_date: date | None,
    start: int,
    limit: int | None,
    expected_params: dict[str, str],
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"result": "ok"})

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as http_client:
        client = MoexClient(http_client=http_client)

        client.fetch_page(
            config,
            request_date=request_date,
            start=start,
            limit=limit,
        )

    assert len(requests) == 1

    request = requests[0]

    assert request.method == "GET"
    assert request.url.copy_with(query=None) == httpx.URL(config.url)
    assert dict(request.url.params) == expected_params


def test_fetch_page_preserves_raw_and_parsed_response() -> None:
    raw = b'{"history": {"columns": ["SECID"], "data": [["SBER"]]}}'

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=raw)

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as http_client:
        client = MoexClient(http_client=http_client)

        page = client.fetch_page(
            MOEX_SHARES_DAILY_CONFIG,
            request_date=date(2026, 12, 17),
        )

    assert page.raw == raw

    assert page.data == {
        "history": {
            "columns": ["SECID"],
            "data": [["SBER"]],
        }
    }


@pytest.mark.parametrize(
    ("config", "request_date", "start", "limit", "error"),
    [
        pytest.param(
            RGBI_CONFIG,
            None,
            0,
            None,
            "Dataset requires a request date",
            id="rgbi-missing-date",
        ),
        pytest.param(
            MOEX_SHARES_DAILY_CONFIG,
            None,
            0,
            None,
            "Dataset requires a request date",
            id="shares-missing-date",
        ),
        pytest.param(
            MOEX_SECURITIES_CONFIG,
            date(2026, 12, 17),
            0,
            None,
            "Dataset does not support a request date",
            id="snapshot-unexpected-date",
        ),
        pytest.param(
            RGBI_CONFIG,
            date(2026, 12, 17),
            -1,
            None,
            "Start must be non-negative",
            id="negative-start",
        ),
        pytest.param(
            RGBI_CONFIG,
            date(2026, 12, 17),
            0,
            0,
            "Limit must be positive",
            id="zero-limit",
        ),
        pytest.param(
            RGBI_CONFIG,
            date(2026, 12, 17),
            0,
            -10,
            "Limit must be positive",
            id="negative-limit",
        ),
        pytest.param(
            MOEX_SECURITIES_CONFIG,
            None,
            100,
            None,
            "Dataset does not support pagination",
            id="snapshot-unexpected-start",
        ),
        pytest.param(
            MOEX_SECURITIES_CONFIG,
            None,
            0,
            100,
            "Dataset does not support pagination",
            id="snapshot-unexpected-limit",
        ),
    ],
)
def test_fetch_page_rejects_invalid_parameters(
    config: MoexDatasetConfig,
    request_date: date | None,
    start: int,
    limit: int | None,
    error: str,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        pytest.fail("HTTP request must not be sent")

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as http_client:
        client = MoexClient(http_client=http_client)

        with pytest.raises(ValueError, match=error):
            client.fetch_page(
                config,
                request_date=request_date,
                start=start,
                limit=limit,
            )


@pytest.mark.parametrize(
    ("base_url", "date_start"),
    [
        pytest.param(None, None, id="missing-both"),
        pytest.param(
            RGBI_CONFIG.url,
            None,
            id="missing-date",
        ),
        pytest.param(
            None,
            date(2026, 12, 17),
            id="missing-url",
        ),
    ],
)
def test_fetch_rgbi_page_requires_configuration(
    base_url: str | None,
    date_start: date | None,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        pytest.fail("HTTP request must not be sent")

    transport = httpx.MockTransport(handler)

    with httpx.Client(transport=transport) as http_client:
        client = MoexClient(
            http_client=http_client,
            base_url=base_url,
            date_start=date_start,
        )

        with pytest.raises(
            ValueError,
            match="fetch_rgbi_page requires base_url and date_start",
        ):
            client.fetch_rgbi_page()


@pytest.mark.parametrize(
    "error_type",
    [
        httpx.RemoteProtocolError,
        httpx.ConnectError,
        httpx.ReadTimeout,
        httpx.ConnectTimeout,
    ],
)
@pytest.mark.parametrize("failures", [1, 2])
def test_fetch_page_retries_transient_errors(
    error_type: type[httpx.TransportError],
    failures: int,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)

        if len(requests) <= failures:
            raise error_type("Temporary network failure", request=request)

        return httpx.Response(200, json={"result": "ok"})

    transport = httpx.MockTransport(handler)

    with (
        httpx.Client(transport=transport) as http_client,
        patch("financial_data.sources.time.sleep") as sleep,
    ):
        client = MoexClient(http_client=http_client)

        page = client.fetch_page(
            MOEX_SHARES_DAILY_CONFIG,
            request_date=date(2026, 12, 17),
            start=100,
        )

    assert page.data == {"result": "ok"}
    assert len(requests) == failures + 1
    assert sleep.call_args_list == [call(1), call(2)][:failures]

    assert all(
        request.url == requests[0].url
        for request in requests
    )


def test_fetch_page_raises_after_retry_exhaustion() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)

        raise httpx.ReadTimeout(
            "MOEX request timed out",
            request=request,
        )

    transport = httpx.MockTransport(handler)

    with (
        httpx.Client(transport=transport) as http_client,
        patch("financial_data.sources.time.sleep") as sleep,
    ):
        client = MoexClient(http_client=http_client)

        with pytest.raises(httpx.ReadTimeout, match="MOEX request timed out"):
            client.fetch_page(MOEX_SECURITIES_CONFIG)

    assert len(requests) == 3
    assert sleep.call_args_list == [call(1), call(2)]


@pytest.mark.parametrize("status_code", [400, 404, 500])
def test_fetch_page_does_not_retry_http_errors(
    status_code: int,
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(status_code)

    transport = httpx.MockTransport(handler)

    with (
        httpx.Client(transport=transport) as http_client,
        patch("financial_data.sources.time.sleep") as sleep,
    ):
        client = MoexClient(http_client=http_client)

        with pytest.raises(httpx.HTTPStatusError) as exc_info:
            client.fetch_page(MOEX_SECURITIES_CONFIG)

    assert exc_info.value.response.status_code == status_code
    assert len(requests) == 1
    sleep.assert_not_called()


def test_fetch_page_rejects_invalid_json() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            content=b"<html>Service unavailable</html>",
        )

    transport = httpx.MockTransport(handler)

    with (
        httpx.Client(transport=transport) as http_client,
        patch("financial_data.sources.time.sleep") as sleep,
    ):
        client = MoexClient(http_client=http_client)

        with pytest.raises(JSONDecodeError):
            client.fetch_page(MOEX_SECURITIES_CONFIG)

    assert len(requests) == 1
    sleep.assert_not_called()
