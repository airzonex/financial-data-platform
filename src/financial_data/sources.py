import time
from dataclasses import dataclass
from datetime import date

import httpx

from financial_data.datasets import (
    RGBI_CONFIG,
    DateStrategy,
    MoexDatasetConfig,
    PaginationStrategy,
)

CBR_DATE_FORMAT = '%d.%m.%Y'

class CbrClient:

    def __init__(self, base_url: str, date_start: date) -> None:
        self.base_url = base_url
        self.date_start = date_start

    def fetch_cbr_page(self) -> bytes:
        params = {
            'UniDbQuery.Posted': 'True',
            'UniDbQuery.From': self.date_start.strftime(CBR_DATE_FORMAT)
        }

        res = httpx.get(self.base_url, 
                        params=params, 
                        follow_redirects=True, 
                        timeout=10)
        res.raise_for_status()

        return res.content


@dataclass
class MoexPage:
    raw: bytes
    data: dict

class MoexClient:

    def __init__(
        self,
        *,
        http_client: httpx.Client,
        base_url: str | None = None,
        date_start: date | None = None,
    ) -> None:
        self.http_client = http_client
        self.base_url = base_url
        self.date_start = date_start

    @staticmethod
    def _build_params(
        config: MoexDatasetConfig,
        *,
        request_date: date | None = None,
        start: int = 0,
        limit: int | None = None,
    ) -> dict[str, str | int]:
        params: dict[str, str | int] = {}

        if start < 0:
            raise ValueError("Start must be non-negative")

        if limit is not None and limit <= 0:
            raise ValueError("Limit must be positive")

        if config.date_strategy is DateStrategy.NONE:
            if request_date is not None:
                raise ValueError("Dataset does not support a request date")
        else:
            if request_date is None:
                raise ValueError("Dataset requires a request date")

            if config.date_strategy is DateStrategy.FROM:
                params["from"] = request_date.isoformat()
            elif config.date_strategy is DateStrategy.DAILY:
                params["date"] = request_date.isoformat()
            else:
                raise ValueError("Unsupported date strategy")

        if config.pagination_strategy is PaginationStrategy.CURSOR:
            params["start"] = start

            if limit is not None:
                params["limit"] = limit

        elif config.pagination_strategy is PaginationStrategy.NONE:
            if start != 0 or limit is not None:
                raise ValueError("Dataset does not support pagination")

            params["iss.only"] = config.response_block

        else:
            raise ValueError("Unsupported pagination strategy")

        return params

    def _request(
        self,
        url: str,
        params: dict[str, str | int],
    ) -> MoexPage:
        for attempt in range(1, 4):
            try:
                response = self.http_client.get(
                    url,
                    params=params,
                )

                response.raise_for_status()

                return MoexPage(
                    raw=response.content,
                    data=response.json(),
                )

            except (
                httpx.RemoteProtocolError,
                httpx.ConnectError,
                httpx.ReadTimeout,
                httpx.ConnectTimeout,
            ):
                if attempt == 3:
                    raise

                time.sleep(2 ** (attempt - 1))

        raise RuntimeError(
            "Unreachable: retry loop exited without return or raise"
        )

    def fetch_page(
        self,
        config: MoexDatasetConfig,
        *,
        request_date: date | None = None,
        start: int = 0,
        limit: int | None = None,
    ) -> MoexPage:
        params = self._build_params(
            config,
            request_date=request_date,
            start=start,
            limit=limit,
        )

        return self._request(
            url=config.url,
            params=params,
        )

    def fetch_rgbi_page(
        self,
        start: int = 0,
        limit: int | None = None,
    ) -> MoexPage:
        if self.base_url is None or self.date_start is None:
            raise ValueError(
                "fetch_rgbi_page requires base_url and date_start"
            )

        params = self._build_params(
            RGBI_CONFIG,
            request_date=self.date_start,
            start=start,
            limit=limit,
        )

        return self._request(
            url=self.base_url,
            params=params,
        )
