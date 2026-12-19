from dataclasses import dataclass
from enum import StrEnum

from financial_data.config import RGBI_DATASET, RGBI_URL


class LoadStrategy(StrEnum):
    SNAPSHOT = "snapshot"
    INCREMENTAL = "incremental"


class PaginationStrategy(StrEnum):
    NONE = "none"
    CURSOR = "cursor"


class DateStrategy(StrEnum):
    NONE = "none"
    FROM = "from"
    DAILY = "daily"


@dataclass(frozen=True, slots=True)
class MoexDatasetConfig:
    name: str
    url: str
    raw_prefix: str
    response_block: str
    required_columns: frozenset[str]
    load_strategy: LoadStrategy
    pagination_strategy: PaginationStrategy
    date_strategy: DateStrategy


RGBI_CONFIG = MoexDatasetConfig(
    name=RGBI_DATASET,
    url=RGBI_URL,
    raw_prefix="moex/rgbi",
    response_block="history",
    required_columns=frozenset({
        "TRADEDATE",
        "CLOSE",
        "CURRENCYID",
    }),
    load_strategy=LoadStrategy.INCREMENTAL,
    pagination_strategy=PaginationStrategy.CURSOR,
    date_strategy=DateStrategy.FROM,
)


MOEX_SECURITIES_CONFIG = MoexDatasetConfig(
    name="moex_securities",
    url=(
        "https://iss.moex.com/iss/engines/stock/"
        "markets/shares/boards/TQBR/securities.json"
    ),
    raw_prefix="moex/securities",
    response_block="securities",
    required_columns=frozenset({
        "SECID",
        "BOARDID",
        "SHORTNAME",
        "SECNAME",
        "ISIN",
        "LOTSIZE",
        "STATUS",
        "INSTRID",
        "SECTYPE",
        "LISTLEVEL",
        "MINSTEP",
        "DECIMALS",
        "CURRENCYID",
        "ISSUESIZE",
        "REGNUMBER",
    }),
    load_strategy=LoadStrategy.SNAPSHOT,
    pagination_strategy=PaginationStrategy.NONE,
    date_strategy=DateStrategy.NONE,
)


MOEX_SHARES_DAILY_CONFIG = MoexDatasetConfig(
    name="moex_shares_daily",
    url=(
        "https://iss.moex.com/iss/history/engines/stock/"
        "markets/shares/boards/TQBR/securities.json"
    ),
    raw_prefix="moex/shares_daily",
    response_block="history",
    required_columns=frozenset({
        "SECID",
        "BOARDID",
        "TRADEDATE",
        "OPEN",
        "HIGH",
        "LOW",
        "CLOSE",
        "LEGALCLOSEPRICE",
        "WAPRICE",
        "VOLUME",
        "VALUE",
        "NUMTRADES",
        "TRADINGSESSION",
        "CURRENCYID",
        "TRADE_SESSION_DATE",
    }),
    load_strategy=LoadStrategy.INCREMENTAL,
    pagination_strategy=PaginationStrategy.CURSOR,
    date_strategy=DateStrategy.DAILY,
)


MOEX_DATASETS: dict[str, MoexDatasetConfig] = {
    RGBI_CONFIG.name: RGBI_CONFIG,
    MOEX_SECURITIES_CONFIG.name: MOEX_SECURITIES_CONFIG,
    MOEX_SHARES_DAILY_CONFIG.name: MOEX_SHARES_DAILY_CONFIG,
}