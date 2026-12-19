from financial_data.config import RGBI_DATASET, RGBI_URL
from financial_data.datasets import (
    MOEX_DATASETS,
    MOEX_SECURITIES_CONFIG,
    MOEX_SHARES_DAILY_CONFIG,
    RGBI_CONFIG,
    DateStrategy,
    LoadStrategy,
    PaginationStrategy,
)


def test_moex_dataset_registry() -> None:
    assert MOEX_DATASETS["rgbi"] is RGBI_CONFIG
    assert MOEX_DATASETS["moex_securities"] is MOEX_SECURITIES_CONFIG
    assert MOEX_DATASETS["moex_shares_daily"] is MOEX_SHARES_DAILY_CONFIG


def test_unique_dataset_names() -> None:
    configs = (
        RGBI_CONFIG,
        MOEX_SECURITIES_CONFIG,
        MOEX_SHARES_DAILY_CONFIG,
    )

    names = [config.name for config in configs]

    assert len(names) == len(set(names))


def test_unique_raw_prefixes() -> None:
    prefixes = [
        config.raw_prefix
        for config in MOEX_DATASETS.values()
    ]

    assert len(prefixes) == len(set(prefixes))


def test_dataset_configuration() -> None:
    for name, config in MOEX_DATASETS.items():
        assert name == config.name
        assert config.url.startswith("https://iss.moex.com/")
        assert config.raw_prefix.startswith("moex/")
        assert not config.raw_prefix.endswith("/")
        assert config.response_block
        assert config.required_columns


def test_rgbi_configuration() -> None:
    config = RGBI_CONFIG

    assert config.name == RGBI_DATASET
    assert config.url == RGBI_URL
    assert config.raw_prefix == "moex/rgbi"
    assert config.response_block == "history"

    assert config.required_columns == {
        "TRADEDATE",
        "CLOSE",
        "CURRENCYID",
    }

    assert config.load_strategy is LoadStrategy.INCREMENTAL
    assert config.pagination_strategy is PaginationStrategy.CURSOR
    assert config.date_strategy is DateStrategy.FROM


def test_securities_configuration() -> None:
    config = MOEX_SECURITIES_CONFIG

    assert config.raw_prefix == "moex/securities"
    assert config.response_block == "securities"

    assert {
        "SECID",
        "BOARDID",
        "ISIN",
        "SHORTNAME",
        "LOTSIZE",
        "STATUS",
    }.issubset(config.required_columns)

    assert config.load_strategy is LoadStrategy.SNAPSHOT
    assert config.pagination_strategy is PaginationStrategy.NONE
    assert config.date_strategy is DateStrategy.NONE


def test_shares_daily_configuration() -> None:
    config = MOEX_SHARES_DAILY_CONFIG

    assert config.raw_prefix == "moex/shares_daily"
    assert config.response_block == "history"

    assert {
        "SECID",
        "BOARDID",
        "TRADEDATE",
        "OPEN",
        "HIGH",
        "LOW",
        "CLOSE",
        "VOLUME",
        "VALUE",
        "NUMTRADES",
    }.issubset(config.required_columns)

    assert config.load_strategy is LoadStrategy.INCREMENTAL
    assert config.pagination_strategy is PaginationStrategy.CURSOR
    assert config.date_strategy is DateStrategy.DAILY