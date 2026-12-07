import pytest
from etl_fixtures import (
    cbr_client,
    cbr_mock_response,
    db_connection,
    ensure_test_database,
    http_client,
    moex_client,
    moex_mock_response,
    moex_page,
    storage,
)

__all__ = [
    "cbr_client",
    "cbr_mock_response",
    "db_connection",
    "ensure_test_database",
    "http_client",
    "moex_client",
    "moex_mock_response",
    "moex_page",
    'storage',
]


@pytest.fixture(scope="session", autouse=True)
def prepare_e2e_database(ensure_test_database) -> None:
    pass