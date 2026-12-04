import json
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import psycopg
from bs4 import BeautifulSoup

from financial_data.storage import MinioStorage


@dataclass
class StagingMetrics:
    run_id: int
    records_loaded: int


class KeyrateStagingLoader:

    def __init__(self, run_id: int, storage: MinioStorage, bucket: str, prefix: str, db_conn_str: str):
        self.run_id = run_id
        self.storage = storage
        self.bucket = bucket
        self.prefix = prefix
        self.db_conn_str = db_conn_str

    def _get_single_object_name(self) -> str:
        objects = self.storage.list_objects(
            bucket=self.bucket,
            prefix=f"{self.prefix.rstrip('/')}/"
        )

        try:
            object_name = next(objects)
        except StopIteration:
            raise FileNotFoundError(
                f'No objects found under {self.bucket}/{self.prefix}'
            )

        try:
            next(objects)
        except StopIteration:
            return object_name

        raise ValueError(
            f'Expected exactly one object under {self.bucket}/{self.prefix}'
        )

    def _parse_raw_bytes(
        self,
        raw_bytes: bytes
    ) -> list[tuple[int, str, str]]:
        html = raw_bytes.decode(encoding='utf-8')
        
        soup = BeautifulSoup(html, 'html.parser')
        table = soup.find('table')

        if not table:
            raise ValueError(
                'Tag table not found in soup'
            )

        rows = table.find_all('tr')[1:]

        data: list[tuple[int, str, str]] = []
        for row in rows:
            cols = [c.text.strip() for c in row.find_all('td')]
            if len(cols) >= 2:
                data.append((self.run_id, cols[0], cols[1]))

        if not data:
            raise ValueError(
                'Table is empty or has an invalid format'
            )

        return data


    def _clear_history(self, cur) -> None:
        query = """
            DELETE FROM stg.keyrate_history
             WHERE run_id = %s
        """

        cur.execute(query, (self.run_id,))


    def _get_metrics(self, cur) -> StagingMetrics:
        query = """
            SELECT COUNT(*)
              FROM stg.keyrate_history
             WHERE run_id = %s
        """

        cur.execute(query, (self.run_id,))
        records_loaded = cur.fetchone()[0]

        return StagingMetrics(
            run_id=self.run_id,
            records_loaded=records_loaded
        )


    def read_rows(
        self,
        *,
        requested_start: date | None = None,
    ) -> list[tuple[int, str, str]]:
        object_name = self._get_single_object_name()

        raw_bytes = self.storage.get(
            bucket=self.bucket,
            object_name=object_name
        )

        rows = self._parse_raw_bytes(raw_bytes)

        if requested_start is None:
            return rows

        filtered_rows = []

        for row in rows:
            # source contains a calendar date, not a timestamp
            trade_date = datetime.strptime(  # noqa: DTZ007
                row[1],
                "%d.%m.%Y",
            ).date()

            if trade_date >= requested_start:
                filtered_rows.append(row)

        return filtered_rows


    def write_rows(
        self,
        cur: psycopg.Cursor,
        rows: list[tuple[int, str, str]],
    ) -> StagingMetrics:
        insert_query = """
            INSERT INTO stg.keyrate_history(
                run_id,
                trade_date,
                keyrate)
            VALUES (%s, %s, %s)
        """

        self._clear_history(cur)
        cur.executemany(insert_query, rows)

        return self._get_metrics(cur)


    def load(self) -> StagingMetrics:
        rows = self.read_rows()

        with (
            psycopg.connect(self.db_conn_str) as conn,
            conn.cursor() as cur,
        ):
            metrics = self.write_rows(cur, rows)

        return metrics


FLD_TRADE_DATE = 'TRADEDATE'
FLD_CLOSE = 'CLOSE'
FLD_CURRENCY = 'CURRENCYID'

class RgbiStagingLoader:

    def __init__(self, run_id: int, storage: MinioStorage, bucket: str, prefix: str, db_conn_str: str) -> None:
        self.run_id = run_id
        self.storage = storage
        self.bucket = bucket
        self.prefix = prefix
        self.db_conn_str = db_conn_str

    def _clear_history(self, cur) -> None:
        query = """
            DELETE FROM stg.rgbi_history
             WHERE run_id = %s
        """

        cur.execute(query, (self.run_id,))

    def _get_metrics(self, cur) -> StagingMetrics:
        query = """
            SELECT COUNT(*)
              FROM stg.rgbi_history
             WHERE run_id = %s
        """

        cur.execute(query, (self.run_id,))
        records_loaded = cur.fetchone()[0]

        return StagingMetrics(
            run_id=self.run_id,
            records_loaded=records_loaded
        )


    def read_rows(self) -> list[tuple[int, Any, Any, Any]]:
        rows: list[tuple[int, Any, Any, Any]] = []
        objects_read = 0
        empty_response_seen = False

        for object_name in self.storage.list_objects(
            bucket=self.bucket,
            prefix=f"{self.prefix.rstrip('/')}/"
        ):
            if not object_name.endswith(".json"):
                continue

            objects_read += 1

            raw_bytes = self.storage.get(
                bucket=self.bucket,
                object_name=object_name
            )

            page = json.loads(raw_bytes)
            columns = page["history"]["columns"]
            data = page["history"]["data"]

            if not isinstance(columns, list):
                raise TypeError("Expected history.columns as a list")

            if not isinstance(data, list):
                raise TypeError("Expected history.data as a list")

            date_idx = columns.index(FLD_TRADE_DATE)
            close_idx = columns.index(FLD_CLOSE)
            currency_idx = columns.index(FLD_CURRENCY)

            if not data:
                index, total, page_size = (
                    page["history.cursor"]["data"][0]
                )

                if any(
                    type(value) is not int
                    for value in (index, total, page_size)
                ):
                    raise TypeError("Expected integer MOEX cursor values")

                if index != 0 or total != 0 or page_size <= 0:
                    raise ValueError("Inconsistent empty MOEX response")

                empty_response_seen = True
                continue

            for row in data:
                if not isinstance(row, list):
                    raise TypeError("Expected each MOEX row as a list")

                if len(row) != len(columns):
                    raise ValueError("MOEX row does not match its columns")

                rows.append(
                    (
                        self.run_id,
                        row[date_idx],
                        row[close_idx],
                        row[currency_idx]
                    )
                )

        if objects_read == 0:
            raise FileNotFoundError(
                f"No JSON objects found under {self.bucket}/{self.prefix}"
            )

        if empty_response_seen and objects_read != 1:
            raise ValueError("An empty MOEX response must be the only JSON object")

        return rows


    def write_rows(
        self,
        cur: psycopg.Cursor,
        rows: list[tuple[int, Any, Any, Any]],
    ) -> StagingMetrics:
        insert_query = """
            INSERT INTO stg.rgbi_history (
                run_id, 
                trade_date, 
                close, 
                currency_id)
            VALUES (%s, %s, %s, %s)
        """

        self._clear_history(cur)

        if rows:
            cur.executemany(insert_query, rows)

        return self._get_metrics(cur)


    def load(self) -> StagingMetrics:
        rows = self.read_rows()

        with (
            psycopg.connect(self.db_conn_str) as conn,
            conn.cursor() as cur,
        ):
            metrics = self.write_rows(cur, rows)

        return metrics