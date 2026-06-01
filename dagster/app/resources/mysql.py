import os
from typing import Any

import dagster as dg
import tenacity as tn
from pydantic import PrivateAttr
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Connection, Engine, URL
from sqlalchemy.exc import (
    DisconnectionError,
    OperationalError,
    StatementError,
    TimeoutError,
)


RETRYABLE_MYSQL_CODES = {
    1205,
    1213,
    2003,
    2006,
    2013,
}


class MySQLResource(dg.ConfigurableResource):
    _engine: Engine | None = PrivateAttr(default=None)

    def get_engine(self) -> Engine:
        if self._engine is None:
            url = URL.create(
                "mysql+pymysql",
                username=os.getenv("MYSQL_APP_USER"),
                password=os.getenv("MYSQL_APP_PASSWORD"),
                host=os.getenv("MYSQL_HOST"),
                port=int(os.getenv("MYSQL_PORT", "3306")),
                database=os.getenv("MYSQL_DATABASE"),
            )

            self._engine = create_engine(
                url,
                pool_pre_ping=True,
                pool_size=10,
                max_overflow=20,
                connect_args={"local_infile": 1},
            )

        return self._engine

    def begin(self):
        return self.get_engine().begin()

    def connect(self):
        return self.get_engine().connect()

    def dispose(self) -> None:
        if self._engine is not None:
            self._engine.dispose()
            self._engine = None

    @staticmethod
    def is_retryable_mysql_error(exc: BaseException) -> bool:
        match exc:
            case TimeoutError() | DisconnectionError():
                return True
            case OperationalError() | StatementError():
                original = getattr(exc, "orig", None)
                if hasattr(original, "args") and original.args:
                    error_code = original.args[0]
                    return error_code in RETRYABLE_MYSQL_CODES
                return False
            case _:
                return False

    def execute(
        self,
        con: Connection,
        sql: str,
        params: dict[str, Any] | None = None,
        retry_count: int = 3,
    ):
        @tn.retry(
            stop=tn.stop_after_attempt(retry_count),
            wait=tn.wait_exponential(multiplier=1, min=4, max=15),
            retry=tn.retry_if_exception(self.is_retryable_mysql_error),
            reraise=True,
        )
        def _execute():
            return con.execute(text(sql), params or {})

        return _execute()