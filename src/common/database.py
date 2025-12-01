"""Database connection and utilities for the Olist pipeline."""

import os
from contextlib import contextmanager
from typing import Generator, Optional

import pandas as pd
from sqlalchemy import create_engine, text, Engine
from sqlalchemy.pool import NullPool


class DatabaseConnection:
    """Manages PostgreSQL database connections for the pipeline."""

    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[int] = None,
        database: Optional[str] = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
    ):
        self.host = host or os.getenv("POSTGRES_HOST", "localhost")
        self.port = port or int(os.getenv("POSTGRES_PORT", "5432"))
        self.database = database or os.getenv("POSTGRES_DB", "olist_db")
        self.user = user or os.getenv("POSTGRES_USER", "olist")
        self.password = password or os.getenv("POSTGRES_PASSWORD", "olist123")

        self._engine: Optional[Engine] = None

    @property
    def connection_string(self) -> str:
        return (
            f"postgresql://{self.user}:{self.password}@"
            f"{self.host}:{self.port}/{self.database}"
        )

    def get_engine(self, poolclass=NullPool) -> Engine:
        if self._engine is None:
            self._engine = create_engine(
                self.connection_string,
                poolclass=poolclass,
                echo=False,
            )
        return self._engine

    @contextmanager
    def get_connection(self) -> Generator:
        """Context manager for database connections."""
        engine = self.get_engine()
        connection = engine.connect()
        try:
            yield connection
        finally:
            connection.close()

    def execute_query(self, query: str, params: Optional[dict] = None) -> None:
        with self.get_connection() as conn:
            conn.execute(text(query), params or {})
            conn.commit()

    def read_sql(self, query: str, params: Optional[dict] = None) -> pd.DataFrame:
        engine = self.get_engine()
        return pd.read_sql(text(query), engine, params=params or {})

    def table_exists(self, table_name: str, schema: str = "public") -> bool:
        query = """
            SELECT EXISTS (
                SELECT FROM information_schema.tables
                WHERE table_schema = :schema
                AND table_name = :table_name
            );
        """
        with self.get_connection() as conn:
            result = conn.execute(
                text(query), {"schema": schema, "table_name": table_name}
            )
            return result.scalar()

    def get_row_count(self, table_name: str, schema: str = "public") -> int:
        query = f"SELECT COUNT(*) FROM {schema}.{table_name}"
        with self.get_connection() as conn:
            result = conn.execute(text(query))
            return result.scalar()

    def insert_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        schema: str = "public",
        if_exists: str = "append",
        chunksize: int = 1000,
    ) -> int:
        engine = self.get_engine()

        # Use smaller chunks to avoid PostgreSQL parameter limit (32767 parameters)
        rows_inserted = df.to_sql(
            name=table_name,
            con=engine,
            schema=schema,
            if_exists=if_exists,
            index=False,
            chunksize=chunksize,
            method=None,
        )
        return len(df) if rows_inserted is None else rows_inserted

    def close(self):
        if self._engine:
            self._engine.dispose()
            self._engine = None


_db_instance: Optional[DatabaseConnection] = None


def get_db() -> DatabaseConnection:
    """Get or create singleton DatabaseConnection instance."""
    global _db_instance
    if _db_instance is None:
        _db_instance = DatabaseConnection()
    return _db_instance
