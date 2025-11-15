"""
Database connection and utilities module.

Provides database connection management and common database operations
for the Olist E-Commerce pipeline.
"""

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
        """
        Initialize database connection parameters.

        Args:
            host: PostgreSQL host (default: from env POSTGRES_HOST)
            port: PostgreSQL port (default: from env POSTGRES_PORT)
            database: Database name (default: from env POSTGRES_DB)
            user: Username (default: from env POSTGRES_USER)
            password: Password (default: from env POSTGRES_PASSWORD)
        """
        self.host = host or os.getenv("POSTGRES_HOST", "localhost")
        self.port = port or int(os.getenv("POSTGRES_PORT", "5432"))
        self.database = database or os.getenv("POSTGRES_DB", "olist_db")
        self.user = user or os.getenv("POSTGRES_USER", "olist")
        self.password = password or os.getenv("POSTGRES_PASSWORD", "olist123")

        self._engine: Optional[Engine] = None

    @property
    def connection_string(self) -> str:
        """Get PostgreSQL connection string."""
        return (
            f"postgresql://{self.user}:{self.password}@"
            f"{self.host}:{self.port}/{self.database}"
        )

    def get_engine(self, poolclass=NullPool) -> Engine:
        """
        Get or create SQLAlchemy engine.

        Args:
            poolclass: Connection pool class (default: NullPool)

        Returns:
            SQLAlchemy Engine instance
        """
        if self._engine is None:
            self._engine = create_engine(
                self.connection_string,
                poolclass=poolclass,
                echo=False,
            )
        return self._engine

    @contextmanager
    def get_connection(self) -> Generator:
        """
        Context manager for database connections.

        Yields:
            SQLAlchemy connection

        Example:
            >>> db = DatabaseConnection()
            >>> with db.get_connection() as conn:
            ...     result = conn.execute(text("SELECT 1"))
        """
        engine = self.get_engine()
        connection = engine.connect()
        try:
            yield connection
        finally:
            connection.close()

    def execute_query(self, query: str, params: Optional[dict] = None) -> None:
        """
        Execute a SQL query without returning results.

        Args:
            query: SQL query string
            params: Query parameters (optional)

        Example:
            >>> db = DatabaseConnection()
            >>> db.execute_query("CREATE TABLE test (id INT)")
        """
        with self.get_connection() as conn:
            conn.execute(text(query), params or {})
            conn.commit()

    def read_sql(self, query: str, params: Optional[dict] = None) -> pd.DataFrame:
        """
        Execute a SQL query and return results as DataFrame.

        Args:
            query: SQL query string
            params: Query parameters (optional)

        Returns:
            pandas DataFrame with query results

        Example:
            >>> db = DatabaseConnection()
            >>> df = db.read_sql("SELECT * FROM bronze.raw_customers LIMIT 10")
        """
        engine = self.get_engine()
        return pd.read_sql(text(query), engine, params=params or {})

    def table_exists(self, table_name: str, schema: str = "public") -> bool:
        """
        Check if a table exists in the database.

        Args:
            table_name: Name of the table
            schema: Schema name (default: public)

        Returns:
            True if table exists, False otherwise

        Example:
            >>> db = DatabaseConnection()
            >>> exists = db.table_exists("raw_customers", schema="bronze")
        """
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
        """
        Get the number of rows in a table.

        Args:
            table_name: Name of the table
            schema: Schema name (default: public)

        Returns:
            Number of rows in the table

        Example:
            >>> db = DatabaseConnection()
            >>> count = db.get_row_count("raw_customers", schema="bronze")
        """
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
        """
        Insert a pandas DataFrame into a database table.

        Args:
            df: pandas DataFrame to insert
            table_name: Target table name
            schema: Target schema (default: public)
            if_exists: How to behave if table exists {'fail', 'replace', 'append'}
            chunksize: Number of rows to insert per batch (default: 1000)

        Returns:
            Number of rows inserted

        Example:
            >>> db = DatabaseConnection()
            >>> rows = db.insert_dataframe(df, "raw_customers", schema="bronze")
        """
        engine = self.get_engine()

        # Use smaller chunks and safer method for tables with text fields
        # to avoid PostgreSQL parameter limit (32767 parameters)
        rows_inserted = df.to_sql(
            name=table_name,
            con=engine,
            schema=schema,
            if_exists=if_exists,
            index=False,
            chunksize=chunksize,
            method=None,  # Use default method - safer for text fields
        )
        return len(df) if rows_inserted is None else rows_inserted

    def close(self):
        """Close the database engine and connections."""
        if self._engine:
            self._engine.dispose()
            self._engine = None


# Singleton instance for convenience
_db_instance: Optional[DatabaseConnection] = None


def get_db() -> DatabaseConnection:
    """
    Get or create singleton DatabaseConnection instance.

    Returns:
        DatabaseConnection instance

    Example:
        >>> from src.common.database import get_db
        >>> db = get_db()
        >>> df = db.read_sql("SELECT 1")
    """
    global _db_instance
    if _db_instance is None:
        _db_instance = DatabaseConnection()
    return _db_instance
