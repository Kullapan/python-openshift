import logging
from typing import Any, Dict, List, Optional
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from .config import settings

# Configure logger
logger = logging.getLogger("db_client")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")


class PostgreSQLPoolManager:
    """
    Manages a PostgreSQL connection pool using SQLAlchemy's create_engine.
    Provides utility methods to run queries and test connectivity safely.
    """

    def __init__(self):
        db_url = settings.sqlalchemy_db_url
        logger.info(
            f"Initializing PostgreSQL engine. Host: {settings.DB_HOST} | Port: {settings.DB_PORT} | DB: {settings.DB_NAME}"
        )
        try:
            self.engine = create_engine(
                db_url,
                pool_size=settings.DB_POOL_SIZE,
                max_overflow=settings.DB_MAX_OVERFLOW,
                pool_pre_ping=True,
                pool_recycle=1800
            )
            logger.info(
                f"SQLAlchemy engine initialized. Pool size: {settings.DB_POOL_SIZE}, Max overflow: {settings.DB_MAX_OVERFLOW}"
            )
        except Exception as e:
            logger.error(f"Failed to initialize SQLAlchemy engine: {e}")
            raise

    def execute_test_query(self) -> bool:
        """Executes a simple test query (SELECT 1) to verify database connectivity."""
        logger.info("Executing database connectivity test query (SELECT 1)...")
        try:
            with self.engine.connect() as conn:
                result = conn.execute(text("SELECT 1"))
                first_row = result.fetchone()
                if first_row and first_row[0] == 1:
                    logger.info("Database connectivity test successful.")
                    return True
                else:
                    logger.warning(f"Database query ran but returned unexpected result: {first_row}")
                    return False
        except SQLAlchemyError as sae:
            logger.error(f"SQLAlchemy error during connectivity test: {sae}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error during connectivity test: {e}")
            return False

    def execute_query(self, sql_query: str, params: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """Executes an arbitrary SQL query and returns results as dictionaries."""
        logger.info(f"Executing query: {sql_query}")
        try:
            with self.engine.connect() as conn:
                result = conn.execute(text(sql_query), params or {})
                keys = result.keys()
                rows = [dict(zip(keys, row)) for row in result.fetchall()]
                logger.info(f"Query executed successfully. Returned {len(rows)} row(s).")
                return rows
        except SQLAlchemyError as sae:
            logger.error(f"SQLAlchemy database query failed: {sae}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error running database query: {e}")
            raise

    def close_all_connections(self) -> None:
        """Disposes the engine pool, closing all open connections in the pool."""
        logger.info("Disposing connection pool...")
        try:
            self.engine.dispose()
            logger.info("PostgreSQL connection pool successfully disposed.")
        except Exception as e:
            logger.error(f"Failed to dispose connection pool: {e}")
