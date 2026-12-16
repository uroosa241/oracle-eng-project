import logging
from collections.abc import Iterator
from contextlib import contextmanager

import oracledb

from src.common.config import get_settings

logger = logging.getLogger(__name__)


def get_connection() -> oracledb.Connection:
    """
    Create and return an Oracle database connection.

    Returns:
        An active Oracle database connection.

    Raises:
        oracledb.Error: If the connection cannot be established.
    """

    settings = get_settings()

    try:
        connection = oracledb.connect(
            user=settings.oracle_user,
            password=settings.oracle_password,
            dsn=settings.oracle_dsn,
            config_dir=str(settings.oracle_wallet_dir),
            wallet_location=str(settings.oracle_wallet_dir),
            wallet_password=settings.oracle_wallet_password,
        )

        logger.info("Oracle connection established successfully.")

        return connection

    except oracledb.Error:
        logger.exception("Failed to establish Oracle database connection.")
        raise


@contextmanager
def oracle_connection() -> Iterator[oracledb.Connection]:
    """
    Provide a managed Oracle connection.

    The connection is automatically closed when the
    context manager exits.

    Example:
        with oracle_connection() as connection:
            cursor = connection.cursor()
    """

    connection = get_connection()

    try:
        yield connection

    finally:
        connection.close()

        logger.info("Oracle database connection closed.")
