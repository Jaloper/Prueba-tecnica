"""Logging setup shared by the whole framework."""

import logging
import os

LOG_FORMAT = "%(asctime)s %(levelname)-8s %(name)s - %(message)s"


def configure_logging(level: str | None = None) -> None:
    """Configure the root logger.

    The level comes from the argument, else from the `LOG_LEVEL` environment variable, else INFO.
    An unknown level name falls back to INFO instead of failing.
    """
    name = (level or os.environ.get("LOG_LEVEL") or "INFO").upper()
    numeric_level = logging.getLevelName(name)
    if not isinstance(numeric_level, int):
        numeric_level = logging.INFO

    logging.basicConfig(level=numeric_level, format=LOG_FORMAT, force=True)
    # py4j (the Python-Java bridge used by PySpark) is very verbose below WARNING.
    logging.getLogger("py4j").setLevel(logging.WARNING)
