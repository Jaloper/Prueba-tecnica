"""Logging setup shared by the whole framework."""

import logging
import os

LOG_FORMAT = "%(asctime)s %(levelname)-8s %(name)s - %(message)s"
RUN_LOG_FORMAT = "%(asctime)s %(levelname)-8s [%(run_id)s] %(name)s - %(message)s"


class _RunIdFilter(logging.Filter):
    """Stamp every record with the run id, so all lines of one execution can be traced."""

    def __init__(self, run_id: str) -> None:
        super().__init__()
        self.run_id = run_id

    def filter(self, record: logging.LogRecord) -> bool:
        record.run_id = self.run_id
        return True


def configure_logging(level: str | None = None, run_id: str | None = None) -> None:
    """Configure the root logger.

    The level comes from the argument, else from the `LOG_LEVEL` environment variable, else INFO.
    An unknown level name falls back to INFO instead of failing. When `run_id` is given, every
    line includes it.
    """
    name = (level or os.environ.get("LOG_LEVEL") or "INFO").upper()
    numeric_level = logging.getLevelName(name)
    if not isinstance(numeric_level, int):
        numeric_level = logging.INFO

    log_format = RUN_LOG_FORMAT if run_id else LOG_FORMAT
    logging.basicConfig(level=numeric_level, format=log_format, force=True)
    if run_id:
        for handler in logging.getLogger().handlers:
            handler.addFilter(_RunIdFilter(run_id))
    # py4j (the Python-Java bridge used by PySpark) is very verbose below WARNING.
    logging.getLogger("py4j").setLevel(logging.WARNING)
