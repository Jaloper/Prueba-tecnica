"""Registry of readers by source format (`sources[].format` in the YAML).

A reader receives the session and the source configuration and returns a DataFrame. The
source `options` are passed to Spark as they are, so any Spark read option can be set in the
YAML. Spark option names are case-insensitive.
"""

import logging
from typing import Protocol

from pyspark.sql import DataFrame, SparkSession

from metadata_framework.config import SourceConfig
from metadata_framework.registry import Registry

logger = logging.getLogger(__name__)

# The assessment input is a JSON array spread over several lines. YAML options override this
# (e.g. `multiLine: false` for JSON Lines files).
JSON_DEFAULT_OPTIONS = {"multiLine": True}


class Reader(Protocol):
    """Signature every registered reader must follow."""

    def __call__(self, spark: SparkSession, source: SourceConfig) -> DataFrame: ...


READERS: Registry[Reader] = Registry("reader")


@READERS.register("JSON")
def read_json(spark: SparkSession, source: SourceConfig) -> DataFrame:
    """Read JSON files; `path` may contain wildcards."""
    logger.info(
        "Reading source '%s' (JSON) from %s with options %s",
        source.name,
        source.path,
        source.options,
    )
    # Defaults first, YAML options second: Spark keeps the last value set for a key.
    return spark.read.options(**JSON_DEFAULT_OPTIONS).options(**source.options).json(source.path)
