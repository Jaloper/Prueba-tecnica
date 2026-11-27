"""Registry of functions that compute new columns (`addFields[].function` in the YAML).

A field function takes no arguments and returns a Spark `Column` expression. It is evaluated by
Spark (no Python UDF), so `current_timestamp` gives the same value to every row of one query.
"""

from typing import Protocol

from pyspark.sql import Column
from pyspark.sql import functions as F

from metadata_framework.registry import Registry


class FieldFunction(Protocol):
    """Signature every registered field function must follow."""

    def __call__(self) -> Column: ...


FIELD_FUNCTIONS: Registry[FieldFunction] = Registry("field function")


@FIELD_FUNCTIONS.register("current_timestamp")
def current_timestamp() -> Column:
    """Timestamp of the query start (session time zone, UTC by default)."""
    return F.current_timestamp()
