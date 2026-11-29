"""Registry of writers by sink format (`sinks[].format` in the YAML).

A writer receives the DataFrame and the sink configuration and writes it to every path in
`paths`. The sink `options` are passed to Spark as they are, so any Spark write option can be
set in the YAML. Spark option names are case-insensitive.
"""

import logging
from typing import Protocol

from pyspark.sql import DataFrame

from metadata_framework.config import SinkConfig
from metadata_framework.registry import Registry

logger = logging.getLogger(__name__)


class Writer(Protocol):
    """Signature every registered writer must follow.

    A writer must write the DataFrame it receives (run an action on it): the engine counts the
    rows written with `observe` on that DataFrame and waits for the count.
    """

    def __call__(self, df: DataFrame, sink: SinkConfig) -> None: ...


WRITERS: Registry[Writer] = Registry("writer")


@WRITERS.register("DELTA")
def write_delta(df: DataFrame, sink: SinkConfig) -> None:
    """Write `df` as a Delta table to each path of the sink."""
    _write_to_all_paths(df, sink, "delta")


def _write_to_all_paths(df: DataFrame, sink: SinkConfig, spark_format: str) -> None:
    """Write `df` once per path, with the sink's save mode and options.

    Each write runs the whole lineage again, so with several paths the data is cached first:
    every copy then gets exactly the same rows (and the same `current_timestamp`). The engine
    clears the cache once the dataflow is done.
    """
    if len(sink.paths) > 1:
        df = df.cache()

    written: list[str] = []
    for path in sink.paths:
        logger.info(
            "Writing sink '%s' (%s, %s) to %s with options %s",
            sink.name,
            spark_format,
            sink.save_mode,
            path,
            sink.options,
        )
        try:
            df.write.format(spark_format).mode(sink.save_mode).options(**sink.options).save(path)
        except Exception:
            # There is no transaction across paths: report what was already written.
            logger.error(
                "Sink '%s' failed writing to %s. Paths already written: %s",
                sink.name,
                path,
                written or "none",
            )
            raise
        written.append(path)
