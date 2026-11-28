"""Pipeline engine: wires sources, transformations and sinks together from the metadata.

The engine only looks components up in their registries and moves DataFrames between them by
name; it knows nothing about specific formats, transformations or fields.
"""

import logging
import time
from collections.abc import Mapping

from pyspark.sql import DataFrame, Observation, SparkSession
from pyspark.sql import functions as F

from metadata_framework.config import ConfigError, DataflowConfig, PipelineConfig, SinkConfig
from metadata_framework.readers import READERS
from metadata_framework.transformations import TRANSFORMATIONS
from metadata_framework.writers import WRITERS

logger = logging.getLogger(__name__)

SinkRows = dict[str, int | None]  # sink name -> rows written (None when not tracked)


def check_components(config: PipelineConfig) -> None:
    """Fail if any source format, transformation type or sink format is not registered.

    Runs before Spark starts, so a typo in the YAML fails in a second. Every problem is
    reported at once. Transformation `params` are validated later, when each step runs.
    """
    problems: list[str] = []
    for flow in config.dataflows:
        for source in flow.sources:
            if source.format not in READERS:
                problems.append(
                    f"dataflow '{flow.name}', source '{source.name}': unknown reader "
                    f"'{source.format}'. Available: {', '.join(READERS.names())}"
                )
        for step in flow.transformations:
            if step.type not in TRANSFORMATIONS:
                problems.append(
                    f"dataflow '{flow.name}', transformation '{step.name}': unknown "
                    f"transformation '{step.type}'. Available: {', '.join(TRANSFORMATIONS.names())}"
                )
        for sink in flow.sinks:
            if sink.format not in WRITERS:
                problems.append(
                    f"dataflow '{flow.name}', sink '{sink.name}': unknown writer "
                    f"'{sink.format}'. Available: {', '.join(WRITERS.names())}"
                )
    if problems:
        raise ConfigError(
            "unknown components in metadata:\n" + "\n".join(f"  - {p}" for p in problems)
        )


def run_pipeline(spark: SparkSession, config: PipelineConfig) -> dict[str, SinkRows]:
    """Run every dataflow in order; stop at the first failure."""
    return {flow.name: run_dataflow(spark, flow) for flow in config.dataflows}


def run_dataflow(spark: SparkSession, dataflow: DataflowConfig) -> SinkRows:
    """Read the sources, apply the transformations in order and write every sink.

    The cache is always cleared at the end, also when a step fails.
    """
    logger.info("Dataflow '%s' started", dataflow.name)
    started = time.perf_counter()
    try:
        frames: dict[str, DataFrame] = {}
        for source in dataflow.sources:
            frames[source.name] = READERS.get(source.format)(spark, source)

        for step in dataflow.transformations:
            outputs = TRANSFORMATIONS.get(step.type)(step, frames)
            _register_outputs(frames, outputs, step.name)

        # Check every sink before writing any: a wrong input must not leave half-written output.
        _ensure_sink_inputs(frames, dataflow)
        rows = {sink.name: _write_sink(frames[sink.input], sink) for sink in dataflow.sinks}
    finally:
        spark.catalog.clearCache()

    logger.info("Dataflow '%s' finished in %.1f s", dataflow.name, time.perf_counter() - started)
    return rows


def _register_outputs(
    frames: dict[str, DataFrame], outputs: Mapping[str, DataFrame], step_name: str
) -> None:
    clashes = sorted(set(outputs) & set(frames))
    if clashes:
        raise ConfigError(
            f"transformation '{step_name}' produces output(s) {clashes} that already exist"
        )
    frames.update(outputs)
    logger.info("Transformation '%s' produced %s", step_name, ", ".join(outputs))


def _ensure_sink_inputs(frames: Mapping[str, DataFrame], dataflow: DataflowConfig) -> None:
    for sink in dataflow.sinks:
        if sink.input not in frames:
            raise ConfigError(
                f"sink '{sink.name}' reads unknown input '{sink.input}'. "
                f"Available: {', '.join(sorted(frames))}"
            )


def _write_sink(df: DataFrame, sink: SinkConfig) -> int | None:
    """Write one sink and return the rows written, counted during the write itself."""
    writer = WRITERS.get(sink.format)
    if sink.save_mode == "ignore":
        # If the target exists Spark writes nothing, so a row counter would never be filled.
        writer(df, sink)
        logger.info("Sink '%s' done (rows not counted in ignore mode)", sink.name)
        return None

    # `observe` adds the count to the write job itself: no extra pass over the data.
    observation = Observation()
    writer(df.observe(observation, F.count(F.lit(1)).alias("rows")), sink)
    rows = int(observation.get["rows"])
    logger.info("Sink '%s': %d row(s) written to %s", sink.name, rows, ", ".join(sink.paths))
    return rows
