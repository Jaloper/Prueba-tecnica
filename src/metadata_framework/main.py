"""Command-line entry point: `python -m metadata_framework.main [--config PATH]`.

Environment variables:
    CONFIG_PATH   metadata YAML (overridden by `--config`).
    LOG_LEVEL     logging level, INFO by default.
    SPARK_MASTER  Spark master URL, `local[*]` by default (e.g. `spark://host:7077`).

Exit codes: 0 success, 1 runtime error, 2 invalid metadata.
"""

import argparse
import logging
import os
import sys
import uuid
from collections.abc import Sequence

from pyspark.sql import SparkSession

from metadata_framework.config import ConfigError, PipelineConfig, load_config
from metadata_framework.engine import check_components, run_pipeline
from metadata_framework.logging_config import configure_logging
from metadata_framework.registry import RegistryError
from metadata_framework.spark_session import build_spark_session

logger = logging.getLogger(__name__)

EXIT_OK = 0
EXIT_RUNTIME_ERROR = 1
EXIT_CONFIG_ERROR = 2
DEFAULT_SPARK_MASTER = "local[*]"
APP_NAME = "metadata-framework"


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse the command line; `--config` defaults to the `CONFIG_PATH` variable."""
    parser = argparse.ArgumentParser(description="Run the dataflows defined in a metadata YAML.")
    parser.add_argument(
        "--config",
        default=os.environ.get("CONFIG_PATH"),
        help="path to the metadata YAML (default: $CONFIG_PATH)",
    )
    return parser.parse_args(argv)


def load_and_check(config_path: str | None) -> PipelineConfig:
    """Load the metadata and check every component exists, without starting Spark."""
    if not config_path:
        raise ConfigError("no metadata file given: use --config or set CONFIG_PATH")
    config = load_config(config_path)
    check_components(config)
    return config


def main(argv: Sequence[str] | None = None) -> int:
    """Run the pipeline and return the process exit code."""
    run_id = uuid.uuid4().hex[:12]
    configure_logging(run_id=run_id)
    args = parse_args(argv)

    try:
        config = load_and_check(args.config)
    except ConfigError as exc:
        logger.error("Invalid metadata: %s", exc)
        return EXIT_CONFIG_ERROR

    master = os.environ.get("SPARK_MASTER") or DEFAULT_SPARK_MASTER
    spark: SparkSession | None = None
    try:
        spark = build_spark_session(app_name=f"{APP_NAME}-{run_id}", master=master)
        results = run_pipeline(spark, config)
    except (ConfigError, RegistryError) as exc:
        # Transformation params, rules and functions are only checked when each step runs.
        logger.error("Invalid metadata: %s", exc)
        return EXIT_CONFIG_ERROR
    except Exception:
        logger.exception("Pipeline failed")
        return EXIT_RUNTIME_ERROR
    finally:
        if spark is not None:
            spark.stop()

    logger.info("Run %s finished successfully: %s", run_id, results)
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
