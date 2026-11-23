"""Single place where the SparkSession is built, already configured for Delta Lake."""

import logging
from collections.abc import Mapping

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

DEFAULT_CONF: dict[str, str] = {
    # Enable Delta Lake.
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    # New Delta tables use column mapping, so column names may contain spaces ("error code").
    "spark.databricks.delta.properties.defaults.columnMapping.mode": "name",
    # Reproducible timestamps regardless of the host time zone.
    "spark.sql.session.timeZone": "UTC",
    # No web UI: not needed for batch runs and one less open port.
    "spark.ui.enabled": "false",
}


def build_spark_session(
    app_name: str = "metadata-framework",
    master: str = "local[*]",
    extra_conf: Mapping[str, str] | None = None,
) -> SparkSession:
    """Create (or reuse) a SparkSession with Delta Lake and the framework defaults.

    `extra_conf` entries override the defaults (e.g. fewer shuffle partitions in tests).
    """
    conf = {**DEFAULT_CONF, **(extra_conf or {})}
    builder = SparkSession.builder.appName(app_name).master(master)
    for key, value in conf.items():
        builder = builder.config(key, value)

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info("Spark %s session ready (app=%s, master=%s)", spark.version, app_name, master)
    return spark
