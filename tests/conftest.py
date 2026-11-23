"""Shared pytest fixtures.

Starting Spark launches a JVM (several seconds) and only one SparkContext may exist per process,
so one base session is shared by the whole test run. Each test gets its own `newSession()`,
which has a separate SQL configuration and separate temporary views, so a test cannot leak
settings or views into another. The table cache is shared, so it is cleared after every test.
"""

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from metadata_framework.spark_session import build_spark_session

TEST_CONF = {
    # Tiny datasets: one partition avoids scheduling hundreds of empty tasks.
    "spark.sql.shuffle.partitions": "1",
    "spark.default.parallelism": "1",
    # Delta rebuilds its transaction log with 50 partitions by default; 1 is enough for tests.
    "spark.databricks.delta.snapshotPartitions": "1",
}


@pytest.fixture(scope="session")
def base_spark() -> Iterator[SparkSession]:
    """One SparkSession (and JVM) for the whole test run."""
    spark = build_spark_session(
        app_name="metadata-framework-tests", master="local[1]", extra_conf=TEST_CONF
    )
    yield spark
    spark.stop()


@pytest.fixture
def spark(base_spark: SparkSession) -> Iterator[SparkSession]:
    """An isolated session per test, sharing the JVM of `base_spark`."""
    session = base_spark.newSession()
    yield session
    session.catalog.clearCache()
