"""Tests for the field function registry."""

import pytest
from pyspark.sql import SparkSession

from metadata_framework.field_functions import FIELD_FUNCTIONS
from metadata_framework.registry import RegistryError


def test_functions_from_the_assessment_are_registered() -> None:
    assert "current_timestamp" in FIELD_FUNCTIONS


def test_current_timestamp_is_a_timestamp_shared_by_all_rows(spark: SparkSession) -> None:
    df = spark.range(5).withColumn("dt", FIELD_FUNCTIONS.get("current_timestamp")())

    assert dict(df.dtypes)["dt"] == "timestamp"
    assert df.select("dt").distinct().count() == 1


def test_unknown_function_raises_registry_error() -> None:
    with pytest.raises(RegistryError, match="unknown field function 'now'"):
        FIELD_FUNCTIONS.get("now")
