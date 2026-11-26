"""Tests for the validation rule registry."""

import pytest
from pyspark.sql import SparkSession

from metadata_framework.registry import RegistryError
from metadata_framework.validations import VALIDATION_RULES, build_check


def failed_flags(spark: SparkSession, rule: str, values: list) -> list[bool]:
    """Evaluate `rule` on a single string column and return the `failed` flag per value."""
    df = spark.createDataFrame([(v,) for v in values], "office string")
    check = build_check(rule, "office")
    return [row.failed for row in df.select(check.failed.alias("failed")).collect()]


def test_rules_from_the_assessment_are_registered() -> None:
    assert {"notNull", "notEmpty"} <= set(VALIDATION_RULES.names())


def test_not_null(spark: SparkSession) -> None:
    assert failed_flags(spark, "notNull", ["RIO", "", None]) == [False, False, True]


def test_not_empty_fails_on_blank_and_null(spark: SparkSession) -> None:
    values = ["RIO", "", "   ", None, " RIO "]
    assert failed_flags(spark, "notEmpty", values) == [False, True, True, True, False]


def test_not_empty_works_on_non_string_columns(spark: SparkSession) -> None:
    df = spark.createDataFrame([(31,), (None,)], "age long")
    check = build_check("notEmpty", "age")
    assert [r.failed for r in df.select(check.failed.alias("failed")).collect()] == [False, True]


@pytest.mark.parametrize(
    ("rule", "expected"),
    [("notNull", "age can't be null"), ("notEmpty", "age can't be blank")],
)
def test_messages_use_the_field_name(spark: SparkSession, rule: str, expected: str) -> None:
    assert build_check(rule, "age").message == expected


def test_messages_are_always_lowercase(spark: SparkSession) -> None:
    assert build_check("notNull", "Office").message == "office can't be null"


def test_unknown_rule_raises_registry_error() -> None:
    with pytest.raises(RegistryError, match="unknown validation rule 'notBlank'"):
        build_check("notBlank", "office")
