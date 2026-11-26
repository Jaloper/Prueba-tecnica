"""Tests for the `validate_fields` transformation."""

from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from metadata_framework.config import ConfigError, TransformationConfig
from metadata_framework.registry import RegistryError
from metadata_framework.transformations import TRANSFORMATIONS

SCHEMA = "name string, age long, office string"
ASSESSMENT_ROWS = [("Xabier", 39, ""), ("Miguel", None, "RIO"), ("Fran", 31, "RIO")]
ASSESSMENT_RULES = [
    {"field": "office", "validations": ["notEmpty"]},
    {"field": "age", "validations": ["notNull"]},
]


def make_step(**params: Any) -> TransformationConfig:
    params = {"input": "person_inputs", "validations": ASSESSMENT_RULES, **params}
    return TransformationConfig(name="validation", type="validate_fields", params=params)


def run(
    spark: SparkSession, rows: list, step: TransformationConfig | None = None
) -> dict[str, DataFrame]:
    frames = {"person_inputs": spark.createDataFrame(rows, SCHEMA)}
    return TRANSFORMATIONS.get("validate_fields")(step or make_step(), frames)


def as_tuples(df: DataFrame) -> list[tuple]:
    return sorted(tuple(row) for row in df.collect())


def test_is_registered() -> None:
    assert "validate_fields" in TRANSFORMATIONS


def test_outputs_are_named_after_the_step(spark: SparkSession) -> None:
    assert set(run(spark, ASSESSMENT_ROWS)) == {"validation_ok", "validation_ko"}


def test_assessment_example_ok(spark: SparkSession) -> None:
    ok = run(spark, ASSESSMENT_ROWS)["validation_ok"]

    assert ok.columns == ["name", "age", "office"]
    assert as_tuples(ok) == [("Fran", 31, "RIO")]


def test_assessment_example_ko(spark: SparkSession) -> None:
    ko = run(spark, ASSESSMENT_ROWS)["validation_ko"]

    assert ko.columns == ["name", "age", "office", "error code"]
    assert as_tuples(ko) == [
        ("Miguel", None, "RIO", "age can't be null"),
        ("Xabier", 39, "", "office can't be blank"),
    ]


def test_all_failed_rules_are_joined_in_yaml_order(spark: SparkSession) -> None:
    ko = run(spark, [("Ana", None, "")])["validation_ko"]

    assert as_tuples(ko) == [("Ana", None, "", "office can't be blank; age can't be null")]


def test_several_rules_on_the_same_field(spark: SparkSession) -> None:
    step = make_step(validations=[{"field": "office", "validations": ["notNull", "notEmpty"]}])
    ko = run(spark, [("Ana", 1, None)], step)["validation_ko"]

    assert ko.first()["error code"] == "office can't be null; office can't be blank"


def test_null_office_is_rejected_by_not_empty(spark: SparkSession) -> None:
    outputs = run(spark, [("Ana", 30, None)])

    assert outputs["validation_ok"].count() == 0
    assert outputs["validation_ko"].first()["error code"] == "office can't be blank"


def test_valid_input_produces_an_empty_ko(spark: SparkSession) -> None:
    outputs = run(spark, [("Fran", 31, "RIO")])

    assert outputs["validation_ok"].count() == 1
    assert outputs["validation_ko"].count() == 0


def test_error_column_name_comes_from_params(spark: SparkSession) -> None:
    ko = run(spark, ASSESSMENT_ROWS, make_step(errorColumn="errors"))["validation_ko"]

    assert ko.columns[-1] == "errors"


def test_unknown_rule_fails_before_reading_data() -> None:
    step = make_step(validations=[{"field": "office", "validations": ["notBlank"]}])

    with pytest.raises(RegistryError, match="notBlank"):
        TRANSFORMATIONS.get("validate_fields")(step, {})  # no input needed to fail


def test_unknown_input_is_reported(spark: SparkSession) -> None:
    step = make_step(input="missing_input")

    with pytest.raises(ConfigError, match="unknown input 'missing_input'"):
        run(spark, ASSESSMENT_ROWS, step)


def test_unknown_field_is_reported(spark: SparkSession) -> None:
    step = make_step(validations=[{"field": "salary", "validations": ["notNull"]}])

    with pytest.raises(ConfigError, match=r"unknown field\(s\) \['salary'\]"):
        run(spark, ASSESSMENT_ROWS, step)


@pytest.mark.parametrize(
    "params",
    [
        pytest.param({"input": "person_inputs"}, id="missing-validations"),
        pytest.param({"input": "person_inputs", "validations": []}, id="empty-validations"),
        pytest.param(
            {"input": "person_inputs", "validations": [{"field": "age", "validations": []}]},
            id="field-without-rules",
        ),
        pytest.param(
            {"input": "person_inputs", "validations": ASSESSMENT_RULES, "typo": 1},
            id="unknown-param",
        ),
    ],
)
def test_invalid_params_are_reported(params: dict) -> None:
    step = TransformationConfig(name="validation", type="validate_fields", params=params)

    with pytest.raises(ConfigError, match="invalid params in transformation 'validation'"):
        TRANSFORMATIONS.get("validate_fields")(step, {})
