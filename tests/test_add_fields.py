"""Tests for the `add_fields` transformation."""

from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from metadata_framework.config import ConfigError, TransformationConfig
from metadata_framework.registry import RegistryError
from metadata_framework.transformations import TRANSFORMATIONS

ASSESSMENT_FIELDS = [{"name": "dt", "function": "current_timestamp"}]


def make_step(**params: Any) -> TransformationConfig:
    params = {"input": "validation_ok", "addFields": ASSESSMENT_FIELDS, **params}
    return TransformationConfig(name="ok_with_date", type="add_fields", params=params)


def run(spark: SparkSession, step: TransformationConfig | None = None) -> dict[str, DataFrame]:
    frames = {
        "validation_ok": spark.createDataFrame(
            [("Fran", 31, "RIO")], "name string, age long, office string"
        )
    }
    return TRANSFORMATIONS.get("add_fields")(step or make_step(), frames)


def test_is_registered() -> None:
    assert "add_fields" in TRANSFORMATIONS


def test_assessment_example(spark: SparkSession) -> None:
    outputs = run(spark)

    assert set(outputs) == {"ok_with_date"}
    df = outputs["ok_with_date"]
    assert df.columns == ["name", "age", "office", "dt"]
    assert dict(df.dtypes)["dt"] == "timestamp"
    row = df.first()
    assert (row["name"], row["age"], row["office"]) == ("Fran", 31, "RIO")
    assert row["dt"] is not None


def test_several_fields_are_added_in_yaml_order(spark: SparkSession) -> None:
    fields = [
        {"name": "dt", "function": "current_timestamp"},
        {"name": "loaded_at", "function": "current_timestamp"},
    ]
    df = run(spark, make_step(addFields=fields))["ok_with_date"]

    assert df.columns[-2:] == ["dt", "loaded_at"]


def test_unknown_function_fails_before_reading_data() -> None:
    step = make_step(addFields=[{"name": "dt", "function": "now"}])

    with pytest.raises(RegistryError, match="now"):
        TRANSFORMATIONS.get("add_fields")(step, {})  # no input needed to fail


def test_unknown_input_is_reported(spark: SparkSession) -> None:
    with pytest.raises(ConfigError, match="unknown input 'missing_input'"):
        run(spark, make_step(input="missing_input"))


@pytest.mark.parametrize("name", ["office", "OFFICE"])
def test_existing_column_is_not_overwritten(spark: SparkSession, name: str) -> None:
    step = make_step(addFields=[{"name": name, "function": "current_timestamp"}])

    with pytest.raises(ConfigError, match="already exist"):
        run(spark, step)


def test_duplicate_new_fields_are_reported() -> None:
    fields = [
        {"name": "dt", "function": "current_timestamp"},
        {"name": "DT", "function": "current_timestamp"},
    ]

    with pytest.raises(ConfigError, match="duplicate field"):
        TRANSFORMATIONS.get("add_fields")(make_step(addFields=fields), {})


@pytest.mark.parametrize(
    "params",
    [
        pytest.param({"input": "validation_ok"}, id="missing-addFields"),
        pytest.param({"input": "validation_ok", "addFields": []}, id="empty-addFields"),
        pytest.param(
            {"input": "validation_ok", "addFields": [{"name": "dt"}]}, id="field-without-function"
        ),
        pytest.param(
            {"input": "validation_ok", "addFields": ASSESSMENT_FIELDS, "typo": 1},
            id="unknown-param",
        ),
    ],
)
def test_invalid_params_are_reported(params: dict) -> None:
    step = TransformationConfig(name="ok_with_date", type="add_fields", params=params)

    with pytest.raises(ConfigError, match="invalid params in transformation 'ok_with_date'"):
        TRANSFORMATIONS.get("add_fields")(step, {})
