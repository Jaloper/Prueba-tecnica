"""Tests for the pipeline engine."""

import json
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException

from metadata_framework.config import ConfigError, DataflowConfig, PipelineConfig, load_config
from metadata_framework.engine import check_components, run_dataflow, run_pipeline

PROJECT_YAML = Path(__file__).resolve().parents[1] / "config" / "metadata_configuration.yaml"
PEOPLE = [
    {"name": "Xabier", "age": 39, "office": ""},
    {"name": "Miguel", "age": None, "office": "RIO"},
    {"name": "Fran", "age": 31, "office": "RIO"},
]


def assessment_flow(tmp_path: Path, **overrides: Any) -> dict[str, Any]:
    """The assessment dataflow as a dict, reading and writing under `tmp_path`."""
    (tmp_path / "input").mkdir(parents=True, exist_ok=True)
    (tmp_path / "input" / "people.json").write_text(json.dumps(PEOPLE), encoding="utf-8")
    flow = {
        "name": "dataflow1",
        "sources": [
            {"name": "person_inputs", "path": str(tmp_path / "input" / "*"), "format": "JSON"}
        ],
        "transformations": [
            {
                "name": "validation",
                "type": "validate_fields",
                "params": {
                    "input": "person_inputs",
                    "validations": [
                        {"field": "office", "validations": ["notEmpty"]},
                        {"field": "age", "validations": ["notNull"]},
                    ],
                },
            },
            {
                "name": "ok_with_date",
                "type": "add_fields",
                "params": {
                    "input": "validation_ok",
                    "addFields": [{"name": "dt", "function": "current_timestamp"}],
                },
            },
        ],
        "sinks": [
            {
                "input": "ok_with_date",
                "name": "raw-ok",
                "paths": [str(tmp_path / "ok")],
                "format": "DELTA",
                "saveMode": "OVERWRITE",
            },
            {
                "input": "validation_ko",
                "name": "raw-ko",
                "paths": [str(tmp_path / "ko")],
                "format": "DELTA",
                "saveMode": "OVERWRITE",
            },
        ],
    }
    flow.update(overrides)
    return flow


def make_flow(tmp_path: Path, **overrides: Any) -> DataflowConfig:
    return DataflowConfig.model_validate(assessment_flow(tmp_path, **overrides))


def cache_is_empty(spark: SparkSession) -> bool:
    return spark._jsparkSession.sharedState().cacheManager().isEmpty()


# --- check_components (no Spark needed) ---


def test_project_yaml_components_exist() -> None:
    check_components(load_config(PROJECT_YAML))


def test_every_unknown_component_is_reported_at_once(tmp_path: Path) -> None:
    raw = assessment_flow(tmp_path)
    raw["sources"][0]["format"] = "CSV"
    raw["transformations"][1]["type"] = "add_columns"
    raw["sinks"][1]["format"] = "PARQUET"
    config = PipelineConfig.model_validate({"dataflows": [raw]})

    with pytest.raises(ConfigError) as excinfo:
        check_components(config)

    message = str(excinfo.value)
    assert "source 'person_inputs': unknown reader 'CSV'" in message
    assert "transformation 'ok_with_date': unknown transformation 'add_columns'" in message
    assert "sink 'raw-ko': unknown writer 'PARQUET'" in message


# --- run_dataflow ---


def test_assessment_dataflow(spark: SparkSession, tmp_path: Path) -> None:
    rows = run_dataflow(spark, make_flow(tmp_path))

    assert rows == {"raw-ok": 1, "raw-ko": 2}
    ok = spark.read.format("delta").load(str(tmp_path / "ok"))
    ko = spark.read.format("delta").load(str(tmp_path / "ko"))
    assert [r["name"] for r in ok.collect()] == ["Fran"]
    assert ok.first()["dt"] is not None
    assert sorted((r["name"], r["error code"]) for r in ko.collect()) == [
        ("Miguel", "age can't be null"),
        ("Xabier", "office can't be blank"),
    ]
    assert "dt" not in ko.columns


def test_row_counts_are_logged(
    spark: SparkSession, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger="metadata_framework.engine")

    run_dataflow(spark, make_flow(tmp_path))

    assert f"Sink 'raw-ok': 1 row(s) written to {tmp_path / 'ok'}" in caplog.text
    assert f"Sink 'raw-ko': 2 row(s) written to {tmp_path / 'ko'}" in caplog.text


def test_rows_are_counted_once_with_several_paths(spark: SparkSession, tmp_path: Path) -> None:
    raw = assessment_flow(tmp_path)
    raw["sinks"][1]["paths"] = [str(tmp_path / "ko1"), str(tmp_path / "ko2")]

    rows = run_dataflow(spark, DataflowConfig.model_validate(raw))

    assert rows["raw-ko"] == 2
    assert spark.read.format("delta").load(str(tmp_path / "ko2")).count() == 2


def test_ignore_mode_does_not_wait_for_a_count(spark: SparkSession, tmp_path: Path) -> None:
    run_dataflow(spark, make_flow(tmp_path))  # tables now exist
    raw = assessment_flow(tmp_path)
    for sink in raw["sinks"]:
        sink["saveMode"] = "IGNORE"

    rows = run_dataflow(spark, DataflowConfig.model_validate(raw))

    assert rows == {"raw-ok": None, "raw-ko": None}


def test_unknown_sink_input_fails_before_writing_any_sink(
    spark: SparkSession, tmp_path: Path
) -> None:
    raw = assessment_flow(tmp_path)
    raw["sinks"][1]["input"] = "validation_typo"

    with pytest.raises(ConfigError, match="sink 'raw-ko' reads unknown input 'validation_typo'"):
        run_dataflow(spark, DataflowConfig.model_validate(raw))

    assert not (tmp_path / "ok").exists()


def test_output_clashing_with_an_existing_name_is_reported(
    spark: SparkSession, tmp_path: Path
) -> None:
    raw = assessment_flow(tmp_path)
    raw["sources"][0]["name"] = "validation_ok"
    raw["transformations"][0]["params"]["input"] = "validation_ok"

    with pytest.raises(ConfigError, match=r"produces output\(s\) \['validation_ok'\]"):
        run_dataflow(spark, DataflowConfig.model_validate(raw))


def test_cache_is_cleared_when_a_write_fails(spark: SparkSession, tmp_path: Path) -> None:
    run_dataflow(spark, make_flow(tmp_path))  # tables now exist
    raw = assessment_flow(tmp_path)
    raw["sinks"][1]["saveMode"] = "ERROR"  # the KO table exists, so this write fails

    with pytest.raises(AnalysisException):
        run_dataflow(spark, DataflowConfig.model_validate(raw))

    assert cache_is_empty(spark)


def test_pipeline_runs_every_dataflow(spark: SparkSession, tmp_path: Path) -> None:
    first = assessment_flow(tmp_path / "a")
    second = assessment_flow(tmp_path / "b", name="dataflow2")
    config = PipelineConfig.model_validate({"dataflows": [first, second]})

    results = run_pipeline(spark, config)

    assert results == {
        "dataflow1": {"raw-ok": 1, "raw-ko": 2},
        "dataflow2": {"raw-ok": 1, "raw-ko": 2},
    }
