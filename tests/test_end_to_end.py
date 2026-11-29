"""End-to-end tests: the assessment YAML and sample data, from the command line to Delta tables.

Output paths are redirected to a temporary folder, so `data/output` is never touched.
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml
from pyspark.sql import DataFrame, SparkSession

from metadata_framework.engine import run_pipeline
from metadata_framework.main import load_and_check

pytestmark = pytest.mark.e2e

ROOT = Path(__file__).resolve().parents[1]
PROJECT_YAML = ROOT / "config" / "metadata_configuration.yaml"
INPUT_DIR = ROOT / "data" / "input"


def local_yaml(tmp_path: Path) -> dict:
    """The project YAML with `/data/input` pointing to the sample data and outputs to `tmp_path`."""
    metadata = yaml.safe_load(PROJECT_YAML.read_text(encoding="utf-8"))

    def relocate(path: str) -> str:
        return path.replace("/data/input", INPUT_DIR.as_posix()).replace(
            "/data/output", tmp_path.as_posix()
        )

    # Rewrite the parsed values, not the YAML text, so any path characters are safe.
    for flow in metadata["dataflows"]:
        for source in flow["sources"]:
            source["path"] = relocate(source["path"])
        for sink in flow["sinks"]:
            sink["paths"] = [relocate(path) for path in sink["paths"]]
    return metadata


def write_yaml(tmp_path: Path, metadata: dict) -> Path:
    path = tmp_path / "metadata.yaml"
    path.write_text(yaml.safe_dump(metadata, sort_keys=False), encoding="utf-8")
    return path


def read_delta(spark: SparkSession, path: Path) -> DataFrame:
    return spark.read.format("delta").load(str(path))


def test_assessment_example_from_the_command_line(spark: SparkSession, tmp_path: Path) -> None:
    config = write_yaml(tmp_path, local_yaml(tmp_path))
    # LOG_LEVEL is forced: the assertions below read INFO lines.
    env = {
        **os.environ,
        "PYTHONPATH": str(ROOT / "src"),
        "SPARK_MASTER": "local[1]",
        "LOG_LEVEL": "INFO",
    }

    result = subprocess.run(
        [sys.executable, "-m", "metadata_framework.main", "--config", str(config)],
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "Sink 'raw-ok': 1 row(s) written" in result.stderr
    assert "Sink 'raw-ko': 2 row(s) written" in result.stderr

    # STANDARD_OK: only valid records, plus the `dt` timestamp.
    ok = read_delta(spark, tmp_path / "events" / "person")
    assert dict(ok.dtypes)["dt"] == "timestamp"
    assert [(r["name"], r["age"], r["office"]) for r in ok.collect()] == [("Fran", 31, "RIO")]
    assert ok.first()["dt"] is not None

    # STANDARD_KO: rejected records with every failed rule in `error code`, no `dt`.
    ko = read_delta(spark, tmp_path / "discards" / "person")
    assert "dt" not in ko.columns
    assert sorted((r["name"], r["age"], r["office"], r["error code"]) for r in ko.collect()) == [
        ("Miguel", None, "RIO", "age can't be null"),
        ("Xabier", 39, "", "office can't be blank"),
    ]


def test_changing_the_yaml_changes_the_result(spark: SparkSession, tmp_path: Path) -> None:
    """Dropping the `office` rule from the YAML lets Xabier through, with no code change."""
    metadata = local_yaml(tmp_path)
    params = metadata["dataflows"][0]["transformations"][0]["params"]
    params["validations"] = [v for v in params["validations"] if v["field"] != "office"]

    run_pipeline(spark, load_and_check(str(write_yaml(tmp_path, metadata))))

    ok = read_delta(spark, tmp_path / "events" / "person")
    ko = read_delta(spark, tmp_path / "discards" / "person")
    assert sorted(r["name"] for r in ok.collect()) == ["Fran", "Xabier"]
    assert [(r["name"], r["error code"]) for r in ko.collect()] == [("Miguel", "age can't be null")]
