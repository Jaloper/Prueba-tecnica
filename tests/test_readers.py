"""Tests for the reader registry."""

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from metadata_framework.config import SourceConfig
from metadata_framework.readers import READERS
from metadata_framework.registry import RegistryError

MULTILINE_JSON = """[
    { "name": "Xabier", "age": 39, "office": "" },
    { "name": "Miguel", "age": null, "office": "RIO" },
    { "name": "Fran", "age": 31, "office": "RIO" }
]
"""
JSON_LINES = '{"name": "Ana", "age": 25}\n{"name": "Luis", "age": 40}\n'


def write_file(folder: Path, name: str, content: str) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / name).write_text(content, encoding="utf-8")


def make_source(path: Path | str, **options: object) -> SourceConfig:
    return SourceConfig(name="person_inputs", path=str(path), format="JSON", options=options)


def test_json_is_registered() -> None:
    assert "JSON" in READERS


def test_reads_the_assessment_multiline_json_with_a_wildcard(
    spark: SparkSession, tmp_path: Path
) -> None:
    write_file(tmp_path / "person", "example_input_data.json", MULTILINE_JSON)

    df = READERS.get("JSON")(spark, make_source(tmp_path / "person" / "*"))

    assert "_corrupt_record" not in df.columns
    assert sorted((r["name"], r["age"], r["office"]) for r in df.collect()) == [
        ("Fran", 31, "RIO"),
        ("Miguel", None, "RIO"),
        ("Xabier", 39, ""),
    ]


@pytest.mark.parametrize("key", ["multiLine", "multiline", "MULTILINE"])
def test_yaml_options_override_the_defaults_ignoring_case(
    spark: SparkSession, tmp_path: Path, key: str
) -> None:
    write_file(tmp_path, "people.jsonl", JSON_LINES)

    df = READERS.get("JSON")(spark, make_source(tmp_path / "people.jsonl", **{key: False}))

    assert df.count() == 2


def test_unknown_format_raises_registry_error() -> None:
    with pytest.raises(RegistryError, match="unknown reader 'CSV'"):
        READERS.get("CSV")
