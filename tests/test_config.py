"""Tests for loading and validating the YAML metadata (no Spark needed)."""

from pathlib import Path

import pytest

from metadata_framework.config import ConfigError, PipelineConfig, load_config

PROJECT_CONFIG = Path(__file__).resolve().parents[1] / "config" / "metadata_configuration.yaml"

VALID_YAML = """
dataflows:
  - name: flow
    sources:
      - name: src
        path: /data/in/*
        format: json
    transformations:
      - name: step
        type: some_type
        params:
          input: src
    sinks:
      - input: step
        name: out
        paths: [/data/out]
        format: delta
        saveMode: OVERWRITE
"""


def write_yaml(tmp_path: Path, content: str) -> Path:
    path = tmp_path / "metadata.yaml"
    path.write_text(content, encoding="utf-8")
    return path


def test_loads_the_assessment_metadata() -> None:
    config = load_config(PROJECT_CONFIG)

    assert isinstance(config, PipelineConfig)
    (flow,) = config.dataflows
    assert flow.name == "dataflow1"
    assert [s.name for s in flow.sources] == ["person_inputs"]
    assert flow.sources[0].format == "JSON"
    assert [(t.name, t.type) for t in flow.transformations] == [
        ("validation", "validate_fields"),
        ("ok_with_date", "add_fields"),
    ]
    assert flow.transformations[0].params["input"] == "person_inputs"
    assert [(s.name, s.input) for s in flow.sinks] == [
        ("raw-ok", "ok_with_date"),
        ("raw-ko", "validation_ko"),
    ]
    assert flow.sinks[0].paths == ["/data/output/events/person"]
    assert flow.sinks[0].format == "DELTA"
    assert flow.sinks[0].save_mode == "overwrite"


def test_normalizes_format_and_save_mode(tmp_path: Path) -> None:
    flow = load_config(write_yaml(tmp_path, VALID_YAML)).dataflows[0]

    assert flow.sources[0].format == "JSON"
    assert flow.sinks[0].format == "DELTA"
    assert flow.sinks[0].save_mode == "overwrite"


def test_optional_fields_have_defaults(tmp_path: Path) -> None:
    content = VALID_YAML.replace(
        "    transformations:\n      - name: step\n        type: some_type\n"
        "        params:\n          input: src\n",
        "",
    ).replace("input: step", "input: src")
    flow = load_config(write_yaml(tmp_path, content)).dataflows[0]

    assert flow.transformations == []
    assert flow.sources[0].options == {}
    assert flow.sinks[0].options == {}


def test_missing_file_raises_config_error(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="not found"):
        load_config(tmp_path / "missing.yaml")


def test_malformed_yaml_raises_config_error(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="invalid YAML"):
        load_config(write_yaml(tmp_path, "dataflows: [unclosed"))


def test_non_mapping_root_raises_config_error(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="must be a mapping"):
        load_config(write_yaml(tmp_path, "- just\n- a list\n"))


def test_unsafe_yaml_tags_are_rejected(tmp_path: Path) -> None:
    """`safe_load` must refuse tags that could instantiate arbitrary Python objects."""
    with pytest.raises(ConfigError, match="invalid YAML"):
        load_config(write_yaml(tmp_path, "dataflows: !!python/object/apply:os.system ['echo hi']"))


@pytest.mark.parametrize(
    ("old", "new", "expected_message"),
    [
        pytest.param("dataflows:", "dataflow:", "dataflows", id="typo-in-root-key"),
        pytest.param("    sources:", "    sorces:", "sources", id="typo-in-dataflow-key"),
        pytest.param("        paths: [/data/out]\n", "", "paths", id="sink-without-paths"),
        pytest.param("paths: [/data/out]", "paths: []", "paths", id="sink-with-empty-paths"),
        pytest.param(
            "saveMode: OVERWRITE", "saveMode: REPLACE", "saveMode", id="unknown-save-mode"
        ),
        pytest.param("format: json", "format: ''", "format", id="empty-source-format"),
        pytest.param("name: step", "name: src", "duplicate", id="step-name-clashes-with-source"),
    ],
)
def test_invalid_metadata_raises_config_error(
    tmp_path: Path, old: str, new: str, expected_message: str
) -> None:
    assert old in VALID_YAML, "test setup: text to replace not found"
    content = VALID_YAML.replace(old, new, 1)

    with pytest.raises(ConfigError, match=expected_message):
        load_config(write_yaml(tmp_path, content))


def test_duplicate_dataflow_names_are_rejected(tmp_path: Path) -> None:
    flow = VALID_YAML.split("dataflows:\n", 1)[1]
    content = "dataflows:\n" + flow + flow

    with pytest.raises(ConfigError, match="duplicate dataflow name"):
        load_config(write_yaml(tmp_path, content))


def test_error_message_points_to_the_failing_field(tmp_path: Path) -> None:
    content = VALID_YAML.replace("saveMode: OVERWRITE", "saveMode: REPLACE")

    with pytest.raises(ConfigError) as exc_info:
        load_config(write_yaml(tmp_path, content))

    assert "dataflows.0.sinks.0.saveMode" in str(exc_info.value)
