"""Tests for the command-line entry point. Spark is replaced by fakes: these tests are fast."""

import logging
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from metadata_framework import main as cli
from metadata_framework.config import ConfigError
from metadata_framework.registry import RegistryError

PROJECT_YAML = str(Path(__file__).resolve().parents[1] / "config" / "metadata_configuration.yaml")


class FakeSpark:
    def __init__(self) -> None:
        self.stopped = False

    def stop(self) -> None:
        self.stopped = True


@pytest.fixture(autouse=True)
def restore_root_logger() -> Iterator[None]:
    """`main` reconfigures logging; put it back after each test."""
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    yield
    root.handlers[:] = handlers
    root.setLevel(level)


@pytest.fixture
def fake_spark(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Replace Spark and the pipeline; record how they were called."""
    calls: dict[str, Any] = {"spark": FakeSpark(), "error": None}

    def build(app_name: str, master: str) -> FakeSpark:
        calls["master"] = master
        return calls["spark"]

    def run(spark: FakeSpark, config: Any) -> dict:
        calls["config"] = config
        if calls["error"]:
            raise calls["error"]
        return {}

    monkeypatch.setattr(cli, "build_spark_session", build)
    monkeypatch.setattr(cli, "run_pipeline", run)
    monkeypatch.delenv("SPARK_MASTER", raising=False)
    return calls


def test_success(fake_spark: dict[str, Any]) -> None:
    assert cli.main(["--config", PROJECT_YAML]) == cli.EXIT_OK
    assert fake_spark["config"].dataflows[0].name == "dataflow1"
    assert fake_spark["spark"].stopped


def test_spark_master_defaults_to_local(fake_spark: dict[str, Any]) -> None:
    cli.main(["--config", PROJECT_YAML])
    assert fake_spark["master"] == "local[*]"


def test_spark_master_comes_from_environment(
    fake_spark: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SPARK_MASTER", "spark://cluster:7077")
    cli.main(["--config", PROJECT_YAML])
    assert fake_spark["master"] == "spark://cluster:7077"


def test_config_path_comes_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CONFIG_PATH", "/from/env.yaml")
    assert cli.parse_args([]).config == "/from/env.yaml"
    assert cli.parse_args(["--config", "/from/cli.yaml"]).config == "/from/cli.yaml"


def test_missing_config_path_is_a_config_error(
    fake_spark: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("CONFIG_PATH", raising=False)
    assert cli.main([]) == cli.EXIT_CONFIG_ERROR
    assert "master" not in fake_spark  # Spark never started


@pytest.mark.parametrize(
    "yaml_text",
    [
        pytest.param("dataflows: [", id="invalid-yaml"),
        pytest.param(
            Path(PROJECT_YAML).read_text(encoding="utf-8").replace("format: DELTA", "format: XML"),
            id="unknown-writer",
        ),
    ],
)
def test_invalid_metadata_fails_before_starting_spark(
    fake_spark: dict[str, Any], tmp_path: Path, yaml_text: str
) -> None:
    config = tmp_path / "config.yaml"
    config.write_text(yaml_text, encoding="utf-8")

    assert cli.main(["--config", str(config)]) == cli.EXIT_CONFIG_ERROR
    assert "master" not in fake_spark


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (ConfigError("invalid params"), cli.EXIT_CONFIG_ERROR),
        (RegistryError("unknown validation rule"), cli.EXIT_CONFIG_ERROR),
        (RuntimeError("disk full"), cli.EXIT_RUNTIME_ERROR),
    ],
)
def test_pipeline_errors_map_to_exit_codes_and_stop_spark(
    fake_spark: dict[str, Any], error: Exception, code: int
) -> None:
    fake_spark["error"] = error

    assert cli.main(["--config", PROJECT_YAML]) == code
    assert fake_spark["spark"].stopped
