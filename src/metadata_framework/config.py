"""Load and validate the pipeline metadata (YAML).

This module only checks the *structure* of the metadata. Type-specific settings, such as the
`params` of each transformation, are validated by the component that uses them, so adding a new
component never requires changes here.
"""

import logging
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

logger = logging.getLogger(__name__)

SAVE_MODES = frozenset({"overwrite", "append", "ignore", "error", "errorifexists"})


class ConfigError(Exception):
    """Raised when the metadata file cannot be read or is not valid."""


class _StrictModel(BaseModel):
    """Base model: unknown keys are rejected (catches typos) and instances are immutable."""

    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)


NonEmptyStr = Field(min_length=1)


class SourceConfig(_StrictModel):
    """A dataset to read; `name` is the alias later steps use to refer to it."""

    name: str = NonEmptyStr
    path: str = NonEmptyStr
    format: str = NonEmptyStr
    options: dict[str, Any] = Field(default_factory=dict)

    @field_validator("format")
    @classmethod
    def _normalize_format(cls, value: str) -> str:
        return value.upper()


class TransformationConfig(_StrictModel):
    """A step that reads named DataFrames and registers new ones."""

    name: str = NonEmptyStr
    type: str = NonEmptyStr
    params: dict[str, Any] = Field(default_factory=dict)


class SinkConfig(_StrictModel):
    """Where and how a named DataFrame is written."""

    input: str = NonEmptyStr
    name: str = NonEmptyStr
    paths: list[str] = Field(min_length=1)
    format: str = NonEmptyStr
    save_mode: str = Field(alias="saveMode", min_length=1)
    options: dict[str, Any] = Field(default_factory=dict)

    @field_validator("format")
    @classmethod
    def _normalize_format(cls, value: str) -> str:
        return value.upper()

    @field_validator("save_mode")
    @classmethod
    def _validate_save_mode(cls, value: str) -> str:
        mode = value.lower()
        if mode not in SAVE_MODES:
            raise ValueError(f"must be one of {sorted(SAVE_MODES)}, got '{value}'")
        return mode


class DataflowConfig(_StrictModel):
    """A full pipeline: sources -> transformations -> sinks."""

    name: str = NonEmptyStr
    sources: list[SourceConfig] = Field(min_length=1)
    transformations: list[TransformationConfig] = Field(default_factory=list)
    sinks: list[SinkConfig] = Field(min_length=1)

    @model_validator(mode="after")
    def _check_unique_step_names(self) -> "DataflowConfig":
        """Sources and transformations share one namespace, so their names must be unique."""
        names = [s.name for s in self.sources] + [t.name for t in self.transformations]
        _raise_on_duplicates(names, "source/transformation name")
        _raise_on_duplicates([s.name for s in self.sinks], "sink name")
        return self


class PipelineConfig(_StrictModel):
    """Root of the metadata file."""

    dataflows: list[DataflowConfig] = Field(min_length=1)

    @model_validator(mode="after")
    def _check_unique_dataflow_names(self) -> "PipelineConfig":
        _raise_on_duplicates([d.name for d in self.dataflows], "dataflow name")
        return self


def _raise_on_duplicates(names: list[str], label: str) -> None:
    duplicates = sorted({n for n in names if names.count(n) > 1})
    if duplicates:
        raise ValueError(f"duplicate {label}(s): {duplicates}")


def load_config(path: str | Path) -> PipelineConfig:
    """Read a YAML metadata file and return it as a validated `PipelineConfig`.

    Raises:
        ConfigError: if the file is missing, is not valid YAML or does not match the schema.
    """
    config_path = Path(path)
    try:
        raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ConfigError(f"metadata file not found: {config_path}") from exc
    except yaml.YAMLError as exc:
        raise ConfigError(f"invalid YAML in {config_path}: {exc}") from exc

    if not isinstance(raw, dict):
        raise ConfigError(f"metadata root in {config_path} must be a mapping")

    try:
        config = PipelineConfig.model_validate(raw)
    except ValidationError as exc:
        raise ConfigError(f"invalid metadata in {config_path}:\n{_format_errors(exc)}") from exc

    logger.info("Loaded %d dataflow(s) from %s", len(config.dataflows), config_path)
    return config


def _format_errors(exc: ValidationError) -> str:
    """Turn pydantic errors into one readable line per problem, e.g. `dataflows.0.sinks: ...`."""
    lines = []
    for error in exc.errors():
        location = ".".join(str(part) for part in error["loc"])
        lines.append(f"  - {location}: {error['msg']}")
    return "\n".join(lines)
