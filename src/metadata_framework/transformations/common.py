"""Helpers shared by transformations: parsing their params and fetching their input."""

from collections.abc import Mapping
from typing import TypeVar

from pydantic import BaseModel, ValidationError
from pyspark.sql import DataFrame

from metadata_framework.config import ConfigError, TransformationConfig

ParamsT = TypeVar("ParamsT", bound=BaseModel)


def parse_params(model: type[ParamsT], step: TransformationConfig) -> ParamsT:
    """Validate a step's `params` against the transformation's own pydantic model."""
    try:
        return model.model_validate(step.params)
    except ValidationError as exc:
        problems = "; ".join(
            f"{'.'.join(str(p) for p in error['loc'])}: {error['msg']}" for error in exc.errors()
        )
        raise ConfigError(f"invalid params in transformation '{step.name}': {problems}") from exc


def get_input(frames: Mapping[str, DataFrame], name: str, step_name: str) -> DataFrame:
    """Return the DataFrame named `name`, or fail listing the available ones."""
    try:
        return frames[name]
    except KeyError:
        available = ", ".join(sorted(frames)) or "none"
        raise ConfigError(
            f"transformation '{step_name}' reads unknown input '{name}'. Available: {available}"
        ) from None
