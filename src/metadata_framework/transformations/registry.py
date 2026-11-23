"""Registry of transformation types (`transformations[].type` in the YAML).

A transformation is a function with the `Transformation` signature: it receives its own step
configuration and the DataFrames produced so far (by name), and returns the new DataFrames it
produces, also by name. It must not modify `frames`; the engine registers the returned outputs.
"""

from collections.abc import Mapping
from typing import Protocol

from pyspark.sql import DataFrame

from metadata_framework.config import TransformationConfig
from metadata_framework.registry import Registry


class Transformation(Protocol):
    """Signature every registered transformation must follow."""

    def __call__(
        self, step: TransformationConfig, frames: Mapping[str, DataFrame]
    ) -> dict[str, DataFrame]: ...


TRANSFORMATIONS: Registry[Transformation] = Registry("transformation")
