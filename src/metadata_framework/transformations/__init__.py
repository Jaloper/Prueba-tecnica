"""Transformation types available to the YAML `transformations[].type` key.

Each transformation module registers itself in `TRANSFORMATIONS` when imported, so new modules
must be imported here.
"""

from metadata_framework.transformations import validate_fields  # noqa: F401  (registers itself)
from metadata_framework.transformations.registry import TRANSFORMATIONS, Transformation

__all__ = ["TRANSFORMATIONS", "Transformation"]
