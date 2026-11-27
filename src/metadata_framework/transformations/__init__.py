"""Transformation types available to the YAML `transformations[].type` key.

Each transformation module registers itself in `TRANSFORMATIONS` when imported, so new modules
must be imported here.
"""

from metadata_framework.transformations import (  # noqa: F401  (modules register themselves)
    add_fields,
    validate_fields,
)
from metadata_framework.transformations.registry import TRANSFORMATIONS, Transformation

__all__ = ["TRANSFORMATIONS", "Transformation"]
