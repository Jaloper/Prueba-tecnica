"""`add_fields`: add columns computed by registered field functions.

Output: one DataFrame named after the step, with the input columns plus the new ones.
"""

from collections.abc import Mapping

from pydantic import BaseModel, ConfigDict, Field
from pyspark.sql import DataFrame

from metadata_framework.config import ConfigError, TransformationConfig
from metadata_framework.field_functions import FIELD_FUNCTIONS
from metadata_framework.transformations.common import get_input, parse_params
from metadata_framework.transformations.registry import TRANSFORMATIONS


class NewField(BaseModel):
    """One column to add: its name and the function that computes it."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str = Field(min_length=1)
    function: str = Field(min_length=1)


class AddFieldsParams(BaseModel):
    """`params` of an `add_fields` step."""

    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)

    input: str = Field(min_length=1)
    add_fields: list[NewField] = Field(alias="addFields", min_length=1)


@TRANSFORMATIONS.register("add_fields")
def add_fields(step: TransformationConfig, frames: Mapping[str, DataFrame]) -> dict[str, DataFrame]:
    """Add the configured columns to the input and return it as `<step>`."""
    params = parse_params(AddFieldsParams, step)
    names = [field.name for field in params.add_fields]
    _ensure_unique(names, step.name)

    # Fail fast on unknown functions, before touching any data.
    functions = {field.name: FIELD_FUNCTIONS.get(field.function) for field in params.add_fields}

    df = get_input(frames, params.input, step.name)
    _ensure_new_columns(df, names, step.name)

    return {step.name: df.withColumns({name: function() for name, function in functions.items()})}


def _ensure_unique(names: list[str], step_name: str) -> None:
    lowered = [name.lower() for name in names]
    duplicates = sorted({n for n in names if lowered.count(n.lower()) > 1})
    if duplicates:
        raise ConfigError(f"transformation '{step_name}' adds duplicate field(s) {duplicates}")


def _ensure_new_columns(df: DataFrame, names: list[str], step_name: str) -> None:
    """Refuse to overwrite input columns silently (Spark column names are case-insensitive)."""
    existing = {column.lower() for column in df.columns}
    clashes = sorted(name for name in names if name.lower() in existing)
    if clashes:
        raise ConfigError(
            f"transformation '{step_name}' adds field(s) {clashes} that already exist in "
            f"input. Existing columns: {', '.join(df.columns)}"
        )
