"""`validate_fields`: apply the YAML rules to each field and split records into OK and KO.

Outputs: `<step_name>_ok` (records that pass every rule, original columns) and `<step_name>_ko`
(records that fail at least one rule, plus an error column with every failed message joined).
"""

from collections.abc import Mapping

from pydantic import BaseModel, ConfigDict, Field
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from metadata_framework.config import ConfigError, TransformationConfig
from metadata_framework.transformations.common import get_input, parse_params
from metadata_framework.transformations.registry import TRANSFORMATIONS
from metadata_framework.validations import VALIDATION_RULES, build_check

ERROR_SEPARATOR = "; "
_ERRORS_COLUMN = "__validation_errors"  # temporary array column, dropped from both outputs


class FieldValidation(BaseModel):
    """Rules to apply to one field."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    field: str = Field(min_length=1)
    validations: list[str] = Field(min_length=1)


class ValidateFieldsParams(BaseModel):
    """`params` of a `validate_fields` step."""

    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)

    input: str = Field(min_length=1)
    validations: list[FieldValidation] = Field(min_length=1)
    error_column: str = Field(default="error code", alias="errorColumn", min_length=1)


@TRANSFORMATIONS.register("validate_fields")
def validate_fields(
    step: TransformationConfig, frames: Mapping[str, DataFrame]
) -> dict[str, DataFrame]:
    """Validate the input fields and return `<step>_ok` and `<step>_ko`."""
    params = parse_params(ValidateFieldsParams, step)
    pairs = [(rule, item.field) for item in params.validations for rule in item.validations]

    # Fail fast on unknown rules, before touching any data.
    for rule, _ in pairs:
        VALIDATION_RULES.get(rule)

    df = get_input(frames, params.input, step.name)
    _ensure_fields_exist(df, [item.field for item in params.validations], step.name)

    # One message per failed rule (null when it passes), in YAML order; nulls are then removed.
    checks = [build_check(rule, field) for rule, field in pairs]
    messages = [F.when(check.failed, F.lit(check.message)) for check in checks]
    errors = F.array_compact(F.array(*messages))

    # Both outputs come from the same computation: cache it so the input is read only once.
    validated = df.withColumn(_ERRORS_COLUMN, errors).cache()
    has_errors = F.size(F.col(_ERRORS_COLUMN)) > 0

    ok = validated.filter(~has_errors).drop(_ERRORS_COLUMN)
    ko = validated.filter(has_errors).withColumn(
        params.error_column, F.concat_ws(ERROR_SEPARATOR, F.col(_ERRORS_COLUMN))
    )
    return {f"{step.name}_ok": ok, f"{step.name}_ko": ko.drop(_ERRORS_COLUMN)}


def _ensure_fields_exist(df: DataFrame, fields: list[str], step_name: str) -> None:
    missing = sorted(set(fields) - set(df.columns))
    if missing:
        raise ConfigError(
            f"transformation '{step_name}' validates unknown field(s) {missing}. "
            f"Available: {', '.join(df.columns)}"
        )
