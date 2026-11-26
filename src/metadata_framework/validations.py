"""Registry of field validation rules (`validations: [notNull, notEmpty]` in the YAML).

A rule receives a field name and returns a `RuleCheck`: a Spark condition that is true when the
value breaks the rule, plus a generic message. Conditions must never evaluate to null, otherwise
a broken value would be treated as valid.
"""

from dataclasses import dataclass
from typing import Protocol

from pyspark.sql import Column
from pyspark.sql import functions as F

from metadata_framework.registry import Registry


@dataclass(frozen=True)
class RuleCheck:
    """Result of applying a rule to a field."""

    failed: Column
    message: str


class ValidationRule(Protocol):
    """Signature every registered validation rule must follow."""

    def __call__(self, field: str) -> RuleCheck: ...


VALIDATION_RULES: Registry[ValidationRule] = Registry("validation rule")


def build_check(rule_name: str, field: str) -> RuleCheck:
    """Apply the rule registered as `rule_name` to `field`; the message is always lowercase."""
    check = VALIDATION_RULES.get(rule_name)(field)
    return RuleCheck(failed=check.failed, message=check.message.lower())


@VALIDATION_RULES.register("notNull")
def not_null(field: str) -> RuleCheck:
    """Fails when the value is null."""
    return RuleCheck(failed=F.col(field).isNull(), message=f"{field} can't be null")


@VALIDATION_RULES.register("notEmpty")
def not_empty(field: str) -> RuleCheck:
    """Fails when the value is null, an empty string or only whitespace."""
    value = F.col(field)
    is_blank = F.trim(value.cast("string")) == ""
    return RuleCheck(failed=value.isNull() | is_blank, message=f"{field} can't be blank")
