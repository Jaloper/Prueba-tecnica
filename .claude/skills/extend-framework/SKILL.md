---
name: extend-framework
description: Add a new component to the metadata-driven framework (validation rule, transformation type, reader or writer format). Use whenever the YAML needs a rule, transformation or format the engine does not support yet.
---

# Extend the framework

The engine must never change to support a new component. Each component lives in a registry
(a plain dict) keyed by the name used in the YAML.

| Component | YAML key | Registry |
|---|---|---|
| Validation rule | `validations: [notNull]` | `src/metadata_framework/validations.py` |
| Transformation | `type: add_fields` | `src/metadata_framework/transformations/` |
| Field function | `addFields[].function: current_timestamp` | `src/metadata_framework/field_functions.py` |
| Reader | `sources[].format` | `src/metadata_framework/readers.py` |
| Writer | `sinks[].format` | `src/metadata_framework/writers.py` |

## Steps
1. Confirm the component does not already exist in its registry.
2. Implement it with native Spark functions (no UDFs, no `collect()`), following the signature of the
   existing entries in the same registry.
   - Validation rule: return the Spark condition that marks a **failure** and an English, **all-lowercase**
     message template using the field name (e.g. `"{field} can't be null"`).
   - Transformation: read its input from the DataFrame dict and register every output under a name
     derived from the step name.
3. Register it under the exact name used in the YAML (keep the YAML's casing, e.g. `notEmpty`).
4. Add a unit test in `tests/` covering a passing and a failing case.
5. Add a usage example to the README section that lists supported components.
6. Run the `verify-pipeline` skill.

If supporting the component seems to require editing `engine.py`, stop and explain why to the user
before changing it: it usually means the registry interface needs a design decision.
