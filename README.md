# Metadata-driven ingestion framework (PySpark + Delta Lake)

A small framework that runs data pipelines described in a YAML file: **sources → transformations →
sinks**. It reads JSON, validates fields, adds columns, and writes valid records (STANDARD_OK) and
rejected records with an `error code` column (STANDARD_KO) as Delta tables.
Nothing is hard-coded: changing the YAML changes the behaviour without touching the code.

## Quick start

Everything runs in Docker (Spark needs Java; nothing is installed on the host).

```bash
docker compose build                                         # build the image
docker compose run --rm app python -m metadata_framework.main  # run the pipeline
docker compose run --rm app pytest                           # all tests (-m e2e: end-to-end only)
docker compose run --rm app sh -c "ruff check . && ruff format --check ."   # lint
```

With the sample data (`data/input/`) the run writes, under `data/output/`:

| Table | Path | Rows |
|---|---|---|
| STANDARD_OK | `events/person` | `Fran, 31, RIO` + `dt` timestamp |
| STANDARD_KO | `discards/person` | `Xabier, 39, ""` → `office can't be blank`<br>`Miguel, null, RIO` → `age can't be null` |

## How it works

### Data flow of the sample YAML

`validate_fields` always produces two outputs, `<step>_ok` and `<step>_ko`. Every step and sink
refers to a DataFrame by name.

```mermaid
flowchart LR
    src[("JSON<br>/data/input/events/person/*")] -->|person_inputs| v["validation<br>validate_fields<br>office: notEmpty · age: notNull"]
    v -->|validation_ok| a["ok_with_date<br>add_fields<br>dt = current_timestamp"]
    v -->|validation_ko| ko[("Delta raw-ko<br>/data/output/discards/person")]
    a -->|ok_with_date| ok[("Delta raw-ok<br>/data/output/events/person")]
```

### Execution flow

```mermaid
flowchart TD
    A["Load YAML<br>(schema validated with pydantic)"] --> B["Check every format and type<br>exists in its registry"]
    B -- error --> X2["exit 2<br>(Spark never starts)"]
    B --> C["Start Spark<br>(SPARK_MASTER)"]
    C --> D["For each dataflow, in order"]
    D --> E["Read sources"] --> F["Apply transformations<br>(params validated here)"]
    F --> G["Check every sink input exists"] --> H["Write sinks<br>(rows counted during the write)"]
    H --> I["clearCache() in finally"]
    I --> J["exit 0 · 1 runtime error · 2 invalid metadata"]
```

## Metadata reference

```yaml
dataflows:
  - name: dataflow1
    sources:                       # name, path (wildcards allowed), format, options?
      - {name: person_inputs, path: "/data/input/events/person/*", format: JSON}
    transformations:               # name, type, params (checked by each transformation)
      - name: validation
        type: validate_fields      # params: input, validations, errorColumn? ("error code")
        params: {input: person_inputs, validations: [{field: office, validations: [notEmpty]}]}
      - name: ok_with_date
        type: add_fields           # params: input, addFields [{name, function}]
        params: {input: validation_ok, addFields: [{name: dt, function: current_timestamp}]}
    sinks:                         # input, name, paths (1..n), format, saveMode, options?
      - {input: ok_with_date, name: raw-ok, paths: ["/data/output/events/person"], format: DELTA, saveMode: OVERWRITE}
```

`options` are passed to Spark as they are (case-insensitive), e.g. `multiLine: false` for JSON Lines
or `overwriteSchema: true` for Delta. Unknown keys elsewhere in the YAML are rejected.

### Available components

| Kind | YAML key | Registered names |
|---|---|---|
| Validation rule | `validations[].validations` | `notNull`, `notEmpty` (also fails on null) |
| Transformation | `transformations[].type` | `validate_fields`, `add_fields` |
| Field function | `addFields[].function` | `current_timestamp` |
| Reader | `sources[].format` | `JSON` (`multiLine` on by default) |
| Writer | `sinks[].format` | `DELTA` |

## Adding a component

Each component kind has a **registry**: a dict filled by a decorator, keyed by the name used in the
YAML. The engine only looks names up, so it never changes. Example: a new rule `notNegative`.

```python
# src/metadata_framework/validations.py
@VALIDATION_RULES.register("notNegative")
def not_negative(field: str) -> RuleCheck:
    return RuleCheck(failed=F.col(field) < 0, message=f"{field} can't be negative")
```

```yaml
- field: age
  validations: [notNull, notNegative]   # age -5 -> KO with "age can't be negative"
```

Then add a unit test in `tests/` and a row to the table above.

| Kind | File | Signature |
|---|---|---|
| Validation rule | `validations.py` | `(field) -> RuleCheck(failed: Column, message: str)` (lowercase) |
| Transformation | `transformations/<name>.py` (import it in `__init__.py`) | `(step, frames) -> {output_name: DataFrame}` |
| Field function | `field_functions.py` | `() -> Column` |
| Reader | `readers.py` | `(spark, source) -> DataFrame` |
| Writer | `writers.py` | `(df, sink) -> None`: must write the given `df` to every path (rows are counted on it) |

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `CONFIG_PATH` | `/app/config/metadata_configuration.yaml` (compose) | Metadata YAML; `--config` overrides it |
| `LOG_LEVEL` | `INFO` | Logging level |
| `SPARK_MASTER` | `local[*]` | Spark master, e.g. `spark://host:7077` for a cluster: same code |

Exit codes: `0` success, `1` runtime error, `2` invalid metadata.

## Design decisions

- **Registries + decorators**: new behaviour means a new registered function, never an engine change.
- **Native Spark functions only** (no Python UDFs, no `collect()`): Catalyst can optimise the whole
  plan and nothing leaves the JVM.
- **Fail fast**: the YAML schema and every component name are checked before Spark starts;
  `params` are checked when each step runs, before any sink of that dataflow is written (earlier
  dataflows are already written).
- **One pass over the data**: `validate_fields` caches its result, so OK and KO share one read;
  with several sink paths the data is cached so every copy is identical (same `dt`). The engine
  clears the cache after each dataflow.
- **Row counts with `observe`**: counted inside the write job, no extra pass.
- **`error code`**: every failed rule, in YAML order, joined with `"; "`, always lowercase.
- **Delta column mapping** (`name` mode) allows the space in `error code`. Trade-off: those tables
  need Delta readers that support column mapping (reader v2 / writer v5).

## Security

- Container runs as a non-root user; dependencies are pinned.
- YAML is read with `yaml.safe_load` and validated with strict pydantic models (unknown keys fail).
- The YAML can only reference registered components: it never executes arbitrary code.
- No credentials in code or YAML; `.env` is git-ignored and only `.env.example` is committed.

## Testing

Run with `pytest`; each Spark test gets its own isolated session (`newSession()`):

- **Unit**: every rule, function, transformation, reader and writer, including error cases.
- **Engine**: full dataflow, row counts, several paths, cache cleared on failure.
- **CLI**: environment variables and exit codes, with Spark replaced by fakes (fast).
- **End-to-end** (`-m e2e`): runs the command on the assessment YAML and data and checks both
  Delta tables; a second test shows that editing the YAML changes the result.

## Traceability

- Every framework log line carries a **run id**, also used in the Spark application name.
- Logs show each step, the rows written per sink and per-dataflow duration.
- Each KO record keeps the reason it was rejected (`error code`).
- Delta keeps a transaction log per table: ``DESCRIBE HISTORY delta.`<path>` `` lists every write
  with its row count, and earlier versions can be read back (time travel).

## Working with AI

The project was built with **Claude Code**, step by step: for each step the AI proposed a plan
(problem, files, decisions), waited for approval, implemented it with tests, and summarised how to
verify it. Commits were made only on request; the author reviewed and pushed.

- **`CLAUDE.md`**: architecture, conventions (English, lowercase messages, no UDFs, no hard-coding)
  and the working method above.
- **Skills** (`.claude/skills/`): `extend-framework` (how to add a component), `verify-pipeline`
  (lint, tests, run and check outputs) and `conventional-commit` (commit messages).
- **Hook**: after every Python edit, `ruff format` and `ruff check --fix` run inside Docker; lint
  errors are sent back to the AI.
- **Permissions** (`.claude/settings.json`): Docker and git commands allowed; `git push`, reading
  `.env` and recursive deletes denied.
- **Prompts**: the full conversation with the AI is in
  [`docs/ai_conversation.md`](docs/ai_conversation.md).

## Project layout

```text
config/metadata_configuration.yaml   pipeline metadata
data/input/                          sample data (assessment)
src/metadata_framework/
  main.py            CLI: env vars, run id, exit codes
  engine.py          component check, dataflow execution
  config.py          YAML loading and schema (pydantic)
  registry.py        generic Registry
  validations.py     validation rules
  field_functions.py functions for add_fields
  transformations/   validate_fields, add_fields
  readers.py         JSON reader
  writers.py         Delta writer
  spark_session.py   Spark + Delta session
  logging_config.py  logging with run id
tests/                unit, engine, CLI and end-to-end tests
```
