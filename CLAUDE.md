# CLAUDE.md

## Project
Metadata-driven framework in Python + PySpark (SDG Group technical assessment, see the PDF in the repo root).
A YAML file (`config/metadata_configuration.yaml`) defines dataflows made of **sources → transformations → sinks**.
The engine reads the JSON input, validates fields, adds columns and writes valid records (STANDARD_OK) and
rejected records with an `error code` column (STANDARD_KO) as Delta tables. Nothing may be hard-coded: changing
the YAML must change the behaviour without touching the code.

## Architecture
- The engine keeps a dict `name -> DataFrame`. Each source registers its `name`; each transformation reads
  `params.input` and registers its outputs.
- Components are looked up in registries (`Registry`, a thin dict wrapper filled with a decorator) by the
  type used in the YAML:
  validation rules (`notNull`, `notEmpty`…), transformations (`validate_fields`, `add_fields`…), readers and
  writers by `format`.
- `validate_fields` produces two implicit outputs: `<step_name>_ok` and `<step_name>_ko`.
- Transformations may `cache()` intermediate DataFrames but never unpersist them (outputs are lazy and the
  sinks still need them). The engine calls `spark.catalog.clearCache()` in a `finally` block after all sinks
  of each dataflow are written (dataflows run sequentially).
- `error code` is a single string: the messages of every failed rule joined with `"; "`
  (e.g. `office can't be blank; age can't be null`).
- Error messages are **always lowercase**, built from a generic template in the rule definition plus the
  field name, e.g. `office can't be blank`, `age can't be null`.
- Delta does not allow spaces in column names (`error code`), so Delta tables are written with column
  mapping enabled (`delta.columnMapping.mode = name`).
- The YAML uses absolute `/data/...` paths; `./data` is mounted at `/data` in the container.

Layout: `src/metadata_framework/` (code), `tests/`, `config/`, `data/input/` (sample data), `data/output/`
(generated, git-ignored), `docs/`.

## Commands
Everything runs in Docker (Spark needs Java; nothing is installed on the host).
- Build image: `docker compose build`
- Run pipeline: `docker compose run --rm app python -m metadata_framework.main`
- Tests: `docker compose run --rm app pytest`
- Lint/format: `docker compose run --rm app sh -c "ruff check . && ruff format --check ."`

A PostToolUse hook runs `ruff format` + `ruff check --fix` in the container after every `.py` edit.

## Code conventions
- English everywhere: code, identifiers, comments, docstrings, log messages and commit messages.
- Type hints on all functions; short docstrings on public functions.
- `logging`, never `print`.
- Use native Spark functions (`pyspark.sql.functions`). No Python UDFs, no `collect()`/`toPandas()` in the
  pipeline.
- Small, single-purpose modules. New components go into their registry (see the `extend-framework` skill).

## Working method (always)
The code is built step by step. Talk to the user in Spanish.
- **Before implementing a step**, briefly explain: the problem it solves, the files to create/modify and why,
  and the technical decisions and why. Then **stop and wait for the user to approve the plan** before
  writing any code.
- **After finishing a step**, summarize the execution flow and the important functions, how it was verified,
  and how the user can test it.
- Never start the next step until the user says so, and never touch anything outside the current step.

## Rules (always)
- Never hard-code field names, paths or dataflow-specific values in `src/`: they come from the YAML. The only
  messages in code are the generic, lowercase rule templates in the validation registry.
- Every new component gets a unit test. Run the tests (`verify-pipeline` skill) before saying a task is done.
- Do not modify `data/input/` (sample data from the assessment).
- Never read or print `.env`; no credentials in the YAML or the code.
- Git: commit **only when the user asks**, using the `conventional-commit` skill (English, imperative,
  `type(scope): description`), after showing the user what will be committed. **Never push**: the user pushes
  after review.
