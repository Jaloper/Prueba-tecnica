---
name: verify-pipeline
description: Verify the framework end to end in Docker - lint, unit tests, run the pipeline and check the STANDARD_OK / STANDARD_KO outputs against the expected result. Use before declaring a task done and to rehearse the live demo.
---

# Verify the pipeline

Run each step from the project root and stop at the first failure, reporting the output.

1. **Image**: if `Dockerfile` or `requirements*.txt` changed, run `docker compose build`.
2. **Lint**: `docker compose run --rm app sh -c "ruff check . && ruff format --check ."`
3. **Tests**: `docker compose run --rm app pytest`
4. **Pipeline**: `docker compose run --rm app python -m metadata_framework.main`
   (set `CONFIG_PATH` to try another YAML).
5. **Outputs**: read every sink path declared in the YAML as Delta inside the container and show it.
   With the sample data and the default YAML the result must be:
   - OK (`/data/output/events/person`): only `Fran`, age 31, office `RIO`, plus a `dt` timestamp.
   - KO (`/data/output/discards/person`): `Xabier` with `error code` = `office can't be blank` and
     `Miguel` with `error code` = `age can't be null` (always lowercase); no `dt` column.
6. **Report**: counts per sink, test summary and any difference from the expected result.

For the demo, also show that editing the YAML (e.g. removing the `notEmpty` rule) changes the output
without touching the code, then restore the YAML.
