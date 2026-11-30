# retail-analytics – Agent Instructions

Single source of truth for AI coding agents in this repo. Keep it short; put file-scoped rules in `.github/instructions/`.

## Project
- PySpark 3.5 project run on a Docker Compose Spark cluster (`spark-master`, `spark-client`) with Postgres and S3 support.
- Sample ETLs live in `src/etl/` (aws, iceberg, snowflake); other code in `src/identity_resolution`, `src/parallel_upload`, `src/utilities`, `src/config/constants.py`.
- Status: legacy migration in progress, some modules are known to fail. See `task_list.md`.

## Workflow
- Run everything through `make` targets (`make help` lists them) and the Docker containers, not a local Spark install.
- Common: `make up`, `make down`, `make build-package`, `make spark-submit-master MODULE_NAME=<path>`.

## Conventions
- Never hardcode credentials or secrets; `.env` is local only and must not be committed.
- Python 3.10 and `uv` manage dependencies (`pyproject.toml`, `uv.lock`); do not use pip, pipenv or poetry. Add packages with `uv add` (`--group dev` for dev tools).
- Keep constants in `src/config/constants.py`.
- Make the smallest change that solves the task; do not refactor unrelated code.

## Known issues (do not copy these patterns; fix only when asked)
- `pytest.ini` points `spark_home` at a stale Spark 2.4.4 path.
- Makefile `.PHONY` names do not match some targets, and `spark-run-client-example` uses a path that differs from `MODULE_NAME`.
- README and Makefile mix `docker-compose` and `docker compose`.
