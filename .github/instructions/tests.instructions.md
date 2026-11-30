---
description: "Pytest conventions for this PySpark project"
applyTo: "tests/**"
---
# Test conventions

- Use pytest; shared fixtures live in `tests/conftest.py` (`spark_session`, `s3_test_data`). Reuse them, do not create new SparkSessions in tests.
- Tests that need Spark or S3 (localstack) run inside the Docker cluster; run them in the `spark-client` container, e.g. `docker exec spark-client python -m pytest -v`.
- Prefer small in-memory DataFrames with explicit schemas over generated large datasets (example: `generate_test_pii_data` creates 10k rows).
- Name files `test_<module>.py` and mirror the `src/` layout.
- Register new markers in `pytest.ini`.
- Do not hit real AWS, Snowflake or Postgres; use localstack or mocks.
