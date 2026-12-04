# Contributing

## Development process

1. Open an issue describing the data-engineering problem or proposed improvement.
2. Create a focused branch and keep the change small enough to review.
3. Add or update tests for schema contracts, transformations, quality rules or warehouse behaviour.
4. Update architecture, data-contract or operations documentation when behaviour changes.
5. Submit a pull request with validation results and known limitations.

## Local validation

From the repository root:

```bash
python -m pip install -r requirements-dev.txt
python -m pip check
python -m pytest -q
ruff check .
```

Optional Kafka, Spark, Airflow and object-storage integrations should be tested only when their local services and dependencies are intentionally enabled.

## Data and security requirements

- Use synthetic or appropriately licensed public data only.
- Never commit customer data, payment information, credentials or confidential records.
- Keep local Compose credentials and service ports restricted to development.
- Preserve schema validation, rejected-record handling and run-scoped lineage.
- Do not silently change data contracts or quality semantics; document migrations and add tests.

Pull requests should state the data contract affected, tests run and operational impact.
