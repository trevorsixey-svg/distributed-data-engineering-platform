# Operations and recovery

## Local batch run

```bash
python -m data_platform.pipeline --events 50000 --seed 42
streamlit run dashboard.py
```

## Kafka services

```bash
docker compose up -d kafka minio
python -m data_platform.kafka_io create-topic --topic retail-events
python -m data_platform.kafka_io produce --events 10000
python -m data_platform.kafka_io consume --max-events 10000
```

Kafka consumer output is written as JSONL. Review its count and contents before replaying it into a batch transformation.

## Spark

Install Java and the optional PySpark dependency. Run `spark-submit spark/jobs/aggregate_events.py --input data/silver/events --output data/gold/spark_aggregates`.

## Recovery principles

- Preserve Bronze data before reprocessing.
- Treat Silver and Gold as derived, reproducible outputs.
- Re-run transformations from the immutable raw input after fixing a contract or transformation defect.
- Inspect rejected records and rejection reasons before changing validation.
- Do not silently discard failed messages; production systems need dead-letter topics, offset management, idempotency and alerting.

## Shutdown

`docker compose down` stops services. `docker compose down -v` also deletes the local Kafka and MinIO volumes.
