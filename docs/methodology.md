# Methodology and medallion processing

## Design

The project separates ingestion, conformance, curation and analytical serving. Bronze preserves the incoming record representation. Silver applies the event contract, type conversion, UTC normalisation, deduplication and derived event-time fields. Gold contains dimensional aggregates suitable for dashboard queries.

## Batch path

The local path generates a deterministic synthetic event frame, persists Bronze Parquet, validates and writes Silver, builds Gold aggregates, then queries Gold with DuckDB. A fixed seed supports repeatability.

## Streaming path

The optional Kafka producer serialises generated events as JSON messages keyed by event_id. The consumer reads a bounded number of messages and writes JSONL for subsequent ingestion. The Kafka example is an integration demonstration; it does not claim exactly-once processing or production-grade offset orchestration.

## Distributed path

The optional PySpark job reads Silver Parquet and computes category-level aggregates. Compare it with DuckDB on identical input and record hardware, executor configuration, partition count, warm-up, repetitions and output equivalence.

## Data quality

The pipeline reports raw, valid and rejected counts, rejection rate, duplicate identifiers after Silver deduplication, null cells and event-time coverage. A configurable rejection-rate gate can fail the run.

## Limitations

The default Python pipeline is local and single-process. Kafka, Spark, MinIO and Airflow require their optional services and have separate operational configuration. No real workload performance claims are made.
