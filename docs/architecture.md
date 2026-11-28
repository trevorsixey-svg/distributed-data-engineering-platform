# System architecture

## Logical layers

1. **Producers:** deterministic synthetic event generator or Kafka producer.
2. **Transport:** JSONL batch input or Kafka topic with three partitions.
3. **Bronze:** immutable raw event snapshot stored as Parquet.
4. **Silver:** validated event contract, UTC timestamps, typed numeric fields, event-ID deduplication and retained rejection records.
5. **Gold:** hourly, category and channel aggregates.
6. **Serving:** DuckDB queries over Parquet, exposed through Streamlit.

## Optional distributed services

Kafka uses KRaft mode and a single broker for local development. MinIO provides an S3-compatible object store endpoint. The Spark service demonstrates a Spark master; a worker can be added for multi-process cluster experiments. These single-node Compose services are development infrastructure, not a highly available production cluster.

## Data flow

```text
Generator / source -> Kafka or JSONL -> Bronze Parquet
                                      -> contract validation
                                      -> Silver + rejected records
                                      -> Gold aggregates
                                      -> DuckDB / Spark
                                      -> dashboard and reports
```

## Reliability boundaries

Raw Bronze records are retained before conformance transformations. Invalid records are written to a separate rejected area with reason codes. Silver deduplication uses event_id and keeps the last event in event-time order. Pipeline summary metrics make raw, valid, rejected and output counts inspectable.
