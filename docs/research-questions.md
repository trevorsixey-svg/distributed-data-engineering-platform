# Research questions and experimental objectives

## Primary research question

How do batch and event-streaming data architectures compare in throughput, end-to-end latency, data quality, fault recovery and resource consumption when processing equivalent synthetic event workloads?

## Objectives

1. Implement a validated event contract and reproducible synthetic workload.
2. Build Bronze, Silver and Gold processing layers.
3. Compare DuckDB/Pandas batch aggregation with optional PySpark aggregation.
4. Demonstrate Kafka ingestion and bounded consumer processing.
5. Define repeatable throughput, latency and data-completeness measurements.
6. Document operational trade-offs and limitations.

## Hypotheses to investigate

- Increasing input volume will affect batch runtimes differently across processing engines.
- Partitioning and parallelism will influence Spark throughput, with overhead at small data volumes.
- Streaming introduces lower ingestion delay but additional operational complexity.
- Explicit contracts and rejection handling improve observability of malformed event data.

These are hypotheses, not reported findings. Experimental results should be generated using the benchmark protocol.
