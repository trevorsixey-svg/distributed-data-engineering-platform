# Benchmark protocol

Do not publish throughput or latency claims without measurements from a documented environment.

## Questions

- How does processing time change as event volume increases?
- How do Pandas/DuckDB and PySpark compare on identical data?
- What are the effects of input partitioning and Spark executor configuration?
- What happens to event completeness and output equivalence after a consumer restart?

## Procedure

1. Record CPU, RAM, OS, Python, Java, Spark and DuckDB versions.
2. Generate fixed-seed datasets at 50k, 250k, 1m and (where resources allow) 5m events.
3. Run one warm-up followed by at least five measured repetitions.
4. Record wall-clock duration, events/second, peak memory and output row counts.
5. Verify that aggregate totals match between implementations.
6. For Kafka, separately record producer throughput, consumer throughput and end-to-end event delay; document partition count and consumer group configuration.
7. Report median and interquartile range, not only the fastest run.

## Metrics

- Throughput = processed events / elapsed seconds.
- End-to-end latency = consumer processing time minus event timestamp only when clocks and event-time semantics are controlled.
- Data completeness = accepted unique events / expected source events.
- Rejection rate = rejected records / raw records.
- Output equivalence = comparison of aggregate counts and sums across engines.

The repository does not include fabricated benchmark measurements. Populate a benchmark results table only after executing the protocol on the target hardware.
