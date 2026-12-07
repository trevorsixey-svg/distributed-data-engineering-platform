"""Optional Kafka event producer and consumer utilities."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from data_platform.generator import generate_events


def _kafka():
    """Import optional Kafka clients only when a Kafka operation is requested."""
    try:
        from kafka import KafkaConsumer, KafkaProducer
    except ImportError as exc:
        raise RuntimeError(
            "Install the optional dependency with: pip install -e '.[kafka]'"
        ) from exc
    return KafkaProducer, KafkaConsumer


def create_topic(topic: str) -> None:
    """Create a topic if it does not already exist, always closing the admin client."""
    if not topic.strip():
        raise ValueError("topic must be a non-empty string")

    try:
        from kafka.admin import KafkaAdminClient, NewTopic
    except ImportError as exc:
        raise RuntimeError("Install kafka-python to use Kafka integration") from exc

    admin = KafkaAdminClient(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    try:
        existing = admin.list_topics()
        if topic not in existing:
            admin.create_topics(
                [NewTopic(name=topic, num_partitions=3, replication_factor=1)]
            )
    finally:
        admin.close()


def produce(topic: str, n_events: int, seed: int) -> int:
    """Publish generated events and close the producer even if sending fails."""
    if not topic.strip():
        raise ValueError("topic must be a non-empty string")
    if n_events < 1:
        raise ValueError("n_events must be greater than zero")

    producer_type, _ = _kafka()
    producer = producer_type(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        value_serializer=lambda value: json.dumps(value, default=str).encode("utf-8"),
    )
    try:
        frame = generate_events(n_events, seed)
        for row in frame.to_dict(orient="records"):
            producer.send(topic, row, key=row["event_id"].encode())
        producer.flush()
        return len(frame)
    finally:
        producer.close()


def consume(topic: str, max_events: int, output: str | Path) -> int:
    """Consume up to max_events, close the client and write newline-delimited JSON."""
    if not topic.strip():
        raise ValueError("topic must be a non-empty string")
    if max_events < 1:
        raise ValueError("max_events must be greater than zero")

    _, consumer_type = _kafka()
    consumer = consumer_type(
        topic,
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=10000,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )
    rows = []
    try:
        for message in consumer:
            rows.append(message.value)
            if len(rows) >= max_events:
                break
    finally:
        consumer.close()

    import pandas as pd

    path = Path(output)
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_json(path, orient="records", lines=True, date_format="iso")
    return len(rows)


def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)

    topic = sub.add_parser("create-topic")
    topic.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "retail-events"))

    producer = sub.add_parser("produce")
    producer.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "retail-events"))
    producer.add_argument("--events", type=int, default=10000)
    producer.add_argument("--seed", type=int, default=42)

    consumer = sub.add_parser("consume")
    consumer.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "retail-events"))
    consumer.add_argument("--max-events", type=int, default=10000)
    consumer.add_argument("--output", default="data/kafka/consumed.jsonl")

    args = parser.parse_args()
    if args.command == "create-topic":
        create_topic(args.topic)
        print(f"Topic ready: {args.topic}")
    elif args.command == "produce":
        print(f"Published {produce(args.topic, args.events, args.seed)} events")
    else:
        count = consume(args.topic, args.max_events, args.output)
        print(f"Consumed {count} events to {args.output}")


if __name__ == "__main__":
    main()
