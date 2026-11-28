"""Optional Kafka event producer and consumer utilities."""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path
from data_platform.generator import generate_events

def _kafka():
    try:
        from kafka import KafkaConsumer, KafkaProducer
    except ImportError as exc:
        raise RuntimeError("Install the optional dependency with: pip install -e '.[kafka]'") from exc
    return KafkaProducer, KafkaConsumer

def create_topic(topic: str) -> None:
    try:
        from kafka.admin import KafkaAdminClient, NewTopic
    except ImportError as exc:
        raise RuntimeError("Install kafka-python to use Kafka integration") from exc
    admin=KafkaAdminClient(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9092"))
    try:
        existing=admin.list_topics()
        if topic not in existing:
            admin.create_topics([NewTopic(name=topic,num_partitions=3,replication_factor=1)])
    finally:
        admin.close()

def produce(topic: str, n_events: int, seed: int) -> int:
    Producer,_=_kafka()
    producer=Producer(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9092"),
                      value_serializer=lambda value:json.dumps(value,default=str).encode("utf-8"))
    frame=generate_events(n_events,seed)
    for row in frame.to_dict(orient="records"):
        producer.send(topic,row,key=row["event_id"].encode())
    producer.flush(); producer.close()
    return len(frame)

def consume(topic: str, max_events: int, output: str | Path) -> int:
    _,Consumer=_kafka()
    consumer=Consumer(topic,bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9092"),
                      auto_offset_reset="earliest",enable_auto_commit=False,
                      consumer_timeout_ms=10000,value_deserializer=lambda value:json.loads(value.decode("utf-8")))
    rows=[]
    try:
        for message in consumer:
            rows.append(message.value)
            if len(rows)>=max_events: break
    finally:
        consumer.close()
    path=Path(output); path.parent.mkdir(parents=True,exist_ok=True)
    import pandas as pd
    pd.DataFrame(rows).to_json(path,orient="records",lines=True,date_format="iso")
    return len(rows)

def main():
    parser=argparse.ArgumentParser()
    sub=parser.add_subparsers(dest="command",required=True)
    topic=sub.add_parser("create-topic"); topic.add_argument("--topic",default=os.getenv("KAFKA_TOPIC","retail-events"))
    prod=sub.add_parser("produce"); prod.add_argument("--topic",default=os.getenv("KAFKA_TOPIC","retail-events")); prod.add_argument("--events",type=int,default=10000); prod.add_argument("--seed",type=int,default=42)
    cons=sub.add_parser("consume"); cons.add_argument("--topic",default=os.getenv("KAFKA_TOPIC","retail-events")); cons.add_argument("--max-events",type=int,default=10000); cons.add_argument("--output",default="data/kafka/consumed.jsonl")
    args=parser.parse_args()
    if args.command=="create-topic": create_topic(args.topic); print(f"Topic ready: {args.topic}")
    elif args.command=="produce": print(f"Published {produce(args.topic,args.events,args.seed)} events")
    else: print(f"Consumed {consume(args.topic,args.max_events,args.output)} events to {args.output}")

if __name__=="__main__": main()
