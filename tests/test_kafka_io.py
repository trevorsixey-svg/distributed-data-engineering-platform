import json
import sys
import types

import pandas as pd
import pytest

from data_platform import kafka_io
from data_platform.kafka_io import _kafka, create_topic


def test_kafka_client_reports_optional_dependency_install_command(monkeypatch):
    monkeypatch.setitem(sys.modules, "kafka", None)

    with pytest.raises(RuntimeError, match=r"pip install -e '\.\[kafka\]'"):
        _kafka()


def test_kafka_topic_admin_reports_missing_optional_dependency(monkeypatch):
    monkeypatch.setitem(sys.modules, "kafka", None)

    with pytest.raises(RuntimeError, match="Install kafka-python"):
        create_topic("synthetic-events")


def test_produce_serializes_events_and_closes_producer(monkeypatch):
    sent = []
    created = []

    class FakeProducer:
        def __init__(self, **kwargs):
            self.serializer = kwargs["value_serializer"]
            self.flushed = False
            self.closed = False
            created.append(self)

        def send(self, topic, value, key):
            sent.append((topic, self.serializer(value), key))

        def flush(self):
            self.flushed = True

        def close(self):
            self.closed = True

    monkeypatch.setattr(kafka_io, "_kafka", lambda: (FakeProducer, None))
    monkeypatch.setattr(
        kafka_io,
        "generate_events",
        lambda n, seed: pd.DataFrame(
            [{"event_id": "evt-1", "value": 3}, {"event_id": "evt-2", "value": 5}]
        ),
    )

    assert kafka_io.produce("synthetic-events", 2, 7) == 2
    assert [item[0] for item in sent] == ["synthetic-events", "synthetic-events"]
    assert json.loads(sent[0][1]) == {"event_id": "evt-1", "value": 3}
    assert sent[0][2] == b"evt-1"
    assert created[0].flushed is True
    assert created[0].closed is True


def test_producer_closes_when_event_send_fails(monkeypatch):
    created = []

    class FakeProducer:
        def __init__(self, **kwargs):
            self.closed = False
            created.append(self)

        def send(self, *args, **kwargs):
            raise RuntimeError("broker unavailable")

        def close(self):
            self.closed = True

    monkeypatch.setattr(kafka_io, "_kafka", lambda: (FakeProducer, None))
    monkeypatch.setattr(
        kafka_io,
        "generate_events",
        lambda n, seed: pd.DataFrame([{"event_id": "evt-1"}]),
    )

    with pytest.raises(RuntimeError, match="broker unavailable"):
        kafka_io.produce("synthetic-events", 1, 7)
    assert created[0].closed is True


def test_consume_respects_limit_writes_jsonl_and_closes_consumer(tmp_path, monkeypatch):
    messages = [
        type("Message", (), {"value": {"event_id": "evt-1", "amount": 4}})(),
        type("Message", (), {"value": {"event_id": "evt-2", "amount": 8}})(),
        type("Message", (), {"value": {"event_id": "evt-3", "amount": 9}})(),
    ]

    class FakeConsumer:
        def __init__(self, *args, **kwargs):
            self.closed = False

        def __iter__(self):
            return iter(messages)

        def close(self):
            self.closed = True

    consumer = FakeConsumer()
    monkeypatch.setattr(kafka_io, "_kafka", lambda: (None, lambda *a, **k: consumer))
    output = tmp_path / "nested" / "events.jsonl"

    assert kafka_io.consume("synthetic-events", 2, output) == 2
    rows = [json.loads(line) for line in output.read_text().splitlines()]
    assert [row["event_id"] for row in rows] == ["evt-1", "evt-2"]
    assert consumer.closed is True


@pytest.mark.parametrize(
    ("operation", "args"),
    [
        (kafka_io.produce, ("synthetic-events", 0, 42)),
        (kafka_io.consume, ("synthetic-events", 0, "events.jsonl")),
    ],
)
def test_kafka_operations_reject_non_positive_event_counts(operation, args):
    with pytest.raises(ValueError, match="greater than zero"):
        operation(*args)



def test_create_topic_creates_missing_topic_and_closes_admin(monkeypatch):
    instances = []

    class FakeTopic:
        def __init__(self, **kwargs):
            self.kwargs = kwargs

    class FakeAdmin:
        def __init__(self, **kwargs):
            self.created_topics = []
            self.closed = False
            instances.append(self)

        def list_topics(self):
            return {"existing-topic"}

        def create_topics(self, topics):
            self.created_topics.extend(topics)

        def close(self):
            self.closed = True

    kafka_module = types.ModuleType("kafka")
    kafka_module.__path__ = []
    admin_module = types.ModuleType("kafka.admin")
    admin_module.KafkaAdminClient = FakeAdmin
    admin_module.NewTopic = FakeTopic
    monkeypatch.setitem(sys.modules, "kafka", kafka_module)
    monkeypatch.setitem(sys.modules, "kafka.admin", admin_module)

    kafka_io.create_topic("new-topic")

    assert len(instances) == 1
    assert instances[0].created_topics[0].kwargs == {
        "name": "new-topic",
        "num_partitions": 3,
        "replication_factor": 1,
    }
    assert instances[0].closed is True


def test_consumer_closes_when_iteration_fails(monkeypatch):
    class FakeConsumer:
        closed = False

        def __init__(self, *args, **kwargs):
            pass

        def __iter__(self):
            raise RuntimeError("consumer disconnected")

        def close(self):
            self.closed = True

    consumer = FakeConsumer()
    monkeypatch.setattr(kafka_io, "_kafka", lambda: (None, lambda *a, **k: consumer))

    with pytest.raises(RuntimeError, match="consumer disconnected"):
        kafka_io.consume("synthetic-events", 2, "unused.jsonl")
    assert consumer.closed is True


def test_kafka_cli_routes_produce_arguments(monkeypatch, capsys):
    calls = []
    monkeypatch.setattr(
        sys,
        "argv",
        ["kafka-io", "produce", "--topic", "synthetic-events", "--events", "12", "--seed", "9"],
    )
    monkeypatch.setattr(
        kafka_io,
        "produce",
        lambda topic, n_events, seed: calls.append((topic, n_events, seed)) or 12,
    )

    kafka_io.main()

    assert calls == [("synthetic-events", 12, 9)]
    assert "Published 12 events" in capsys.readouterr().out


def test_kafka_operations_reject_empty_topic_names():
    with pytest.raises(ValueError, match="non-empty"):
        kafka_io.produce(" ", 1, 42)
    with pytest.raises(ValueError, match="non-empty"):
        kafka_io.consume("", 1, "events.jsonl")
    with pytest.raises(ValueError, match="non-empty"):
        kafka_io.create_topic("")
