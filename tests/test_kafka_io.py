import sys

import pytest

from data_platform.kafka_io import _kafka, create_topic


def test_kafka_client_reports_optional_dependency_install_command(monkeypatch):
    monkeypatch.setitem(sys.modules, "kafka", None)

    with pytest.raises(RuntimeError, match=r"pip install -e '\.\[kafka\]'"):
        _kafka()


def test_kafka_topic_admin_reports_missing_optional_dependency(monkeypatch):
    monkeypatch.setitem(sys.modules, "kafka", None)

    with pytest.raises(RuntimeError, match="Install kafka-python"):
        create_topic("synthetic-events")
