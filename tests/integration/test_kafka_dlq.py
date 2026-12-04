"""Opt-in real broker checks. Each case owns fresh topics, a group and a raw root."""

import json
import os
from pathlib import Path
from uuid import uuid4

import pytest
from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import ConfigResource, ConfigResourceType, NewTopic
from kafka.errors import MessageSizeTooLargeError
from kafka.serializer import Serializer

from src.streaming.consume_web_events import consume_web_events


pytestmark = pytest.mark.skipif(
    os.getenv("RUN_KAFKA_INTEGRATION") != "1", reason="requires three local Kafka brokers"
)
SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094")
GOOD = b'{"occurred_at":"2026-01-01T10:00:00Z","product_id":-5}'


class FixtureValue(Serializer):
    def serialize(self, topic, headers, data):
        return data[0]  # Permit a real record with both key and value null.


@pytest.fixture
def cluster():
    topic = f"retailpulse.test.dlq-{uuid4().hex}"
    admin = KafkaAdminClient(bootstrap_servers=SERVERS)
    admin.create_topics([NewTopic(topic, 3, 3)], wait_for_metadata=True)
    writer = KafkaProducer(bootstrap_servers=SERVERS, acks="all", value_serializer=FixtureValue())
    observer = KafkaConsumer(bootstrap_servers=SERVERS, group_id=topic, enable_auto_commit=False)
    try:
        yield topic, admin, writer, observer
    finally:
        observer.close()
        writer.close()
        # Only the two exact names allocated by this fixture.
        owned = {topic, f"{topic}.dlq"}.intersection(admin.list_topics())
        if owned:
            admin.delete_topics(sorted(owned))
        admin.close()


def consume(topic, count, root):
    return consume_web_events(count, bootstrap_servers=SERVERS, topic=topic,
                              group_id=topic, data_root=root)


def test_real_mixed_and_all_invalid_batches(cluster, tmp_path: Path):
    topic, admin, writer, observer = cluster
    dlq = topic + ".dlq"
    invalid = []

    def send(partition, key, value):
        metadata = writer.send(topic, key=key, value=(value,), partition=partition).get(timeout=10)
        if value != GOOD:
            invalid.append((metadata, key, value))
        return metadata

    first = send(0, b"session", GOOD)
    send(0, b"broken", b"{")
    last = send(0, b"session", GOOD)
    send(1, b"\xff", b"\xfe")
    result = consume(topic, 4, tmp_path)
    assert (result.raw_count, result.dlq_count) == (2, 2)
    lines = result.output_paths[0].read_text(encoding="utf-8").splitlines()
    assert [json.loads(line)["kafka"]["offset"] for line in lines] == [first.offset, last.offset]
    assert all(json.loads(line)["payload"] == json.loads(GOOD) for line in lines)
    assert observer.committed(TopicPartition(topic, 0)) == last.offset + 1
    assert observer.committed(TopicPartition(topic, 1)) == 1
    assert observer.committed(TopicPartition(topic, 2)) is None

    send(1, b"key", None)
    send(1, None, None)
    send(1, None, b"")
    only_invalid = consume(topic, 3, tmp_path)
    assert (only_invalid.raw_count, only_invalid.dlq_count, only_invalid.output_paths) == (0, 3, ())
    assert observer.committed(TopicPartition(topic, 1)) == 4
    assert observer.committed(TopicPartition(topic, 0)) == last.offset + 1

    resource = ConfigResource(ConfigResourceType.TOPIC, dlq)
    assert admin.describe_configs([resource], config_filter="all")["topic"][dlq]["cleanup.policy"]["value"] == "delete"
    parts = admin.describe_topics([dlq])[0]["partitions"]
    assert len(parts) == 3 and all(len(p["replica_nodes"]) == 3 for p in parts)
    with KafkaConsumer(bootstrap_servers=SERVERS, enable_auto_commit=False,
                       consumer_timeout_ms=5000) as reader:
        reader.assign([TopicPartition(dlq, i) for i in range(3)])
        reader.seek_to_beginning()
        actual = {}
        for record in reader:
            headers = dict(record.headers)
            assert headers["source_topic"].decode() == topic and headers["error_reason"]
            position = (int(headers["source_partition"]), int(headers["source_offset"]))
            assert position not in actual
            actual[position] = (record.key, record.value, int(headers["source_timestamp_ms"]))
    assert actual == {(m.partition, m.offset): (k, v, m.timestamp) for m, k, v in invalid}


def test_real_failed_dlq_publish_does_not_skip_message(cluster, tmp_path: Path):
    topic, admin, writer, observer = cluster
    dlq = topic + ".dlq"
    admin.create_topics([NewTopic(dlq, 3, 3, topic_configs={
        "cleanup.policy": "delete", "max.message.bytes": "1024",
    })], wait_for_metadata=True)
    tp = TopicPartition(topic, 0)
    writer.send(topic, partition=0, value=(GOOD,)).get(timeout=10)
    consume(topic, 1, tmp_path)
    assert observer.committed(tp) == 1
    for value in (GOOD, b"x" * 16000, GOOD):
        writer.send(topic, partition=0, value=(value,)).get(timeout=10)
    with pytest.raises(MessageSizeTooLargeError):
        consume(topic, 3, tmp_path)
    assert observer.committed(tp) == 1

    admin.alter_configs([ConfigResource(ConfigResourceType.TOPIC, dlq, {"max.message.bytes": "1000000"})])
    replay = consume(topic, 3, tmp_path)
    assert (replay.raw_count, replay.dlq_count) == (2, 1)
    assert observer.committed(tp) == 4
    replay_lines = replay.output_paths[0].read_text(encoding="utf-8").splitlines()
    assert [json.loads(line)["kafka"]["offset"] for line in replay_lines] == [1, 3]
    with KafkaConsumer(bootstrap_servers=SERVERS, enable_auto_commit=False,
                       consumer_timeout_ms=3000) as reader:
        reader.assign([TopicPartition(dlq, i) for i in range(3)])
        reader.seek_to_beginning()
        [retried] = list(reader)
    assert retried.value == b"x" * 16000
    assert dict(retried.headers)["source_offset"] == b"2"
