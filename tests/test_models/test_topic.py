"""Tests for topic models."""

from kafka_cli.models.topic import PartitionInfo, TopicConfigEntry, TopicDetail, TopicInfo


def test_topic_info():
    topic = TopicInfo(name="my-topic", partitions=3, replication_factor=2, is_internal=False)
    assert topic.name == "my-topic"
    assert topic.partitions == 3
    assert not topic.is_internal


def test_topic_detail():
    detail = TopicDetail(
        name="my-topic",
        is_internal=False,
        partitions=[
            PartitionInfo(id=0, leader=1, replicas=[1, 2], isr=[1, 2]),
            PartitionInfo(id=1, leader=2, replicas=[1, 2], isr=[1, 2]),
        ],
        configs=[
            TopicConfigEntry(
                name="retention.ms",
                value="604800000",
                source="DYNAMIC_TOPIC_CONFIG",
                is_default=False,
            ),
        ],
    )
    assert detail.partition_count == 2
    assert detail.replication_factor == 2
    assert len(detail.configs) == 1


def test_topic_detail_empty_partitions():
    detail = TopicDetail(name="empty", is_internal=False, partitions=[], configs=[])
    assert detail.partition_count == 0
    assert detail.replication_factor == 0
