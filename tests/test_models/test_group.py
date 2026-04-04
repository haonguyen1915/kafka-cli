"""Tests for consumer group models."""

from kafka_cli.models.group import (
    ConsumerGroupDetail,
    ConsumerGroupInfo,
    PartitionOffset,
    TopicSummary,
)


def test_group_info():
    info = ConsumerGroupInfo(
        group_id="my-group",
        state="Stable",
        members=2,
        protocol_type="consumer",
    )
    assert info.group_id == "my-group"
    assert info.state == "Stable"
    assert info.members == 2


def test_group_detail_total_lag():
    detail = ConsumerGroupDetail(
        group_id="my-group",
        state="Stable",
        protocol="range",
        members=[],
        offsets=[
            PartitionOffset(
                topic="t1",
                partition=0,
                first_offset=0,
                current_offset=100,
                end_offset=200,
                lag=100,
            ),
            PartitionOffset(
                topic="t1",
                partition=1,
                first_offset=10,
                current_offset=50,
                end_offset=80,
                lag=30,
            ),
        ],
    )
    assert detail.total_lag == 130


def test_group_detail_no_offsets():
    detail = ConsumerGroupDetail(
        group_id="empty",
        state="Empty",
        protocol="",
        members=[],
        offsets=[],
    )
    assert detail.total_lag == 0


def test_partition_offset_first_offset_default():
    po = PartitionOffset(
        topic="t1",
        partition=0,
        current_offset=10,
        end_offset=20,
        lag=10,
    )
    assert po.first_offset == 0


def test_topic_summary_model():
    summary = TopicSummary(
        topic="orders",
        partitions=3,
        first_offset=0,
        current_offset=300,
        end_offset=450,
        message_count=450,
        lag=150,
    )
    assert summary.topic == "orders"
    assert summary.partitions == 3
    assert summary.message_count == 450
    assert summary.lag == 150


def test_topic_summaries_single_topic():
    detail = ConsumerGroupDetail(
        group_id="g1",
        state="Stable",
        protocol="range",
        members=[],
        offsets=[
            PartitionOffset(
                topic="t1",
                partition=0,
                first_offset=0,
                current_offset=100,
                end_offset=200,
                lag=100,
            ),
            PartitionOffset(
                topic="t1",
                partition=1,
                first_offset=5,
                current_offset=50,
                end_offset=80,
                lag=30,
            ),
        ],
    )
    summaries = detail.topic_summaries
    assert len(summaries) == 1
    s = summaries[0]
    assert s.topic == "t1"
    assert s.partitions == 2
    assert s.first_offset == 0  # min(0, 5)
    assert s.current_offset == 150  # 100 + 50
    assert s.end_offset == 280  # 200 + 80
    assert s.message_count == 275  # (200-0) + (80-5)
    assert s.lag == 130  # 100 + 30


def test_topic_summaries_multiple_topics():
    detail = ConsumerGroupDetail(
        group_id="g2",
        state="Stable",
        protocol="range",
        members=[],
        offsets=[
            PartitionOffset(
                topic="orders",
                partition=0,
                first_offset=10,
                current_offset=90,
                end_offset=100,
                lag=10,
            ),
            PartitionOffset(
                topic="orders",
                partition=1,
                first_offset=20,
                current_offset=70,
                end_offset=80,
                lag=10,
            ),
            PartitionOffset(
                topic="events",
                partition=0,
                first_offset=0,
                current_offset=500,
                end_offset=600,
                lag=100,
            ),
        ],
    )
    summaries = detail.topic_summaries
    assert len(summaries) == 2

    # Sorted by topic name
    assert summaries[0].topic == "events"
    assert summaries[0].partitions == 1
    assert summaries[0].message_count == 600  # 600 - 0
    assert summaries[0].lag == 100

    assert summaries[1].topic == "orders"
    assert summaries[1].partitions == 2
    assert summaries[1].first_offset == 10  # min(10, 20)
    assert summaries[1].current_offset == 160  # 90 + 70
    assert summaries[1].end_offset == 180  # 100 + 80
    assert summaries[1].message_count == 150  # (100-10) + (80-20)
    assert summaries[1].lag == 20  # 10 + 10


def test_topic_summaries_empty():
    detail = ConsumerGroupDetail(
        group_id="empty",
        state="Empty",
        protocol="",
        members=[],
        offsets=[],
    )
    assert detail.topic_summaries == []
