"""Tests for consumer group models."""

from kafka_cli.models.group import ConsumerGroupDetail, ConsumerGroupInfo, PartitionOffset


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
            PartitionOffset(topic="t1", partition=0, current_offset=100, end_offset=200, lag=100),
            PartitionOffset(topic="t1", partition=1, current_offset=50, end_offset=80, lag=30),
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
