"""Tests for validators."""

from kafka_cli.utils.validators import (
    validate_bootstrap_servers,
    validate_group_id,
    validate_topic_name,
)


def test_validate_bootstrap_servers_valid():
    assert validate_bootstrap_servers("localhost:9092")
    assert validate_bootstrap_servers("host1:9092,host2:9093")
    assert validate_bootstrap_servers("kafka.example.com:9092")


def test_validate_bootstrap_servers_invalid():
    assert not validate_bootstrap_servers("")
    assert not validate_bootstrap_servers("localhost")
    assert not validate_bootstrap_servers("localhost:")
    assert not validate_bootstrap_servers(":9092")


def test_validate_topic_name_valid():
    assert validate_topic_name("my-topic")
    assert validate_topic_name("my.topic.v1")
    assert validate_topic_name("my_topic_123")


def test_validate_topic_name_invalid():
    assert not validate_topic_name("")
    assert not validate_topic_name("a" * 250)  # Too long


def test_validate_group_id_valid():
    assert validate_group_id("my-group")
    assert validate_group_id("group.v1")


def test_validate_group_id_invalid():
    assert not validate_group_id("")
