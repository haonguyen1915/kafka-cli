"""Tests for formatters."""

from kafka_cli.utils.formatters import format_bytes, format_duration_ms, parse_retention_shorthand

import pytest


def test_format_bytes():
    assert format_bytes(0) == "0.0 B"
    assert format_bytes(1023) == "1023.0 B"
    assert format_bytes(1024) == "1.0 KB"
    assert format_bytes(1048576) == "1.0 MB"
    assert format_bytes(1073741824) == "1.0 GB"


def test_format_duration_ms():
    assert format_duration_ms(0) == "0ms"
    assert format_duration_ms(500) == "500ms"
    assert format_duration_ms(60000) == "1.0m"
    assert format_duration_ms(3600000) == "1.0h"
    assert format_duration_ms(86400000) == "1d"


def test_parse_retention_shorthand():
    assert parse_retention_shorthand("1h") == 3600000
    assert parse_retention_shorthand("7d") == 604800000
    assert parse_retention_shorthand("30m") == 1800000
    assert parse_retention_shorthand("forever") == -1


def test_parse_retention_shorthand_invalid():
    with pytest.raises(ValueError):
        parse_retention_shorthand("invalid")
