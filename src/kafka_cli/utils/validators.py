"""Input validators for CLI arguments."""

from __future__ import annotations

import re


def validate_bootstrap_servers(value: str) -> bool:
    """Validate bootstrap_servers format: host:port,host:port,..."""
    if not value or not value.strip():
        return False
    parts = value.split(",")
    pattern = re.compile(r"^[\w.\-]+:\d+$")
    return all(pattern.match(p.strip()) for p in parts)


def validate_topic_name(name: str) -> bool:
    """Validate Kafka topic name.

    Rules:
    - Max 249 chars
    - Allowed chars: [a-zA-Z0-9._-]
    - Cannot be '.' or '..'
    """
    if not name or len(name) > 249:
        return False
    if name in (".", ".."):
        return False
    return bool(re.match(r"^[a-zA-Z0-9._-]+$", name))


def validate_group_id(group_id: str) -> bool:
    """Validate consumer group ID (non-empty, reasonable chars)."""
    if not group_id or not group_id.strip():
        return False
    return bool(re.match(r"^[a-zA-Z0-9._\-]+$", group_id))
