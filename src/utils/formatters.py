"""Byte, timestamp, and duration formatting helpers."""

from __future__ import annotations

from datetime import datetime, timezone


def format_bytes(num_bytes: int) -> str:
    """Format bytes to human-readable string (e.g., 1.5 GB)."""
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(num_bytes) < 1024.0:
            return f"{num_bytes:.1f} {unit}"
        num_bytes = int(num_bytes / 1024)
    return f"{num_bytes:.1f} PB"


def format_timestamp(ts_ms: int | None) -> str:
    """Format millisecond timestamp to ISO string."""
    if ts_ms is None:
        return "—"
    dt = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def format_duration_ms(ms: int) -> str:
    """Format milliseconds to human-readable duration."""
    if ms < 1000:
        return f"{ms}ms"
    seconds = ms / 1000
    if seconds < 60:
        return f"{seconds:.1f}s"
    minutes = seconds / 60
    if minutes < 60:
        return f"{minutes:.1f}m"
    hours = minutes / 60
    if hours < 24:
        return f"{hours:.1f}h"
    days = hours / 24
    return f"{days:.0f}d"


def parse_retention_shorthand(value: str) -> int:
    """Parse retention shorthand (1h, 1d, 7d, 30d, forever) to milliseconds."""
    value = value.strip().lower()
    if value == "forever":
        return -1

    multipliers = {"h": 3600_000, "d": 86400_000, "m": 60_000, "s": 1000}

    for suffix, mult in multipliers.items():
        if value.endswith(suffix):
            num_str = value[: -len(suffix)]
            try:
                return int(float(num_str) * mult)
            except ValueError:
                break

    raise ValueError(f"Invalid retention format: '{value}'. Use: 1h, 1d, 7d, 30d, or forever")
