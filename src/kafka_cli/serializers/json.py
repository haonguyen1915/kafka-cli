"""JSON serializer."""

from __future__ import annotations

import json
from typing import Any

from kafka_cli.serializers.base import Serializer


class JsonSerializer(Serializer):
    """JSON serializer with UTF-8 encoding."""

    def __init__(self, indent: int | None = None):
        self._indent = indent

    def serialize(self, data: Any) -> bytes:
        return json.dumps(data, indent=self._indent, ensure_ascii=False).encode("utf-8")

    def deserialize(self, data: bytes) -> Any:
        return json.loads(data.decode("utf-8"))

    @property
    def content_type(self) -> str:
        return "application/json"
