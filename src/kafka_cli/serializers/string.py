"""String serializer."""

from __future__ import annotations

from typing import Any

from kafka_cli.serializers.base import Serializer


class StringSerializer(Serializer):
    """UTF-8 string serializer."""

    def __init__(self, encoding: str = "utf-8"):
        self._encoding = encoding

    def serialize(self, data: Any) -> bytes:
        return str(data).encode(self._encoding)

    def deserialize(self, data: bytes) -> str:
        return data.decode(self._encoding, errors="replace")

    @property
    def content_type(self) -> str:
        return "text/plain"
