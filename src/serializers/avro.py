"""Avro serializer using Confluent wire format (magic byte + 4-byte schema ID + avro payload)."""

from __future__ import annotations

import io
import struct
from typing import Any

from kafka_cli.serializers.base import Serializer

# Confluent wire format: magic byte (0x00) + 4-byte big-endian schema ID
_MAGIC_BYTE = 0
_HEADER_FMT = ">bI"  # signed byte + unsigned int
_HEADER_SIZE = struct.calcsize(_HEADER_FMT)


def _require_fastavro() -> Any:
    """Import fastavro or raise a helpful error."""
    try:
        import fastavro
        return fastavro
    except ImportError:
        raise ImportError(
            "fastavro is required for Avro serialization.\n"
            "Install it with: pip install 'kafka-cli[avro]' or pip install fastavro"
        )


class AvroSerializer(Serializer):
    """Serialize/deserialize Avro messages using Confluent Schema Registry wire format."""

    def __init__(
        self,
        schema_registry_client: Any,
        subject: str | None = None,
        schema_id: int | None = None,
    ):
        """
        Args:
            schema_registry_client: SchemaRegistryClient instance.
            subject: Subject name for fetching/registering schema (used for serialization).
            schema_id: Explicit schema ID to use for serialization.
        """
        self._registry = schema_registry_client
        self._subject = subject
        self._schema_id = schema_id
        self._fastavro = _require_fastavro()
        # Cache: schema_id → parsed avro schema
        self._schema_cache: dict[int, Any] = {}

    def _get_write_schema(self) -> tuple[int, Any]:
        """Get the schema ID and parsed schema for serialization."""
        if self._schema_id is not None:
            schema = self._resolve_schema(self._schema_id)
            return self._schema_id, schema

        if self._subject is None:
            raise ValueError(
                "Either subject or schema_id must be provided for serialization."
            )

        # Fetch latest schema for the subject
        result = self._registry.get_schema(self._subject, "latest")
        schema_id = result["id"]
        schema = self._resolve_schema(schema_id)
        return schema_id, schema

    def _resolve_schema(self, schema_id: int) -> Any:
        """Resolve a schema ID to a parsed avro schema, using cache."""
        if schema_id in self._schema_cache:
            return self._schema_cache[schema_id]

        result = self._registry.get_schema_by_id(schema_id)
        schema_str = result["schema"]
        import json
        parsed = self._fastavro.parse_schema(json.loads(schema_str))
        self._schema_cache[schema_id] = parsed
        return parsed

    def serialize(self, data: Any) -> bytes:
        """Serialize a dict to Confluent wire format Avro bytes."""
        schema_id, schema = self._get_write_schema()

        buf = io.BytesIO()
        # Write wire format header
        buf.write(struct.pack(_HEADER_FMT, _MAGIC_BYTE, schema_id))
        # Write Avro binary data
        self._fastavro.schemaless_writer(buf, schema, data)
        return buf.getvalue()

    def deserialize(self, data: bytes) -> Any:
        """Deserialize Confluent wire format Avro bytes to a dict."""
        if len(data) < _HEADER_SIZE:
            raise ValueError(
                f"Message too short ({len(data)} bytes) to contain Avro wire format header."
            )

        magic, schema_id = struct.unpack(_HEADER_FMT, data[:_HEADER_SIZE])
        if magic != _MAGIC_BYTE:
            raise ValueError(
                f"Invalid Avro wire format: expected magic byte 0x00, got 0x{magic:02x}."
            )

        schema = self._resolve_schema(schema_id)
        buf = io.BytesIO(data[_HEADER_SIZE:])
        return self._fastavro.schemaless_reader(buf, schema)

    @property
    def content_type(self) -> str:
        return "application/avro"
