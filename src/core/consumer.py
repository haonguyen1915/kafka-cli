"""Consumer wrapper with streaming display."""

from __future__ import annotations

import uuid
from collections.abc import Generator
from datetime import datetime, timezone

from kafka_cli.core.client import KafkaClientFactory
from kafka_cli.models.message import ConsumedMessage, MessageHeader


class ConsumerService:
    """High-level consumer with deserialization and streaming."""

    def __init__(
        self,
        factory: KafkaClientFactory,
        group_id: str | None = None,
    ):
        self._factory = factory
        self._group_id = group_id or f"kafka-cli-{uuid.uuid4().hex[:8]}"
        self._auto_commit = group_id is not None

    def consume(
        self,
        topic: str,
        from_beginning: bool = False,
        limit: int | None = None,
        timeout: int = 5,
        follow: bool = False,
        raw_values: bool = False,
    ) -> Generator[ConsumedMessage, None, None]:
        """Consume messages as a generator.

        Args:
            raw_values: If True, store raw bytes in value (latin-1 encoded)
                        to preserve binary data for Avro deserialization.
        """
        consumer = self._factory.create_consumer(
            group_id=self._group_id,
            **{
                "auto.offset.reset": "earliest" if from_beginning else "latest",
                "enable.auto.commit": str(self._auto_commit).lower(),
                "session.timeout.ms": "10000",
            },
        )

        try:
            consumer.subscribe([topic])
            count = 0
            empty_polls = 0
            max_empty = 1 if not follow else 0  # Allow 1 empty poll before exit unless follow

            while True:
                msg = consumer.poll(timeout=float(timeout))

                if msg is None:
                    if follow:
                        continue
                    empty_polls += 1
                    if limit is None and empty_polls > max_empty:
                        break
                    continue

                if msg.error():
                    # Check for partition EOF
                    from confluent_kafka import KafkaError

                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        if not follow and limit is None:
                            break
                        continue
                    # Real error
                    break

                empty_polls = 0
                count += 1

                # Parse headers
                headers: list[MessageHeader] = []
                raw_headers = msg.headers()
                if raw_headers:
                    for k, v in raw_headers:
                        headers.append(
                            MessageHeader(
                                key=k,
                                value=v.decode("utf-8", errors="replace") if v else "",
                            )
                        )

                # Parse timestamp
                ts_type, ts_value = msg.timestamp()
                timestamp = None
                if ts_value and ts_value > 0:
                    timestamp = datetime.fromtimestamp(ts_value / 1000, tz=timezone.utc)

                # Decode value: raw_values preserves binary via latin-1 (lossless for bytes)
                if raw_values:
                    value_str = msg.value().decode("latin-1") if msg.value() else None
                else:
                    value_str = (
                        msg.value().decode("utf-8", errors="replace") if msg.value() else None
                    )

                yield ConsumedMessage(
                    topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    key=msg.key().decode("utf-8", errors="replace") if msg.key() else None,
                    value=value_str,
                    headers=headers,
                    timestamp=timestamp,
                )

                if limit is not None and count >= limit:
                    break

        finally:
            consumer.close()
