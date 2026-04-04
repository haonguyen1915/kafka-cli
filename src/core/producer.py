"""Producer wrapper with delivery reports."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from kafka_cli.core.client import KafkaClientFactory
from kafka_cli.models.message import DeliveryReport, ProduceReport


class ProducerService:
    """High-level producer with serialization and delivery reports."""

    def __init__(self, factory: KafkaClientFactory, acks: str = "all"):
        self._factory = factory
        config: dict[str, Any] = {}
        if acks != "all":
            config["acks"] = acks
        self._producer = factory.create_producer(**config)

    def send_message(
        self,
        topic: str,
        value: str,
        key: str | None = None,
        headers: dict[str, str] | None = None,
        partition: int | None = None,
    ) -> DeliveryReport:
        """Send a single message and wait for delivery."""
        delivery_result: dict[str, Any] = {}

        def _on_delivery(err: Any, msg: Any) -> None:
            if err:
                delivery_result["error"] = str(err)
            else:
                delivery_result["topic"] = msg.topic()
                delivery_result["partition"] = msg.partition()
                delivery_result["offset"] = msg.offset()

        kwargs: dict[str, Any] = {
            "topic": topic,
            "value": value.encode("utf-8"),
            "callback": _on_delivery,
        }
        if key is not None:
            kwargs["key"] = key.encode("utf-8")
        if partition is not None:
            kwargs["partition"] = partition
        if headers:
            kwargs["headers"] = [(k, v.encode("utf-8")) for k, v in headers.items()]

        self._producer.produce(**kwargs)
        self._producer.flush(timeout=30)

        if "error" in delivery_result:
            return DeliveryReport(
                topic=topic,
                partition=-1,
                offset=-1,
                success=False,
                error=delivery_result["error"],
            )
        return DeliveryReport(
            topic=delivery_result.get("topic", topic),
            partition=delivery_result.get("partition", -1),
            offset=delivery_result.get("offset", -1),
            success=True,
        )

    def send_raw(
        self,
        topic: str,
        value: bytes,
        key: str | None = None,
        headers: dict[str, str] | None = None,
        partition: int | None = None,
    ) -> DeliveryReport:
        """Send a single pre-serialized message (raw bytes) and wait for delivery."""
        delivery_result: dict[str, Any] = {}

        def _on_delivery(err: Any, msg: Any) -> None:
            if err:
                delivery_result["error"] = str(err)
            else:
                delivery_result["topic"] = msg.topic()
                delivery_result["partition"] = msg.partition()
                delivery_result["offset"] = msg.offset()

        kwargs: dict[str, Any] = {
            "topic": topic,
            "value": value,
            "callback": _on_delivery,
        }
        if key is not None:
            kwargs["key"] = key.encode("utf-8")
        if partition is not None:
            kwargs["partition"] = partition
        if headers:
            kwargs["headers"] = [(k, v.encode("utf-8")) for k, v in headers.items()]

        self._producer.produce(**kwargs)
        self._producer.flush(timeout=30)

        if "error" in delivery_result:
            return DeliveryReport(
                topic=topic,
                partition=-1,
                offset=-1,
                success=False,
                error=delivery_result["error"],
            )
        return DeliveryReport(
            topic=delivery_result.get("topic", topic),
            partition=delivery_result.get("partition", -1),
            offset=delivery_result.get("offset", -1),
            success=True,
        )

    def send_file(
        self,
        topic: str,
        file_path: Path,
        key_field: str | None = None,
        rate_limit: int | None = None,
    ) -> ProduceReport:
        """Send messages from a JSONL file."""
        import time

        report = ProduceReport()
        delivered_count = 0
        failed_count = 0
        errors: list[str] = []

        def _on_delivery(err: Any, msg: Any) -> None:
            nonlocal delivered_count, failed_count
            if err:
                failed_count += 1
                errors.append(str(err))
            else:
                delivered_count += 1

        with open(file_path) as f:
            for line_num, line in enumerate(f, 1):
                line = line.strip()
                if not line:
                    continue

                report.total += 1
                key: str | None = None

                if key_field:
                    try:
                        data = json.loads(line)
                        key = str(data.get(key_field, ""))
                    except json.JSONDecodeError:
                        pass

                kwargs: dict[str, Any] = {
                    "topic": topic,
                    "value": line.encode("utf-8"),
                    "callback": _on_delivery,
                }
                if key:
                    kwargs["key"] = key.encode("utf-8")

                self._producer.produce(**kwargs)

                # Rate limiting
                if rate_limit and line_num % rate_limit == 0:
                    self._producer.flush(timeout=30)
                    time.sleep(1)

                # Periodic flush
                if line_num % 1000 == 0:
                    self._producer.poll(0)

        self._producer.flush(timeout=60)
        report.delivered = delivered_count
        report.failed = failed_count
        report.errors = errors
        return report

    def close(self) -> None:
        """Flush and close producer."""
        self._producer.flush(timeout=30)
