"""kafka produce — Send messages to topics."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Optional

import typer

from kafka_cli.core.client import KafkaClientFactory, KafkaOperationError
from kafka_cli.core.context import ConfigurationError
from kafka_cli.ui import console, error, info, success


def _use_avro_default() -> bool:
    """Check KAFKA_USE_AVRO env var."""
    val = os.environ.get("KAFKA_USE_AVRO", "").lower()
    return val in ("1", "true", "yes")


def _get_factory(org: str | None, cluster: str | None) -> KafkaClientFactory:
    try:
        return KafkaClientFactory(org_override=org, cluster_override=cluster)
    except ConfigurationError as e:
        error(str(e))
        raise typer.Exit(2)


def _select_topic(factory: KafkaClientFactory) -> str:
    """Interactively select a topic from the cluster (fuzzy autocomplete)."""
    from kafka_cli.core.admin_client import KafkaAdminService
    from kafka_cli.ui.prompts import fuzzy_select

    admin = KafkaAdminService(factory)
    topics = admin.list_topics()
    if not topics:
        info("No topics found.")
        raise typer.Exit(0)

    choices = [f"{t.name}  ({t.partitions}P, RF={t.replication_factor})" for t in topics]
    info("Type to search, tab to complete")
    selected = fuzzy_select("Select topic:", choices)
    if selected is None:
        raise typer.Exit(0)
    return selected.split("  ")[0]


def produce_command(
    topic: Optional[str] = typer.Argument(None, help="Target topic"),
    value: Optional[str] = typer.Option(None, "--value", "-V", help="Message value"),
    key: Optional[str] = typer.Option(None, "--key", "-k", help="Message key"),
    header: Optional[list[str]] = typer.Option(None, "--header", "-H", help="Header KEY:VALUE"),
    partition: Optional[int] = typer.Option(None, "--partition", "-p", help="Target partition"),
    file: Optional[Path] = typer.Option(None, "--file", "-f", help="JSONL file to send"),
    key_field: Optional[str] = typer.Option(None, "--key-field", help="JSON field for key (with --file)"),
    rate: Optional[int] = typer.Option(None, "--rate", help="Messages per second (with --file)"),
    acks: str = typer.Option("all", "--acks", help="Acks: all, 0, 1"),
    use_avro: bool = typer.Option(False, "--use-avro", help="Serialize values as Avro (Schema Registry)"),
    schema_subject: Optional[str] = typer.Option(None, "--schema-subject", help="Schema subject for Avro serialization"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
) -> None:
    """Produce messages to a Kafka topic."""
    import json

    from kafka_cli.core.producer import ProducerService
    from kafka_cli.ui.tables import print_delivery_report

    factory = _get_factory(org, cluster)

    # Resolve avro flag: CLI flag overrides env var
    avro_enabled = use_avro or _use_avro_default()

    if topic is None:
        topic = _select_topic(factory)

    # Record resolved command
    cmd = f"kafka produce {topic}"
    if key:
        cmd += f" --key {key}"
    if file:
        cmd += f" --file {file}"
    if avro_enabled:
        cmd += " --use-avro"
    if schema_subject:
        cmd += f" --schema-subject {schema_subject}"
    try:
        from kafka_cli.core.history import replace_last_command
        replace_last_command(cmd)
    except Exception:
        pass

    # Set up Avro serializer if requested
    avro_serializer = None
    if avro_enabled:
        try:
            from kafka_cli.serializers.avro import AvroSerializer
        except ImportError:
            error(
                "fastavro is required for Avro serialization.\n"
                "  Install it with: pip install 'kafka-cli[avro]' or pip install fastavro"
            )
            raise typer.Exit(1)

        # Default schema subject: <topic>-value
        subject = schema_subject or f"{topic}-value"

        try:
            registry = factory.create_schema_registry_client()
            avro_serializer = AvroSerializer(schema_registry_client=registry, subject=subject)
        except Exception as e:
            error(f"Failed to initialize Avro serializer: {e}")
            raise typer.Exit(1)

    if value is None and file is None:
        # Interactive mode: read from stdin
        console.print("[dim]Enter message value (Ctrl+D to send, Ctrl+C to cancel):[/dim]")
        import sys

        try:
            lines = sys.stdin.read()
        except KeyboardInterrupt:
            raise typer.Exit(0)
        if not lines.strip():
            error("Empty message. Nothing to send.")
            raise typer.Exit(6)
        value = lines.strip()

    # Parse headers
    headers: dict[str, str] | None = None
    if header:
        headers = {}
        for h in header:
            if ":" not in h:
                error(f"Invalid header format: '{h}'. Expected KEY:VALUE")
                raise typer.Exit(6)
            k, v = h.split(":", 1)
            headers[k.strip()] = v.strip()

    try:
        producer = ProducerService(factory, acks=acks)

        if file is not None:
            # Bulk send from file
            if not file.exists():
                error(f"File not found: {file}")
                raise typer.Exit(5)

            console.print(f"  Topic:  [bold]{topic}[/bold]")
            console.print(f"  File:   {file}")
            if avro_enabled:
                console.print(f"  Format: [dim]avro[/dim]")
            console.print()

            report = producer.send_file(
                topic=topic,
                file_path=file,
                key_field=key_field,
                rate_limit=rate,
            )
            print_delivery_report(report)

        else:
            # Single message
            assert value is not None

            # If avro enabled, serialize the JSON value to avro bytes
            if avro_serializer:
                try:
                    data = json.loads(value)
                    avro_bytes = avro_serializer.serialize(data)
                    # Send raw bytes directly via producer
                    report = producer.send_raw(
                        topic=topic,
                        value=avro_bytes,
                        key=key,
                        headers=headers,
                        partition=partition,
                    )
                except json.JSONDecodeError:
                    error("Avro mode requires a valid JSON value.")
                    raise typer.Exit(6)
                except Exception as e:
                    error(f"Avro serialization failed: {e}")
                    raise typer.Exit(1)
            else:
                report = producer.send_message(
                    topic=topic,
                    value=value,
                    key=key,
                    headers=headers,
                    partition=partition,
                )

            if report.success:
                success(
                    f"Delivered to {report.topic}[{report.partition}] @ offset {report.offset}"
                )
            else:
                error(f"Delivery failed: {report.error}")
                raise typer.Exit(1)

        producer.close()

    except KafkaOperationError as e:
        error(e.message)
        raise typer.Exit(1)
    except Exception as e:
        if "typer.Exit" not in str(type(e)):
            error(f"Failed to produce: {e}")
            raise typer.Exit(1)
        raise
