"""kafka consume — Read messages from topics."""

from __future__ import annotations

import json
import os
from typing import Optional

import typer

from kafka_cli.core.client import KafkaClientFactory
from kafka_cli.core.context import ConfigurationError
from kafka_cli.ui import console, error, info

app = typer.Typer(no_args_is_help=True)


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


@app.command("topic")
def consume_topic(
    topic: Optional[str] = typer.Argument(None, help="Topic to consume from"),
    group_id: Optional[str] = typer.Option(None, "--group", "-g", help="Consumer group ID"),
    from_beginning: bool = typer.Option(False, "--from-beginning", "-b", help="Start from earliest offset"),
    limit: Optional[int] = typer.Option(None, "--limit", "-n", help="Max messages to consume"),
    timeout: int = typer.Option(5, "--timeout", "-t", help="Poll timeout in seconds"),
    follow: bool = typer.Option(False, "--follow", "-f", help="Keep consuming (like tail -f)"),
    output: str = typer.Option("table", "--output", "-O", help="Output format: table, json, raw"),
    use_avro: bool = typer.Option(False, "--use-avro", help="Deserialize values as Avro (Schema Registry)"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
) -> None:
    """Consume messages from a topic."""
    from kafka_cli.core.consumer import ConsumerService
    from kafka_cli.models.message import ConsumedMessage

    factory = _get_factory(org, cluster)

    # Resolve avro flag: CLI flag overrides env var
    avro_enabled = use_avro or _use_avro_default()

    if topic is None:
        topic = _select_topic(factory)

    # Record resolved command
    cmd = f"kafka consume topic {topic}"
    if group_id:
        cmd += f" --group {group_id}"
    if from_beginning:
        cmd += " --from-beginning"
    if limit is not None:
        cmd += f" --limit {limit}"
    if follow:
        cmd += " --follow"
    if avro_enabled:
        cmd += " --use-avro"
    try:
        from kafka_cli.core.history import replace_last_command
        replace_last_command(cmd)
    except Exception:
        pass

    # Set up Avro deserializer if requested
    avro_deserializer = None
    if avro_enabled:
        try:
            from kafka_cli.serializers.avro import AvroSerializer
        except ImportError:
            error(
                "fastavro is required for Avro deserialization.\n"
                "  Install it with: pip install 'kafka-cli[avro]' or pip install fastavro"
            )
            raise typer.Exit(1)

        try:
            registry = factory.create_schema_registry_client()
            avro_deserializer = AvroSerializer(schema_registry_client=registry)
        except Exception as e:
            error(f"Failed to initialize Avro deserializer: {e}")
            raise typer.Exit(1)

    try:
        consumer = ConsumerService(factory, group_id=group_id)

        label = f"Consuming from [bold]{topic}[/bold]"
        if from_beginning:
            label += " (from beginning)"
        if avro_enabled:
            label += " [dim](avro)[/dim]"
        info(label)
        if follow:
            info("Following... Press Ctrl+C to stop.")
        console.print()

        count = 0
        messages: list[ConsumedMessage] = []

        try:
            for msg in consumer.consume(
                topic=topic,
                from_beginning=from_beginning,
                limit=limit,
                timeout=timeout,
                follow=follow,
                raw_values=avro_enabled,
            ):
                # Avro deserialization: decode raw value bytes
                if avro_deserializer and msg.value is not None:
                    try:
                        raw_bytes = msg.value.encode("latin-1")
                        decoded = avro_deserializer.deserialize(raw_bytes)
                        msg = msg.model_copy(update={"value": json.dumps(decoded, default=str)})
                    except Exception:
                        pass  # Fall through to raw display

                count += 1

                if output == "json":
                    console.print_json(data=msg.model_dump(mode="json"))
                elif output == "raw":
                    if msg.key:
                        console.print(f"[dim]{msg.key}:[/dim] {msg.value or ''}")
                    else:
                        console.print(msg.value or "")
                else:
                    # Table mode: collect and print inline
                    _print_message_inline(msg, count)

        except KeyboardInterrupt:
            console.print()
            info(f"Stopped. Consumed {count} message(s).")
            return

        if count == 0:
            info("No messages found.")
        else:
            console.print()
            info(f"Consumed {count} message(s).")

    except Exception as e:
        error(f"Failed to consume: {e}")
        raise typer.Exit(1)


def _print_message_inline(msg: ConsumedMessage, index: int) -> None:
    """Print a single message in compact table format."""
    key_str = f"[cyan]{msg.key}[/cyan]" if msg.key else "[dim]null[/dim]"
    ts_str = ""
    if msg.timestamp:
        ts_str = f" [dim]{msg.timestamp.strftime('%H:%M:%S')}[/dim]"

    # Truncate value for display
    value = msg.value or ""
    if len(value) > 120:
        value = value[:117] + "..."

    console.print(
        f"  [dim]#{index}[/dim] "
        f"P{msg.partition}@{msg.offset}{ts_str} "
        f"key={key_str} "
        f"| {value}"
    )
