"""kafka consume — Read messages from topics."""

from __future__ import annotations

import json
from typing import Optional

import typer

from kafka_cli.core.client import KafkaClientFactory
from kafka_cli.core.context import ConfigurationError
from kafka_cli.ui import console, error, info

app = typer.Typer(no_args_is_help=True)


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
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
) -> None:
    """Consume messages from a topic."""
    from kafka_cli.core.consumer import ConsumerService
    from kafka_cli.models.message import ConsumedMessage

    factory = _get_factory(org, cluster)

    if topic is None:
        topic = _select_topic(factory)

    try:
        consumer = ConsumerService(factory, group_id=group_id)

        info(f"Consuming from [bold]{topic}[/bold]" + (" (from beginning)" if from_beginning else ""))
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
            ):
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
