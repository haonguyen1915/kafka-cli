"""kafka topic — Full topic management."""

from __future__ import annotations

from typing import Optional

import typer

from kafka_cli.core.client import KafkaClientFactory, KafkaOperationError
from kafka_cli.core.context import ConfigurationError
from kafka_cli.ui import console, error, info, success, warning
from kafka_cli.ui.prompts import confirm, text_input

app = typer.Typer(no_args_is_help=True)


def _record(cmd: str) -> None:
    """Record resolved command to history (best-effort)."""
    try:
        from kafka_cli.core.history import replace_last_command
        replace_last_command(cmd)
    except Exception:
        pass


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


@app.command("list")
def topic_list(
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
    output: str = typer.Option("table", "--output", "-O"),
    filter: Optional[str] = typer.Option(None, "--filter", "-f", help="Glob filter pattern"),
    internal: bool = typer.Option(False, "--internal", help="Include internal topics"),
) -> None:
    """List all topics."""
    from kafka_cli.core.admin_client import KafkaAdminService
    from kafka_cli.ui.tables import print_topics_table

    factory = _get_factory(org, cluster)
    try:
        admin = KafkaAdminService(factory)
        topics = admin.list_topics(internal=internal, filter_pattern=filter)
        if output == "json":
            console.print_json(data=[t.model_dump() for t in topics])
        else:
            print_topics_table(topics, factory.context_name)
    except Exception as e:
        error(f"Failed to list topics: {e}")
        raise typer.Exit(3)


@app.command("create")
def topic_create(
    name: Optional[str] = typer.Argument(None, help="Topic name"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
    partitions: int = typer.Option(1, "--partitions", "-p"),
    replication: int = typer.Option(1, "--replication", "-r"),
    config_entries: Optional[list[str]] = typer.Option(None, "--config", help="KEY=VALUE"),
    compact: bool = typer.Option(False, "--compact", help="Set cleanup.policy=compact"),
    retention: Optional[str] = typer.Option(None, "--retention", help="Retention: 1h, 7d, forever"),
    yes: bool = typer.Option(False, "--yes", "-y"),
) -> None:
    """Create a new topic."""
    from kafka_cli.core.admin_client import KafkaAdminService
    from kafka_cli.utils.formatters import parse_retention_shorthand
    from kafka_cli.utils.validators import validate_topic_name

    factory = _get_factory(org, cluster)

    # Interactive mode if no name given
    if name is None:
        name = text_input("Topic name:")
        if not name:
            raise typer.Exit(0)
        p_str = text_input("Partitions:", default="1")
        partitions = int(p_str) if p_str else 1
        r_str = text_input("Replication factor:", default="1")
        replication = int(r_str) if r_str else 1

    # Record resolved command
    parts = f"kafka topic create {name} --partitions {partitions} --replication {replication}"
    if compact:
        parts += " --compact"
    if retention:
        parts += f" --retention {retention}"
    if config_entries:
        for e in config_entries:
            parts += f" --config {e}"
    _record(parts)

    if not validate_topic_name(name):
        error(f"Invalid topic name: '{name}'")
        raise typer.Exit(6)

    # Build configs
    configs: dict[str, str] = {}
    if config_entries:
        for entry in config_entries:
            if "=" not in entry:
                error(f"Invalid config format: '{entry}'. Expected KEY=VALUE")
                raise typer.Exit(6)
            k, v = entry.split("=", 1)
            configs[k] = v

    if compact:
        configs["cleanup.policy"] = "compact"

    if retention:
        try:
            ms = parse_retention_shorthand(retention)
            configs["retention.ms"] = str(ms)
        except ValueError as e:
            error(str(e))
            raise typer.Exit(6)

    # Confirmation
    if not yes:
        console.print(f"\n  Topic:       [bold]{name}[/bold]")
        console.print(f"  Partitions:  {partitions}")
        console.print(f"  Replication: {replication}")
        if configs:
            console.print(f"  Configs:     {configs}")
        console.print()
        if not confirm("Create topic?", default=True):
            raise typer.Exit(0)

    try:
        admin = KafkaAdminService(factory)
        admin.create_topic(name, partitions, replication, configs)
        success(f"Topic '{name}' created ({partitions} partitions, replication={replication})")
    except KafkaOperationError as e:
        error(e.message)
        raise typer.Exit(1)
    except Exception as e:
        error(f"Failed to create topic: {e}")
        raise typer.Exit(1)


@app.command("describe")
def topic_describe(
    name: Optional[str] = typer.Argument(None, help="Topic name"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
    output: str = typer.Option("table", "--output", "-O"),
) -> None:
    """Show full topic detail."""
    from kafka_cli.core.admin_client import KafkaAdminService
    from kafka_cli.ui.tables import print_topic_detail

    factory = _get_factory(org, cluster)

    if name is None:
        name = _select_topic(factory)

    _record(f"kafka topic describe {name}")

    try:
        admin = KafkaAdminService(factory)
        topic = admin.describe_topic(name)
        if output == "json":
            console.print_json(data=topic.model_dump())
        else:
            print_topic_detail(topic, factory.context_name)
    except KafkaOperationError as e:
        error(e.message)
        raise typer.Exit(5)
    except Exception as e:
        error(f"Failed to describe topic: {e}")
        raise typer.Exit(1)


@app.command("delete")
def topic_delete(
    name: Optional[str] = typer.Argument(None, help="Topic name"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
    yes: bool = typer.Option(False, "--yes", "-y"),
) -> None:
    """Delete a topic."""
    from kafka_cli.core.admin_client import KafkaAdminService

    factory = _get_factory(org, cluster)

    if name is None:
        name = _select_topic(factory)

    _record(f"kafka topic delete {name}")

    if not yes:
        warning(f"This will permanently delete topic '{name}'!")
        if not confirm(f"Delete topic '{name}'?", default=False):
            raise typer.Exit(0)

    try:
        admin = KafkaAdminService(factory)
        admin.delete_topic(name)
        success(f"Topic '{name}' deleted")
    except KafkaOperationError as e:
        error(e.message)
        raise typer.Exit(1)
    except Exception as e:
        error(f"Failed to delete topic: {e}")
        raise typer.Exit(1)


@app.command("alter")
def topic_alter(
    name: Optional[str] = typer.Argument(None, help="Topic name"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
    config_entries: Optional[list[str]] = typer.Option(None, "--config", help="KEY=VALUE"),
    partitions: Optional[int] = typer.Option(None, "--partitions", "-p", help="New partition count"),
) -> None:
    """Alter topic configuration or add partitions."""
    from kafka_cli.core.admin_client import KafkaAdminService

    factory = _get_factory(org, cluster)

    if name is None:
        name = _select_topic(factory)

    # Record resolved command
    parts = f"kafka topic alter {name}"
    if config_entries:
        for e in config_entries:
            parts += f" --config {e}"
    if partitions is not None:
        parts += f" --partitions {partitions}"
    _record(parts)

    if not config_entries and partitions is None:
        error("Specify --config KEY=VALUE and/or --partitions N")
        raise typer.Exit(6)

    try:
        admin = KafkaAdminService(factory)

        if config_entries:
            configs: dict[str, str] = {}
            for entry in config_entries:
                if "=" not in entry:
                    error(f"Invalid config: '{entry}'. Expected KEY=VALUE")
                    raise typer.Exit(6)
                k, v = entry.split("=", 1)
                configs[k] = v
            admin.alter_topic_config(name, configs)
            success(f"Topic '{name}' config updated: {configs}")

        if partitions is not None:
            admin.add_partitions(name, partitions)
            success(f"Topic '{name}' partitions increased to {partitions}")

    except KafkaOperationError as e:
        error(e.message)
        raise typer.Exit(1)
    except Exception as e:
        error(f"Failed to alter topic: {e}")
        raise typer.Exit(1)


@app.command("consume-offsets")
def topic_consume_offsets(
    name: Optional[str] = typer.Argument(None, help="Topic name"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
    output: str = typer.Option("table", "--output", "-O"),
) -> None:
    """Show consumer group offsets for a topic."""
    from kafka_cli.core.admin_client import KafkaAdminService
    from kafka_cli.ui.tables import print_offsets_table

    factory = _get_factory(org, cluster)

    if name is None:
        name = _select_topic(factory)

    _record(f"kafka topic consume-offsets {name}")

    try:
        admin = KafkaAdminService(factory)
        groups = admin.list_groups()

        from rich.table import Table

        table = Table(title=f"Consumer Offsets: {name}")
        table.add_column("Consumer Group", style="bold")
        table.add_column("State")
        table.add_column("Total Lag", justify="right", style="yellow")

        for g in groups:
            try:
                detail = admin.describe_group(g.group_id)
                topic_offsets = [o for o in detail.offsets if o.topic == name]
                if topic_offsets:
                    total_lag = sum(o.lag for o in topic_offsets)
                    table.add_row(g.group_id, g.state, f"{total_lag:,}")
            except Exception:
                continue

        if output == "json":
            info("JSON output not yet supported for consume-offsets")
        else:
            console.print(table)

    except Exception as e:
        error(f"Failed to get consumer offsets: {e}")
        raise typer.Exit(1)
