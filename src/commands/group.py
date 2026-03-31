"""kafka group — Consumer group management."""

from __future__ import annotations

from typing import Optional

import typer

from kafka_cli.core.client import KafkaClientFactory, KafkaOperationError
from kafka_cli.core.context import ConfigurationError
from kafka_cli.ui import console, error, info, success, warning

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


def _select_group(factory: KafkaClientFactory) -> str:
    """Interactively select a consumer group from the cluster (fuzzy autocomplete)."""
    from kafka_cli.core.admin_client import KafkaAdminService
    from kafka_cli.ui.prompts import fuzzy_select

    admin = KafkaAdminService(factory)
    groups = admin.list_groups()
    if not groups:
        info("No consumer groups found.")
        raise typer.Exit(0)

    choices = [f"{g.group_id}  ({g.state})" for g in groups]
    info("Type to search, tab to complete")
    selected = fuzzy_select("Select consumer group:", choices)
    if selected is None:
        raise typer.Exit(0)
    return selected.split("  ")[0]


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


def _select_strategy() -> tuple[bool, bool, int | None, int | None]:
    """Interactively select a reset strategy. Returns (to_earliest, to_latest, to_offset, shift_by)."""
    from kafka_cli.ui.prompts import select_from_list, text_input

    strategies = [
        "to-earliest  (Reset to beginning of each partition)",
        "to-latest    (Reset to end of each partition)",
        "to-offset    (Reset to a specific offset)",
        "shift-by     (Shift current offset by +/- N)",
    ]
    selected = select_from_list("Reset strategy:", strategies)
    if selected is None:
        raise typer.Exit(0)

    key = selected.split("  ")[0].strip()
    if key == "to-earliest":
        return True, False, None, None
    elif key == "to-latest":
        return False, True, None, None
    elif key == "to-offset":
        val = text_input("Target offset:")
        if not val:
            raise typer.Exit(0)
        return False, False, int(val), None
    elif key == "shift-by":
        val = text_input("Shift by (e.g. -100, +500):")
        if not val:
            raise typer.Exit(0)
        return False, False, None, int(val)
    return False, False, None, None


@app.command("list")
def group_list(
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
    output: str = typer.Option("table", "--output", "-O"),
    state: Optional[str] = typer.Option(None, "--state", help="Filter by state"),
) -> None:
    """List consumer groups."""
    from kafka_cli.core.admin_client import KafkaAdminService
    from kafka_cli.ui.tables import print_groups_table

    factory = _get_factory(org, cluster)
    try:
        admin = KafkaAdminService(factory)
        states = [state] if state else None
        groups = admin.list_groups(states=states)
        if output == "json":
            console.print_json(data=[g.model_dump() for g in groups])
        else:
            print_groups_table(groups, factory.context_name)
    except Exception as e:
        error(f"Failed to list consumer groups: {e}")
        raise typer.Exit(3)


@app.command("describe")
def group_describe(
    group_id: Optional[str] = typer.Argument(None, help="Consumer group ID"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
    output: str = typer.Option("table", "--output", "-O"),
) -> None:
    """Show consumer group detail with member assignments and offsets."""
    from kafka_cli.core.admin_client import KafkaAdminService
    from kafka_cli.ui.tables import print_group_detail

    factory = _get_factory(org, cluster)

    if group_id is None:
        group_id = _select_group(factory)

    _record(f"kafka group describe {group_id}")

    try:
        admin = KafkaAdminService(factory)
        group = admin.describe_group(group_id)
        if output == "json":
            data = group.model_dump()
            data["topic_summaries"] = [s.model_dump() for s in group.topic_summaries]
            console.print_json(data=data)
        else:
            print_group_detail(group, factory.context_name)
    except Exception as e:
        error(f"Failed to describe group: {e}")
        raise typer.Exit(1)


@app.command("delete")
def group_delete(
    group_id: Optional[str] = typer.Argument(None, help="Consumer group ID"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
    yes: bool = typer.Option(False, "--yes", "-y"),
) -> None:
    """Delete a consumer group."""
    from kafka_cli.core.admin_client import KafkaAdminService
    from kafka_cli.ui.prompts import confirm

    factory = _get_factory(org, cluster)

    if group_id is None:
        group_id = _select_group(factory)

    _record(f"kafka group delete {group_id}")

    if not yes:
        warning(f"This will permanently delete consumer group '{group_id}'!")
        if not confirm(f"Delete group '{group_id}'?", default=False):
            raise typer.Exit(0)

    try:
        admin = KafkaAdminService(factory)
        admin.delete_group(group_id)
        success(f"Consumer group '{group_id}' deleted")
    except KafkaOperationError as e:
        error(e.message)
        raise typer.Exit(1)
    except Exception as e:
        error(f"Failed to delete group: {e}")
        raise typer.Exit(1)


@app.command("reset-offsets")
def group_reset_offsets(
    group_id: Optional[str] = typer.Argument(None, help="Consumer group ID"),
    topic: Optional[str] = typer.Option(None, "--topic", "-t", help="Topic name"),
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
    to_earliest: bool = typer.Option(False, "--to-earliest"),
    to_latest: bool = typer.Option(False, "--to-latest"),
    to_offset: Optional[int] = typer.Option(None, "--to-offset"),
    shift_by: Optional[int] = typer.Option(None, "--shift-by"),
    execute: bool = typer.Option(False, "--execute", help="Apply changes (default is dry-run)"),
) -> None:
    """Reset consumer group offsets. Default is dry-run; use --execute to apply."""
    from confluent_kafka import TopicPartition
    from rich.table import Table

    factory = _get_factory(org, cluster)

    # Interactive: select group
    if group_id is None:
        group_id = _select_group(factory)

    # Interactive: select topic
    if topic is None:
        topic = _select_topic(factory)

    # Determine reset strategy (interactive if none given)
    strategy_count = sum([to_earliest, to_latest, to_offset is not None, shift_by is not None])
    if strategy_count == 0:
        to_earliest, to_latest, to_offset, shift_by = _select_strategy()
        strategy_count = sum([to_earliest, to_latest, to_offset is not None, shift_by is not None])
        if strategy_count == 0:
            error("No reset strategy selected")
            raise typer.Exit(6)
    if strategy_count > 1:
        error("Only one reset strategy allowed at a time")
        raise typer.Exit(6)

    # Check group state — must be Empty/Dead to reset offsets
    if execute:
        from kafka_cli.core.admin_client import KafkaAdminService as _Admin

        _admin = _Admin(factory)
        _detail = _admin.describe_group(group_id)
        if _detail.state.upper() not in ("EMPTY", "DEAD"):
            error(
                f"Group '{group_id}' is {_detail.state}. "
                "Stop all consumers first — the group must be EMPTY before resetting offsets."
            )
            raise typer.Exit(7)

    # Record resolved command
    cmd = f"kafka group reset-offsets {group_id} --topic {topic}"
    if to_earliest:
        cmd += " --to-earliest"
    elif to_latest:
        cmd += " --to-latest"
    elif to_offset is not None:
        cmd += f" --to-offset {to_offset}"
    elif shift_by is not None:
        cmd += f" --shift-by {shift_by}"
    if execute:
        cmd += " --execute"
    _record(cmd)

    try:
        from confluent_kafka import OFFSET_BEGINNING, OFFSET_END

        consumer = factory.create_consumer(
            group_id=group_id,
            **{"enable.auto.commit": "false"},
        )

        # Get current assignments
        md = consumer.list_topics(topic=topic, timeout=10)
        if topic not in md.topics:
            error(f"Topic '{topic}' not found")
            raise typer.Exit(5)

        partitions = sorted(md.topics[topic].partitions.keys())
        tps = [TopicPartition(topic, p) for p in partitions]

        # Get current committed offsets
        committed = consumer.committed(tps, timeout=10)

        # Get watermarks for end offsets
        watermarks = {}
        for tp in tps:
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            watermarks[tp.partition] = (low, high)

        # Calculate new offsets
        new_tps: list[TopicPartition] = []
        rows: list[tuple[int, int, int, int]] = []  # partition, current, new, change

        for tp, committed_tp in zip(tps, committed):
            current = committed_tp.offset if committed_tp.offset >= 0 else 0
            low, high = watermarks.get(tp.partition, (0, 0))

            if to_earliest:
                new_offset = low
            elif to_latest:
                new_offset = high
            elif to_offset is not None:
                new_offset = to_offset
            elif shift_by is not None:
                new_offset = max(low, min(current + shift_by, high))
            else:
                new_offset = current

            change = new_offset - current
            rows.append((tp.partition, current, new_offset, change))
            new_tps.append(TopicPartition(topic, tp.partition, new_offset))

        consumer.close()

        # Display plan
        mode = "EXECUTE" if execute else "DRY RUN"
        table = Table(title=f"Offset Reset Plan ({mode})")
        table.add_column("Partition", justify="right")
        table.add_column("Current Offset", justify="right")
        table.add_column("New Offset", justify="right")
        table.add_column("Change", justify="right")

        for part, cur, new, chg in rows:
            chg_str = f"+{chg:,}" if chg >= 0 else f"{chg:,}"
            style = "green" if chg >= 0 else "red"
            table.add_row(
                str(part),
                f"{cur:,}",
                f"{new:,}",
                f"[{style}]{chg_str}[/{style}]",
            )

        console.print()
        console.print(f"  Group: [bold]{group_id}[/bold]")
        console.print(f"  Topic: [bold]{topic}[/bold]")
        console.print()
        console.print(table)

        if not execute:
            console.print()
            warning("This is a dry run. Use --execute to apply changes.")
        else:
            # Apply offsets
            commit_consumer = factory.create_consumer(
                group_id=group_id,
                **{"enable.auto.commit": "false"},
            )
            commit_consumer.commit(offsets=new_tps, asynchronous=False)
            commit_consumer.close()
            console.print()
            success(f"Offsets reset for {len(new_tps)} partition(s)")

    except Exception as e:
        if "typer.Exit" not in str(type(e)):
            error(f"Failed to reset offsets: {e}")
            raise typer.Exit(1)
        raise
