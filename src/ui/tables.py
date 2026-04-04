"""Rich table builders for all resource types."""

from __future__ import annotations

from typing import TYPE_CHECKING

from kafka_cli.ui.console import console
from rich.table import Table

if TYPE_CHECKING:
    from kafka_cli.models.cluster import BrokerInfo, ClusterMetadata
    from kafka_cli.models.config import Config
    from kafka_cli.models.group import (
        ConsumerGroupDetail,
        ConsumerGroupInfo,
        PartitionOffset,
        TopicSummary,
    )
    from kafka_cli.models.message import ConsumedMessage, ProduceReport
    from kafka_cli.models.topic import TopicConfigEntry, TopicDetail, TopicInfo


# ─── Config ──────────────────────────────────────────────────────────────────


def print_config_table(config: Config) -> None:
    """Print organizations and clusters configuration table."""
    table = Table(title="Kafka CLI Configuration", show_lines=False)
    table.add_column("Organization", style="bold")
    table.add_column("Cluster")
    table.add_column("Auth")
    table.add_column("Bootstrap Servers", style="dim")

    default_org = config.default.organization if config.default else None
    default_cluster = config.default.cluster if config.default else None

    for org_id, org in config.organizations.items():
        for cluster_name, cluster in org.clusters.items():
            is_active = org_id == default_org and cluster_name == default_cluster
            display_cluster = f"{cluster_name} (active)" if is_active else cluster_name
            auth_display = cluster.auth.mechanism.upper().replace("_", "/")
            if auth_display == "NONE":
                auth_display = "none"
            table.add_row(
                org_id,
                f"[green]{display_cluster}[/green]" if is_active else display_cluster,
                auth_display,
                cluster.bootstrap_servers,
            )

    console.print(table)


# ─── Cluster ─────────────────────────────────────────────────────────────────


def print_cluster_info(metadata: ClusterMetadata, context_name: str = "") -> None:
    """Print cluster metadata summary."""
    from kafka_cli.ui.console import print_detail, print_header

    title = f"Cluster Info ({context_name})" if context_name else "Cluster Info"
    print_header(title)
    print_detail("Cluster ID", metadata.cluster_id)
    print_detail("Controller", str(metadata.controller_id))
    print_detail("Brokers", str(len(metadata.brokers)))
    print_detail("Topics", str(metadata.topic_count))
    print_detail("Partitions", str(metadata.total_partitions))


def print_brokers_table(brokers: list[BrokerInfo], context_name: str = "") -> None:
    """Print brokers table."""
    title = f"Brokers ({context_name})" if context_name else "Brokers"
    table = Table(title=title)
    table.add_column("Broker ID", justify="right")
    table.add_column("Host")
    table.add_column("Port", justify="right")
    table.add_column("Rack")

    for b in brokers:
        table.add_row(str(b.id), b.host, str(b.port), b.rack or "—")

    console.print(table)


def print_broker_health_table(
    brokers: list[BrokerInfo],
    healthy_ids: set[int],
    context_name: str = "",
) -> None:
    """Print broker health table with UP/DOWN status."""
    title = f"Cluster Health ({context_name})" if context_name else "Cluster Health"
    table = Table(title=title)
    table.add_column("Broker ID", justify="right")
    table.add_column("Host")
    table.add_column("Port", justify="right")
    table.add_column("Status")

    for b in brokers:
        is_up = b.id in healthy_ids
        status = "[green]✓ UP[/green]" if is_up else "[red]✗ DOWN[/red]"
        table.add_row(str(b.id), b.host, str(b.port), status)

    console.print(table)


# ─── Topics ──────────────────────────────────────────────────────────────────


def print_topics_table(topics: list[TopicInfo], context_name: str = "") -> None:
    """Print topics list table."""
    title = f"Topics ({context_name})" if context_name else "Topics"
    table = Table(title=title)
    table.add_column("#", justify="right", style="dim")
    table.add_column("Topic", style="bold")
    table.add_column("Partitions", justify="right")
    table.add_column("Replication", justify="right")
    table.add_column("Internal", justify="center")

    for i, t in enumerate(topics, 1):
        table.add_row(
            str(i),
            t.name,
            str(t.partitions),
            str(t.replication_factor),
            "Yes" if t.is_internal else "No",
        )

    console.print(table)
    total_parts = sum(t.partitions for t in topics)
    console.print(f"  {len(topics)} topics ({total_parts:,} partitions total)", style="dim")


def print_topic_detail(topic: TopicDetail, context_name: str = "") -> None:
    """Print full topic detail with partitions and config overrides."""
    from kafka_cli.ui.console import print_detail, print_header

    title = f"Topic: {topic.name} ({context_name})" if context_name else f"Topic: {topic.name}"
    print_header(title)
    print_detail("Partitions", str(topic.partition_count))
    print_detail("Replication Factor", str(topic.replication_factor))
    print_detail("Internal", "Yes" if topic.is_internal else "No")

    # Partitions table
    if topic.partitions:
        console.print()
        ptable = Table(title="  Partitions")
        ptable.add_column("Partition", justify="right")
        ptable.add_column("Leader", justify="right")
        ptable.add_column("Replicas")
        ptable.add_column("ISR")
        ptable.add_column("Earliest Offset", justify="right")
        ptable.add_column("Latest Offset", justify="right")

        for p in topic.partitions:
            ptable.add_row(
                str(p.id),
                str(p.leader),
                str(p.replicas),
                str(p.isr),
                f"{p.earliest_offset:,}" if p.earliest_offset is not None else "—",
                f"{p.latest_offset:,}" if p.latest_offset is not None else "—",
            )
        console.print(ptable)

    # Config overrides
    non_default = [c for c in topic.configs if not c.is_default]
    if non_default:
        print_topic_configs_table(topic.configs)


def print_topic_configs_table(configs: list[TopicConfigEntry]) -> None:
    """Print topic config overrides table."""
    console.print()
    table = Table(title="  Config Overrides")
    table.add_column("Config")
    table.add_column("Value")
    table.add_column("Source", style="dim")

    for c in configs:
        table.add_row(c.name, c.value, c.source)

    console.print(table)


# ─── Consumer Groups ─────────────────────────────────────────────────────────


def print_groups_table(groups: list[ConsumerGroupInfo], context_name: str = "") -> None:
    """Print consumer groups list table."""
    title = f"Consumer Groups ({context_name})" if context_name else "Consumer Groups"
    table = Table(title=title)
    table.add_column("#", justify="right", style="dim")
    table.add_column("Group ID", style="bold")
    table.add_column("State")
    table.add_column("Members", justify="right")
    table.add_column("Protocol")
    table.add_column("Total Lag", justify="right", style="yellow")

    for i, g in enumerate(groups, 1):
        state_style = "green" if g.state.lower() == "stable" else "yellow"
        table.add_row(
            str(i),
            g.group_id,
            f"[{state_style}]{g.state}[/{state_style}]",
            str(g.members),
            g.protocol_type,
            f"{g.total_lag:,}" if g.total_lag is not None else "—",
        )

    console.print(table)


def print_group_detail(group: ConsumerGroupDetail, context_name: str = "") -> None:
    """Print full consumer group detail."""
    from kafka_cli.ui.console import print_detail, print_header

    title = (
        f"Consumer Group: {group.group_id} ({context_name})"
        if context_name
        else f"Consumer Group: {group.group_id}"
    )
    print_header(title)
    print_detail("State", group.state)
    print_detail("Protocol", group.protocol)
    print_detail("Coordinator", str(group.coordinator) if group.coordinator else "—")
    print_detail("Members", str(len(group.members)))
    print_detail("Total Lag", f"{group.total_lag:,}")

    # Members table
    if group.members:
        console.print()
        mtable = Table(title="  Members")
        mtable.add_column("Client ID")
        mtable.add_column("Host")
        mtable.add_column("Assignments")

        for m in group.members:
            assignments = ", ".join(f"{a.topic}[{a.partition}]" for a in m.assignments)
            mtable.add_row(m.client_id, m.host, assignments or "—")
        console.print(mtable)

    # Topic summary table
    summaries = group.topic_summaries
    if summaries:
        print_topic_summary_table(summaries)

    # Offsets table
    if group.offsets:
        print_offsets_table(group.offsets)
        console.print(f"    Total lag: {group.total_lag:,}", style="yellow")


def print_topic_summary_table(summaries: list[TopicSummary]) -> None:
    """Print per-topic summary table."""
    console.print()
    table = Table(title="  Topic Summary")
    table.add_column("Topic")
    table.add_column("Partitions", justify="right")
    table.add_column("First Offset", justify="right")
    table.add_column("Current Offset", justify="right")
    table.add_column("End Offset", justify="right")
    table.add_column("Messages", justify="right", style="cyan")
    table.add_column("Lag", justify="right", style="yellow")

    for s in summaries:
        table.add_row(
            s.topic,
            str(s.partitions),
            f"{s.first_offset:,}",
            f"{s.current_offset:,}",
            f"{s.end_offset:,}",
            f"{s.message_count:,}",
            f"{s.lag:,}",
        )

    console.print(table)


def print_offsets_table(offsets: list[PartitionOffset]) -> None:
    """Print partition offsets table."""
    console.print()
    table = Table(title="  Offsets")
    table.add_column("Topic")
    table.add_column("Partition", justify="right")
    table.add_column("First Offset", justify="right")
    table.add_column("Current Offset", justify="right")
    table.add_column("End Offset", justify="right")
    table.add_column("Lag", justify="right", style="yellow")

    for o in offsets:
        table.add_row(
            o.topic,
            str(o.partition),
            f"{o.first_offset:,}",
            f"{o.current_offset:,}",
            f"{o.end_offset:,}",
            f"{o.lag:,}",
        )

    console.print(table)


# ─── Messages ────────────────────────────────────────────────────────────────


def print_messages_table(messages: list[ConsumedMessage], context_name: str = "") -> None:
    """Print consumed messages table."""
    title = f"Messages ({context_name})" if context_name else "Messages"
    table = Table(title=title)
    table.add_column("Partition", justify="right")
    table.add_column("Offset", justify="right")
    table.add_column("Key")
    table.add_column("Value", max_width=80)

    for m in messages:
        table.add_row(
            str(m.partition),
            str(m.offset),
            m.key or "—",
            (m.value[:77] + "...") if m.value and len(m.value) > 80 else (m.value or "—"),
        )

    console.print(table)


def print_delivery_report(report: ProduceReport) -> None:
    """Print produce delivery report summary."""
    from kafka_cli.ui.console import error as err
    from kafka_cli.ui.console import success as ok

    console.print()
    console.print("[bold]Delivery Report:[/bold]")
    console.print(f"  Total:     {report.total}")
    console.print(f"  Delivered: [green]{report.delivered}[/green]")
    if report.failed > 0:
        console.print(f"  Failed:    [red]{report.failed}[/red]")
    else:
        console.print(f"  Failed:    {report.failed}")

    if report.delivered > 0 and report.failed == 0:
        ok("All messages delivered successfully")
    elif report.failed > 0:
        err(f"{report.failed} message(s) failed")


# ─── History ─────────────────────────────────────────────────────────────────


def print_history_table(entries: list[dict[str, str]]) -> None:
    """Print command history in linux history style: <id> <cmd>."""
    width = len(str(len(entries)))
    for i, entry in enumerate(entries, 1):
        cmd = entry.get("command", "")
        console.print(f" [dim]{i:>{width}}[/dim]  {cmd}")
