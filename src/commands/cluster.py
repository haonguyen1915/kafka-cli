"""kafka cluster — Cluster info and health."""

from __future__ import annotations

import json
from typing import Optional

import typer

from kafka_cli.core.client import KafkaClientFactory, KafkaConnectionError
from kafka_cli.core.context import ConfigurationError
from kafka_cli.ui import error

app = typer.Typer(no_args_is_help=True)


def _get_factory(org: str | None, cluster: str | None) -> KafkaClientFactory:
    try:
        return KafkaClientFactory(org_override=org, cluster_override=cluster)
    except ConfigurationError as e:
        error(str(e))
        raise typer.Exit(2)


@app.command("info")
def cluster_info(
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
    output: str = typer.Option("table", "--output", "-O"),
) -> None:
    """Show cluster metadata."""
    from kafka_cli.core.admin_client import KafkaAdminService
    from kafka_cli.ui.tables import print_cluster_info

    factory = _get_factory(org, cluster)
    try:
        admin = KafkaAdminService(factory)
        metadata = admin.cluster_metadata()
        if output == "json":
            from kafka_cli.ui import console

            console.print_json(data=metadata.model_dump())
        else:
            print_cluster_info(metadata, factory.context_name)
    except Exception as e:
        error(f"Failed to get cluster info: {e}")
        raise typer.Exit(3)


@app.command("health")
def cluster_health(
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
) -> None:
    """Check broker health."""
    from kafka_cli.core.admin_client import KafkaAdminService
    from kafka_cli.ui.tables import print_broker_health_table

    factory = _get_factory(org, cluster)
    try:
        admin = KafkaAdminService(factory)
        brokers = admin.broker_list()
        # All brokers returned from metadata are reachable
        healthy_ids = {b.id for b in brokers}
        print_broker_health_table(brokers, healthy_ids, factory.context_name)
    except Exception as e:
        error(f"Failed to check cluster health: {e}")
        raise typer.Exit(3)


@app.command("brokers")
def cluster_brokers(
    org: Optional[str] = typer.Option(None, "--org", "-o"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c"),
    output: str = typer.Option("table", "--output", "-O"),
) -> None:
    """List all brokers."""
    from kafka_cli.core.admin_client import KafkaAdminService
    from kafka_cli.ui.tables import print_brokers_table

    factory = _get_factory(org, cluster)
    try:
        admin = KafkaAdminService(factory)
        brokers = admin.broker_list()
        if output == "json":
            from kafka_cli.ui import console

            console.print_json(data=[b.model_dump() for b in brokers])
        else:
            print_brokers_table(brokers, factory.context_name)
    except Exception as e:
        error(f"Failed to list brokers: {e}")
        raise typer.Exit(3)
