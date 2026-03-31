"""kafka config — Manage cluster configurations."""

from __future__ import annotations

from typing import Optional

import typer

from kafka_cli.core.config import load_config, save_config
from kafka_cli.core.context import ConfigurationError, get_current_context, set_current_context
from kafka_cli.ui import console, error, info, print_detail, print_header, success
from kafka_cli.ui.prompts import confirm, select_from_list
from kafka_cli.ui.tables import print_config_table

app = typer.Typer(no_args_is_help=True)


@app.command("list")
def config_list() -> None:
    """List all organizations and clusters."""
    config = load_config()
    if not config.organizations:
        info("No organizations configured. Run 'kafka init' to set up.")
        raise typer.Exit(0)
    print_config_table(config)


@app.command("use")
def config_use(
    org: Optional[str] = typer.Argument(None, help="Organization ID"),
    cluster: Optional[str] = typer.Argument(None, help="Cluster name"),
) -> None:
    """Switch active organization and cluster."""
    config = load_config()
    if not config.organizations:
        error("No organizations configured. Run 'kafka init' to set up.")
        raise typer.Exit(2)

    if org is None:
        # Interactive selection
        all_contexts = []
        for org_id, org_obj in config.organizations.items():
            for cluster_name in org_obj.clusters:
                all_contexts.append(f"{org_id} / {cluster_name}")

        selected = select_from_list("Select context:", all_contexts)
        if selected is None:
            raise typer.Exit(0)
        parts = selected.split(" / ")
        org = parts[0]
        cluster = parts[1]

    if cluster is None:
        # Interactive cluster selection within org
        if org not in config.organizations:
            error(f"Organization '{org}' not found.")
            raise typer.Exit(2)
        clusters = list(config.organizations[org].clusters.keys())
        if len(clusters) == 1:
            cluster = clusters[0]
        else:
            cluster = select_from_list(f"Select cluster for '{org}':", clusters)
            if cluster is None:
                raise typer.Exit(0)

    try:
        set_current_context(config, org, cluster)
        success(f"Switched to {org} / {cluster}")
    except ConfigurationError as e:
        error(str(e))
        raise typer.Exit(2)


@app.command("current")
def config_current() -> None:
    """Show current active configuration."""
    try:
        ctx = get_current_context()
    except ConfigurationError as e:
        error(str(e))
        raise typer.Exit(2)

    print_header("Current Context")
    print_detail("Organization", f"{ctx.organization_id} ({ctx.organization_name})")
    print_detail("Cluster", ctx.cluster_name)
    print_detail("Bootstrap", ctx.bootstrap_servers)
    print_detail("Auth", ctx.auth.mechanism)
    if ctx.schema_registry:
        print_detail("Schema Reg", ctx.schema_registry.url)


@app.command("delete")
def config_delete(
    org: Optional[str] = typer.Argument(None, help="Organization ID"),
    cluster: Optional[str] = typer.Argument(None, help="Cluster name"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation"),
) -> None:
    """Remove a cluster configuration."""
    config = load_config()

    if not config.organizations:
        error("No organizations configured.")
        raise typer.Exit(2)

    if org is None:
        # Interactive: select org/cluster context to delete
        all_contexts = []
        for org_id, org_obj in config.organizations.items():
            for cluster_name in org_obj.clusters:
                all_contexts.append(f"{org_id} / {cluster_name}")

        selected = select_from_list("Select context to delete:", all_contexts)
        if selected is None:
            raise typer.Exit(0)
        parts = selected.split(" / ")
        org = parts[0]
        cluster = parts[1]

    if cluster is None:
        if org not in config.organizations:
            error(f"Organization '{org}' not found.")
            raise typer.Exit(2)
        clusters = list(config.organizations[org].clusters.keys())
        if len(clusters) == 1:
            cluster = clusters[0]
        else:
            cluster = select_from_list(f"Select cluster to delete in '{org}':", clusters)
            if cluster is None:
                raise typer.Exit(0)

    # Record resolved command
    try:
        from kafka_cli.core.history import replace_last_command
        replace_last_command(f"kafka config delete {org} {cluster}")
    except Exception:
        pass

    if org not in config.organizations:
        error(f"Organization '{org}' not found.")
        raise typer.Exit(2)
    if cluster not in config.organizations[org].clusters:
        error(f"Cluster '{cluster}' not found in '{org}'.")
        raise typer.Exit(2)

    if not yes:
        if not confirm(f"Delete cluster '{org}/{cluster}'?", default=False):
            raise typer.Exit(0)

    del config.organizations[org].clusters[cluster]

    # Clean up empty org
    if not config.organizations[org].clusters:
        del config.organizations[org]

    # Reset default if deleted
    if config.default and config.default.organization == org and config.default.cluster == cluster:
        config.default = None

    save_config(config)
    success(f"Deleted: {org}/{cluster}")


@app.command("test")
def config_test(
    org: Optional[str] = typer.Option(None, "--org", "-o", help="Override organization"),
    cluster: Optional[str] = typer.Option(None, "--cluster", "-c", help="Override cluster"),
) -> None:
    """Test connection to the current or specified cluster."""
    from kafka_cli.core.client import KafkaClientFactory

    try:
        factory = KafkaClientFactory(org_override=org, cluster_override=cluster)
    except ConfigurationError as e:
        error(str(e))
        raise typer.Exit(2)

    ok, msg = factory.health_check()
    if ok:
        success(f"Connected to {factory.context.bootstrap_servers} ({msg})")
    else:
        error(f"Connection failed: {msg}")
        raise typer.Exit(3)
