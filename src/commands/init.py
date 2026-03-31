"""kafka init — Interactive setup wizard."""

from __future__ import annotations

import typer

from kafka_cli.core.config import config_exists, load_config, save_config
from kafka_cli.core.context import set_current_context
from kafka_cli.models.config import AuthConfig, Cluster, Config, Organization, SchemaRegistryConfig
from kafka_cli.ui import console, error, info, success
from kafka_cli.ui.prompts import confirm, password_input, select_from_list, text_input
from kafka_cli.utils.validators import validate_bootstrap_servers

AUTH_MECHANISMS = ["none", "sasl_plain", "sasl_scram_256", "sasl_scram_512", "ssl"]
AUTH_LABELS = {
    "none": "No authentication (PLAINTEXT)",
    "sasl_plain": "SASL/PLAIN",
    "sasl_scram_256": "SASL/SCRAM-SHA-256",
    "sasl_scram_512": "SASL/SCRAM-SHA-512",
    "ssl": "SSL / mTLS",
}


def init_command() -> None:
    """Interactive setup wizard. Creates or extends configuration."""
    config = load_config() if config_exists() else Config()

    console.print("\n[bold]Kafka CLI Setup[/bold]\n")

    # Determine org
    org_id: str | None = None
    if config.organizations:
        info(f"Found {len(config.organizations)} existing organization(s).")
        choices = list(config.organizations.keys()) + ["+ Create new organization"]
        selected = select_from_list("Select organization:", choices)
        if selected is None:
            raise typer.Exit(0)
        if selected == "+ Create new organization":
            org_id = None
        else:
            org_id = selected

    if org_id is None:
        # Create new organization
        org_id = text_input("Organization ID (slug):", default="my-org")
        if not org_id:
            raise typer.Exit(0)
        org_name = text_input("Organization Name:", default=org_id)
        if not org_name:
            raise typer.Exit(0)
        config.organizations[org_id] = Organization(name=org_name)

    org = config.organizations[org_id]

    # Cluster name
    cluster_name = text_input(
        "Cluster name:",
        default="dev",
    )
    if not cluster_name:
        raise typer.Exit(0)

    if cluster_name in org.clusters:
        if not confirm(f"Cluster '{cluster_name}' exists. Overwrite?", default=False):
            raise typer.Exit(0)

    # Bootstrap servers
    bootstrap = text_input(
        "Bootstrap servers (host:port,...):",
        default="localhost:9092",
    )
    if not bootstrap:
        raise typer.Exit(0)
    if not validate_bootstrap_servers(bootstrap):
        error("Invalid bootstrap servers format. Expected: host:port,host:port,...")
        raise typer.Exit(6)

    # Authentication
    auth_choices = [AUTH_LABELS[m] for m in AUTH_MECHANISMS]
    selected_auth = select_from_list("Authentication mechanism:", auth_choices)
    if selected_auth is None:
        raise typer.Exit(0)

    # Find the mechanism key from the label
    mechanism = "none"
    for key, label in AUTH_LABELS.items():
        if label == selected_auth:
            mechanism = key
            break

    auth = AuthConfig(mechanism=mechanism)

    if mechanism in ("sasl_plain", "sasl_scram_256", "sasl_scram_512"):
        auth.username = text_input("Username:") or ""
        auth.password = password_input("Password:") or ""
        protocol_choices = ["SASL_SSL (recommended)", "SASL_PLAINTEXT"]
        selected_proto = select_from_list("Security protocol:", protocol_choices)
        auth.security_protocol = (
            "SASL_SSL" if selected_proto and "SSL" in selected_proto else "SASL_PLAINTEXT"
        )
        if auth.security_protocol == "SASL_SSL":
            ca_path = text_input("SSL CA certificate path (optional):")
            if ca_path:
                auth.ssl_ca_location = ca_path

    elif mechanism == "ssl":
        auth.security_protocol = "SSL"
        auth.ssl_ca_location = text_input("CA certificate path:") or None
        auth.ssl_cert_location = text_input("Client certificate path (optional):") or None
        auth.ssl_key_location = text_input("Client key path (optional):") or None

    # Schema Registry
    schema_registry: SchemaRegistryConfig | None = None
    sr_url = text_input("Schema Registry URL (optional, Enter to skip):")
    if sr_url:
        schema_registry = SchemaRegistryConfig(url=sr_url)
        sr_user = text_input("Schema Registry username (optional):")
        if sr_user:
            from kafka_cli.models.config import SchemaRegistryAuth

            sr_pass = password_input("Schema Registry password:") or ""
            schema_registry.auth = SchemaRegistryAuth(
                username=sr_user, password=sr_pass
            )

    # Build cluster config
    cluster = Cluster(
        bootstrap_servers=bootstrap,
        auth=auth,
        schema_registry=schema_registry,
    )
    org.clusters[cluster_name] = cluster

    # Test connection
    if confirm("Test connection now?", default=True):
        from kafka_cli.core.client import KafkaClientFactory
        from kafka_cli.core.context import CurrentContext

        ctx = CurrentContext(
            organization_id=org_id,
            organization_name=org.name,
            cluster_name=cluster_name,
            bootstrap_servers=bootstrap,
            auth=auth,
            schema_registry=schema_registry,
            extra_properties={},
        )
        factory = KafkaClientFactory(context=ctx)
        ok, msg = factory.health_check()
        if ok:
            success(f"Connected to {bootstrap} ({msg})")
        else:
            error(f"Connection failed: {msg}")
            if not confirm("Save configuration anyway?", default=True):
                raise typer.Exit(3)

    # Set as default
    is_first = config.default is None
    if is_first or confirm("Set as default context?", default=True):
        set_current_context(config, org_id, cluster_name)
    else:
        save_config(config)

    success(f"Configuration saved: {org_id}/{cluster_name}")
