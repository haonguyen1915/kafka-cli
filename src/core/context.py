"""Current organization/cluster context management."""

from __future__ import annotations

from dataclasses import dataclass

from kafka_cli.core.config import load_config, save_config
from kafka_cli.models.config import AuthConfig, Config, SchemaRegistryConfig


class ConfigurationError(Exception):
    """Missing or invalid configuration."""


@dataclass
class CurrentContext:
    """Resolved context for the active organization and cluster."""

    organization_id: str
    organization_name: str
    cluster_name: str
    bootstrap_servers: str
    auth: AuthConfig
    schema_registry: SchemaRegistryConfig | None
    extra_properties: dict[str, str]


def get_current_context(
    org_override: str | None = None,
    cluster_override: str | None = None,
) -> CurrentContext:
    """Get current active context, with optional overrides from --org/--cluster flags."""
    config = load_config()

    if not config.organizations:
        raise ConfigurationError(
            "No organizations configured. Run 'kafka init' to set up."
        )

    # Determine organization
    org_id = org_override or (config.default.organization if config.default else None)
    if not org_id:
        raise ConfigurationError(
            "No default organization set. Run 'kafka config use <org> <cluster>'."
        )
    if org_id not in config.organizations:
        available = ", ".join(config.organizations.keys())
        raise ConfigurationError(
            f"Organization '{org_id}' not found. Available: {available}"
        )

    org = config.organizations[org_id]

    # Determine cluster
    cluster_name = cluster_override or (config.default.cluster if config.default else None)
    if not cluster_name:
        raise ConfigurationError(
            f"No default cluster set for '{org_id}'. Run 'kafka config use <org> <cluster>'."
        )
    if cluster_name not in org.clusters:
        available = ", ".join(org.clusters.keys())
        raise ConfigurationError(
            f"Cluster '{cluster_name}' not found in '{org_id}'. Available: {available}"
        )

    cluster = org.clusters[cluster_name]

    return CurrentContext(
        organization_id=org_id,
        organization_name=org.name,
        cluster_name=cluster_name,
        bootstrap_servers=cluster.bootstrap_servers,
        auth=cluster.auth,
        schema_registry=cluster.schema_registry,
        extra_properties=cluster.properties,
    )


def set_current_context(config: Config, org_id: str, cluster_name: str) -> None:
    """Update default context and save config."""
    from kafka_cli.models.config import DefaultContext

    if org_id not in config.organizations:
        raise ConfigurationError(f"Organization '{org_id}' not found.")
    if cluster_name not in config.organizations[org_id].clusters:
        raise ConfigurationError(
            f"Cluster '{cluster_name}' not found in '{org_id}'."
        )

    config.default = DefaultContext(organization=org_id, cluster=cluster_name)
    save_config(config)
