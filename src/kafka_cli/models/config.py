"""Configuration schema models."""

from __future__ import annotations

from pydantic import BaseModel, Field


class SchemaRegistryAuth(BaseModel):
    """Schema Registry authentication."""

    username: str | None = None
    password: str | None = None
    token: str | None = None


class SchemaRegistryConfig(BaseModel):
    """Schema Registry configuration."""

    url: str
    auth: SchemaRegistryAuth | None = None


class AuthConfig(BaseModel):
    """Kafka authentication configuration."""

    mechanism: str = "none"
    username: str | None = None
    password: str | None = None
    security_protocol: str = "PLAINTEXT"
    ssl_ca_location: str | None = None
    ssl_cert_location: str | None = None
    ssl_key_location: str | None = None
    ssl_key_password: str | None = None


class Cluster(BaseModel):
    """Single cluster configuration (dev, staging, prod, etc.)."""

    bootstrap_servers: str
    auth: AuthConfig = Field(default_factory=AuthConfig)
    schema_registry: SchemaRegistryConfig | None = None
    properties: dict[str, str] = Field(default_factory=dict)


class Organization(BaseModel):
    """Organization with one or more clusters."""

    name: str
    clusters: dict[str, Cluster] = Field(default_factory=dict)


class DefaultContext(BaseModel):
    """Default active organization and cluster."""

    organization: str
    cluster: str


class Config(BaseModel):
    """Root configuration schema."""

    organizations: dict[str, Organization] = Field(default_factory=dict)
    default: DefaultContext | None = None
