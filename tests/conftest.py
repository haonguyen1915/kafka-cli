"""Shared test fixtures for kafka-cli."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from kafka_cli.models.config import AuthConfig, Cluster, Config, DefaultContext, Organization


@pytest.fixture
def tmp_config_dir(tmp_path: Path) -> Path:
    """Create a temporary config directory."""
    config_dir = tmp_path / ".kafka-cli"
    config_dir.mkdir()
    return config_dir


@pytest.fixture
def sample_config() -> Config:
    """Create a sample configuration for testing."""
    return Config(
        organizations={
            "my-org": Organization(
                name="My Org",
                clusters={
                    "dev": Cluster(
                        bootstrap_servers="localhost:9092",
                        auth=AuthConfig(mechanism="none"),
                    ),
                    "staging": Cluster(
                        bootstrap_servers="staging.kafka.example.com:9092",
                        auth=AuthConfig(
                            mechanism="sasl_plain",
                            username="user",
                            password="pass",
                            security_protocol="SASL_SSL",
                        ),
                    ),
                },
            ),
        },
        default=DefaultContext(organization="my-org", cluster="dev"),
    )


@pytest.fixture
def sample_auth_none() -> AuthConfig:
    return AuthConfig(mechanism="none")


@pytest.fixture
def sample_auth_sasl() -> AuthConfig:
    return AuthConfig(
        mechanism="sasl_plain",
        username="testuser",
        password="testpass",
        security_protocol="SASL_SSL",
    )
