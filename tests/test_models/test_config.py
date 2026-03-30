"""Tests for config models."""

from kafka_cli.models.config import AuthConfig, Cluster, Config, DefaultContext, Organization


def test_config_empty():
    config = Config()
    assert config.organizations == {}
    assert config.default is None


def test_config_with_org(sample_config):
    assert "my-org" in sample_config.organizations
    org = sample_config.organizations["my-org"]
    assert org.name == "My Org"
    assert "dev" in org.clusters
    assert "staging" in org.clusters


def test_auth_config_none():
    auth = AuthConfig(mechanism="none")
    assert auth.mechanism == "none"
    assert auth.username is None
    assert auth.password is None


def test_auth_config_sasl():
    auth = AuthConfig(
        mechanism="sasl_plain",
        username="user",
        password="pass",
        security_protocol="SASL_SSL",
    )
    assert auth.mechanism == "sasl_plain"
    assert auth.username == "user"
    assert auth.security_protocol == "SASL_SSL"


def test_cluster_model():
    cluster = Cluster(
        bootstrap_servers="localhost:9092",
        auth=AuthConfig(mechanism="none"),
    )
    assert cluster.bootstrap_servers == "localhost:9092"
    assert cluster.schema_registry is None


def test_default_context():
    ctx = DefaultContext(organization="my-org", cluster="dev")
    assert ctx.organization == "my-org"
    assert ctx.cluster == "dev"
