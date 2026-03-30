"""Kafka client factory and connection management."""

from __future__ import annotations

from typing import Any

from kafka_cli.core.context import CurrentContext, get_current_context


class KafkaConnectionError(Exception):
    """Cannot connect to Kafka broker."""


class KafkaAuthenticationError(Exception):
    """Authentication failed."""


class KafkaOperationError(Exception):
    """Kafka operation failed."""

    def __init__(self, message: str, operation: str | None = None):
        self.message = message
        self.operation = operation
        super().__init__(message)


class KafkaClientFactory:
    """Factory for creating Kafka client instances from context."""

    def __init__(
        self,
        context: CurrentContext | None = None,
        org_override: str | None = None,
        cluster_override: str | None = None,
    ):
        if context:
            self._context = context
        else:
            self._context = get_current_context(org_override, cluster_override)

    @property
    def context(self) -> CurrentContext:
        return self._context

    @property
    def context_name(self) -> str:
        return f"{self._context.organization_id}/{self._context.cluster_name}"

    def _build_config(self) -> dict[str, Any]:
        """Build librdkafka config dict from context."""
        config: dict[str, Any] = {
            "bootstrap.servers": self._context.bootstrap_servers,
        }
        auth = self._context.auth
        if auth.mechanism != "none":
            config["security.protocol"] = auth.security_protocol
            mechanism_map = {
                "sasl_plain": "PLAIN",
                "sasl_scram_256": "SCRAM-SHA-256",
                "sasl_scram_512": "SCRAM-SHA-512",
            }
            sasl_mechanism = mechanism_map.get(auth.mechanism)
            if sasl_mechanism:
                config["sasl.mechanism"] = sasl_mechanism
            if auth.username:
                config["sasl.username"] = auth.username
            if auth.password:
                config["sasl.password"] = auth.password
            if auth.ssl_ca_location:
                config["ssl.ca.location"] = auth.ssl_ca_location
            if auth.ssl_cert_location:
                config["ssl.certificate.location"] = auth.ssl_cert_location
            if auth.ssl_key_location:
                config["ssl.key.location"] = auth.ssl_key_location
            if auth.ssl_key_password:
                config["ssl.key.password"] = auth.ssl_key_password

        # Merge extra properties
        config.update(self._context.extra_properties)
        return config

    def create_admin_client(self) -> Any:
        """Create confluent_kafka AdminClient."""
        from confluent_kafka.admin import AdminClient

        return AdminClient(self._build_config())

    def create_producer(self, **overrides: Any) -> Any:
        """Create confluent_kafka Producer."""
        from confluent_kafka import Producer

        config = self._build_config()
        config.update(overrides)
        return Producer(config)

    def create_consumer(self, group_id: str, **overrides: Any) -> Any:
        """Create confluent_kafka Consumer."""
        from confluent_kafka import Consumer

        config = self._build_config()
        config["group.id"] = group_id
        config.update(overrides)
        return Consumer(config)

    def create_schema_registry_client(self) -> Any:
        """Create a SchemaRegistryClient from the current context.

        Raises KafkaOperationError if schema_registry is not configured.
        """
        from kafka_cli.core.schema_registry import SchemaRegistryClient

        sr = self._context.schema_registry
        if sr is None:
            raise KafkaOperationError(
                "No Schema Registry configured for this cluster. "
                "Add 'schema_registry.url' to your cluster config.",
                operation="schema_registry",
            )

        auth: tuple[str, str] | None = None
        token: str | None = None
        if sr.auth:
            if sr.auth.token:
                token = sr.auth.token
            elif sr.auth.username and sr.auth.password:
                auth = (sr.auth.username, sr.auth.password)

        return SchemaRegistryClient(url=sr.url, auth=auth, token=token)

    def health_check(self) -> tuple[bool, str]:
        """Test broker connectivity. Returns (success, message)."""
        try:
            admin = self.create_admin_client()
            metadata = admin.list_topics(timeout=10)
            broker_count = len(metadata.brokers)
            topic_count = len(metadata.topics)
            return True, f"{broker_count} brokers, {topic_count} topics"
        except Exception as e:
            return False, str(e)
