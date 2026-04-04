"""Kafka admin operations: topics, consumer groups, ACLs."""

from __future__ import annotations

import fnmatch
from typing import Any

from kafka_cli.core.client import KafkaClientFactory, KafkaOperationError
from kafka_cli.models.cluster import BrokerInfo, ClusterMetadata
from kafka_cli.models.group import (
    ConsumerGroupDetail,
    ConsumerGroupInfo,
    MemberInfo,
    PartitionOffset,
)
from kafka_cli.models.topic import (
    PartitionInfo,
    TopicConfigEntry,
    TopicDetail,
    TopicInfo,
)


class KafkaAdminService:
    """High-level admin operations wrapping confluent_kafka AdminClient."""

    def __init__(self, factory: KafkaClientFactory):
        self._factory = factory
        self._admin = factory.create_admin_client()

    # ─── Cluster ─────────────────────────────────────────────────────────

    def cluster_metadata(self) -> ClusterMetadata:
        """Get cluster metadata."""
        md = self._admin.list_topics(timeout=10)
        brokers = [BrokerInfo(id=b.id, host=b.host, port=b.port) for b in md.brokers.values()]
        total_parts = sum(len(t.partitions) for t in md.topics.values())
        return ClusterMetadata(
            cluster_id=md.cluster_id or "unknown",
            controller_id=md.controller_id,
            brokers=sorted(brokers, key=lambda b: b.id),
            topic_count=len(md.topics),
            total_partitions=total_parts,
        )

    def broker_list(self) -> list[BrokerInfo]:
        """List all brokers."""
        md = self._admin.list_topics(timeout=10)
        return sorted(
            [BrokerInfo(id=b.id, host=b.host, port=b.port) for b in md.brokers.values()],
            key=lambda b: b.id,
        )

    # ─── Topics ──────────────────────────────────────────────────────────

    def list_topics(
        self,
        internal: bool = False,
        filter_pattern: str | None = None,
    ) -> list[TopicInfo]:
        """List all topics."""
        md = self._admin.list_topics(timeout=10)
        topics = []
        for name, topic_md in md.topics.items():
            is_internal = name.startswith("_")
            if not internal and is_internal:
                continue
            if filter_pattern and not fnmatch.fnmatch(name, filter_pattern):
                continue
            replicas = (
                len(list(topic_md.partitions.values())[0].replicas) if topic_md.partitions else 0
            )
            topics.append(
                TopicInfo(
                    name=name,
                    partitions=len(topic_md.partitions),
                    replication_factor=replicas,
                    is_internal=is_internal,
                )
            )
        return sorted(topics, key=lambda t: t.name)

    def describe_topic(self, topic_name: str) -> TopicDetail:
        """Get full topic detail including partitions and configs."""
        from confluent_kafka.admin import ConfigResource  # type: ignore[attr-defined]

        md = self._admin.list_topics(topic=topic_name, timeout=10)
        if topic_name not in md.topics:
            raise KafkaOperationError(f"Topic '{topic_name}' not found", operation="describe_topic")

        topic_md = md.topics[topic_name]
        partitions: list[PartitionInfo] = []
        for pid, p in sorted(topic_md.partitions.items()):
            partitions.append(
                PartitionInfo(
                    id=pid,
                    leader=p.leader,
                    replicas=list(p.replicas),
                    isr=list(p.isrs),
                )
            )

        # Get topic configs
        resource = ConfigResource("TOPIC", topic_name)
        futures = self._admin.describe_configs([resource])
        configs: list[TopicConfigEntry] = []
        for res, future in futures.items():
            try:
                config_entries = future.result()
                for entry in config_entries.values():
                    configs.append(
                        TopicConfigEntry(
                            name=entry.name,
                            value=entry.value if entry.value is not None else "",
                            is_default=entry.is_default,
                            source=(
                                entry.source.name
                                if hasattr(entry.source, "name")
                                else str(entry.source)
                            ),
                        )
                    )
            except Exception:
                pass  # Config might not be available

        return TopicDetail(
            name=topic_name,
            partitions=partitions,
            configs=sorted(configs, key=lambda c: c.name),
            is_internal=topic_name.startswith("_"),
        )

    def create_topic(
        self,
        name: str,
        partitions: int = 1,
        replication_factor: int = 1,
        configs: dict[str, str] | None = None,
    ) -> None:
        """Create a new topic."""
        from confluent_kafka.admin import NewTopic  # type: ignore[attr-defined]

        new_topic = NewTopic(
            name,
            num_partitions=partitions,
            replication_factor=replication_factor,
            config=configs or {},
        )
        futures = self._admin.create_topics([new_topic])
        for topic, future in futures.items():
            try:
                future.result()
            except Exception as e:
                raise KafkaOperationError(
                    f"Failed to create topic '{topic}': {e}",
                    operation="create_topic",
                )

    def delete_topic(self, name: str) -> None:
        """Delete a topic."""
        futures = self._admin.delete_topics([name])
        for topic, future in futures.items():
            try:
                future.result()
            except Exception as e:
                raise KafkaOperationError(
                    f"Failed to delete topic '{topic}': {e}",
                    operation="delete_topic",
                )

    def alter_topic_config(self, name: str, configs: dict[str, str]) -> None:
        """Alter topic configuration."""
        from confluent_kafka.admin import ConfigResource  # type: ignore[attr-defined]

        resource = ConfigResource("TOPIC", name)
        for key, value in configs.items():
            resource.set_config(key, value)
        futures = self._admin.alter_configs([resource])
        for res, future in futures.items():
            try:
                future.result()
            except Exception as e:
                raise KafkaOperationError(
                    f"Failed to alter config for '{name}': {e}",
                    operation="alter_topic_config",
                )

    def add_partitions(self, name: str, new_total: int) -> None:
        """Increase partition count for a topic."""
        from confluent_kafka.admin import NewPartitions  # type: ignore[attr-defined]

        new_parts = NewPartitions(name, new_total_count=new_total)
        futures = self._admin.create_partitions([new_parts])
        for topic, future in futures.items():
            try:
                future.result()
            except Exception as e:
                raise KafkaOperationError(
                    f"Failed to add partitions to '{topic}': {e}",
                    operation="add_partitions",
                )

    # ─── Consumer Groups ─────────────────────────────────────────────────

    def list_groups(self, states: list[str] | None = None) -> list[ConsumerGroupInfo]:
        """List consumer groups."""
        try:
            from confluent_kafka.admin import ConsumerGroupState  # type: ignore[attr-defined]
        except ImportError:
            from confluent_kafka.admin import (  # type: ignore[attr-defined]
                _ConsumerGroupState as ConsumerGroupState,
            )

        kwargs: dict[str, Any] = {}
        if states:
            state_map = {
                "stable": ConsumerGroupState.STABLE,
                "empty": ConsumerGroupState.EMPTY,
                "dead": ConsumerGroupState.DEAD,
            }
            # Handle both naming conventions across confluent-kafka versions
            if hasattr(ConsumerGroupState, "PREPARING_REBALANCE"):
                state_map["preparing_rebalance"] = ConsumerGroupState.PREPARING_REBALANCE
                state_map["completing_rebalance"] = ConsumerGroupState.COMPLETING_REBALANCE
            if hasattr(ConsumerGroupState, "PREPARING_REBALANCING"):
                state_map["preparing_rebalance"] = ConsumerGroupState.PREPARING_REBALANCING
                state_map["completing_rebalance"] = ConsumerGroupState.COMPLETING_REBALANCING
            mapped = [state_map[s.lower()] for s in states if s.lower() in state_map]
            if mapped:
                kwargs["states"] = set(mapped)

        result = self._admin.list_consumer_groups(**kwargs)
        future_result = result.result()

        groups = []
        for g in future_result.valid:
            groups.append(
                ConsumerGroupInfo(
                    group_id=g.group_id,
                    state=g.state.name if hasattr(g.state, "name") else str(g.state),
                    protocol_type=g.protocol_type if hasattr(g, "protocol_type") else "",
                    members=0,
                )
            )
        return sorted(groups, key=lambda g: g.group_id)

    def describe_group(self, group_id: str) -> ConsumerGroupDetail:
        """Get detailed consumer group info with member assignments and offsets."""
        futures = self._admin.describe_consumer_groups([group_id])
        future = futures[group_id]
        result = future.result()

        members: list[MemberInfo] = []
        for m in result.members:
            member_assignments: list[PartitionOffset] = []
            if m.assignment and m.assignment.topic_partitions:
                for tp in m.assignment.topic_partitions:
                    member_assignments.append(
                        PartitionOffset(
                            topic=tp.topic,
                            partition=tp.partition,
                            first_offset=0,
                            current_offset=0,
                            end_offset=0,
                            lag=0,
                        )
                    )
            members.append(
                MemberInfo(
                    member_id=m.member_id,
                    client_id=m.client_id,
                    host=m.host,
                    assignments=member_assignments,
                )
            )

        # Get committed offsets
        offsets = self._get_group_offsets(group_id)

        return ConsumerGroupDetail(
            group_id=result.group_id,
            state=result.state.name if hasattr(result.state, "name") else str(result.state),
            protocol=getattr(result, "protocol", ""),
            protocol_type=getattr(result, "protocol_type", ""),
            coordinator=getattr(result.coordinator, "id", None) if result.coordinator else None,
            members=members,
            offsets=offsets,
        )

    def _get_group_offsets(self, group_id: str) -> list[PartitionOffset]:
        """Get committed offsets for a consumer group with watermark data."""
        from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
        from confluent_kafka.admin import OffsetSpec  # type: ignore[attr-defined]

        try:
            req = ConsumerGroupTopicPartitions(group_id)
            futures = self._admin.list_consumer_group_offsets([req])
            future = futures[group_id]
            result = future.result()

            # Collect committed offsets
            committed: list[tuple[str, int, int]] = []
            for tp_offset in result.topic_partitions:
                current = tp_offset.offset if tp_offset.offset >= 0 else 0
                committed.append((tp_offset.topic, tp_offset.partition, current))

            if not committed:
                return []

            # Fetch watermarks via AdminClient.list_offsets (no consumer needed)
            tps = [TopicPartition(t, p) for t, p, _ in committed]

            earliest: dict[tuple[str, int], int] = {}
            latest: dict[tuple[str, int], int] = {}
            try:
                earliest_req = {tp: OffsetSpec.earliest() for tp in tps}
                for tp, fut in self._admin.list_offsets(earliest_req).items():
                    try:
                        earliest[(tp.topic, tp.partition)] = fut.result().offset
                    except Exception:
                        earliest[(tp.topic, tp.partition)] = 0

                latest_req = {tp: OffsetSpec.latest() for tp in tps}
                for tp, fut in self._admin.list_offsets(latest_req).items():
                    try:
                        latest[(tp.topic, tp.partition)] = fut.result().offset
                    except Exception:
                        latest[(tp.topic, tp.partition)] = 0
            except Exception:
                pass  # If list_offsets fails, watermarks default to 0

            offsets: list[PartitionOffset] = []
            for topic, partition, current in committed:
                low = earliest.get((topic, partition), 0)
                high = latest.get((topic, partition), 0)
                lag = max(high - current, 0) if high > 0 else 0
                offsets.append(
                    PartitionOffset(
                        topic=topic,
                        partition=partition,
                        first_offset=low,
                        current_offset=current,
                        end_offset=high,
                        lag=lag,
                    )
                )
            return offsets
        except Exception:
            return []

    def delete_group(self, group_id: str) -> None:
        """Delete a consumer group."""
        futures = self._admin.delete_consumer_groups([group_id])
        future = futures[group_id]
        try:
            future.result()
        except Exception as e:
            raise KafkaOperationError(
                f"Failed to delete group '{group_id}': {e}",
                operation="delete_group",
            )
