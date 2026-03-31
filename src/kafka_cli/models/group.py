"""Consumer group models."""

from __future__ import annotations

from collections import defaultdict

from pydantic import BaseModel, ConfigDict, Field


class PartitionOffset(BaseModel):
    topic: str
    partition: int
    first_offset: int = 0
    current_offset: int
    end_offset: int
    lag: int


class TopicSummary(BaseModel):
    topic: str
    partitions: int
    first_offset: int
    current_offset: int
    end_offset: int
    message_count: int
    lag: int


class MemberInfo(BaseModel):
    model_config = ConfigDict(extra="ignore")

    member_id: str
    client_id: str
    host: str
    assignments: list[PartitionOffset] = Field(default_factory=list)


class ConsumerGroupInfo(BaseModel):
    model_config = ConfigDict(extra="ignore")

    group_id: str
    state: str
    protocol_type: str = ""
    members: int = 0
    coordinator: int | None = None
    total_lag: int | None = None


class ConsumerGroupDetail(BaseModel):
    model_config = ConfigDict(extra="ignore")

    group_id: str
    state: str
    protocol: str = ""
    protocol_type: str = ""
    coordinator: int | None = None
    members: list[MemberInfo] = Field(default_factory=list)
    offsets: list[PartitionOffset] = Field(default_factory=list)

    @property
    def total_lag(self) -> int:
        return sum(o.lag for o in self.offsets)

    @property
    def topic_summaries(self) -> list[TopicSummary]:
        """Aggregate offsets into per-topic summaries."""
        grouped: dict[str, list[PartitionOffset]] = defaultdict(list)
        for o in self.offsets:
            grouped[o.topic].append(o)

        summaries: list[TopicSummary] = []
        for topic, parts in sorted(grouped.items()):
            summaries.append(
                TopicSummary(
                    topic=topic,
                    partitions=len(parts),
                    first_offset=min(p.first_offset for p in parts),
                    current_offset=sum(p.current_offset for p in parts),
                    end_offset=sum(p.end_offset for p in parts),
                    message_count=sum(
                        p.end_offset - p.first_offset for p in parts
                    ),
                    lag=sum(p.lag for p in parts),
                )
            )
        return summaries
