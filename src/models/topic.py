"""Topic models."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class PartitionInfo(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: int
    leader: int
    replicas: list[int] = Field(default_factory=list)
    isr: list[int] = Field(default_factory=list)
    earliest_offset: int | None = None
    latest_offset: int | None = None


class TopicConfigEntry(BaseModel):
    name: str
    value: str
    is_default: bool = True
    source: str = "DEFAULT_CONFIG"


class TopicInfo(BaseModel):
    model_config = ConfigDict(extra="ignore")

    name: str
    partitions: int
    replication_factor: int
    is_internal: bool = False


class TopicDetail(BaseModel):
    model_config = ConfigDict(extra="ignore")

    name: str
    partitions: list[PartitionInfo] = Field(default_factory=list)
    configs: list[TopicConfigEntry] = Field(default_factory=list)
    is_internal: bool = False

    @property
    def partition_count(self) -> int:
        return len(self.partitions)

    @property
    def replication_factor(self) -> int:
        if self.partitions:
            return len(self.partitions[0].replicas)
        return 0
