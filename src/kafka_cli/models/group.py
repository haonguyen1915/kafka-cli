"""Consumer group models."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class PartitionOffset(BaseModel):
    topic: str
    partition: int
    current_offset: int
    end_offset: int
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
