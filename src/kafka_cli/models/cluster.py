"""Cluster metadata models."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class BrokerInfo(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: int
    host: str
    port: int
    rack: str | None = None


class ClusterMetadata(BaseModel):
    model_config = ConfigDict(extra="ignore")

    cluster_id: str
    controller_id: int
    brokers: list[BrokerInfo] = Field(default_factory=list)
    topic_count: int = 0
    total_partitions: int = 0
