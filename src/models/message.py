"""Message models for produce/consume."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field


class MessageHeader(BaseModel):
    key: str
    value: str


class ProduceMessage(BaseModel):
    value: str | bytes
    key: str | None = None
    headers: list[MessageHeader] = Field(default_factory=list)
    partition: int | None = None


class ConsumedMessage(BaseModel):
    topic: str
    partition: int
    offset: int
    key: str | None = None
    value: str | None = None
    headers: list[MessageHeader] = Field(default_factory=list)
    timestamp: datetime | None = None
    timestamp_type: str | None = None


class DeliveryReport(BaseModel):
    topic: str
    partition: int
    offset: int
    success: bool
    error: str | None = None


class ProduceReport(BaseModel):
    total: int = 0
    delivered: int = 0
    failed: int = 0
    errors: list[str] = Field(default_factory=list)
