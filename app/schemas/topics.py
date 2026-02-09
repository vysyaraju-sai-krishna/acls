"""
Topic Schemas - Pydantic models for Kafka topic operations
"""

from typing import Optional
from pydantic import BaseModel, Field


class TopicResponse(BaseModel):
    """Response model for topic operations."""
    name: str = Field(..., description="Topic name")
    num_partitions: int = Field(..., description="Number of partitions")
    replication_factor: int = Field(..., description="Replication factor")
    message: Optional[str] = Field(None, description="Operation result message")


class TopicDetailResponse(BaseModel):
    """Detailed topic information including partitions and configuration."""
    name: str = Field(..., description="Topic name")
    num_partitions: int = Field(..., description="Number of partitions")
    replication_factor: int = Field(..., description="Replication factor")
    partitions: list[dict] = Field(default_factory=list, description="Partition details")
    config: dict[str, str] = Field(default_factory=dict, description="Topic configuration")


class TopicCreateRequest(BaseModel):
    """Request model for creating a new topic."""
    name: str = Field(..., description="Topic name")
    num_partitions: int = Field(1, ge=1, description="Number of partitions")
    replication_factor: int = Field(1, ge=1, description="Replication factor")
    config: Optional[dict[str, str]] = Field(None, description="Topic configuration")


class TopicAlterRequest(BaseModel):
    """Request model for altering an existing topic."""
    num_partitions: Optional[int] = Field(None, ge=1, description="New number of partitions (can only increase)")
    config: Optional[dict[str, str]] = Field(None, description="Topic configuration to update")
