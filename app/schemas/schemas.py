"""
Pydantic Schemas for Schema Registry
"""

from enum import Enum
from typing import List, Optional, Any
from pydantic import BaseModel


class SchemaType(str, Enum):
    """Supported schema types"""
    AVRO = "AVRO"
    JSON = "JSON"
    PROTOBUF = "PROTOBUF"


class SchemaResponse(BaseModel):
    """Schema registration response"""
    subject: str
    schema_id: int
    version: Optional[int] = None
    schema_type: SchemaType


class SchemaVersionResponse(BaseModel):
    """Schema versions response"""
    subject: str
    versions: List[int]
    latest_version: Optional[int] = None
    schema_type: Optional[str] = "AVRO"


class CompatibilityCheckResponse(BaseModel):
    """Compatibility check response"""
    is_compatible: bool
    messages: List[str] = []
