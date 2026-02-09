from pydantic import BaseModel
from typing import Optional
from datetime import datetime
from enum import Enum
from app.schemas.acls import ResourceType, AclOperation

class RequestStatus(str, Enum):
    PENDING = "PENDING"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"

class ApiOperation(str, Enum):
    GET = "GET"
    POST = "POST"
    DELETE = "DELETE"

class AclRequestBase(BaseModel):
    operation: ApiOperation
    kafka_operation: Optional[str] = None
    permission_type: Optional[str] = None
    resource_type: ResourceType
    resource_name: str
    principal: Optional[str] = None
    host: Optional[str] = "*"

class AclRequestCreate(AclRequestBase):
    pass

class AclRequestUpdate(BaseModel):
    status: RequestStatus

class AclRequestResponse(AclRequestBase):
    id: int
    username: str
    status: RequestStatus
    created_at: datetime
    approved_by: Optional[str] = None

    class Config:
        from_attributes = True
