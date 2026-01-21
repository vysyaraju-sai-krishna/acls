from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field


class ResourceType(str, Enum):
    TOPIC = "TOPIC"
    GROUP = "GROUP"
    CLUSTER = "CLUSTER"
    TRANSACTIONAL_ID = "TRANSACTIONAL_ID"
    DELEGATION_TOKEN = "DELEGATION_TOKEN"
    USER = "USER"
    ANY = "ANY"
    UNKNOWN = "UNKNOWN"


class PatternType(str, Enum):
    LITERAL = "LITERAL"
    PREFIXED = "PREFIXED"


class AclOperation(str, Enum):
    ALL = "ALL"
    READ = "READ"
    WRITE = "WRITE"
    CREATE = "CREATE"
    DELETE = "DELETE"
    ALTER = "ALTER"
    DESCRIBE = "DESCRIBE"



class AclPermissionType(str, Enum):
    ALLOW = "ALLOW"
    DENY = "DENY"



class AclResponse(BaseModel):
    resource_type: ResourceType = Field(..., description="Type of resource")
    resource_name: str = Field(..., description="Name of the resource")
    pattern_type: PatternType = Field(..., description="Pattern type for matching")
    principal: str = Field(..., description="Principal (e.g., 'User:alice')")
    host: str = Field(..., description="Host pattern (use '*' for all hosts)")
    operation: AclOperation = Field(..., description="ACL operation")
    permission_type: AclPermissionType = Field(..., description="Permission type (ALLOW/DENY)")
