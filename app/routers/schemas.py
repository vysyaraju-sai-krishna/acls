"""
Schema Registry Router - Schema Management Endpoints

Provides REST API endpoints for managing schemas in Confluent Schema Registry with LDAP authentication.
"""

from typing import List, Dict, Any, Optional
from fastapi import APIRouter, Depends, HTTPException, Query, status, Body
from pydantic import BaseModel

from app.services.schema_registry import schema_registry_service, SchemaRegistryService
from app.core.dependencies import verify_credentials, is_admin
from app.core.exceptions import (
    SchemaRegistryError,
    SchemaNotFoundError,
    SchemaConflictError,
)
from app.schemas.schemas import (
    SchemaResponse,
    SchemaVersionResponse,
    CompatibilityCheckResponse,
    SchemaType,
)

router = APIRouter()


class RegisterSchemaRequest(BaseModel):
    """Request schema for registering a new schema"""
    schema: str
    schema_type: SchemaType = SchemaType.AVRO
    references: Optional[List[Dict[str, Any]]] = None


class CompatibilityCheckRequest(BaseModel):
    """Request schema for checking compatibility"""
    schema: str
    schema_type: SchemaType = SchemaType.AVRO


@router.get("/subjects", response_model=List[str])
async def list_subjects(
    prefix: Optional[str] = Query(None, description="Filter subjects by prefix"),
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
    """
    List all subjects in the Schema Registry.
    
    Requires LDAP authentication.
    """
    try:
        return await schema_registry_service.list_subjects(prefix=prefix)
    except SchemaRegistryError as e:
        raise HTTPException(
            status_code=500,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to list subjects: {str(e)}",
        )


@router.get("/subjects/{subject}/versions", response_model=SchemaVersionResponse)
async def get_schema_versions(
    subject: str,
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
    """
    Get all versions of a schema for a subject.
    
    Requires LDAP authentication.
    """
    try:
        return await schema_registry_service.get_schema_versions(subject=subject)
    except SchemaNotFoundError as e:
        raise HTTPException(
            status_code=404,
            detail=str(e),
        )
    except SchemaRegistryError as e:
        raise HTTPException(
            status_code=500,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get schema versions: {str(e)}",
        )


@router.get("/subjects/{subject}/versions/{version}")
async def get_schema(
    subject: str,
    version: str,
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
    """
    Get a specific schema version.
    
    Requires LDAP authentication.
    Version can be a number or 'latest'.
    """
    try:
        return await schema_registry_service.get_schema(
            subject=subject,
            version=version,
        )
    except SchemaNotFoundError as e:
        raise HTTPException(
            status_code=404,
            detail=str(e),
        )
    except SchemaRegistryError as e:
        raise HTTPException(
            status_code=500,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get schema: {str(e)}",
        )


@router.post("/subjects/{subject}/versions", response_model=SchemaResponse)
async def register_schema(
    subject: str,
    schema_request: RegisterSchemaRequest,
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
    """
    Register a new schema under a subject.
    
    Requires LDAP authentication.
    """
    try:
        return await schema_registry_service.register_schema(
            subject=subject,
            schema_str=schema_request.schema,
            schema_type=schema_request.schema_type,
            references=schema_request.references,
        )
    except SchemaConflictError as e:
        raise HTTPException(
            status_code=409,
            detail=str(e),
        )
    except SchemaRegistryError as e:
        raise HTTPException(
            status_code=500,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to register schema: {str(e)}",
        )


@router.delete("/subjects/{subject}")
async def delete_subject(
    subject: str,
    permanent: bool = Query(False, description="Permanently delete (hard delete)"),
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
    """
    Delete a subject and all its versions.
    
    Requires LDAP authentication and admin privileges.
    By default performs soft delete. Use permanent=true for hard delete.
    """
    username = user_info.get("username")
    
    if not is_admin(username):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only admins can delete subjects",
        )
    
    try:
        await schema_registry_service.delete_subject(
            subject=subject,
            permanent=permanent,
        )
        delete_type = "permanently deleted" if permanent else "deleted (soft)"
        return {"message": f"Subject '{subject}' {delete_type} successfully"}
    except SchemaNotFoundError as e:
        raise HTTPException(
            status_code=404,
            detail=str(e),
        )
    except SchemaRegistryError as e:
        raise HTTPException(
            status_code=500,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to delete subject: {str(e)}",
        )


@router.delete("/subjects/{subject}/versions/{version}")
async def delete_schema_version(
    subject: str,
    version: int,
    permanent: bool = Query(False, description="Permanently delete (hard delete)"),
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
    """
    Delete a specific schema version.
    
    Requires LDAP authentication and admin privileges.
    By default performs soft delete. Use permanent=true for hard delete.
    """
    username = user_info.get("username")
    
    if not is_admin(username):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only admins can delete schema versions",
        )
    
    try:
        await schema_registry_service.delete_schema_version(
            subject=subject,
            version=version,
            permanent=permanent,
        )
        delete_type = "permanently deleted" if permanent else "deleted (soft)"
        return {"message": f"Schema version {version} for subject '{subject}' {delete_type} successfully"}
    except SchemaNotFoundError as e:
        raise HTTPException(
            status_code=404,
            detail=str(e),
        )
    except SchemaRegistryError as e:
        raise HTTPException(
            status_code=500,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to delete schema version: {str(e)}",
        )


@router.post("/compatibility/subjects/{subject}/versions/{version}", response_model=CompatibilityCheckResponse)
async def check_compatibility(
    subject: str,
    version: str,
    compatibility_request: CompatibilityCheckRequest,
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
    """
    Check if a schema is compatible with an existing version.
    
    Requires LDAP authentication.
    Version can be a number or 'latest'.
    """
    try:
        return await schema_registry_service.check_compatibility(
            subject=subject,
            version=version,
            schema_str=compatibility_request.schema,
            schema_type=compatibility_request.schema_type,
        )
    except SchemaNotFoundError as e:
        raise HTTPException(
            status_code=404,
            detail=str(e),
        )
    except SchemaRegistryError as e:
        raise HTTPException(
            status_code=500,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to check compatibility: {str(e)}",
        )