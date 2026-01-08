"""
Schema Registry Service - Schema Management

Handles all Schema Registry operations:
- List subjects
- Get schema versions
- Register schemas (Avro, JSON, Protobuf)
- Delete subjects and versions
- Check schema compatibility

Uses HTTP client for Schema Registry REST API.
"""

import httpx
from typing import Optional

from app.core.config import settings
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


class SchemaRegistryService:
    """Service for managing schemas in Confluent Schema Registry."""
    
    def __init__(self):
        self._config = settings.get_schema_registry_config()
        self._base_url = self._config["url"].rstrip("/")
        self._auth = None
        
        if "basic.auth.user.info" in self._config:
            user_info = self._config["basic.auth.user.info"]
            username, password = user_info.split(":", 1)
            self._auth = (username, password)
    
    def _get_client(self) -> httpx.AsyncClient:
        """Create an HTTP client for Schema Registry."""
        return httpx.AsyncClient(
            base_url=self._base_url,
            auth=self._auth,
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
            timeout=30.0,
        )
    
    async def list_subjects(self, prefix: Optional[str] = None) -> list[str]:
        """List all subjects in the Schema Registry."""
        async with self._get_client() as client:
            try:
                response = await client.get("/subjects")
                response.raise_for_status()
                subjects = response.json()
                
                if prefix:
                    subjects = [s for s in subjects if s.startswith(prefix)]
                
                return sorted(subjects)
            except httpx.HTTPError as e:
                raise SchemaRegistryError(f"Failed to list subjects: {e}")
    
    async def get_schema_versions(self, subject: str) -> SchemaVersionResponse:
        """Get all versions of a schema for a subject."""
        async with self._get_client() as client:
            try:
                response = await client.get(f"/subjects/{subject}/versions")
                
                if response.status_code == 404:
                    raise SchemaNotFoundError(f"Subject '{subject}' not found")
                
                response.raise_for_status()
                versions = response.json()
                
                # Get latest schema details
                latest_response = await client.get(f"/subjects/{subject}/versions/latest")
                latest = latest_response.json() if latest_response.status_code == 200 else {}
                
                return SchemaVersionResponse(
                    subject=subject,
                    versions=versions,
                    latest_version=max(versions) if versions else None,
                    schema_type=latest.get("schemaType", "AVRO"),
                )
            except SchemaNotFoundError:
                raise
            except httpx.HTTPError as e:
                raise SchemaRegistryError(f"Failed to get schema versions: {e}")
    
    async def get_schema(self, subject: str, version: str):
        """Get a specific schema version."""
        async with self._get_client() as client:
            try:
                response = await client.get(f"/subjects/{subject}/versions/{version}")
                
                if response.status_code == 404:
                    raise SchemaNotFoundError(
                        f"Schema version '{version}' not found for subject '{subject}'"
                    )
                
                response.raise_for_status()
                return response.json()
            except SchemaNotFoundError:
                raise
            except httpx.HTTPError as e:
                raise SchemaRegistryError(f"Failed to get schema: {e}")
    
    async def register_schema(
        self,
        subject: str,
        schema_str: str,
        schema_type: SchemaType = SchemaType.AVRO,
        references: Optional[list] = None,
    ) -> SchemaResponse:
        """Register a new schema under a subject."""
        async with self._get_client() as client:
            try:
                payload = {
                    "schema": schema_str,
                    "schemaType": schema_type.value,
                }
                
                if references:
                    payload["references"] = references
                
                response = await client.post(
                    f"/subjects/{subject}/versions",
                    json=payload,
                )
                
                if response.status_code == 409:
                    raise SchemaConflictError(
                        f"Schema is incompatible with existing version"
                    )
                
                response.raise_for_status()
                result = response.json()
                
                return SchemaResponse(
                    subject=subject,
                    schema_id=result["id"],
                    version=None,  # Need to fetch version separately
                    schema_type=schema_type,
                )
            except (SchemaConflictError, SchemaNotFoundError):
                raise
            except httpx.HTTPError as e:
                raise SchemaRegistryError(f"Failed to register schema: {e}")
    
    async def delete_subject(
        self,
        subject: str,
        permanent: bool = False,
    ) -> None:
        """Delete a subject and all its versions."""
        async with self._get_client() as client:
            try:
                # Soft delete first
                response = await client.delete(f"/subjects/{subject}")
                
                if response.status_code == 404:
                    raise SchemaNotFoundError(f"Subject '{subject}' not found")
                
                response.raise_for_status()
                
                # Hard delete if permanent
                if permanent:
                    response = await client.delete(
                        f"/subjects/{subject}?permanent=true"
                    )
                    response.raise_for_status()
            except SchemaNotFoundError:
                raise
            except httpx.HTTPError as e:
                raise SchemaRegistryError(f"Failed to delete subject: {e}")
    
    async def delete_schema_version(
        self,
        subject: str,
        version: int,
        permanent: bool = False,
    ) -> None:
        """Delete a specific schema version."""
        async with self._get_client() as client:
            try:
                # Soft delete first
                response = await client.delete(f"/subjects/{subject}/versions/{version}")
                
                if response.status_code == 404:
                    raise SchemaNotFoundError(
                        f"Schema version {version} not found for subject '{subject}'"
                    )
                
                response.raise_for_status()
                
                # Hard delete if permanent
                if permanent:
                    response = await client.delete(
                        f"/subjects/{subject}/versions/{version}?permanent=true"
                    )
                    response.raise_for_status()
            except SchemaNotFoundError:
                raise
            except httpx.HTTPError as e:
                raise SchemaRegistryError(f"Failed to delete schema version: {e}")
    
    async def check_compatibility(
        self,
        subject: str,
        version: str,
        schema_str: str,
        schema_type: SchemaType = SchemaType.AVRO,
    ) -> CompatibilityCheckResponse:
        """Check if a schema is compatible with an existing version."""
        async with self._get_client() as client:
            try:
                payload = {
                    "schema": schema_str,
                    "schemaType": schema_type.value,
                }
                
                response = await client.post(
                    f"/compatibility/subjects/{subject}/versions/{version}",
                    json=payload,
                )
                
                if response.status_code == 404:
                    raise SchemaNotFoundError(
                        f"Schema version '{version}' not found for subject '{subject}'"
                    )
                
                response.raise_for_status()
                result = response.json()
                
                return CompatibilityCheckResponse(
                    is_compatible=result.get("is_compatible", False),
                    messages=result.get("messages", []),
                )
            except SchemaNotFoundError:
                raise
            except httpx.HTTPError as e:
                raise SchemaRegistryError(f"Failed to check compatibility: {e}")


# Singleton instance
schema_registry_service = SchemaRegistryService()
