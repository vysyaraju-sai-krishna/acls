"""
Dependencies - FastAPI Dependency Injection

Provides dependency injection for services and cluster selection.
"""

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from typing import Dict, Any

from app.services.kafka_admin import kafka_admin_service, KafkaAdminService
from app.services.schema_registry import schema_registry_service, SchemaRegistryService
from app.core.ldap_auth import ldap_authenticator


# Security scheme
security = HTTPBasic()


def get_kafka_admin_service() -> KafkaAdminService:
    """Get the Kafka Admin Service instance."""
    return kafka_admin_service


def get_schema_registry_service() -> SchemaRegistryService:
    """Get the Schema Registry Service instance."""
    return schema_registry_service


async def verify_credentials(credentials: HTTPBasicCredentials = Depends(security)) -> Dict[str, Any]:
    """Dependency to verify LDAP credentials"""
    try:
        user_info = ldap_authenticator.authenticate(credentials.username, credentials.password)
        return user_info
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=str(e),
        )
