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
from app.core.config import settings


# Security scheme
security = HTTPBasic()


def get_kafka_admin_service() -> KafkaAdminService:
    """Get the Kafka Admin Service instance."""
    return kafka_admin_service


def get_schema_registry_service() -> SchemaRegistryService:
    """Get the Schema Registry Service instance."""
    return schema_registry_service





async def verify_credentials(credentials: HTTPBasicCredentials = Depends(security)) -> Dict[str, Any]:
    """Dependency to verify LDAP credentials or admin credentials"""
    
    # Check if user is trying to authenticate as admin with Kafka credentials
    # This allows admin users to bypass LDAP and use Kafka admin credentials
    if credentials.username in settings.get_admin_users:
        # Verify against Kafka admin credentials
        kafka_config = settings.get_default_cluster()
        if (credentials.username == kafka_config.sasl_username and 
            credentials.password == kafka_config.sasl_password):
            return {
                "username": credentials.username,
                "dn": f"admin:{credentials.username}",
                "attributes": {},
                "groups": ["admins"],
                "authenticated": True,
                "is_admin": True
            }
    
    # Otherwise, authenticate via LDAP
    try:
        user_info = ldap_authenticator.authenticate(credentials.username, credentials.password)
        return user_info
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=str(e),
        )

def is_admin(username: str) -> bool:
    """Check if a user is an admin."""
    return username in settings.get_admin_users
