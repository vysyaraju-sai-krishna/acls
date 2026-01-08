"""
Dependencies - FastAPI Dependency Injection

Provides dependency injection for services and cluster selection.
"""

from app.services.kafka_admin import kafka_admin_service, KafkaAdminService
from app.services.schema_registry import schema_registry_service, SchemaRegistryService


def get_kafka_admin_service() -> KafkaAdminService:
    """Get the Kafka Admin Service instance."""
    return kafka_admin_service


def get_schema_registry_service() -> SchemaRegistryService:
    """Get the Schema Registry Service instance."""
    return schema_registry_service
