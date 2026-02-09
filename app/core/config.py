"""
Configuration Layer - Multi-Cluster Support & Authentication

Supports:
- Multiple Kafka clusters with named configurations
- Authentication protocols: PLAINTEXT, SASL_PLAIN, SASL_SSL, OAUTHBEARER, LDAP
- Schema Registry configuration
"""

import json
from typing import Optional
from urllib.parse import quote_plus
from pydantic import field_validator
from pydantic_settings import BaseSettings


class KafkaClusterConfig:
    """Configuration for a single Kafka cluster."""
    
    def __init__(
        self,
        name: str,
        bootstrap_servers: str,
        security_protocol: str = "PLAINTEXT",
        sasl_mechanism: Optional[str] = None,
        sasl_username: Optional[str] = None,
        sasl_password: Optional[str] = None,
    ):
        self.name = name
        self.bootstrap_servers = bootstrap_servers
        self.security_protocol = security_protocol
        self.sasl_mechanism = sasl_mechanism
        self.sasl_username = sasl_username
        self.sasl_password = sasl_password
    
    def to_kafka_config(self) -> dict:
        """Convert to confluent-kafka compatible config dict."""
        config = {
            "bootstrap.servers": self.bootstrap_servers,
            "security.protocol": self.security_protocol,
        }
        
        if self.sasl_mechanism:
            config["sasl.mechanism"] = self.sasl_mechanism
        
        if self.sasl_username and self.sasl_password:
            config["sasl.username"] = self.sasl_username
            config["sasl.password"] = self.sasl_password
        
        return config

# this is exactly what confluent-kafka expects 
# {
#   "bootstrap.servers": "...",
#   "security.protocol": "...",
#   "sasl.mechanism": "...",
#   "sasl.username": "...",
#   "sasl.password": "..."
# }




class Settings(BaseSettings):
    """Application settings with environment variable support."""
    
    # Application
    app_name: str = "Kafka Admin Service"
    app_debug: bool = False
    
    # Default Kafka Cluster
    kafka_bootstrap_servers: str = "sainode1.infra.alephys.com:11092,sainode2.infra.alephys.com:11092,sainode3.infra.alephys.com:11092"
    kafka_security_protocol: str = "SASL_PLAINTEXT"
    kafka_sasl_mechanism: Optional[str] = "PLAIN"
    kafka_sasl_username: Optional[str] = "admin"
    kafka_sasl_password: Optional[str] = "admin-secret"
    
    # Multi-Cluster Configuration (JSON string)
    kafka_clusters: Optional[str] = None
    
    # Schema Registry
    schema_registry_url: str = "http://localhost:8081"
    schema_registry_username: Optional[str] = None
    schema_registry_password: Optional[str] = None

    # LDAP Configuration
    ldap_provider_url: str
    ldap_bind_dn: str
    ldap_bind_password: str
    ldap_user_search_base: str
    ldap_group_search_base: str
    ldap_user_name_attribute: str = "uid"
    ldap_group_object_class: str = "posixgroup"
    ldap_group_name_attribute: str = "cn"
    ldap_timeout: int = 3
    
    
    # Database Configuration (PostgreSQL)
    postgres_server: str = "localhost"
    postgres_user: str = "postgres"
    postgres_password: str = "postgres"
    postgres_db: str = "kafka_admin"
    postgres_port: int = 5432


    # Admin Users
    admin_users: str = "admin"

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        extra = "ignore"

    @property
    def get_admin_users(self) -> list[str]:
        """Get list of admin users."""
        if not self.admin_users:
            return ["admin"]
        return [u.strip() for u in self.admin_users.split(",")]

    @property
    def sqlalchemy_database_uri(self) -> str:
        """Construct SQLAlchemy database URI for PostgreSQL."""
        return (
            f"postgresql+psycopg2://{quote_plus(self.postgres_user)}:{quote_plus(self.postgres_password)}"
            f"@{self.postgres_server}:{self.postgres_port}/{self.postgres_db}"
        )
    
    def get_default_cluster(self) -> KafkaClusterConfig:
        """Get the default Kafka cluster configuration."""
        return KafkaClusterConfig(
            name="default",
            bootstrap_servers=self.kafka_bootstrap_servers,
            security_protocol=self.kafka_security_protocol,
            sasl_mechanism=self.kafka_sasl_mechanism,
            sasl_username=self.kafka_sasl_username,
            sasl_password=self.kafka_sasl_password,
        )
    
    def get_cluster(self, name: str = "default") -> KafkaClusterConfig:
        """Get a named cluster configuration."""
        if name == "default" or not self.kafka_clusters:
            return self.get_default_cluster()
        
        try:
            clusters = json.loads(self.kafka_clusters)
            if name in clusters:
                cluster_config = clusters[name]
                return KafkaClusterConfig(
                    name=name,
                    bootstrap_servers=cluster_config.get("bootstrap_servers", ""),
                    security_protocol=cluster_config.get("security_protocol", "PLAINTEXT"),
                    sasl_mechanism=cluster_config.get("sasl_mechanism"),
                    sasl_username=cluster_config.get("sasl_username"),
                    sasl_password=cluster_config.get("sasl_password"),
                )
        except json.JSONDecodeError:
            pass
        
        return self.get_default_cluster()
    
    def list_clusters(self) -> list[str]:
        """List all available cluster names."""
        clusters = ["default"]
        
        if self.kafka_clusters:
            try:
                parsed = json.loads(self.kafka_clusters)
                clusters.extend(parsed.keys())
            except json.JSONDecodeError:
                pass
        
        return clusters
    
    def get_schema_registry_config(self) -> dict:
        """Get Schema Registry configuration."""
        config = {"url": self.schema_registry_url}
        
        if self.schema_registry_username and self.schema_registry_password:
            config["basic.auth.user.info"] = (
                f"{self.schema_registry_username}:{self.schema_registry_password}"
            )
        
        return config


# Global settings instance
settings = Settings()
