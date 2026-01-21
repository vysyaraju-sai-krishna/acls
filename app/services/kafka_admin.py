"""
Kafka Admin Service - Protocol-Agnostic Cluster Management

Handles all Kafka Admin Client operations:
- Topic management (create, alter, delete, describe)
- ACL management (create, delete, list)
- Cluster metadata retrieval

Supports multiple clusters and authentication protocols.
"""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from typing import Optional
from confluent_kafka.admin import (
    AdminClient,
    NewTopic,
    NewPartitions,
    ConfigResource,
    ResourceType as KafkaResourceType,
    AclBinding,
    AclBindingFilter,
    ResourcePatternType,
    AclOperation as KafkaAclOperation,
    AclPermissionType as KafkaAclPermissionType,
)

from app.core.config import settings, KafkaClusterConfig
from app.core.exceptions import (
    TopicNotFoundError,
    TopicAlreadyExistsError,
    KafkaAdminError,
    AclError,
)
#from app.schemas.topics import TopicResponse, TopicDetailResponse
from app.schemas.acls import (
    AclResponse,
    ResourceType,
    PatternType,
    AclOperation,
    AclPermissionType,
)


# Thread pool for blocking Kafka operations
_executor = ThreadPoolExecutor(max_workers=10)


class KafkaAdminService:
    """Service for managing Kafka clusters via Admin Client."""
    
    def __init__(self):
        self._clients: dict[str, AdminClient] = {}
    
    def _get_client(self, cluster: str = "default") -> AdminClient:
        """Get or create an AdminClient for the specified cluster."""
        if cluster not in self._clients:
            cluster_config = settings.get_cluster(cluster)
            self._clients[cluster] = AdminClient(cluster_config.to_kafka_config())
        return self._clients[cluster]
    
    async def _run_in_executor(self, func, *args, **kwargs):
        """Run a blocking function in a thread pool."""
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(_executor, lambda: func(*args, **kwargs))
    
    # ==================== TOPIC OPERATIONS ====================
    
    # async def list_topics(
    #     self,
    #     cluster: str = "default",
    #     include_internal: bool = False,
    # ) -> list[str]:
    #     """List all topics in the cluster."""
    #     client = self._get_client(cluster)
        
    #     def _list():
    #         metadata = client.list_topics(timeout=10)
    #         topics = list(metadata.topics.keys())
    #         if not include_internal:
    #             topics = [t for t in topics if not t.startswith("_")]
    #         return sorted(topics)
        
    #     return await self._run_in_executor(_list)
    
    # async def get_topic(
    #     self,
    #     name: str,
    #     cluster: str = "default",
    # ) -> TopicDetailResponse:
    #     """Get detailed information about a topic."""
    #     client = self._get_client(cluster)
        
    #     def _get():
    #         metadata = client.list_topics(topic=name, timeout=10)
            
    #         if name not in metadata.topics:
    #             raise TopicNotFoundError(f"Topic '{name}' not found")
            
    #         topic_metadata = metadata.topics[name]
    #         partitions = [
    #             {
    #                 "id": p.id,
    #                 "leader": p.leader,
    #                 "replicas": list(p.replicas),
    #                 "isrs": list(p.isrs),
    #             }
    #             for p in topic_metadata.partitions.values()
    #         ]
            
    #         # Get topic configuration
    #         resource = ConfigResource(KafkaResourceType.TOPIC, name)
    #         futures = client.describe_configs([resource])
    #         config = {}
    #         for res, future in futures.items():
    #             try:
    #                 conf = future.result()
    #                 config = {k: v.value for k, v in conf.items()}
    #             except Exception:
    #                 pass
            
    #         return TopicDetailResponse(
    #             name=name,
    #             num_partitions=len(partitions),
    #             replication_factor=len(partitions[0]["replicas"]) if partitions else 1,
    #             partitions=partitions,
    #             config=config,
    #         )
        
    #     return await self._run_in_executor(_get)
    
    # async def create_topic(
    #     self,
    #     name: str,
    #     num_partitions: int = 1,
    #     replication_factor: int = 1,
    #     config: Optional[dict] = None,
    #     cluster: str = "default",
    # ) -> TopicResponse:
    #     """Create a new topic."""
    #     client = self._get_client(cluster)
        
    #     def _create():
    #         new_topic = NewTopic(
    #             name,
    #             num_partitions=num_partitions,
    #             replication_factor=replication_factor,
    #             config=config or {},
    #         )
            
    #         futures = client.create_topics([new_topic])
            
    #         for topic, future in futures.items():
    #             try:
    #                 future.result()
    #             except Exception as e:
    #                 if "already exists" in str(e).lower():
    #                     raise TopicAlreadyExistsError(f"Topic '{name}' already exists")
    #                 raise KafkaAdminError(f"Failed to create topic: {e}")
            
    #         return TopicResponse(
    #             name=name,
    #             num_partitions=num_partitions,
    #             replication_factor=replication_factor,
    #             message=f"Topic '{name}' created successfully",
    #         )
        
    #     return await self._run_in_executor(_create)
    
    # async def alter_topic(
    #     self,
    #     name: str,
    #     num_partitions: Optional[int] = None,
    #     config: Optional[dict] = None,
    #     cluster: str = "default",
    # ) -> TopicResponse:
    #     """Alter topic configuration or partitions."""
    #     client = self._get_client(cluster)
        
    #     def _alter():
    #         # Check topic exists
    #         metadata = client.list_topics(topic=name, timeout=10)
    #         if name not in metadata.topics:
    #             raise TopicNotFoundError(f"Topic '{name}' not found")
            
    #         current_partitions = len(metadata.topics[name].partitions)
            
    #         # Increase partitions if requested
    #         if num_partitions and num_partitions > current_partitions:
    #             new_parts = NewPartitions(name, num_partitions)
    #             futures = client.create_partitions([new_parts])
    #             for topic, future in futures.items():
    #                 try:
    #                     future.result()
    #                 except Exception as e:
    #                     raise KafkaAdminError(f"Failed to alter partitions: {e}")
            
    #         # Update configuration
    #         if config:
    #             resource = ConfigResource(KafkaResourceType.TOPIC, name, config)
    #             futures = client.alter_configs([resource])
    #             for res, future in futures.items():
    #                 try:
    #                     future.result()
    #                 except Exception as e:
    #                     raise KafkaAdminError(f"Failed to alter config: {e}")
            
    #         return TopicResponse(
    #             name=name,
    #             num_partitions=num_partitions or current_partitions,
    #             replication_factor=1,  # Cannot change replication factor
    #             message=f"Topic '{name}' altered successfully",
    #         )
        
    #     return await self._run_in_executor(_alter)
    
    # async def delete_topic(
    #     self,
    #     name: str,
    #     cluster: str = "default",
    # ) -> None:
    #     """Delete a topic."""
    #     client = self._get_client(cluster)
        
    #     def _delete():
    #         futures = client.delete_topics([name])
            
    #         for topic, future in futures.items():
    #             try:
    #                 future.result()
    #             except Exception as e:
    #                 if "does not exist" in str(e).lower():
    #                     raise TopicNotFoundError(f"Topic '{name}' not found")
    #                 raise KafkaAdminError(f"Failed to delete topic: {e}")
        
    #     await self._run_in_executor(_delete)
    
    # ==================== ACL OPERATIONS ====================
    
    def _map_resource_type(self, resource_type: ResourceType) -> KafkaResourceType:
        """Map API resource type to Kafka resource type."""
        mapping = {
            ResourceType.TOPIC: KafkaResourceType.TOPIC,
            ResourceType.GROUP: KafkaResourceType.GROUP,
            ResourceType.CLUSTER: KafkaResourceType.BROKER,
        }
        return mapping.get(resource_type, KafkaResourceType.TOPIC)
    
    def _map_pattern_type(self, pattern_type: PatternType) -> ResourcePatternType:
        """Map API pattern type to Kafka pattern type."""
        mapping = {
            PatternType.LITERAL: ResourcePatternType.LITERAL,
            PatternType.PREFIXED: ResourcePatternType.PREFIXED,
            PatternType.ANY: ResourcePatternType.ANY,
            PatternType.MATCH: ResourcePatternType.MATCH,
        }
        return mapping.get(pattern_type, ResourcePatternType.LITERAL)
    
    def _map_operation(self, operation: AclOperation) -> KafkaAclOperation:
        """Map API operation to Kafka ACL operation."""
        mapping = {
            AclOperation.ALL: KafkaAclOperation.ALL,
            AclOperation.READ: KafkaAclOperation.READ,
            AclOperation.WRITE: KafkaAclOperation.WRITE,
            AclOperation.CREATE: KafkaAclOperation.CREATE,
            AclOperation.DELETE: KafkaAclOperation.DELETE,
            AclOperation.ALTER: KafkaAclOperation.ALTER,
            AclOperation.DESCRIBE: KafkaAclOperation.DESCRIBE,
            AclOperation.CLUSTER_ACTION: KafkaAclOperation.CLUSTER_ACTION,
            AclOperation.DESCRIBE_CONFIGS: KafkaAclOperation.DESCRIBE_CONFIGS,
            AclOperation.ALTER_CONFIGS: KafkaAclOperation.ALTER_CONFIGS,
            AclOperation.IDEMPOTENT_WRITE: KafkaAclOperation.IDEMPOTENT_WRITE,
        }
        return mapping.get(operation, KafkaAclOperation.ALL)
    
    def _map_permission_type(self, permission_type: AclPermissionType) -> KafkaAclPermissionType:
        """Map API permission type to Kafka permission type."""
        mapping = {
            AclPermissionType.ALLOW: KafkaAclPermissionType.ALLOW,
            AclPermissionType.DENY: KafkaAclPermissionType.DENY,
        }
        return mapping.get(permission_type, KafkaAclPermissionType.ALLOW)
    


    async def list_acls(
        self,
        cluster: str = "default",
        resource_type: Optional[ResourceType] = None,
        resource_name: Optional[str] = None,
        principal: Optional[str] = None,
    ) -> list[AclResponse]:
        """List ACLs with optional filters."""
        client = self._get_client(cluster)
        
        def _list():
            # Create filter
            print(f"DEBUG: Filtering ACLs with:")
            print(f"  - Resource Type: {self._map_resource_type(resource_type) if resource_type else KafkaResourceType.ANY}")
            print(f"  - Resource Name: {resource_name}")
            print(f"  - Principal: {principal}")

            filter_binding = AclBindingFilter(
                restype=self._map_resource_type(resource_type) if resource_type else KafkaResourceType.ANY,
                name=resource_name,
                resource_pattern_type=ResourcePatternType.ANY,
                principal=principal,
                host=None,
                operation=KafkaAclOperation.ANY,
                permission_type=KafkaAclPermissionType.ANY,
            )
            
            futures = client.describe_acls(filter_binding)
            
            try:
                acl_bindings = futures.result()
                return [
                    AclResponse(

                        resource_type=ResourceType.CLUSTER if acl.restype.name == "BROKER" else ResourceType(acl.restype.name),
                        resource_name=acl.name,
                        pattern_type=PatternType(acl.resource_pattern_type.name),
                        principal=acl.principal,
                        host=acl.host,
                        operation=AclOperation(acl.operation.name),
                        permission_type=AclPermissionType(acl.permission_type.name),
                    )
                    for acl in acl_bindings
                ]
            except Exception as e:
                raise AclError(f"Failed to list ACLs: {e}")
        
        return await self._run_in_executor(_list)
    
    async def create_acl(
        self,
        resource_type: ResourceType,
        resource_name: str,
        pattern_type: PatternType,
        principal: str,
        host: str,
        operation: AclOperation,
        permission_type: AclPermissionType,
        cluster: str = "default",
    ) -> AclResponse:
        """Create an ACL binding."""
        client = self._get_client(cluster)
        
        def _create():
            acl_binding = AclBinding(
                restype=self._map_resource_type(resource_type),
                name=resource_name,
                resource_pattern_type=self._map_pattern_type(pattern_type),
                principal=principal,
                host=host,
                operation=self._map_operation(operation),
                permission_type=self._map_permission_type(permission_type),
            )
            
            futures = client.create_acls([acl_binding])
            
            for acl, future in futures.items():
                try:
                    future.result()
                except Exception as e:
                    raise AclError(f"Failed to create ACL: {e}")
            
            return AclResponse(
                resource_type=resource_type,
                resource_name=resource_name,
                pattern_type=pattern_type,
                principal=principal,
                host=host,
                operation=operation,
                permission_type=permission_type,
            )
        
        return await self._run_in_executor(_create)
    
    async def delete_acl(
        self,
        resource_type: ResourceType,
        resource_name: str,
        pattern_type: PatternType,
        principal: str,
        host: str,
        operation: AclOperation,
        permission_type: AclPermissionType,
        cluster: str = "default",
    ) -> None:
        """Delete an ACL binding."""
        client = self._get_client(cluster)
        
        def _delete():
            acl_filter = AclBindingFilter(
                restype=self._map_resource_type(resource_type),
                name=resource_name,
                resource_pattern_type=self._map_pattern_type(pattern_type),
                principal=principal,
                host=host,
                operation=self._map_operation(operation),
                permission_type=self._map_permission_type(permission_type),
            )
            
            futures = client.delete_acls([acl_filter])
            
            for acl, future in futures.items():
                try:
                    future.result()
                except Exception as e:
                    raise AclError(f"Failed to delete ACL: {e}")
        
        await self._run_in_executor(_delete)


# Singleton instance
kafka_admin_service = KafkaAdminService()
