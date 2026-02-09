"""
Topics Router - Kafka Topic Management Endpoints

Provides REST API endpoints for managing Kafka topics with LDAP authentication.
"""

from typing import List, Dict, Any
from fastapi import APIRouter, Depends, HTTPException, Query, status

from app.services.kafka_admin import kafka_admin_service, KafkaAdminService
from app.core.dependencies import verify_credentials, is_admin
from app.core.exceptions import (
    TopicNotFoundError,
    TopicAlreadyExistsError,
    KafkaAdminError,
)
from app.schemas.topics import (
    TopicResponse,
    TopicDetailResponse,
    TopicCreateRequest,
    TopicAlterRequest,
)

router = APIRouter()


@router.get("/", response_model=List[str])
async def list_topics(
    cluster: str = Query("default", description="Cluster identifier"),
    include_internal: bool = Query(False, description="Include internal topics"),
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
    """
    List all topics in the cluster.
    
    Requires LDAP authentication.
    """
    try:
        return await kafka_admin_service.list_topics(
            cluster=cluster,
            include_internal=include_internal,
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to list topics: {str(e)}",
        )


@router.get("/{name}", response_model=TopicDetailResponse)
async def get_topic(
    name: str,
    cluster: str = Query("default", description="Cluster identifier"),
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
    """
    Get detailed information about a specific topic.
    
    Requires LDAP authentication.
    """
    try:
        return await kafka_admin_service.get_topic(
            name=name,
            cluster=cluster,
        )
    except TopicNotFoundError as e:
        raise HTTPException(
            status_code=404,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to get topic: {str(e)}",
        )


@router.post("/", response_model=TopicResponse)
async def create_topic(
    topic_request: TopicCreateRequest,
    cluster: str = Query("default", description="Cluster identifier"),
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
    """
    Create a new topic.
    
    Requires LDAP authentication and admin privileges.
    """
    username = user_info.get("username")
    
    if not is_admin(username):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only admins can create topics",
        )
    
    try:
        return await kafka_admin_service.create_topic(
            name=topic_request.name,
            num_partitions=topic_request.num_partitions,
            replication_factor=topic_request.replication_factor,
            config=topic_request.config,
            cluster=cluster,
        )
    except TopicAlreadyExistsError as e:
        raise HTTPException(
            status_code=409,
            detail=str(e),
        )
    except KafkaAdminError as e:
        raise HTTPException(
            status_code=500,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to create topic: {str(e)}",
        )


@router.put("/{name}", response_model=TopicResponse)
async def alter_topic(
    name: str,
    topic_request: TopicAlterRequest,
    cluster: str = Query("default", description="Cluster identifier"),
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
    """
    Alter topic configuration or increase partitions.
    
    Requires LDAP authentication and admin privileges.
    Note: Partition count can only be increased, not decreased.
    """
    username = user_info.get("username")
    
    if not is_admin(username):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only admins can alter topics",
        )
    
    try:
        return await kafka_admin_service.alter_topic(
            name=name,
            num_partitions=topic_request.num_partitions,
            config=topic_request.config,
            cluster=cluster,
        )
    except TopicNotFoundError as e:
        raise HTTPException(
            status_code=404,
            detail=str(e),
        )
    except KafkaAdminError as e:
        raise HTTPException(
            status_code=500,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to alter topic: {str(e)}",
        )


@router.delete("/{name}")
async def delete_topic(
    name: str,
    cluster: str = Query("default", description="Cluster identifier"),
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
    """
    Delete a topic.
    
    Requires LDAP authentication and admin privileges.
    """
    username = user_info.get("username")
    
    if not is_admin(username):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only admins can delete topics",
        )
    
    try:
        await kafka_admin_service.delete_topic(
            name=name,
            cluster=cluster,
        )
        return {"message": f"Topic '{name}' deleted successfully"}
    except TopicNotFoundError as e:
        raise HTTPException(
            status_code=404,
            detail=str(e),
        )
    except KafkaAdminError as e:
        raise HTTPException(
            status_code=500,
            detail=str(e),
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to delete topic: {str(e)}",
        )
