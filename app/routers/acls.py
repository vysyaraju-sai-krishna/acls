from typing import List

from fastapi import APIRouter, HTTPException, Query

from app.services.kafka_admin import kafka_admin_service
from app.core.exceptions import AclError, KafkaConnectionError
from app.schemas.acls import AclResponse, ResourceType

router = APIRouter()


@router.get("/", response_model=List[AclResponse])
async def list_acls(
    cluster: str = Query("default", description="Cluster identifier"),
    resource_type: ResourceType | None = Query(None, description="Filter by resource type"),
    resource_name: str | None = Query(None, description="Filter by resource name"),
    principal: str | None = Query(None, description="Filter by principal"),
):
    """
    List ACLs for the Kafka cluster with optional filtering.
    """
    try:
        # Pass raw values to the service. The service handles the CLUSTER -> BROKER mapping.
        print("cluster", cluster)
        print("resource_type", resource_type)
        print("resource_name", resource_name)
        print("principal", principal)

        
        return await kafka_admin_service.list_acls(
            cluster=cluster,
            resource_type=resource_type,
            resource_name=resource_name,
            principal=principal,
        )

    except KafkaConnectionError as e:
        raise HTTPException(
            status_code=e.status_code,
            detail=f"Connection Error: {e.message}",
        )

    except AclError as e:
        raise HTTPException(
            status_code=e.status_code,
            detail=f"ACL Error: {e.message}",
        )

    except Exception as e:
        import traceback
        traceback.print_exc()
        print(f"CRITICAL ERROR: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}",
        )