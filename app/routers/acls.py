from typing import List
 
from fastapi import APIRouter, HTTPException, Query
 
from app.services.kafka_admin import kafka_admin_service
from app.core.exceptions import AclError, KafkaConnectionError,AclPermissionDeniedError,AclNotFoundError
from app.schemas.acls import AclResponse, ResourceType, AclOperation, AclPermissionType,PatternType
from app.core.dependencies import verify_credentials
from fastapi import Depends
from typing import Dict, Any
 
router = APIRouter()
 
 
@router.get("/", response_model=List[AclResponse])
async def list_acls(
    cluster: str = Query("default", description="Cluster identifier"),
    resource_type: ResourceType | None = Query(None, description="Filter by resource type"),
    resource_name: str | None = Query(None, description="Filter by resource name"),
    principal: str | None = Query(None, description="Filter by principal"),
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
 
    try:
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
        print(f"CRITICAL ERROR: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}",
        )
 
 
@router.post("/", response_model=AclResponse)
async def create_acl(
    resource_type: ResourceType,
    resource_name: str,
    principal: str,
    operation: AclOperation,
    permission_type: AclPermissionType,
    cluster: str = Query("default", description="Cluster identifier"),
    user_info: Dict[str, Any] = Depends(verify_credentials),
):
    try:
        print("resource_type", resource_type)
        print("resource_name", resource_name)
        print("principal", principal)
        print("operation", operation)
        print("permission_type", permission_type)
 
        return await kafka_admin_service.create_acl(
            resource_type=resource_type,
            resource_name=resource_name,
            pattern_type=PatternType.LITERAL,
            principal=principal,
            host="*",
            operation=operation,
            permission_type=permission_type,
            cluster=cluster
        )
 
    except KafkaConnectionError as e:
        raise HTTPException(
            status_code=e.status_code,
            detail={
                "error_code": e.error_code,
                "message": e.message,
                "details": e.details
            },
        )
    except AclPermissionDeniedError as e:
        raise HTTPException(
            status_code=e.status_code,
            detail=e.error_code
        )
    except TypeError as e:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid input type: {str(e)}"
        )
    except ValueError as e:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid input value: {str(e)}"
        )
    except AclError as e:
        raise HTTPException(
            status_code=e.status_code,
            detail=e.error_code
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )
 
 
 
 
@router.delete("/")
async def delete_acl(
    resource_type: ResourceType,
    resource_name:str,
    principal: str,
    operation: AclOperation,
    permission_type:AclPermissionType,
    user_info: Dict[str, Any] = Depends(verify_credentials)
):
 
    try:
        print("resource_type", resource_type)
        print("resource_name", resource_name)
        print("principal", principal)
        print("operation", operation)
        print("permission_type", permission_type)
 
        await kafka_admin_service.delete_acl(
            resource_type=resource_type,
            resource_name=resource_name,
            pattern_type=PatternType.LITERAL,
            principal=principal,
            host="*",
            operation=operation,
            permission_type=permission_type,
            cluster="default"
        )
 
        return {"message": "ACL deleted successfully"}
 
   
    except KafkaConnectionError as e:
        raise HTTPException(
            status_code=e.status_code,
            detail={
                "error_code": e.error_code,
                "message": e.message,
                "details": e.details
            },
        )
 
 
    except AclPermissionDeniedError as e:
        raise HTTPException(
            status_code=e.status_code,
            detail=e.error_code
        )
 
    except AclNotFoundError as e:
        raise HTTPException(
            status_code=e.status_code,
            detail=e.error_code
        )
 
   
    except AclError as e:
        raise HTTPException(
            status_code=e.status_code,
            detail=e.error_code
        )
 
   
    except ValueError as e:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid value: {str(e)}"
        )
    except TypeError as e:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid input type: {str(e)}"
        )
 
   
    except TimeoutError:
        raise HTTPException(
            status_code=504,
            detail="Kafka request timed out while deleting ACL"
        )
 
   
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Internal server error: {str(e)}"
        )