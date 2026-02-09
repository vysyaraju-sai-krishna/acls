from typing import List
 
from fastapi import APIRouter, HTTPException, Query
 
from app.services.kafka_admin import kafka_admin_service
from app.core.exceptions import AclError, KafkaConnectionError,AclPermissionDeniedError,AclNotFoundError
from app.schemas.acls import AclResponse, ResourceType, AclOperation, AclPermissionType,PatternType
from app.core.config import settings
from app.core.dependencies import verify_credentials, is_admin
from fastapi import Depends
from typing import Dict, Any

from app.models.acl_request import AclRequest, RequestStatus
from app.db.session import get_db
from sqlalchemy.orm import Session
from fastapi import status

router = APIRouter()

def check_permission(
    username: str, 
    operation: str, 
    resource_type: str, 
    resource_name: str, 
    db: Session,
    kafka_operation: str = None,
    permission_type: str = None,
    principal: str = None,
    host: str = "*"
):
    if is_admin(username):
        return
    
    # Check for APPROVED permission with granular details
    # Allow ANY or ALL to satisfy specific requests
    query = db.query(AclRequest).filter(
        AclRequest.username == username,
        AclRequest.resource_type == resource_type,
        AclRequest.resource_name == resource_name,
        AclRequest.status == RequestStatus.APPROVED
    )
    
    # Optimization: Fetch all approved requests for this resource and check in code
    # This handles complex OR logic better than multiple DB queries
    approved_requests = query.all()
    
    for req in approved_requests:
        # Check operation (API level)
        if req.operation != operation:
            continue
            
        # Check Kafka operation
        if kafka_operation:
            if req.kafka_operation == "ANY" or req.kafka_operation == "ALL" or req.kafka_operation == kafka_operation:
                pass
            else:
                continue
        
        # Check permission type
        if permission_type:
             if req.permission_type == permission_type:
                 pass
             else:
                 continue
                 
        # If we get here, we found a matching permission
        return

    # Check for any existing request (PENDING or REJECTED) to avoid duplicates
    request_query = db.query(AclRequest).filter(
        AclRequest.username == username,
        AclRequest.operation == operation,
        AclRequest.resource_type == resource_type,
        AclRequest.resource_name == resource_name,
         AclRequest.status.in_([RequestStatus.PENDING, RequestStatus.REJECTED])
    )

    if kafka_operation:
        request_query = request_query.filter(AclRequest.kafka_operation == kafka_operation)
    if permission_type:
        request_query = request_query.filter(AclRequest.permission_type == permission_type)

    existing_request = request_query.first()

    if existing_request:
        if existing_request.status == RequestStatus.PENDING:
             detail_msg = f"Permission denied. A request is already PENDING for {operation} on {resource_type} {resource_name}"
             if kafka_operation:
                 detail_msg += f" (Kafka Op: {kafka_operation})"
             detail_msg += ". Please wait for admin approval."
             
             raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=detail_msg
            )
        elif existing_request.status == RequestStatus.REJECTED:
             raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Permission denied. Your request was REJECTED by admin."
            )
    
    # No request exists, create one automatically
    new_request = AclRequest(
        username=username,
        operation=operation,
        kafka_operation=kafka_operation,
        permission_type=permission_type,
        resource_type=resource_type,
        resource_name=resource_name,
        principal=principal,
        host=host,
        status=RequestStatus.PENDING
    )
    db.add(new_request)
    db.commit()
    db.refresh(new_request)

    detail_msg = f"Permission requested. An approval request has been automatically submitted for {operation} on {resource_type} {resource_name}"
    if kafka_operation:
        detail_msg += f" (Kafka Op: {kafka_operation})"
    detail_msg += ". Please wait for admin approval."

    raise HTTPException(
        status_code=status.HTTP_202_ACCEPTED, 
        detail=detail_msg
    )

 
 
@router.get("/", response_model=List[AclResponse])
async def list_acls(
    cluster: str = Query("default", description="Cluster identifier"),
    resource_type: ResourceType | None = Query(None, description="Filter by resource type"),
    resource_name: str | None = Query(None, description="Filter by resource name"),
    principal: str | None = Query(None, description="Filter by principal"),
    user_info: Dict[str, Any] = Depends(verify_credentials),
    db: Session = Depends(get_db),
):
    username = user_info.get("username")
    
    # Permission check
    # For listing, if user is not admin:
    # 1. If checking their own principal, allow.
    # 2. If checking a resource, enforce resource permission.
    if not is_admin(username):
        # Check if user is listing their own ACLs
        is_own_principal = False
        if principal and (principal == f"User:{username}" or principal == username):
            is_own_principal = True
            
        if is_own_principal:
            # Allow listing own ACLs without resource constraints
            pass
        elif not resource_type or not resource_name:
             raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Non-admin users must specify resource_type and resource_name, or filter by their own principal, to view ACLs"
            )
        else:
            # Check if user has ANY approved permission for this resource (READ, WRITE, etc.)
            # If they have access to touch it, they should be able to see it.
            any_permission = db.query(AclRequest).filter(
                AclRequest.username == username,
                AclRequest.resource_type == resource_type.value,
                AclRequest.resource_name == resource_name,
                AclRequest.status == RequestStatus.APPROVED
            ).first()

            if not any_permission:
                # Fallback 1: Check if user has ANY actual ACLs on this resource in Kafka
                # This covers cases where ACLs were created manually or via POST without a corresponding DB record
                try:
                    user_principal = f"User:{username}"
                    existing_user_acls = await kafka_admin_service.list_acls(
                        cluster=cluster,
                        resource_type=resource_type,
                        resource_name=resource_name,
                        principal=user_principal
                    )
                    if existing_user_acls:
                        # User has permissions on this resource, allow them to view it
                        pass
                    else:
                        # Fallback 2: Strict check (triggers auto-request for GET/DESCRIBE)
                        check_permission(username, "GET", resource_type.value, resource_name, db, kafka_operation="DESCRIBE", permission_type="ALLOW")
                except Exception:
                    # If Kafka check fails, fall back to strict check
                    check_permission(username, "GET", resource_type.value, resource_name, db, kafka_operation="DESCRIBE", permission_type="ALLOW")

 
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
    db: Session = Depends(get_db),
):
    username = user_info.get("username")
    check_permission(
        username, 
        "POST", 
        resource_type.value, 
        resource_name, 
        db, 
        kafka_operation=operation.value, 
        permission_type=permission_type.value,
        principal=principal,
        host="*"
    )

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
    user_info: Dict[str, Any] = Depends(verify_credentials),
    db: Session = Depends(get_db),
):
    username = user_info.get("username")
    check_permission(
        username, 
        "DELETE", 
        resource_type.value, 
        resource_name, 
        db, 
        kafka_operation=operation.value, 
        permission_type=permission_type.value,
        principal=principal,
        host="*"
    )

 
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