from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.orm import Session
from typing import List, Dict, Any
from app.db.session import get_db
from app.models.acl_request import AclRequest, RequestStatus
from app.schemas.acl_requests import AclRequestCreate, AclRequestResponse, AclRequestUpdate
from app.core.dependencies import verify_credentials, is_admin, get_kafka_admin_service
from app.services.kafka_admin import KafkaAdminService
from app.schemas.acls import ResourceType, PatternType, AclOperation, AclPermissionType

router = APIRouter()

# create_acl_request removed - Use POST /acls/ instead

@router.get("/", response_model=List[AclRequestResponse])
def list_acl_requests(
    db: Session = Depends(get_db),
    user_info: Dict[str, Any] = Depends(verify_credentials)
):
    username = user_info.get("username")
    
    if is_admin(username):
        # Admin sees all requests
        return db.query(AclRequest).all()
    else:
        # User sees only their own requests
        return db.query(AclRequest).filter(AclRequest.username == username).all()

@router.put("/{request_id}/approve", response_model=AclRequestResponse)
async def approve_acl_request(
    request_id: int,
    db: Session = Depends(get_db),
    user_info: Dict[str, Any] = Depends(verify_credentials),
    kafka_service: KafkaAdminService = Depends(get_kafka_admin_service)
):
    username = user_info.get("username")
    if not is_admin(username):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Only admins can approve requests")
        
    acl_request = db.query(AclRequest).filter(AclRequest.id == request_id).first()
    if not acl_request:
        raise HTTPException(status_code=404, detail="Request not found")
    
    if acl_request.status == RequestStatus.APPROVED:
        return acl_request
        
    # Execute on Kafka
    try:
        if not acl_request.principal or not acl_request.host:
             raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST, 
                detail="Cannot auto-approve old requests without principal/host. User must re-submit."
            )
            
        if acl_request.operation == "POST":
            await kafka_service.create_acl(
                resource_type=ResourceType(acl_request.resource_type),
                resource_name=acl_request.resource_name,
                pattern_type=PatternType.LITERAL,
                principal=acl_request.principal,
                host=acl_request.host,
                operation=AclOperation(acl_request.kafka_operation) if acl_request.kafka_operation else AclOperation.ALL, # Default fallback if needed, though usually set
                permission_type=AclPermissionType(acl_request.permission_type)
            )
        elif acl_request.operation == "DELETE":
             await kafka_service.delete_acl(
                resource_type=ResourceType(acl_request.resource_type),
                resource_name=acl_request.resource_name,
                pattern_type=PatternType.LITERAL,
                principal=acl_request.principal,
                host=acl_request.host,
                operation=AclOperation(acl_request.kafka_operation) if acl_request.kafka_operation else AclOperation.ALL,
                permission_type=AclPermissionType(acl_request.permission_type)
            )
            
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to apply ACL to Kafka: {str(e)}")

    acl_request.status = RequestStatus.APPROVED
    acl_request.approved_by = username
    db.commit()
    db.refresh(acl_request)
    return acl_request

@router.put("/{request_id}/reject", response_model=AclRequestResponse)
def reject_acl_request(
    request_id: int,
    db: Session = Depends(get_db),
    user_info: Dict[str, Any] = Depends(verify_credentials)
):
    username = user_info.get("username")
    if not is_admin(username):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Only admins can reject requests")
        
    acl_request = db.query(AclRequest).filter(AclRequest.id == request_id).first()
    if not acl_request:
        raise HTTPException(status_code=404, detail="Request not found")
        
    acl_request.status = RequestStatus.REJECTED
    acl_request.approved_by = username # Track who rejected it
    db.commit()
    db.refresh(acl_request)
    return acl_request
