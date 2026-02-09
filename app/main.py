"""
FastAPI Kafka Admin Service - Main Application Entry Point

This service provides a REST API for managing Kafka clusters including:
- ACLs: Manage access control lists for security
"""

from contextlib import asynccontextmanager
from typing import Dict, Any
from fastapi import FastAPI, Depends, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

from app.core.config import settings
from app.db.session import engine
from sqlalchemy import text
from app.core.handlers import register_exception_handlers
from app.core.ldap_auth import ldap_authenticator
from app.routers import acls, acl_requests


class LoginRequest(BaseModel):
    username: str
    password: str


class LoginResponse(BaseModel):
    message: str
    username: str
    groups: list
    authenticated: bool


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager for startup/shutdown events."""
    # Startup
    print(f"🚀 Starting {settings.app_name}...")
    from app.db.base import Base
    # engine import removed as it is already imported globally
    Base.metadata.create_all(bind=engine)
    yield
    # Shutdown
    print(f"👋 Shutting down {settings.app_name}...")


app = FastAPI(
    title=settings.app_name,
    description="REST API for Kafka cluster administration - ACLs",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)

# CORS Middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Register exception handlers
register_exception_handlers(app)

# Register routers
app.include_router(acls.router, prefix="/acls", tags=["ACLs"])
app.include_router(acl_requests.router, prefix="/acl-requests", tags=["ACL Requests"])


@app.get("/health", tags=["Health"])
async def health_check():
    """Health check endpoint with database status."""
    health_status = {
        "status": "healthy",
        "version": "1.0.0",
        "database": "unknown"
    }
    
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
            health_status["database"] = "connected"
    except Exception as e:
        health_status["status"] = "degraded"
        health_status["database"] = "disconnected"
        health_status["error"] = str(e)
    
    return health_status


@app.post("/login", response_model=LoginResponse, tags=["Authentication"])
async def login(login_request: LoginRequest):
    """
    Login endpoint using JSON body to verify LDAP credentials
    """
    try:
        user_info = ldap_authenticator.authenticate(login_request.username, login_request.password)
        return LoginResponse(
            message="Login successful",
            username=user_info["username"],
            groups=user_info["groups"],
            authenticated=True
        )
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail=str(e)
        )


@app.get("/", tags=["Root"])
async def root():
    """Root endpoint with API information."""
    return {
        "message": f"Welcome to {settings.app_name}",
        "docs": "/docs",
        "health": "/health"
    }
