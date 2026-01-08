"""
FastAPI Kafka Admin Service - Main Application Entry Point

This service provides a REST API for managing Kafka clusters including:
- Topics: Create, alter, delete, and list topics
- ACLs: Manage access control lists for security
- Schemas: Register and manage schemas in Schema Registry
"""

from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.core.config import settings
from app.core.handlers import register_exception_handlers
from app.routers import topics, acls, schemas


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan manager for startup/shutdown events."""
    # Startup
    print(f"🚀 Starting {settings.app_name}...")
    yield
    # Shutdown
    print(f"👋 Shutting down {settings.app_name}...")


app = FastAPI(
    title=settings.app_name,
    description="REST API for Kafka cluster administration - Topics, ACLs, and Schemas",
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
# app.include_router(topics.router, prefix="/topics", tags=["Topics"])
# app.include_router(acls.router, prefix="/acls", tags=["ACLs"])
# app.include_router(schemas.router, prefix="/schemas", tags=["Schemas"])


@app.get("/health", tags=["Health"])
async def health_check():
    """Health check endpoint."""
    return {
        "status": "healthy",
        "service": settings.app_name,
        "version": "1.0.0"
    }


@app.get("/", tags=["Root"])
async def root():
    """Root endpoint with API information."""
    return {
        "message": f"Welcome to {settings.app_name}",
        "docs": "/docs",
        "health": "/health"
    }
