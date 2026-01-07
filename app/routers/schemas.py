from typing import Optional
from fastapi import APIRouter,Depends,Query


router = APIRouter()


@router.get("/subjects")
async def list_subjects():
    return "subjects"