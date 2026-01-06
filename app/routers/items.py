from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import Optional

router = APIRouter(
    prefix="/items",
    tags=["items"],
    responses={404: {"description": "Not found"}},
)


class Item(BaseModel):
    name: str
    description: Optional[str] = None
    price: float
    tax: Optional[float]= None

@router.get("/")
async def read_items():
    return [{"name": "Foo"}]


@router.get("/{item_id}")
async def read_item(item_id: str):
    if item_id == "foo":
        return {"item_id": item_id, "name": "Foo"}
    raise HTTPException(status_code=404, detail="Item not found")


@router.put("/{item_id}")
async def update_item(item_id: str, item: Item):
    return {"item_name": item.name, "item_id": item_id}

