from fastapi import APIRouter

router = APIRouter(
    prefix="/users",
    tags=["users"],
    responses={404: {"description": "Not found"}},
)

fake_users_db = {
    "johndoe": {"username": "johndoe"},
    "foo": {"username": "foo"},
}


@router.get("/")
async def read_users():
    return [{"username": "Rick"}, {"username": "Morty"}]


@router.get("/{username}")
async def read_user(username: str):
    if username in fake_users_db:
        return fake_users_db[username]
    return {"username": "unknown"}

