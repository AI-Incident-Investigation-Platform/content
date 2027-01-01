from aiip_kit.errors import DependencyUnavailableError
from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeout
from sqlalchemy import text
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncEngine

router = APIRouter(route_class=DishkaRoute)


@router.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/ready")
async def ready(engine: FromDishka[AsyncEngine], redis: FromDishka[Redis]) -> dict[str, str]:
    try:
        async with engine.connect() as connection:
            await connection.execute(text("SELECT 1"))
    except PoolTimeout as exc:
        raise DependencyUnavailableError("PostgreSQL") from exc
    try:
        if not await redis.ping():
            raise DependencyUnavailableError("Dragonfly")
    except (RedisConnectionError, RedisTimeout) as exc:
        raise DependencyUnavailableError("Dragonfly") from exc
    return {"status": "ok"}
