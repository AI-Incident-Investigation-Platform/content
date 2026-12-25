from typing import Annotated

import httpx
from aiip_kit.access.model import Principal
from aiip_kit.errors import NotAuthenticatedError
from aiip_kit.service_auth.verifier import bearer
from dishka.integrations.fastapi import FromDishka, inject
from fastapi import Cookie, Depends, Header, HTTPException, Request

from src.core.config import cfg
from src.core.targets.client import TargetClient
from src.core.user_auth import JwtUserAuthenticator


async def user_authorization(
    request: Request,
    authorization: str | None = Header(default=None),
    access_token: str | None = Cookie(default=None),
) -> str | None:
    if authorization is None and access_token:
        if (
            request.method in {"POST", "PUT", "PATCH", "DELETE"}
            and request.headers.get("origin") not in cfg.service.allowed_origins
        ):
            raise HTTPException(403, "security.origin_forbidden")
        authorization = f"Bearer {access_token}"
    return authorization


type Authorization = Annotated[str | None, Depends(user_authorization)]


@inject
async def current_user(
    authenticator: FromDishka[JwtUserAuthenticator], authorization: Authorization
) -> Principal:
    return await authenticator.authenticate(authorization)


type CurrentUser = Annotated[Principal, Depends(current_user)]


@inject
async def user_targets(
    http: FromDishka[httpx.AsyncClient], authorization: Authorization, _: CurrentUser
) -> TargetClient:
    token = bearer(authorization)
    if token is None:
        raise NotAuthenticatedError
    return TargetClient(http, token)


type UserTargets = Annotated[TargetClient, Depends(user_targets)]
