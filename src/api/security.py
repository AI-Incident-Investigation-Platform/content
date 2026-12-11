from typing import Annotated

from aiip_kit.access.model import Principal
from dishka.integrations.fastapi import FromDishka, inject
from fastapi import Cookie, Depends, Header, HTTPException, Request

from src.core.config import cfg
from src.core.user_auth import JwtUserAuthenticator


@inject
async def current_user(
    request: Request,
    authenticator: FromDishka[JwtUserAuthenticator],
    authorization: str | None = Header(default=None),
    access_token: str | None = Cookie(default=None),
) -> Principal:
    if authorization is None and access_token:
        if (
            request.method in {"POST", "PUT", "PATCH", "DELETE"}
            and request.headers.get("origin") not in cfg.service.allowed_origins
        ):
            raise HTTPException(403, "security.origin_forbidden")
        authorization = f"Bearer {access_token}"
    return await authenticator.authenticate(authorization)


type CurrentUser = Annotated[Principal, Depends(current_user)]
