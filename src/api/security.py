from typing import Annotated

from aiip_kit.access.model import Principal
from dishka.integrations.fastapi import FromDishka, inject
from fastapi import Depends, Header

from src.core.user_auth import JwtUserAuthenticator


@inject
async def current_user(
    authenticator: FromDishka[JwtUserAuthenticator],
    authorization: str | None = Header(default=None),
) -> Principal:
    return await authenticator.authenticate(authorization)


type CurrentUser = Annotated[Principal, Depends(current_user)]
