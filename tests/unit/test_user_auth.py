from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import uuid4

import jwt
import pytest
from aiip_kit.errors import DependencyUnavailableError, NotAuthenticatedError
from cryptography.hazmat.primitives.asymmetric import rsa
from redis.exceptions import ConnectionError as RedisConnectionError

from src.core.user_auth import JwtUserAuthenticator


@pytest.mark.asyncio
@pytest.mark.case(id="CNT-011")
async def test_auth_requires_signed_user_token_with_live_session() -> None:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)

    class Keys:
        async def get(self, kid: str):
            return key.public_key() if kid == "test-key" else None

    user_id, session_id = uuid4(), uuid4()
    claims = {
        "iss": "auth",
        "aud": "aiip",
        "sub": str(user_id),
        "sid": str(session_id),
        "iat": datetime.now(UTC),
        "exp": datetime.now(UTC) + timedelta(minutes=5),
    }
    token = jwt.encode(claims, key, algorithm="RS256", headers={"kid": "test-key"})
    sessions = AsyncMock()
    sessions.exists.return_value = 1
    authenticator = JwtUserAuthenticator(Keys(), sessions=sessions)
    principal = await authenticator.authenticate(f"Bearer {token}")
    assert principal.user_id == user_id
    assert principal.session_id == session_id

    wrong_audience = jwt.encode(
        {**claims, "aud": "content"}, key, algorithm="RS256", headers={"kid": "test-key"}
    )
    with pytest.raises(NotAuthenticatedError):
        await authenticator.authenticate(f"Bearer {wrong_audience}")
    sessions.exists.assert_awaited_once_with(f"auth:session:{session_id}")

    sessions.exists.return_value = 0
    with pytest.raises(NotAuthenticatedError):
        await authenticator.authenticate(f"Bearer {token}")
    sessions.exists.side_effect = RedisConnectionError()
    with pytest.raises(DependencyUnavailableError):
        await authenticator.authenticate(f"Bearer {token}")
