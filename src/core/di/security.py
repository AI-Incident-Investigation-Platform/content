from collections.abc import AsyncIterator

import httpx
from aiip_kit.access.checker import DragonflyAccessChecker
from aiip_kit.access.source import HttpAclSource
from aiip_kit.service_auth.jwks import JwksKeys
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from dishka import Provider, Scope, provide
from redis.asyncio import Redis

from src.core.config import cfg
from src.core.user_auth import JwtUserAuthenticator


class SecurityProvider(Provider):
    scope = Scope.APP

    @provide
    async def http(self) -> AsyncIterator[httpx.AsyncClient]:
        async with httpx.AsyncClient(timeout=cfg.service.access_http_timeout) as client:
            yield client

    @provide
    async def redis(self) -> AsyncIterator[Redis]:
        client = Redis.from_url(cfg.cache.url, decode_responses=True)
        try:
            yield client
        finally:
            await client.aclose()

    @provide
    def keys(self, http: httpx.AsyncClient) -> JwksKeys:
        return JwksKeys(http, f"{cfg.auth.url.rstrip('/')}/.well-known/jwks.json")

    @provide
    def tokens(self, http: httpx.AsyncClient) -> AuthServiceTokenProvider:
        return AuthServiceTokenProvider(
            http, cfg.auth.url, cfg.auth.client_id, cfg.auth.client_secret
        )

    @provide
    def access(
        self, http: httpx.AsyncClient, redis: Redis, tokens: AuthServiceTokenProvider
    ) -> DragonflyAccessChecker:
        source = HttpAclSource(
            http, cfg.projects.url, lambda: tokens.token("projects", ["projects.acl.read"])
        )
        return DragonflyAccessChecker(redis, source)

    @provide
    def authenticator(self, keys: JwksKeys, redis: Redis) -> JwtUserAuthenticator:
        return JwtUserAuthenticator(keys, redis)
