import asyncio
from uuid import UUID

import httpx
from aiip_kit.errors import DependencyUnavailableError, NotAuthenticatedError, PermissionDeniedError
from opentelemetry import trace
from pydantic import BaseModel

from src.core.config import cfg


class TargetMissing(Exception):
    pass


class ProjectObject(BaseModel):
    id: UUID
    project_id: UUID


class TargetClient:
    """Проверка ссылок от имени пользователя; общий HTTP-пул не хранит его токен."""

    def __init__(self, http: httpx.AsyncClient, token: str) -> None:
        self._http = http
        self._token = token

    async def require_services(self, project_id: UUID, ids: list[UUID]) -> None:
        path = f"/internal/v1/projects/{project_id}/catalog/validate"
        request = httpx.Request(
            "POST",
            f"{cfg.projects.url.rstrip('/')}{path}",
            headers=self._headers(cookie=False),
            json={"kind": "service", "ids": [str(item) for item in ids]},
        )
        try:
            async with asyncio.timeout(cfg.service.access_http_timeout):
                response = await self._http.send(request, follow_redirects=False)
        except (httpx.HTTPError, TimeoutError) as exc:
            raise DependencyUnavailableError("projects") from exc
        if response.status_code == 404:
            raise TargetMissing
        if response.status_code != 204:
            raise DependencyUnavailableError("projects")

    async def require(self, project_id: UUID, kind: str, target_id: UUID) -> None:
        dependency = "incidents"
        try:
            async with asyncio.timeout(cfg.service.access_http_timeout):
                if kind == "review":
                    path = f"/internal/v1/projects/{project_id}/reviews/{target_id}"
                    response = await self._get(path, cookie=False)
                    if response.status_code == 403:
                        raise PermissionDeniedError("review.write")
                    if response.status_code != 204:
                        raise DependencyUnavailableError(dependency)
                    return
                if kind != "incident":
                    raise TargetMissing
                response = await self._get(f"/api/v1/incidents/{target_id}", cookie=True)
                if response.status_code == 403:
                    raise TargetMissing
                if response.status_code != 200:
                    raise DependencyUnavailableError(dependency)
                target = ProjectObject.model_validate_json(response.content)
                if target.id != target_id or target.project_id != project_id:
                    raise TargetMissing
        except (httpx.HTTPError, TimeoutError, ValueError) as exc:
            raise DependencyUnavailableError(dependency) from exc

    def _headers(self, *, cookie: bool) -> dict[str, str]:
        headers = (
            {"Cookie": f"access_token={self._token}"}
            if cookie
            else {"Authorization": f"Bearer {self._token}"}
        )
        context = trace.get_current_span().get_span_context()
        if context.is_valid:
            headers["X-Request-ID"] = f"{context.trace_id:032x}"
        return headers

    async def _get(self, path: str, *, cookie: bool) -> httpx.Response:
        request = httpx.Request(
            "GET", f"{cfg.incidents.url.rstrip('/')}{path}", headers=self._headers(cookie=cookie)
        )
        response = await self._http.send(request, follow_redirects=False)
        if response.status_code == 401:
            raise NotAuthenticatedError
        if response.status_code == 404:
            raise TargetMissing
        return response
