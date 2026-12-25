from collections.abc import Awaitable, Callable

from aiip_kit.errors import (
    DependencyUnavailableError,
    NotAuthenticatedError,
    PermissionDeniedError,
    ProjectNotFoundError,
)
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from src.api.exc.content import Conflict, Missing, Stale
from src.core.targets.client import TargetMissing


class ApiErrorHandler:
    @classmethod
    def register(cls, app: FastAPI) -> None:
        for exc, status, code in (
            (Missing, 404, "not_found"),
            (TargetMissing, 404, "not_found"),
            (ProjectNotFoundError, 404, "not_found"),
            (Conflict, 409, "conflict"),
            (Stale, 412, "stale_version"),
            (NotAuthenticatedError, 401, "unauthenticated"),
            (PermissionDeniedError, 403, "permission_denied"),
            (DependencyUnavailableError, 503, "dependency_unavailable"),
        ):
            app.add_exception_handler(exc, cls._handler(status, code))

    @staticmethod
    def _handler(status: int, code: str) -> Callable[[Request, Exception], Awaitable[JSONResponse]]:
        async def respond(request: Request, exc: Exception) -> JSONResponse:
            return JSONResponse({"error": {"code": code, "message": str(exc)}}, status_code=status)

        return respond
