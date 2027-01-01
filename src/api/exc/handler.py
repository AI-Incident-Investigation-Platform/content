import logging
from collections.abc import Awaitable, Callable

from aiip_kit.errors import (
    DependencyUnavailableError,
    NotAuthenticatedError,
    PermissionDeniedError,
    ProjectNotFoundError,
)
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeout

from src.api.exc.content import Conflict, Missing, Stale
from src.core.targets.client import TargetMissing

log = logging.getLogger(__name__)


class ApiErrorHandler:
    @classmethod
    def register(cls, app: FastAPI) -> None:
        app.add_exception_handler(SQLAlchemyError, cls._database)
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
    async def _database(request: Request, exc: Exception) -> JSONResponse:
        # 55P03 бывает и при явном NOWAIT. У ошибки COMMIT нет SQL-оператора.
        busy = isinstance(exc, PoolTimeout) or (
            isinstance(exc, DBAPIError)
            and getattr(exc.orig, "sqlstate", None) == "55P03"
            and not exc.connection_invalidated
            and exc.statement is not None
            and "NOWAIT" not in exc.statement.upper()
        )
        name = type(exc).__name__
        log.log(
            logging.WARNING if busy else logging.ERROR,
            "Ошибка базы данных: %s",
            name,
            extra={"event": "http.database_error", "error_type": name},
        )
        if busy:
            return JSONResponse(
                {"error": {"code": "dependency_unavailable", "message": "База данных занята"}},
                status_code=503,
            )
        return JSONResponse(
            {"error": {"code": "internal_error", "message": "Внутренняя ошибка"}},
            status_code=500,
        )

    @staticmethod
    def _handler(status: int, code: str) -> Callable[[Request, Exception], Awaitable[JSONResponse]]:
        async def respond(request: Request, exc: Exception) -> JSONResponse:
            return JSONResponse({"error": {"code": code, "message": str(exc)}}, status_code=status)

        return respond
