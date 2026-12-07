"""Consistent error responses.

Every error body has the same shape::

    {"error": {"code": "...", "message": "...", "details": ...}}
"""

from __future__ import annotations

import logging
from typing import Any

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import InterfaceError, OperationalError
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.services.errors import (
    ConflictError,
    DefinitionInvalidError,
    InputInvalidError,
    NotFoundError,
    ServiceError,
    TemporalStartFailedError,
    TemporalUnavailableError,
)

logger = logging.getLogger(__name__)

_STATUS_BY_ERROR: dict[type[ServiceError], int] = {
    NotFoundError: 404,
    DefinitionInvalidError: 422,
    InputInvalidError: 422,
    ConflictError: 409,
    TemporalUnavailableError: 503,
    TemporalStartFailedError: 503,
}

_HTTP_CODES = {
    400: "bad_request",
    403: "forbidden",
    404: "not_found",
    405: "method_not_allowed",
    413: "payload_too_large",
}


def error_response(
    status: int,
    code: str,
    message: str,
    details: Any = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    body = {"error": {"code": code, "message": message, "details": details}}
    return JSONResponse(jsonable_encoder(body), status_code=status, headers=headers)


def _status_for(err: ServiceError) -> int:
    for cls in type(err).__mro__:
        if cls in _STATUS_BY_ERROR:
            return _STATUS_BY_ERROR[cls]
    return 500


async def _service_error(_: Request, err: ServiceError) -> JSONResponse:
    status = _status_for(err)
    headers = {"Retry-After": "5"} if status == 503 else None
    return error_response(status, err.code, err.message, err.details, headers)


async def _validation_error(_: Request, err: RequestValidationError) -> JSONResponse:
    details = [
        {"loc": e.get("loc"), "type": e.get("type"), "message": e.get("msg")}
        for e in err.errors()
    ]
    return error_response(422, "request_validation_failed", "Invalid request", details)


async def _http_error(_: Request, err: StarletteHTTPException) -> JSONResponse:
    code = _HTTP_CODES.get(err.status_code, "http_error")
    return error_response(err.status_code, code, str(err.detail), headers=err.headers)


async def _database_error(_: Request, err: Exception) -> JSONResponse:
    logger.error("Database unavailable: %s", err)
    return error_response(
        503,
        "database_unavailable",
        "Database is unavailable",
        headers={"Retry-After": "5"},
    )


async def _unhandled_error(_: Request, err: Exception) -> JSONResponse:
    logger.exception("Unhandled error", exc_info=err)
    return error_response(500, "internal_error", "Internal server error")


def install_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(ServiceError, _service_error)
    app.add_exception_handler(RequestValidationError, _validation_error)
    app.add_exception_handler(StarletteHTTPException, _http_error)
    app.add_exception_handler(OperationalError, _database_error)
    app.add_exception_handler(InterfaceError, _database_error)
    app.add_exception_handler(ConnectionError, _database_error)
    app.add_exception_handler(Exception, _unhandled_error)
