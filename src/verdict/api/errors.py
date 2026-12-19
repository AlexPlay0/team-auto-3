"""Единый формат ошибок API: {code, message, details}.

Статусы по смыслу: ошибка клиента 4xx, сбой сервиса 5xx. Ошибки
валидации FastAPI тоже приводятся к единому формату. Никаких трасс,
путей и SQL наружу: неизвестное исключение логируется и становится
internal_error без деталей.
"""
from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from ..errors import DomainError

STATUS_BY_CODE = {
    "invalid_params": 400,
    "unknown_analyzer": 400,
    "organization_not_found": 404,
    "report_not_found": 404,
    "invalid_transition": 409,
    "idempotency_conflict": 409,
    "concurrent_update": 409,
    "too_few_reviews": 409,
    "source_unavailable": 503,
    "internal_error": 500,
    "report_not_finished": 409,
    "proposal_not_found": 404,
    "decision_conflict": 409,
    "invalid_advice": 502,
    "advice_timeout": 503,
    "advice_unavailable": 503,
}

INTERNAL_ONLY = {"analyzer_crashed"}  # наружу не отдаём ни имя, ни текст


def error_response(code: str, message: str, details: dict | None = None,
                   status: int | None = None) -> JSONResponse:
    return JSONResponse(
        status_code=status or STATUS_BY_CODE.get(code, 500),
        content={"code": code, "message": message, "details": details or {}},
    )


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(DomainError)
    async def domain_error(_request: Request, exc: DomainError):
        if exc.code in INTERNAL_ONLY:
            return error_response("internal_error", "внутренняя ошибка сервиса")
        details: dict = {}
        if exc.field:
            details["fields"] = {exc.field: str(exc)}
        if exc.from_state:
            details["from"] = exc.from_state
        if exc.to_state:
            details["to"] = exc.to_state
        return error_response(exc.code, str(exc), details)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_request: Request, exc: RequestValidationError):
        fields: dict[str, str] = {}
        for err in exc.errors():
            loc = ".".join(
                str(part) for part in err["loc"]
                if part not in ("body", "query", "header", "path")
            )
            fields[loc or "request"] = err["msg"]
        return error_response(
            "invalid_params", "неверные параметры запроса", {"fields": fields},
        )

    @app.exception_handler(Exception)
    async def unknown_error(_request: Request, exc: Exception):
        # Не пишем необработанные исключения: они могут содержать секреты.
        return error_response("internal_error", "внутренняя ошибка сервиса")
