"""P8: изолированный Tool рекомендации и проверка недоверенного результата."""
from __future__ import annotations

import asyncio
import math
from typing import Literal, Protocol, TypeAlias

from .errors import DomainError
from .job import Job

Action = Literal["review_verdict", "review_incomplete_data", "check_source_manually", "manual_review"]
FactValue: TypeAlias = str | int | float | None
Context: TypeAlias = dict[str, FactValue]
ACTIONS = {"review_verdict", "review_incomplete_data", "check_source_manually", "manual_review"}
REASONS = {"too_few_reviews", "source_unavailable", "cancelled_by_client",
           "error", "restart", "no_findings"}


class AdviceTool(Protocol):
    async def advise(self, context: Context) -> object:
        """Только локальный асинхронный анализ контекста; никаких действий."""


def _number(value: object, low: float, high: float) -> bool:
    # bool является подклассом int, но не является числом контракта.
    return type(value) in (int, float) and low <= value <= high and math.isfinite(value)


def build_context(job: Job) -> Context:
    if not job.finished:
        raise DomainError("анализ доступен только для завершённого отчёта", code="report_not_finished")
    context: Context = {
        "status": job.status.value,
        "reason_code": job.reason if job.reason in REASONS else None,
    }
    verdict = job.verdict or {}
    for field, low, high in (
        ("rating_total", 1, 5),
        ("negative_share", 0, 1),
        ("missing_share", 0, 1),
    ):
        value = verdict.get(field)
        if _number(value, low, high):
            context[field] = value
    count = verdict.get("suspicious_count")
    if type(count) is int and 0 <= count <= 2**53 - 1:
        context["suspicious_count"] = count
    return context


class MockAdviceTool:
    async def advise(self, context: Context) -> object:
        status = context["status"]
        if status == "done":
            action, reason = "review_verdict", "Отчёт готов; проверьте рассчитанный вердикт."
        elif status in ("partial", "insufficient"):
            action, reason = "review_incomplete_data", "Данные неполны; нужна ручная проверка."
        elif context["reason_code"] == "source_unavailable":
            action, reason = "check_source_manually", "Источник недоступен; проверьте его вручную."
        else:
            action, reason = "manual_review", "Разберите исход завершённого отчёта вручную."
        evidence = [{"field": "status", "value": status}]
        if context["reason_code"] is not None:
            evidence.append({"field": "reason_code", "value": context["reason_code"]})
        return {"action": action, "reason": reason, "evidence": evidence, "confidence": 0.8}


def invalid_advice() -> DomainError:
    # Не возвращаем клиенту или журналу сырой ответ Tool.
    return DomainError("ответ агента не прошёл проверку", code="invalid_advice")


def validate_advice(raw: object, context: Context) -> dict:
    if not isinstance(raw, dict) or set(raw) != {"action", "reason", "evidence", "confidence"}:
        raise invalid_advice()
    action, reason, evidence, confidence = (
        raw["action"], raw["reason"], raw["evidence"], raw["confidence"]
    )
    if not isinstance(action, str) or action not in ACTIONS:
        raise invalid_advice()
    if not isinstance(reason, str) or not reason.strip() or len(reason) > 500:
        raise invalid_advice()
    if not _number(confidence, 0, 1):
        raise invalid_advice()
    if not isinstance(evidence, list) or not 1 <= len(evidence) <= len(context):
        raise invalid_advice()
    seen: set[str] = set()
    verified = []
    for fact in evidence:
        if not isinstance(fact, dict) or set(fact) != {"field", "value"}:
            raise invalid_advice()
        field, value = fact["field"], fact["value"]
        if not isinstance(field, str) or field not in context or field in seen:
            raise invalid_advice()
        expected = context[field]
        if type(value) is not type(expected) or value != expected:
            raise invalid_advice()
        seen.add(field)
        verified.append({"field": field, "value": expected})
    return {"action": action, "reason": reason.strip(), "evidence": verified,
            "confidence": float(confidence)}


async def request_advice(tool: AdviceTool, context: Context, timeout: float = 1.0) -> dict:
    """Ограничение времени для асинхронного Tool, поддерживающего отмену."""
    try:
        raw = await asyncio.wait_for(tool.advise(dict(context)), timeout=timeout)
    except TimeoutError:
        raise DomainError("истекло время ожидания агента", code="advice_timeout") from None
    except Exception:
        raise DomainError("агент недоступен", code="advice_unavailable") from None
    return validate_advice(raw, context)
