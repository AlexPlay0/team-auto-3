"""HTTP-операции P8: анализ, чтение предложения, решение оператора."""
from __future__ import annotations

from datetime import datetime
from typing import Literal

from anyio import from_thread
from fastapi import Depends, FastAPI
from pydantic import BaseModel, ConfigDict, Field, field_validator

from ..advice import Action, AdviceTool, FactValue, build_context, request_advice
from ..db.repo import SqlStore
from ..errors import DomainError


class EvidenceOut(BaseModel):
    field: str
    value: FactValue


class DecisionIn(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    choice: Literal["accept", "reject"]
    comment: str = Field(min_length=1, max_length=2000)

    @field_validator("comment")
    @classmethod
    def nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("комментарий не может быть пустым")
        # Не нормализуем: повтор обязан содержать точно тот же комментарий.
        return value


class DecisionOut(BaseModel):
    choice: Literal["accept", "reject"]
    comment: str
    decided_at: datetime


class ProposalOut(BaseModel):
    id: str
    report_id: str
    action: Action
    reason: str
    evidence: list[EvidenceOut]
    confidence: float
    created_at: datetime
    status: Literal["pending", "accepted", "rejected"]
    decision: DecisionOut | None


class AdviceOut(BaseModel):
    proposal: ProposalOut | None


def register_advice_routes(app: FastAPI, get_store, tool: AdviceTool, timeout: float) -> None:
    def existing_job(store: SqlStore, report_id: str):
        job = store.get(report_id)
        if job is None:
            raise DomainError("отчёт не найден", code="report_not_found")
        return job

    @app.post("/reports/{report_id}/advice", response_model=AdviceOut)
    def analyze_report(report_id: str, store: SqlStore = Depends(get_store)):
        job = existing_job(store, report_id)
        context = build_context(job)  # проверка конечного состояния до Tool
        saved = store.get_proposal(report_id)
        if saved is not None:
            return {"proposal": saved}
        # Синхронный обработчик и отдельная SQL-сессия на запрос;
        # async-контракт Tool вызывается в event loop, БД не держит транзакцию.
        advice = from_thread.run(request_advice, tool, context, timeout)
        return {"proposal": store.save_proposal(report_id, advice)}

    @app.get("/reports/{report_id}/advice", response_model=AdviceOut)
    def read_advice(report_id: str, store: SqlStore = Depends(get_store)):
        existing_job(store, report_id)
        return {"proposal": store.get_proposal(report_id)}

    @app.post("/reports/{report_id}/advice/{proposal_id}/decision", response_model=AdviceOut)
    def decide_advice(report_id: str, proposal_id: str, body: DecisionIn,
                      store: SqlStore = Depends(get_store)):
        existing_job(store, report_id)
        return {"proposal": store.decide_proposal(report_id, proposal_id, body.choice, body.comment)}
