"""Набор тестов P8.5: повторы, конкуренция и отказы."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, select
from sqlalchemy.orm import sessionmaker

from verdict.advice import MockAdviceTool
from verdict.api.app import BuiltInSource, create_app
from verdict.db.models import Base, Organization, ProposalDecision, ReportProposal
from verdict.db.repo import SqlStore, make_engine
from verdict.integrations.client import SourceUnavailable
from verdict.job import Job
from verdict.source import seed_organizations


class ControlledTool(MockAdviceTool):
    def __init__(self, mode="ok"):
        self.mode = mode
        self.calls = 0

    async def advise(self, context):
        self.calls += 1
        if self.mode == "timeout":
            await asyncio.sleep(1)
        data = await super().advise(context)
        if self.mode == "bad_action":
            data["action"] = "restart_job"
        elif self.mode == "bad_fact":
            data["evidence"] = [{"field": "status", "value": "failed"}]
        elif self.mode == "bad_confidence":
            data["confidence"] = 1.5
        elif self.mode == "auto_decision":
            data["decision"] = "accept"
        elif self.mode == "empty_evidence":
            data["evidence"] = []
        elif self.mode == "bool_confidence":
            data["confidence"] = True
        return data


class CountingSource:
    def __init__(self):
        self.calls = 0
        self.fail = False

    def get_reviews(self, organization_id):
        self.calls += 1
        if self.fail:
            raise SourceUnavailable("test source failure")
        return BuiltInSource().get_reviews(organization_id)


@pytest.fixture
def sessions(tmp_path):
    engine = make_engine(f"sqlite:///{tmp_path / 'advice.db'}")
    Base.metadata.create_all(engine)
    factory = sessionmaker(engine, expire_on_commit=False)
    with factory.begin() as session:
        session.add_all(Organization(**row) for row in seed_organizations())
    try:
        yield factory
    finally:
        engine.dispose()


def make_app(sessions, tool, source=None, timeout=8):
    return create_app(lambda: SqlStore(sessions()), source=source,
                      advice_tool=tool, advice_timeout=timeout)


def make_report(api):
    response = api.post("/reports", json={"organization_id": "htl_0000"},
                        headers={"Idempotency-Key": uuid4().hex})
    assert response.status_code == 201, response.text
    return "/reports/" + response.json()["id"]


def proposal(api, path):
    response = api.post(path + "/advice")
    assert response.status_code == 200, response.text
    return response.json()["proposal"]


@pytest.mark.parametrize("fail,choice,final,status", [
    (False, "accept", "accepted", "done"),
    (True, "reject", "rejected", "failed"),
])
def test_report_outcome_and_decision(sessions, fail, choice, final, status):
    source = CountingSource()
    source.fail = fail
    tool = ControlledTool()
    with TestClient(make_app(sessions, tool, source)) as api:
        path = make_report(api)
        original = api.get(path).json()
        assert original["status"] == status
        assert api.get(path + "/advice").json() == {"proposal": None}
        assert tool.calls == 0
        calls = source.calls
        assert calls == 1
        p = proposal(api, path)
        assert p["status"] == "pending" and p["decision"] is None
        assert p["action"] == ("check_source_manually" if fail else "review_verdict")
        r = api.post(f"{path}/advice/{p['id']}/decision",
                     json={"choice": choice, "comment": "Проверю отчёт вручную"})
        assert r.status_code == 200, r.text
        assert r.json()["proposal"]["status"] == final
        assert api.get(path + "/advice").json() == r.json()
        assert api.get(path).json() == original
        assert source.calls == calls
        assert tool.calls == 1


def test_active_and_unknown_report_do_not_call_tool(sessions):
    tool = ControlledTool()
    # Активный Job создаём после старта app: startup recovery помечает старые
    # незавершённые отчёты failed.
    with TestClient(make_app(sessions, tool)) as api:
        job = Job(organization_id="htl_0000")
        store = SqlStore(sessions())
        try:
            store.save(job)
        finally:
            store.close()
        r = api.post(f"/reports/{job.id}/advice")
        assert r.status_code == 409 and r.json()["code"] == "report_not_finished"
        r = api.post("/reports/rep_0000000000/advice")
        assert r.status_code == 404 and r.json()["code"] == "report_not_found"
        assert tool.calls == 0
        assert api.get(f"/reports/{job.id}/advice").json() == {"proposal": None}


@pytest.mark.parametrize("mode,status,code", [
    ("timeout", 503, "advice_timeout"),
    ("bad_action", 502, "invalid_advice"),
    ("bad_fact", 502, "invalid_advice"),
    ("bad_confidence", 502, "invalid_advice"),
    ("auto_decision", 502, "invalid_advice"),
    ("empty_evidence", 502, "invalid_advice"),
    ("bool_confidence", 502, "invalid_advice"),
])
def test_advice_refusal_and_recovery(sessions, mode, status, code):
    tool = ControlledTool(mode)
    source = CountingSource()
    with TestClient(make_app(sessions, tool, source, timeout=0.1)) as api:
        path = make_report(api)
        original = api.get(path).json()
        r = api.post(path + "/advice")
        assert r.status_code == status, r.text
        assert r.json()["code"] == code
        assert api.get(path + "/advice").json() == {"proposal": None}
        with sessions() as db:
            assert db.scalar(select(func.count()).select_from(ReportProposal)) == 0
            assert db.scalar(select(func.count()).select_from(ProposalDecision)) == 0
        tool.mode = "ok"
        p = proposal(api, path)
        assert p["status"] == "pending"
        assert p["decision"] is None
        # Кеширование: повторный POST возвращает то же предложение, не вызывая Tool.
        assert proposal(api, path) == p
        assert tool.calls == 2 and source.calls == 1
        assert api.get(path).json() == original


def test_lost_decision_response_and_exact_retry(sessions):
    with TestClient(make_app(sessions, ControlledTool())) as api:
        path = make_report(api)
        p = proposal(api, path)
        decision_path = f"{path}/advice/{p['id']}/decision"
        body = {"choice": "accept", "comment": "Проверю вручную"}
        # Первый запрос дошёл до сервера. Не используем его ответ.
        api.post(decision_path, json=body)
        saved = api.get(path + "/advice").json()["proposal"]
        assert saved["decision"] is not None
        repeated = api.post(decision_path, json=body)
        assert repeated.status_code == 200
        assert repeated.json()["proposal"] == saved
        assert saved["status"] == "accepted"
        changed = api.post(decision_path, json={"choice": "accept", "comment": "Другой комментарий"})
        assert changed.status_code == 409
        assert changed.json()["code"] == "decision_conflict"


def test_foreign_proposal_id_is_rejected(sessions):
    """Чужой proposal_id: 404 proposal_not_found, состояние обеих Job не меняется."""
    with TestClient(make_app(sessions, ControlledTool())) as api:
        path1 = make_report(api)
        path2 = make_report(api)
        p = proposal(api, path1)
        r = api.post(f"{path2}/advice/{p['id']}/decision",
                     json={"choice": "accept", "comment": "Проверка"})
        assert r.status_code == 404, r.text
        assert r.json()["code"] == "proposal_not_found"
        assert api.get(path2 + "/advice").json() == {"proposal": None}
        first = api.get(path1 + "/advice").json()["proposal"]
        assert first["status"] == "pending" and first["decision"] is None


@pytest.mark.parametrize("body", [
    {"choice": "approve", "comment": "Тест"},
    {"choice": "accept", "comment": "   "},
    {"choice": "accept", "comment": "Тест", "status": "done"},
])
def test_decision_body_validation(sessions, body):
    """Некорректное тело решения: 400 invalid_params, decision не сохраняется."""
    with TestClient(make_app(sessions, ControlledTool())) as api:
        path = make_report(api)
        p = proposal(api, path)
        r = api.post(f"{path}/advice/{p['id']}/decision", json=body)
        assert r.status_code == 400, r.text
        assert r.json()["code"] == "invalid_params"
        saved = api.get(path + "/advice").json()["proposal"]
        assert saved["decision"] is None


class SynchronizedTool(MockAdviceTool):
    def __init__(self):
        self.barrier = Barrier(2, timeout=5)

    async def advise(self, context):
        # Обе операции должны дойти до Tool до того, как любая сохранит предложение.
        await asyncio.to_thread(self.barrier.wait)
        return await super().advise(context)


def test_two_simultaneous_analyses_share_one_proposal(sessions):
    with TestClient(make_app(sessions, SynchronizedTool(), timeout=8)) as api:
        path = make_report(api)
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(api.post, path + "/advice") for _ in range(2)]
            results = [f.result(timeout=15) for f in futures]
        assert [r.status_code for r in results] == [200, 200], [r.text for r in results]
        assert results[0].json() == results[1].json()
        with sessions() as db:
            assert db.scalar(select(func.count()).select_from(ReportProposal)) == 1


def test_opposite_decisions_race(sessions, monkeypatch):
    barrier = Barrier(2, timeout=5)
    real_decide = SqlStore.decide_proposal

    def synchronized_decide(self, *args, **kwargs):
        # Только синхронизируем вход в настоящий метод. БД и результат не подменяем.
        barrier.wait()
        return real_decide(self, *args, **kwargs)

    with TestClient(make_app(sessions, ControlledTool())) as api:
        path = make_report(api)
        p = proposal(api, path)
        decision_path = f"{path}/advice/{p['id']}/decision"
        monkeypatch.setattr(SqlStore, "decide_proposal", synchronized_decide)
        with ThreadPoolExecutor(max_workers=2) as pool:
            a = pool.submit(api.post, decision_path, json={"choice": "accept", "comment": "Принято"})
            b = pool.submit(api.post, decision_path, json={"choice": "reject", "comment": "Отклонено"})
            results = [a.result(timeout=15), b.result(timeout=15)]
        assert sorted(r.status_code for r in results) == [200, 409], [r.text for r in results]
        winner = next(r for r in results if r.status_code == 200)
        loser = next(r for r in results if r.status_code == 409)
        assert loser.json()["code"] == "decision_conflict"
        assert api.get(path + "/advice").json() == winner.json()
        with sessions() as db:
            assert db.scalar(select(func.count()).select_from(ProposalDecision)) == 1
