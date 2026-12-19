"""Контракт docs/api/openapi.yaml совпадает с кодом: маршруты, методы, enum'ы.

Тела ошибок и их коды описаны в yaml и реализованы обработчиком
api/errors.py; здесь сверяется, что API не разошлся с контрактом
(чек-лист p4, пункт 1).
"""
import hashlib
import re
from pathlib import Path

import yaml

from verdict.api.app import build_dispatcher, create_app
from verdict.job import Job, JobStatus
from verdict.source import seed_organizations
from verdict.storage import InMemoryStore

CONTRACT = Path(__file__).resolve().parent.parent / "docs" / "api" / "openapi.yaml"
EXPECTED_PATHS = {
    "reports",
    "reports/{report_id}",
    "reports/{report_id}/cancel",
    "organizations",
    "health/live",
    "health/ready",
    "reports/{report_id}/advice",
    "reports/{report_id}/advice/{proposal_id}/decision",
}


class _MemoryApiStore(InMemoryStore):
    """In-memory хранилище с API-методами SqlStore."""

    def close(self) -> None:
        pass

    def organization_exists(self, organization_id: str) -> bool:
        return any(row["id"] == organization_id for row in seed_organizations())

    def create_with_key(self, job: Job, key: str, body_hash: str):
        existing = self.key_info(key)
        if existing is not None:
            return existing
        self._keys[key] = (job.id, body_hash)
        self.save(job)
        return None

    def find_organizations(self, name: str | None, city: str | None, limit: int):
        rows = [
            row for row in seed_organizations()
            if (name is None or name.lower() in row["name"].lower())
            and (city is None or city.lower() in row["city"].lower())
        ]
        return rows[:limit]


def test_routes_match_contract():
    with CONTRACT.open(encoding="utf-8") as fh:
        contract = yaml.safe_load(fh)

    schema = create_app(lambda: _MemoryApiStore(), dispatcher=build_dispatcher()).openapi()

    def routes(spec):
        return {
            (path.lstrip("/"), method.upper())
            for path, item in spec["paths"].items()
            for method in item
            if method in ("get", "post", "put", "patch", "delete")
        }

    contract_routes, app_routes = routes(contract), routes(schema)
    assert contract_routes == app_routes, f"разошлись: {contract_routes ^ app_routes}"
    assert {path for path, _ in contract_routes} == EXPECTED_PATHS


def test_enums_match_code():
    with CONTRACT.open(encoding="utf-8") as fh:
        contract = yaml.safe_load(fh)

    report = contract["components"]["schemas"]["Report"]
    status_enum = set(report["properties"]["status"]["enum"])
    assert status_enum == {status.value for status in JobStatus}

    reason_enum = set(report["properties"]["reason"]["enum"])
    written_by_core = {"too_few_reviews", "cancelled_by_client", "error",
                       "restart", "no_findings", "source_unavailable"}
    assert written_by_core <= reason_enum

    report_id_pattern = re.compile(
        contract["components"]["parameters"]["ReportId"]["schema"]["pattern"])
    sample = f"rep_{hashlib.sha256(b'x').hexdigest()[:10]}"
    assert report_id_pattern.fullmatch(sample), "паттерн не пропускает реальные id"
