"""Доказательство 8.4 на отдельной тестовой БД и двух версиях приложения.

Запуск: python scripts/p8_migration_demo.py --previous-checkout <каталог P7>
По умолчанию создаёт временную SQLite; --database-url допускает только пустую
выделенную тестовую БД. Каждый этап HTTP работает в новом процессе.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

from sqlalchemy import create_engine, inspect

ROOT = Path(__file__).resolve().parents[1]
CLIENT = """
import json, sys
from fastapi.testclient import TestClient
from verdict.api.app import create_default_app

mode, report_id = sys.argv[1:3]
with TestClient(create_default_app()) as api:
    def checked(response, expected=200):
        assert response.status_code == expected, response.text
        return response.json()
    if mode == 'old_create':
        report_id = checked(api.post('/reports', json={'organization_id':'htl_0000'},
                           headers={'Idempotency-Key':'p8-migration-old-job'}), 201)['id']
        body = checked(api.get('/reports/' + report_id))
        assert body['status'] == 'done', body
        print(json.dumps({'report':body}, ensure_ascii=False))
    elif mode == 'new_write':
        old = checked(api.get('/reports/' + report_id))
        path = '/reports/' + report_id + '/advice'
        before = checked(api.get(path))
        assert before == {'proposal':None}
        proposal = checked(api.post(path))['proposal']
        assert proposal['status'] == 'pending' and proposal['decision'] is None
        decision_path = path + '/' + proposal['id'] + '/decision'
        body = {'choice':'accept', 'comment':'Проверю вердикт вручную'}
        accepted = checked(api.post(decision_path, json=body))['proposal']
        assert accepted['status'] == 'accepted'
        assert checked(api.post(decision_path, json=body))['proposal'] == accepted
        assert api.post(decision_path, json={'choice':'reject','comment':'Иное решение'}).status_code == 409
        assert checked(api.get('/reports/' + report_id)) == old
        print(json.dumps({'report':old, 'initial_proposal':before, 'pending':proposal,
                          'final':accepted}, ensure_ascii=False))
    elif mode == 'new_read':
        report = checked(api.get('/reports/' + report_id))
        proposal = checked(api.get('/reports/' + report_id + '/advice'))['proposal']
        print(json.dumps({'report':report, 'final':proposal}, ensure_ascii=False))
    elif mode == 'old_read':
        print(json.dumps({'report':checked(api.get('/reports/' + report_id))},
                         ensure_ascii=False))
"""


def environment(checkout: Path, url: str) -> dict[str, str]:
    env = dict(os.environ)
    env["VERDICT_DB"] = url
    env.pop("VERDICT_SOURCE_URL", None)  # Встроенный источник без сети.
    env["PYTHONPATH"] = os.pathsep.join([str(checkout / "src"), env.get("PYTHONPATH", "")])
    env["PYTHONIOENCODING"] = "utf-8"
    return env


def stage(checkout: Path, url: str, mode: str, report_id: str = "") -> dict:
    result = subprocess.run([sys.executable, "-c", CLIENT, mode, report_id],
                            cwd=checkout, env=environment(checkout, url),
                            text=True, encoding="utf-8", capture_output=True)
    if result.returncode:
        raise RuntimeError(f"этап {mode} не прошёл:\n{result.stdout}\n{result.stderr}")
    # Журнал приложения содержит свои строки JSON; наш результат — последняя.
    return json.loads(result.stdout.strip().splitlines()[-1])


def migrate(checkout: Path, url: str, revision: str) -> None:
    subprocess.run([sys.executable, "-m", "alembic", "upgrade", revision],
                   cwd=checkout, env=environment(checkout, url), check=True)


def demonstrate(previous: Path, url: str) -> None:
    engine = create_engine(url)
    try:
        if inspect(engine).get_table_names():
            raise ValueError("демонстрация допустима только на пустой тестовой БД")
    finally:
        engine.dispose()
    migrate(previous, url, "0001")
    old = stage(previous, url, "old_create")["report"]
    report_id = old["id"]
    migrate(ROOT, url, "head")
    written = stage(ROOT, url, "new_write", report_id)
    restored = stage(ROOT, url, "new_read", report_id)
    legacy = stage(previous, url, "old_read", report_id)["report"]
    assert old == written["report"] == restored["report"] == legacy
    assert written["final"] == restored["final"]
    print(json.dumps({
        "database": url.split(":", 1)[0],
        "migration": "0001 -> 0002",
        "report_id": report_id,
        "old_status": old["status"],
        "old_verdict": old["verdict"],
        "initial_proposal": written["initial_proposal"],
        "pending": written["pending"],
        "decision_after_restart": restored["final"]["decision"],
        "same_proposal_id": restored["final"]["id"] == written["pending"]["id"],
        "same_old_client_response": True,
        "same_decision_and_time_after_restart": True,
        "exact_repeat_ok": True,
        "opposite_decision_conflict": True,
    }, ensure_ascii=False, indent=2))
    print("P8_MIGRATION_OK")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous-checkout", required=True, type=Path)
    parser.add_argument("--database-url")
    args = parser.parse_args()
    previous = args.previous_checkout.resolve()
    if not (previous / "src/verdict/api/app.py").is_file():
        parser.error("нужна локальная копия предыдущей версии P7")
    if args.database_url:
        demonstrate(previous, args.database_url)
    else:
        with tempfile.TemporaryDirectory() as directory:
            demonstrate(previous, f"sqlite:///{Path(directory) / 'p8_demo.db'}")


if __name__ == "__main__":
    main()
