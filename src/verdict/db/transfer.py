"""Однократный перенос учебной SQLite-базы в пустую схему PostgreSQL.

Перед запуском остановить запись в исходную и целевую БД, применить Alembic
к целевой БД. Исходная база только читается. При конфликте откат всей вставки.
"""
from __future__ import annotations

import argparse
import os
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import URL, func, inspect, select, text
from sqlalchemy.engine import Engine

from .models import Base
from .repo import make_engine

TABLES = ("organizations", "reports", "report_transitions", "idempotency_keys", "findings")
ADVICE_TABLES = ("report_proposals", "proposal_decisions")


def copy_rows(source: Engine, target: Engine) -> dict[str, int]:
    counts: dict[str, int] = {}
    with source.connect() as src, target.begin() as dst:
        source_tables = set(inspect(src).get_table_names())
        target_tables = set(inspect(dst).get_table_names())
        present = source_tables.intersection(ADVICE_TABLES)
        if present and (present != set(ADVICE_TABLES) or not present <= target_tables):
            raise ValueError("неполная схема P8: перенос остановлен")
        tables = TABLES + (ADVICE_TABLES if present else ())
        # Ничего не перезаписываем. Справочник, который создаёт Alembic, допустим.
        for name in TABLES[1:] + tuple(n for n in ADVICE_TABLES if n in target_tables):
            table = Base.metadata.tables[name]
            if dst.scalar(select(func.count()).select_from(table)):
                raise ValueError(f"целевая таблица {name} не пуста")
        for name in tables:
            table = Base.metadata.tables[name]
            rows = [dict(row) for row in src.execute(select(table)).mappings()]
            if name == "organizations":
                existing = {row["id"]: dict(row) for row in dst.execute(select(table)).mappings()}
                for row in rows:
                    if row["id"] in existing:
                        if existing[row["id"]] != row:
                            raise ValueError("справочники организаций различаются")
                    else:
                        dst.execute(table.insert(), row)
            elif rows:
                # SQLite возвращает timestamp без TZ; в исходном проекте это UTC.
                if target.dialect.name == "postgresql":
                    for row in rows:
                        for key, value in row.items():
                            if isinstance(value, datetime) and value.tzinfo is None:
                                row[key] = value.replace(tzinfo=timezone.utc)
                dst.execute(table.insert(), rows)
            counts[name] = len(rows)

        if target.dialect.name == "postgresql":
            # После вставки явных PK следующая запись должна получить свободный ID.
            for name in ("report_transitions", "findings"):
                dst.execute(text(
                    f"SELECT setval(CAST(pg_get_serial_sequence(:table_name, 'id') AS regclass), "
                    f"COALESCE(MAX(id), 1), MAX(id) IS NOT NULL) FROM {name}"
                ), {"table_name": name})
    return counts


def transfer_sqlite(path: Path, target_url: str) -> dict[str, int]:
    if not path.is_file():
        raise ValueError("файл исходной SQLite-базы не найден")
    if not target_url.startswith("postgresql"):
        raise ValueError("VERDICT_DB должен указывать на PostgreSQL")
    source = make_engine(str(URL.create("sqlite", database=str(path.resolve()))))
    target = make_engine(target_url)
    try:
        return copy_rows(source, target)
    finally:
        source.dispose()
        target.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True, help="путь к старой SQLite-базе")
    args = parser.parse_args()
    target = os.environ.get("VERDICT_DB", "")
    print(transfer_sqlite(args.source, target))


if __name__ == "__main__":
    main()
