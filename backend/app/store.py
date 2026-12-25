"""Stockage simple des fiches et des rapports (SQLite, bibliothèque standard)."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Store:
    def __init__(self, db_path: Path) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        # check_same_thread=False : FastAPI sert les requêtes depuis des
        # threads différents de celui qui a créé l'application.
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS fiches (
                app_id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                history_url TEXT NOT NULL,
                status TEXT NOT NULL,
                error TEXT,
                solution TEXT,
                analyzed_at TEXT NOT NULL,
                report_date TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS reports (
                date TEXT PRIMARY KEY,
                generated_at TEXT NOT NULL,
                fiche_count INTEGER NOT NULL,
                ok_count INTEGER NOT NULL,
                error_count INTEGER NOT NULL
            );
            """
        )
        self._conn.commit()

    def upsert_fiches(self, fiches: list[dict], report_date: str) -> None:
        now = _now()
        self._conn.executemany(
            """
            INSERT INTO fiches (app_id, name, history_url, status, error, solution, analyzed_at, report_date)
            VALUES (:app_id, :name, :history_url, :status, :error, :solution, :analyzed_at, :report_date)
            ON CONFLICT(app_id) DO UPDATE SET
                name=excluded.name, history_url=excluded.history_url, status=excluded.status,
                error=excluded.error, solution=excluded.solution,
                analyzed_at=excluded.analyzed_at, report_date=excluded.report_date
            """,
            [{**f, "analyzed_at": now, "report_date": report_date} for f in fiches],
        )
        self._conn.commit()

    def list_fiches(self, status: str | None = None, report_date: str | None = None) -> list[dict]:
        query = "SELECT * FROM fiches"
        conditions, params = [], []
        if status is not None:
            conditions.append("status = ?")
            params.append(status)
        if report_date is not None:
            conditions.append("report_date = ?")
            params.append(report_date)
        if conditions:
            query += " WHERE " + " AND ".join(conditions)
        query += " ORDER BY report_date DESC, name"
        return [dict(row) for row in self._conn.execute(query, params)]

    def get_fiche(self, app_id: str) -> dict | None:
        row = self._conn.execute("SELECT * FROM fiches WHERE app_id = ?", (app_id,)).fetchone()
        return dict(row) if row else None

    def save_report(self, date: str, fiche_count: int, ok_count: int, error_count: int) -> None:
        self._conn.execute(
            """
            INSERT INTO reports (date, generated_at, fiche_count, ok_count, error_count)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(date) DO UPDATE SET
                generated_at=excluded.generated_at, fiche_count=excluded.fiche_count,
                ok_count=excluded.ok_count, error_count=excluded.error_count
            """,
            (date, _now(), fiche_count, ok_count, error_count),
        )
        self._conn.commit()

    def list_reports(self) -> list[dict]:
        return [dict(row) for row in self._conn.execute("SELECT * FROM reports ORDER BY date DESC")]

    def get_report(self, date: str) -> dict | None:
        row = self._conn.execute("SELECT * FROM reports WHERE date = ?", (date,)).fetchone()
        return dict(row) if row else None
