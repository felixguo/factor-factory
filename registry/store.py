import sqlite3
import json
from datetime import datetime
from typing import Optional
from registry.factor_base import FactorRecord


class FactorStore:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._conn_obj = sqlite3.connect(db_path, check_same_thread=False)
        self._conn_obj.row_factory = sqlite3.Row
        self._init_db()

    def _conn(self) -> sqlite3.Connection:
        return self._conn_obj

    def _init_db(self):
        with self._conn() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS factors (
                    name        TEXT PRIMARY KEY,
                    type        TEXT NOT NULL,
                    definition  TEXT NOT NULL,
                    depends_on  TEXT NOT NULL DEFAULT '[]',
                    granularity TEXT NOT NULL DEFAULT 'daily',
                    schedule    TEXT,
                    enabled     INTEGER NOT NULL DEFAULT 1,
                    version     INTEGER NOT NULL DEFAULT 1,
                    updated_at  TEXT NOT NULL
                )
            """)

    def upsert(self, record: FactorRecord):
        with self._conn() as conn:
            conn.execute("""
                INSERT INTO factors
                    (name, type, definition, depends_on, granularity, schedule, enabled, version, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(name) DO UPDATE SET
                    type=excluded.type,
                    definition=excluded.definition,
                    depends_on=excluded.depends_on,
                    granularity=excluded.granularity,
                    schedule=excluded.schedule,
                    enabled=excluded.enabled,
                    version=excluded.version,
                    updated_at=excluded.updated_at
            """, (
                record.name, record.type, record.definition,
                json.dumps(record.depends_on), record.granularity,
                record.schedule, int(record.enabled), record.version,
                record.updated_at.isoformat(),
            ))

    def get(self, name: str) -> Optional[FactorRecord]:
        with self._conn() as conn:
            row = conn.execute("SELECT * FROM factors WHERE name = ?", (name,)).fetchone()
        return self._row_to_record(dict(row)) if row else None

    def get_all(self) -> list[FactorRecord]:
        with self._conn() as conn:
            rows = conn.execute("SELECT * FROM factors").fetchall()
        return [self._row_to_record(dict(r)) for r in rows]

    def set_enabled(self, name: str, enabled: bool):
        with self._conn() as conn:
            conn.execute(
                "UPDATE factors SET enabled = ? WHERE name = ?", (int(enabled), name)
            )

    def get_updated_since(self, since: datetime) -> list[FactorRecord]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM factors WHERE updated_at > ?", (since.isoformat(),)
            ).fetchall()
        return [self._row_to_record(dict(r)) for r in rows]

    def delete(self, name: str):
        with self._conn() as conn:
            conn.execute("DELETE FROM factors WHERE name = ?", (name,))

    @staticmethod
    def _row_to_record(row: dict) -> FactorRecord:
        return FactorRecord(
            name=row["name"],
            type=row["type"],
            definition=row["definition"],
            depends_on=json.loads(row["depends_on"]),
            granularity=row["granularity"],
            schedule=row["schedule"],
            enabled=bool(row["enabled"]),
            version=row["version"],
            updated_at=datetime.fromisoformat(row["updated_at"]),
        )
