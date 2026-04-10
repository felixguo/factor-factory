from datetime import datetime
from registry.store import FactorStore, FactorRecord
import pytest


def make_record(name="ma_20") -> FactorRecord:
    return FactorRecord(
        name=name,
        type="config",
        definition="window: 20",
        depends_on=[],
        granularity="daily",
        schedule=None,
        enabled=True,
        version=1,
        updated_at=datetime(2024, 1, 1, 12, 0, 0),
    )


def test_upsert_and_get(tmp_db):
    record = make_record("ma_20")
    tmp_db.upsert(record)
    fetched = tmp_db.get("ma_20")
    assert fetched.name == "ma_20"
    assert fetched.type == "config"
    assert fetched.depends_on == []
    assert fetched.enabled is True


def test_get_missing_returns_none(tmp_db):
    assert tmp_db.get("nonexistent") is None


def test_upsert_updates_existing(tmp_db):
    tmp_db.upsert(make_record("ma_20"))
    updated = make_record("ma_20")
    updated.version = 2
    updated.definition = "window: 30"
    tmp_db.upsert(updated)
    assert tmp_db.get("ma_20").version == 2
    assert tmp_db.get("ma_20").definition == "window: 30"


def test_get_all(tmp_db):
    tmp_db.upsert(make_record("ma_20"))
    tmp_db.upsert(make_record("momentum"))
    assert len(tmp_db.get_all()) == 2


def test_set_enabled(tmp_db):
    tmp_db.upsert(make_record("ma_20"))
    tmp_db.set_enabled("ma_20", False)
    assert tmp_db.get("ma_20").enabled is False


def test_get_updated_since(tmp_db):
    r1 = make_record("old")
    r1.updated_at = datetime(2024, 1, 1)
    r2 = make_record("new")
    r2.updated_at = datetime(2024, 6, 1)
    tmp_db.upsert(r1)
    tmp_db.upsert(r2)
    results = tmp_db.get_updated_since(datetime(2024, 3, 1))
    assert len(results) == 1
    assert results[0].name == "new"
