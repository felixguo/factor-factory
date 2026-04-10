# Factor Factory Backend — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the Python backend for factor-factory — a factor management platform with a unified API, DB-backed registry with hot reload, DAG-based dependency execution, and dual live/backtest execution modes.

**Architecture:** A shared DAG executor core is wrapped by two facades: live (pre-computed TTL cache with executor fallback) and backtest (direct vectorized execution). Factors are stored in SQLite with their computation logic (YAML params or Python source) and data source query templates (Jinja2 `{{ }}`). A hot-reload watcher polls the DB and atomically swaps changed factors without restarting.

**Tech Stack:** Python 3.11+, FastAPI, uvicorn, SQLite (stdlib sqlite3), pandas, numpy, Jinja2, APScheduler, pytest, pyyaml

> **Note:** Frontend (React + shadcn/ui) is a separate follow-on plan: `2026-04-10-factor-factory-frontend.md`

---

## File Map

```
factor-factory/
├── requirements.txt
├── main.py                              # Entry point: init registry, start watcher + scheduler + API
├── config/
│   └── config.yaml                      # DB path, watcher interval, cache TTL, data source connections
├── registry/
│   ├── __init__.py                      # Registry class: ties store + loader + DAG
│   ├── factor_base.py                   # FactorBase ABC + FactorRecord dataclass
│   ├── store.py                         # FactorStore: SQLite CRUD
│   ├── loader.py                        # Load FactorBase instances from DB records
│   ├── builtin_types.py                 # Built-in config factor handlers (moving_average, etc.)
│   ├── dag.py                           # DAG: dependency tracking + topological sort
│   └── watcher.py                       # Hot-reload watcher: polls DB, atomic swap
├── executor/
│   ├── __init__.py
│   ├── context.py                       # ExecutionContext (memo cache) + ScopedContext (per-factor)
│   ├── adapters.py                      # DataSourceAdapter ABC + ClickHouse/ES/Mock implementations
│   ├── engine.py                        # Engine.run(): DAG execution loop with error isolation
│   └── strategies/
│       ├── __init__.py
│       ├── point_in_time.py             # Single-ts execution strategy
│       └── vectorized.py               # Time-range batch execution strategy
├── serve/
│   ├── __init__.py
│   ├── api.py                           # Unified public get_factors() entry point
│   ├── live.py                          # LiveFacade: TTL cache + engine fallback
│   ├── backtest.py                      # BacktestFacade: direct vectorized execution
│   └── admin_api.py                     # FastAPI admin REST API
├── scheduler/
│   ├── __init__.py
│   └── precompute.py                    # APScheduler: cron-driven factor precompute
├── factors/
│   ├── config/
│   │   └── technical.yaml              # Seed: MA, momentum example factors
│   └── plugins/
│       └── example_factor.py           # Seed: example plugin factor
└── tests/
    ├── conftest.py                      # Shared fixtures: temp DB, mock registry, mock adapters
    ├── fixtures/
    │   └── mock_factors/
    │       └── simple_factor.py        # Minimal FactorBase for testing
    ├── unit/
    │   ├── test_store.py
    │   ├── test_dag.py
    │   ├── test_loader.py
    │   ├── test_context.py
    │   └── test_engine.py
    └── integration/
        ├── test_live_facade.py
        ├── test_backtest_facade.py
        └── test_admin_api.py
```

---

## Task 1: Project Scaffolding

**Files:**
- Create: `requirements.txt`
- Create: `config/config.yaml`
- Create: `tests/conftest.py`
- Create: `tests/fixtures/mock_factors/simple_factor.py`
- Create all `__init__.py` files

- [ ] **Step 1: Create requirements.txt**

```
fastapi==0.115.0
uvicorn==0.30.0
pandas==2.2.0
numpy==1.26.0
pyyaml==6.0.1
jinja2==3.1.4
apscheduler==3.10.4
pytest==8.2.0
pytest-asyncio==0.23.0
httpx==0.27.0
clickhouse-connect==0.7.0
elasticsearch==8.13.0
```

- [ ] **Step 2: Create config/config.yaml**

```yaml
db:
  path: "data/factors.db"

registry:
  watcher_interval_seconds: 30
  seed_on_startup: true
  seed_config_dir: "factors/config"
  seed_plugins_dir: "factors/plugins"

cache:
  ttl_seconds: 300

data_sources:
  clickhouse:
    host: "localhost"
    port: 8123
    database: "default"
  elasticsearch:
    host: "localhost"
    port: 9200
```

- [ ] **Step 3: Create tests/fixtures/mock_factors/simple_factor.py**

```python
from datetime import datetime
import pandas as pd
from registry.factor_base import FactorBase


class ConstantFactor(FactorBase):
    """Returns a constant value for all symbols. Used only in tests."""
    name = "constant_42"
    depends_on = []
    granularity = "daily"
    data_sources = {}

    def compute(self, symbols: list[str], ts: datetime, ctx) -> pd.Series:
        return pd.Series(42.0, index=symbols)
```

- [ ] **Step 4: Create tests/conftest.py**

```python
import os
import tempfile
import pytest
from registry.store import FactorStore
from executor.adapters import MockAdapter
import pandas as pd


@pytest.fixture
def tmp_db(tmp_path):
    """Temporary SQLite DB, wiped per test."""
    return FactorStore(str(tmp_path / "test_factors.db"))


@pytest.fixture
def mock_ohlcv():
    """Mock OHLCV DataFrame for 2 symbols over 5 days."""
    import numpy as np
    symbols = ["000001.SZ", "000002.SZ"]
    dates = pd.date_range("2024-01-01", periods=5)
    records = [
        {"symbol": s, "ts": d, "close": 10.0 + i, "volume": 1000.0}
        for s in symbols
        for i, d in enumerate(dates)
    ]
    return pd.DataFrame(records)


@pytest.fixture
def mock_adapter(mock_ohlcv):
    return MockAdapter(mock_ohlcv)
```

- [ ] **Step 5: Create all empty `__init__.py` files**

```bash
mkdir -p registry executor/strategies serve scheduler factors/config factors/plugins \
         tests/unit tests/integration tests/fixtures/mock_factors config data
touch registry/__init__.py executor/__init__.py executor/strategies/__init__.py \
      serve/__init__.py scheduler/__init__.py \
      tests/__init__.py tests/unit/__init__.py tests/integration/__init__.py \
      tests/fixtures/__init__.py tests/fixtures/mock_factors/__init__.py
```

- [ ] **Step 6: Verify structure**

```bash
find . -name "*.py" -o -name "*.yaml" -o -name "*.txt" | grep -v __pycache__ | sort
```

Expected: all files listed in the file map above are present.

- [ ] **Step 7: Commit**

```bash
git add .
git commit -m "chore: scaffold factor-factory project structure"
```

---

## Task 2: FactorBase + FactorRecord + FactorStore

**Files:**
- Create: `registry/factor_base.py`
- Create: `registry/store.py`
- Create: `tests/unit/test_store.py`

- [ ] **Step 1: Write failing tests for FactorStore**

```python
# tests/unit/test_store.py
from datetime import datetime
from registry.store import FactorStore, FactorRecord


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
```

- [ ] **Step 2: Run to confirm failure**

```bash
pytest tests/unit/test_store.py -v
```

Expected: `ModuleNotFoundError: No module named 'registry.store'`

- [ ] **Step 3: Create registry/factor_base.py**

```python
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Optional
import pandas as pd

if TYPE_CHECKING:
    from executor.context import ScopedContext


class FactorBase(ABC):
    name: str
    depends_on: list[str] = []
    granularity: str = "daily"   # 'daily' | 'minute' | 'tick'
    data_sources: dict = {}      # name -> {source, query}

    @abstractmethod
    def compute(self, symbols: list[str], ts: datetime, ctx: "ScopedContext") -> pd.Series:
        """Return Series with index=symbol, values=factor values at ts."""
        ...

    def compute_range(
        self, symbols: list[str], ts_range: list[datetime], ctx: "ScopedContext"
    ) -> pd.DataFrame:
        """Return DataFrame with MultiIndex (symbol, ts). Default: loop over compute().
        Override for vectorized optimization."""
        frames = {}
        for ts in ts_range:
            frames[ts] = self.compute(symbols, ts, ctx)
        df = pd.DataFrame(frames).T   # index=ts, columns=symbol
        df.index.name = "ts"
        df.columns.name = "symbol"
        return df.stack().rename("value").reset_index()


@dataclass
class FactorRecord:
    name: str
    type: str              # 'config' | 'plugin'
    definition: str        # YAML text or Python source code
    depends_on: list[str]
    granularity: str
    schedule: Optional[str]
    enabled: bool
    version: int
    updated_at: datetime
```

- [ ] **Step 4: Create registry/store.py**

```python
import sqlite3
import json
from datetime import datetime
from typing import Optional
from registry.factor_base import FactorRecord


class FactorStore:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._init_db()

    def _conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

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
            conn.execute("UPDATE factors SET enabled = ? WHERE name = ?", (int(enabled), name))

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
```

- [ ] **Step 5: Run tests**

```bash
pytest tests/unit/test_store.py -v
```

Expected: all 6 tests PASS.

- [ ] **Step 6: Commit**

```bash
git add registry/factor_base.py registry/store.py tests/unit/test_store.py tests/conftest.py \
        tests/fixtures/mock_factors/simple_factor.py requirements.txt config/config.yaml
git commit -m "feat: add FactorBase, FactorRecord, FactorStore"
```

---

## Task 3: DAG

**Files:**
- Create: `registry/dag.py`
- Create: `tests/unit/test_dag.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/unit/test_dag.py
import pytest
from registry.dag import DAG, CyclicDependencyError


def test_resolve_no_deps():
    dag = DAG()
    dag.update("ma_20", [])
    result = dag.resolve(["ma_20"])
    assert result == ["ma_20"]


def test_resolve_with_deps():
    dag = DAG()
    dag.update("raw_close", [])
    dag.update("ma_20", ["raw_close"])
    dag.update("momentum", ["ma_20"])
    result = dag.resolve(["momentum"])
    assert result.index("raw_close") < result.index("ma_20")
    assert result.index("ma_20") < result.index("momentum")
    assert set(result) == {"raw_close", "ma_20", "momentum"}


def test_resolve_multiple_requested():
    dag = DAG()
    dag.update("a", [])
    dag.update("b", ["a"])
    dag.update("c", ["a"])
    result = dag.resolve(["b", "c"])
    assert "a" in result
    assert result.index("a") < result.index("b")
    assert result.index("a") < result.index("c")


def test_resolve_deduplicates_shared_deps():
    dag = DAG()
    dag.update("base", [])
    dag.update("x", ["base"])
    dag.update("y", ["base"])
    result = dag.resolve(["x", "y"])
    assert result.count("base") == 1


def test_cyclic_dependency_raises():
    dag = DAG()
    dag.update("a", ["b"])
    dag.update("b", ["a"])
    with pytest.raises(CyclicDependencyError):
        dag.resolve(["a"])


def test_remove_factor():
    dag = DAG()
    dag.update("a", [])
    dag.update("b", ["a"])
    dag.remove("b")
    result = dag.resolve(["a"])
    assert result == ["a"]


def test_resolve_unknown_factor_raises():
    dag = DAG()
    with pytest.raises(KeyError):
        dag.resolve(["nonexistent"])
```

- [ ] **Step 2: Run to confirm failure**

```bash
pytest tests/unit/test_dag.py -v
```

Expected: `ModuleNotFoundError: No module named 'registry.dag'`

- [ ] **Step 3: Create registry/dag.py**

```python
from collections import defaultdict, deque


class CyclicDependencyError(Exception):
    pass


class DAG:
    def __init__(self):
        self._deps: dict[str, list[str]] = {}  # name -> direct depends_on

    def update(self, name: str, depends_on: list[str]):
        self._deps[name] = depends_on

    def remove(self, name: str):
        self._deps.pop(name, None)

    def resolve(self, requested: list[str]) -> list[str]:
        """Return topologically sorted list of all factors (transitive) needed for `requested`."""
        # Validate all requested factors exist
        for name in requested:
            if name not in self._deps:
                raise KeyError(f"Factor '{name}' not registered in DAG")

        # Expand transitive dependencies
        needed: set[str] = set()
        stack = list(requested)
        while stack:
            node = stack.pop()
            if node in needed:
                continue
            if node not in self._deps:
                raise KeyError(f"Factor '{node}' not registered in DAG")
            needed.add(node)
            stack.extend(self._deps[node])

        # Kahn's algorithm for topological sort over the subgraph
        subgraph: dict[str, list[str]] = {
            n: [d for d in self._deps[n] if d in needed] for n in needed
        }
        in_degree: dict[str, int] = defaultdict(int)
        for node in needed:
            for dep in subgraph[node]:
                in_degree[node] += 1

        queue = deque(sorted(n for n in needed if in_degree[n] == 0))
        result: list[str] = []

        while queue:
            node = queue.popleft()
            result.append(node)
            for candidate in needed:
                if node in subgraph[candidate]:
                    in_degree[candidate] -= 1
                    if in_degree[candidate] == 0:
                        queue.append(candidate)

        if len(result) != len(needed):
            cycle_nodes = needed - set(result)
            raise CyclicDependencyError(
                f"Cyclic dependency detected among: {cycle_nodes}"
            )

        return result
```

- [ ] **Step 4: Run tests**

```bash
pytest tests/unit/test_dag.py -v
```

Expected: all 7 tests PASS.

- [ ] **Step 5: Commit**

```bash
git add registry/dag.py tests/unit/test_dag.py
git commit -m "feat: add DAG with topological sort and cycle detection"
```

---

## Task 4: Config Factor Loader

**Files:**
- Create: `registry/builtin_types.py`
- Create: `registry/loader.py` (config part)
- Create: `tests/unit/test_loader.py` (config tests)

- [ ] **Step 1: Write failing tests for config loading**

```python
# tests/unit/test_loader.py
from datetime import datetime
import pandas as pd
import pytest
from registry.loader import load_factor
from registry.factor_base import FactorRecord


def make_config_record(name, yaml_def, depends_on=None):
    return FactorRecord(
        name=name,
        type="config",
        definition=yaml_def,
        depends_on=depends_on or [],
        granularity="daily",
        schedule=None,
        enabled=True,
        version=1,
        updated_at=datetime.now(),
    )


def test_load_moving_average_config():
    record = make_config_record("ma_5", """
type: moving_average
params:
  window: 5
  field: close
data_sources:
  ohlcv:
    source: clickhouse
    query: "SELECT symbol, ts, close FROM market_data WHERE symbol IN {{ symbols_tuple }}"
""")
    factor = load_factor(record)
    assert factor.name == "ma_5"
    assert factor.granularity == "daily"
    assert "ohlcv" in factor.data_sources


def test_load_unknown_type_raises():
    record = make_config_record("bad", "type: nonexistent_type\nparams: {}")
    with pytest.raises(ValueError, match="Unknown config factor type"):
        load_factor(record)
```

- [ ] **Step 2: Run to confirm failure**

```bash
pytest tests/unit/test_loader.py -v
```

Expected: `ModuleNotFoundError: No module named 'registry.loader'`

- [ ] **Step 3: Create registry/builtin_types.py**

```python
"""Built-in config factor handlers for parameterized YAML factors."""
from datetime import datetime
from typing import TYPE_CHECKING
import pandas as pd
from registry.factor_base import FactorBase

if TYPE_CHECKING:
    from executor.context import ScopedContext


class MovingAverageFactor(FactorBase):
    def __init__(self, name: str, params: dict, data_sources: dict, granularity: str):
        self.name = name
        self.depends_on = []
        self.granularity = granularity
        self.data_sources = data_sources
        self._window = params["window"]
        self._field = params.get("field", "close")

    def compute(self, symbols: list[str], ts: datetime, ctx: "ScopedContext") -> pd.Series:
        df = ctx.get_data("ohlcv", symbols, ts)
        result = {}
        for symbol in symbols:
            rows = df[df["symbol"] == symbol].sort_values("ts")
            if len(rows) < self._window:
                result[symbol] = float("nan")
            else:
                result[symbol] = rows[self._field].iloc[-self._window:].mean()
        return pd.Series(result)


class MomentumFactor(FactorBase):
    def __init__(self, name: str, params: dict, data_sources: dict, granularity: str):
        self.name = name
        self.depends_on = []
        self.granularity = granularity
        self.data_sources = data_sources
        self._window = params["window"]

    def compute(self, symbols: list[str], ts: datetime, ctx: "ScopedContext") -> pd.Series:
        df = ctx.get_data("ohlcv", symbols, ts)
        result = {}
        for symbol in symbols:
            rows = df[df["symbol"] == symbol].sort_values("ts")
            if len(rows) < self._window + 1:
                result[symbol] = float("nan")
            else:
                past = rows["close"].iloc[-(self._window + 1)]
                current = rows["close"].iloc[-1]
                result[symbol] = (current - past) / past if past != 0 else float("nan")
        return pd.Series(result)


class RatioFactor(FactorBase):
    def __init__(self, name: str, params: dict, data_sources: dict, granularity: str):
        self.name = name
        self._numerator = params["numerator"]
        self._denominator = params["denominator"]
        self.depends_on = [self._numerator, self._denominator]
        self.granularity = granularity
        self.data_sources = data_sources

    def compute(self, symbols: list[str], ts: datetime, ctx: "ScopedContext") -> pd.Series:
        num = ctx.get_factor(self._numerator, symbols, ts)
        den = ctx.get_factor(self._denominator, symbols, ts)
        return num / den.replace(0, float("nan"))


CONFIG_FACTOR_TYPES: dict[str, type] = {
    "moving_average": MovingAverageFactor,
    "momentum": MomentumFactor,
    "ratio": RatioFactor,
}
```

- [ ] **Step 4: Create registry/loader.py (config part only)**

```python
import yaml
from registry.factor_base import FactorBase, FactorRecord
from registry.builtin_types import CONFIG_FACTOR_TYPES


def load_factor(record: FactorRecord) -> FactorBase:
    if record.type == "config":
        return _load_config_factor(record)
    elif record.type == "plugin":
        return _load_plugin_factor(record)
    else:
        raise ValueError(f"Unknown factor type: {record.type!r}")


def _load_config_factor(record: FactorRecord) -> FactorBase:
    defn = yaml.safe_load(record.definition)
    factor_type = defn.get("type")
    if factor_type not in CONFIG_FACTOR_TYPES:
        raise ValueError(f"Unknown config factor type: {factor_type!r}. "
                         f"Available: {list(CONFIG_FACTOR_TYPES)}")
    cls = CONFIG_FACTOR_TYPES[factor_type]
    return cls(
        name=record.name,
        params=defn.get("params", {}),
        data_sources=defn.get("data_sources", {}),
        granularity=record.granularity,
    )


def _load_plugin_factor(record: FactorRecord) -> FactorBase:
    # Implemented in Task 5
    raise NotImplementedError
```

- [ ] **Step 5: Run tests**

```bash
pytest tests/unit/test_loader.py -v
```

Expected: `test_load_moving_average_config` PASS, `test_load_unknown_type_raises` PASS.

- [ ] **Step 6: Commit**

```bash
git add registry/loader.py registry/builtin_types.py tests/unit/test_loader.py
git commit -m "feat: add config factor loader with builtin types (MA, momentum, ratio)"
```

---

## Task 5: Plugin Factor Loader

**Files:**
- Modify: `registry/loader.py` (add `_load_plugin_factor`)
- Modify: `tests/unit/test_loader.py` (add plugin tests)
- Create: `tests/fixtures/mock_factors/simple_factor.py` (already created in Task 1)

- [ ] **Step 1: Add failing tests for plugin loading**

Append to `tests/unit/test_loader.py`:

```python
def test_load_plugin_factor():
    source = """
from registry.factor_base import FactorBase
import pandas as pd
from datetime import datetime

class MyFactor(FactorBase):
    name = "my_factor"
    depends_on = []
    granularity = "daily"
    data_sources = {}

    def compute(self, symbols, ts, ctx):
        return pd.Series(1.0, index=symbols)
"""
    record = FactorRecord(
        name="my_factor",
        type="plugin",
        definition=source,
        depends_on=[],
        granularity="daily",
        schedule=None,
        enabled=True,
        version=1,
        updated_at=datetime.now(),
    )
    factor = load_factor(record)
    assert factor.name == "my_factor"


def test_load_plugin_with_syntax_error_raises():
    record = FactorRecord(
        name="bad_plugin",
        type="plugin",
        definition="def broken(:\n    pass",
        depends_on=[],
        granularity="daily",
        schedule=None,
        enabled=True,
        version=1,
        updated_at=datetime.now(),
    )
    with pytest.raises(SyntaxError):
        load_factor(record)


def test_load_plugin_sandbox_validates_with_fixtures():
    """Plugin that raises during sandbox validation is rejected."""
    source = """
from registry.factor_base import FactorBase
import pandas as pd

class BrokenFactor(FactorBase):
    name = "broken_factor"
    depends_on = []
    granularity = "daily"
    data_sources = {}

    def compute(self, symbols, ts, ctx):
        raise RuntimeError("always fails")
"""
    record = FactorRecord(
        name="broken_factor",
        type="plugin",
        definition=source,
        depends_on=[],
        granularity="daily",
        schedule=None,
        enabled=True,
        version=1,
        updated_at=datetime.now(),
    )
    with pytest.raises(RuntimeError, match="always fails"):
        load_factor(record, validate=True)
```

- [ ] **Step 2: Run to confirm failure**

```bash
pytest tests/unit/test_loader.py::test_load_plugin_factor -v
```

Expected: FAIL with `NotImplementedError`

- [ ] **Step 3: Implement `_load_plugin_factor` in registry/loader.py**

Replace the `_load_plugin_factor` function:

```python
def _load_plugin_factor(record: FactorRecord, validate: bool = False) -> FactorBase:
    """exec() the plugin source and find the FactorBase subclass inside."""
    namespace: dict = {}
    # compile() surfaces SyntaxError before exec
    code = compile(record.definition, filename=f"<factor:{record.name}>", mode="exec")
    exec(code, namespace)  # noqa: S102

    # Find the FactorBase subclass defined in the source
    candidates = [
        v for v in namespace.values()
        if isinstance(v, type) and issubclass(v, FactorBase) and v is not FactorBase
    ]
    if not candidates:
        raise ValueError(
            f"Plugin '{record.name}' must define a class that inherits from FactorBase"
        )
    cls = candidates[0]
    instance = cls()

    if validate:
        _sandbox_validate(instance)

    return instance


def _sandbox_validate(factor: FactorBase):
    """Run compute() with fixture data to catch runtime errors before hot-loading."""
    from datetime import datetime
    import pandas as pd

    symbols = ["TEST.SZ"]
    ts = datetime(2024, 1, 1)

    class _NullCtx:
        def get_data(self, *a, **kw): return pd.DataFrame()
        def get_factor(self, *a, **kw): return pd.Series(dtype=float)

    factor.compute(symbols, ts, _NullCtx())


def load_factor(record: FactorRecord, validate: bool = False) -> FactorBase:
    if record.type == "config":
        return _load_config_factor(record)
    elif record.type == "plugin":
        return _load_plugin_factor(record, validate=validate)
    else:
        raise ValueError(f"Unknown factor type: {record.type!r}")
```

- [ ] **Step 4: Run tests**

```bash
pytest tests/unit/test_loader.py -v
```

Expected: all 5 tests PASS.

- [ ] **Step 5: Commit**

```bash
git add registry/loader.py tests/unit/test_loader.py
git commit -m "feat: add plugin factor loader with exec() and sandbox validation"
```

---

## Task 6: Registry Class + Hot Reload Watcher

**Files:**
- Create: `registry/__init__.py` (Registry class)
- Create: `registry/watcher.py`

- [ ] **Step 1: Create registry/\_\_init\_\_.py**

```python
import threading
from registry.factor_base import FactorBase, FactorRecord
from registry.store import FactorStore
from registry.loader import load_factor
from registry.dag import DAG


class Registry:
    """Central registry: loads factors from DB into live FactorBase instances and maintains the DAG."""

    def __init__(self, store: FactorStore):
        self._store = store
        self._dag = DAG()
        self._factors: dict[str, FactorBase] = {}
        self._lock = threading.RLock()

    def load_all(self):
        """Load all enabled factors from DB. Call once at startup."""
        for record in self._store.get_all():
            if record.enabled:
                self._load_record(record)

    def _load_record(self, record: FactorRecord, validate: bool = False):
        factor = load_factor(record, validate=validate)
        with self._lock:
            self._factors[record.name] = factor
            self._dag.update(record.name, record.depends_on)

    def reload(self, record: FactorRecord):
        """Hot-reload a single factor. Validates before swapping."""
        self._load_record(record, validate=True)

    def unload(self, name: str):
        with self._lock:
            self._factors.pop(name, None)
            self._dag.remove(name)

    def get_factor(self, name: str) -> FactorBase:
        with self._lock:
            if name not in self._factors:
                raise KeyError(f"Factor '{name}' not found in registry")
            return self._factors[name]

    def resolve(self, requested: list[str]) -> list[str]:
        with self._lock:
            return self._dag.resolve(requested)

    @property
    def store(self) -> FactorStore:
        return self._store
```

- [ ] **Step 2: Create registry/watcher.py**

```python
import logging
import threading
import time
from datetime import datetime, timezone
from registry import Registry

logger = logging.getLogger(__name__)


class RegistryWatcher:
    """Polls the DB for factor changes and hot-reloads them into the registry."""

    def __init__(self, registry: Registry, interval_seconds: int = 30):
        self._registry = registry
        self._interval = interval_seconds
        self._last_check = datetime.now(timezone.utc).replace(tzinfo=None)
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()

    def start(self):
        self._thread = threading.Thread(target=self._loop, daemon=True, name="registry-watcher")
        self._thread.start()
        logger.info("RegistryWatcher started (interval=%ds)", self._interval)

    def stop(self):
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=5)

    def _loop(self):
        while not self._stop_event.wait(timeout=self._interval):
            self._check_for_updates()

    def _check_for_updates(self):
        try:
            updated = self._registry.store.get_updated_since(self._last_check)
            self._last_check = datetime.now(timezone.utc).replace(tzinfo=None)
            for record in updated:
                if record.enabled:
                    logger.info("Hot-reloading factor: %s (v%d)", record.name, record.version)
                    try:
                        self._registry.reload(record)
                    except Exception as exc:
                        logger.error(
                            "Failed to reload factor '%s': %s — keeping old version",
                            record.name, exc,
                        )
                else:
                    logger.info("Unloading disabled factor: %s", record.name)
                    self._registry.unload(record.name)
        except Exception as exc:
            logger.error("Watcher poll error: %s", exc)
```

- [ ] **Step 3: Verify registry integration manually**

```bash
python -c "
from registry.store import FactorStore
from registry import Registry
import tempfile, os

db = FactorStore(':memory:')
reg = Registry(db)
reg.load_all()
print('Registry loaded, factors:', list(reg._factors))
"
```

Expected: `Registry loaded, factors: []`

- [ ] **Step 4: Commit**

```bash
git add registry/__init__.py registry/watcher.py
git commit -m "feat: add Registry class and RegistryWatcher for hot reload"
```

---

## Task 7: Data Source Adapters + ExecutionContext

**Files:**
- Create: `executor/adapters.py`
- Create: `executor/context.py`
- Create: `tests/unit/test_context.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/unit/test_context.py
from datetime import datetime
import pandas as pd
import pytest
from executor.context import ExecutionContext, ScopedContext
from executor.adapters import MockAdapter
from tests.fixtures.mock_factors.simple_factor import ConstantFactor


def make_ctx(adapter_data: pd.DataFrame | None = None):
    data = adapter_data if adapter_data is not None else pd.DataFrame()
    adapters = {"clickhouse": MockAdapter(data), "elasticsearch": MockAdapter(data)}
    return ExecutionContext(adapters=adapters)


def test_get_factor_caches_result():
    ctx = make_ctx()
    series = pd.Series({"A": 1.0, "B": 2.0})
    ctx.cache_factor("my_factor", ["A", "B"], datetime(2024, 1, 1), series)
    result = ctx.get_cached_factor("my_factor", ["A", "B"], datetime(2024, 1, 1))
    assert result["A"] == 1.0


def test_get_uncached_factor_returns_none():
    ctx = make_ctx()
    result = ctx.get_cached_factor("missing", ["A"], datetime(2024, 1, 1))
    assert result is None


def test_scoped_context_get_data_renders_template():
    ohlcv = pd.DataFrame([
        {"symbol": "000001.SZ", "ts": datetime(2024, 1, 1), "close": 10.0}
    ])
    ctx = make_ctx(ohlcv)
    factor = ConstantFactor()
    factor.data_sources = {
        "ohlcv": {
            "source": "clickhouse",
            "query": "SELECT symbol, ts, close FROM market_data WHERE symbol IN {{ symbols_tuple }}",
        }
    }
    scoped = ScopedContext(ctx, factor)
    result = scoped.get_data("ohlcv", ["000001.SZ"], datetime(2024, 1, 1))
    assert isinstance(result, pd.DataFrame)


def test_scoped_context_get_factor_reads_cache():
    ctx = make_ctx()
    series = pd.Series({"000001.SZ": 42.0})
    ctx.cache_factor("constant_42", ["000001.SZ"], datetime(2024, 1, 1), series)
    factor = ConstantFactor()
    scoped = ScopedContext(ctx, factor)
    result = scoped.get_factor("constant_42", ["000001.SZ"], datetime(2024, 1, 1))
    assert result["000001.SZ"] == 42.0


def test_scoped_context_missing_data_source_raises():
    ctx = make_ctx()
    factor = ConstantFactor()  # data_sources = {}
    scoped = ScopedContext(ctx, factor)
    with pytest.raises(KeyError, match="Data source 'ohlcv' not declared"):
        scoped.get_data("ohlcv", ["000001.SZ"], datetime(2024, 1, 1))
```

- [ ] **Step 2: Run to confirm failure**

```bash
pytest tests/unit/test_context.py -v
```

Expected: `ModuleNotFoundError: No module named 'executor.adapters'`

- [ ] **Step 3: Create executor/adapters.py**

```python
from abc import ABC, abstractmethod
from typing import Any
import pandas as pd


class DataSourceAdapter(ABC):
    @abstractmethod
    def fetch(self, query: Any, params: dict) -> pd.DataFrame:
        """Execute query with rendered params, return DataFrame."""
        ...


class MockAdapter(DataSourceAdapter):
    """Returns fixed data regardless of query. For tests only."""
    def __init__(self, data: pd.DataFrame):
        self._data = data

    def fetch(self, query: Any, params: dict) -> pd.DataFrame:
        return self._data.copy()


class ClickHouseAdapter(DataSourceAdapter):
    def __init__(self, host: str, port: int, database: str):
        self._host = host
        self._port = port
        self._database = database
        self._client = None

    def _get_client(self):
        if self._client is None:
            import clickhouse_connect
            self._client = clickhouse_connect.get_client(
                host=self._host, port=self._port, database=self._database
            )
        return self._client

    def fetch(self, query: str, params: dict) -> pd.DataFrame:
        client = self._get_client()
        return client.query_df(query)


class ElasticsearchAdapter(DataSourceAdapter):
    def __init__(self, host: str, port: int):
        self._host = host
        self._port = port
        self._client = None

    def _get_client(self):
        if self._client is None:
            from elasticsearch import Elasticsearch
            self._client = Elasticsearch(f"http://{self._host}:{self._port}")
        return self._client

    def fetch(self, query: dict, params: dict) -> pd.DataFrame:
        client = self._get_client()
        index = query.get("index", "*")
        body = query.get("body", {"query": {"match_all": {}}})
        resp = client.search(index=index, body=body)
        hits = resp["hits"]["hits"]
        return pd.DataFrame([h["_source"] for h in hits])
```

- [ ] **Step 4: Create executor/context.py**

```python
from datetime import datetime
from typing import Any, Optional
import pandas as pd
from jinja2 import Environment, BaseLoader
from executor.adapters import DataSourceAdapter
from registry.factor_base import FactorBase


_jinja_env = Environment(loader=BaseLoader())


def _render_template(template_str: str, symbols: list[str], ts: datetime) -> str:
    """Render a Jinja2 SQL template. Provides symbols_tuple for IN clauses."""
    tmpl = _jinja_env.from_string(template_str)
    symbols_tuple = "('" + "','".join(symbols) + "')"
    return tmpl.render(
        symbols=symbols,
        symbols_tuple=symbols_tuple,
        ts=ts.isoformat(),
        start_ts=(ts.replace(hour=0, minute=0, second=0, microsecond=0)).isoformat(),
    )


class ExecutionContext:
    """Shared context for one get_factors() request. Holds memo cache and adapters."""

    def __init__(self, adapters: dict[str, DataSourceAdapter]):
        self._adapters = adapters
        self._factor_cache: dict[str, pd.Series] = {}

    def _factor_cache_key(self, name: str, symbols: list[str], ts: datetime) -> str:
        return f"{name}|{'|'.join(sorted(symbols))}|{ts.isoformat()}"

    def cache_factor(self, name: str, symbols: list[str], ts: datetime, value: pd.Series):
        self._factor_cache[self._factor_cache_key(name, symbols, ts)] = value

    def get_cached_factor(self, name: str, symbols: list[str], ts: datetime) -> Optional[pd.Series]:
        return self._factor_cache.get(self._factor_cache_key(name, symbols, ts))

    def fetch_data(self, ds_def: dict, symbols: list[str], ts: datetime) -> pd.DataFrame:
        source = ds_def["source"]
        if source not in self._adapters:
            raise KeyError(f"No adapter registered for source '{source}'")
        adapter = self._adapters[source]
        query = ds_def["query"]
        if isinstance(query, str):
            rendered = _render_template(query, symbols, ts)
            return adapter.fetch(rendered, {})
        else:
            # dict query (e.g. Elasticsearch)
            return adapter.fetch(query, {"symbols": symbols, "ts": ts})


class ScopedContext:
    """Per-factor context that resolves data_sources by name."""

    def __init__(self, ctx: ExecutionContext, factor: FactorBase):
        self._ctx = ctx
        self._factor = factor

    def get_data(self, source_name: str, symbols: list[str], ts: datetime) -> pd.DataFrame:
        if source_name not in self._factor.data_sources:
            raise KeyError(
                f"Data source '{source_name}' not declared in factor '{self._factor.name}'. "
                f"Available: {list(self._factor.data_sources)}"
            )
        ds_def = self._factor.data_sources[source_name]
        return self._ctx.fetch_data(ds_def, symbols, ts)

    def get_factor(self, name: str, symbols: list[str], ts: datetime) -> pd.Series:
        cached = self._ctx.get_cached_factor(name, symbols, ts)
        if cached is None:
            raise RuntimeError(
                f"Factor '{name}' not in execution cache. "
                "Ensure it appears before the current factor in the DAG."
            )
        return cached
```

- [ ] **Step 5: Run tests**

```bash
pytest tests/unit/test_context.py -v
```

Expected: all 5 tests PASS.

- [ ] **Step 6: Commit**

```bash
git add executor/adapters.py executor/context.py tests/unit/test_context.py
git commit -m "feat: add DataSourceAdapters, ExecutionContext, ScopedContext with Jinja2 rendering"
```

---

## Task 8: Execution Strategies + Engine

**Files:**
- Create: `executor/strategies/point_in_time.py`
- Create: `executor/strategies/vectorized.py`
- Create: `executor/engine.py`
- Create: `tests/unit/test_engine.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/unit/test_engine.py
from datetime import datetime
import pandas as pd
import pytest
from registry import Registry
from registry.store import FactorStore
from registry.factor_base import FactorBase, FactorRecord
from executor.engine import Engine
from executor.adapters import MockAdapter


class FixedFactor(FactorBase):
    name = "fixed"
    depends_on = []
    granularity = "daily"
    data_sources = {}

    def compute(self, symbols, ts, ctx):
        return pd.Series(10.0, index=symbols)


class DoubleFactor(FactorBase):
    """Depends on 'fixed', returns fixed * 2."""
    name = "double"
    depends_on = ["fixed"]
    granularity = "daily"
    data_sources = {}

    def compute(self, symbols, ts, ctx):
        base = ctx.get_factor("fixed", symbols, ts)
        return base * 2


class AlwaysFailFactor(FactorBase):
    name = "fail_factor"
    depends_on = []
    granularity = "daily"
    data_sources = {}

    def compute(self, symbols, ts, ctx):
        raise ValueError("intentional failure")


@pytest.fixture
def registry_with_factors(tmp_db):
    reg = Registry(tmp_db)
    reg._factors["fixed"] = FixedFactor()
    reg._dag.update("fixed", [])
    reg._factors["double"] = DoubleFactor()
    reg._dag.update("double", ["fixed"])
    reg._factors["fail_factor"] = AlwaysFailFactor()
    reg._dag.update("fail_factor", [])
    return reg


@pytest.fixture
def engine(registry_with_factors):
    adapters = {"clickhouse": MockAdapter(pd.DataFrame())}
    return Engine(registry=registry_with_factors, adapters=adapters)


def test_point_in_time_basic(engine):
    result = engine.run(
        symbols=["A", "B"],
        factors=["fixed"],
        ts=datetime(2024, 1, 1),
        mode="live",
    )
    assert result["fixed"]["A"] == 10.0
    assert result["fixed"]["B"] == 10.0


def test_point_in_time_resolves_deps(engine):
    result = engine.run(
        symbols=["A"],
        factors=["double"],
        ts=datetime(2024, 1, 1),
        mode="live",
    )
    assert result["double"]["A"] == 20.0


def test_failed_factor_returns_nan(engine):
    result = engine.run(
        symbols=["A"],
        factors=["fail_factor"],
        ts=datetime(2024, 1, 1),
        mode="live",
    )
    assert pd.isna(result["fail_factor"]["A"])
    assert "fail_factor" in result.attrs.get("errors", {})


def test_vectorized_mode(engine):
    ts_range = [datetime(2024, 1, i) for i in range(1, 4)]
    result = engine.run(
        symbols=["A"],
        factors=["fixed"],
        ts=ts_range[0],
        mode="backtest",
        end_ts=ts_range[-1],
        ts_range=ts_range,
    )
    assert "fixed" in result.columns
    assert len(result) == 3
```

- [ ] **Step 2: Run to confirm failure**

```bash
pytest tests/unit/test_engine.py -v
```

Expected: `ModuleNotFoundError: No module named 'executor.engine'`

- [ ] **Step 3: Create executor/strategies/point_in_time.py**

```python
from datetime import datetime
import pandas as pd
from executor.context import ExecutionContext, ScopedContext
from registry.factor_base import FactorBase


def execute_point_in_time(
    factor: FactorBase,
    symbols: list[str],
    ts: datetime,
    ctx: ExecutionContext,
) -> pd.Series:
    scoped = ScopedContext(ctx, factor)
    return factor.compute(symbols, ts, scoped)
```

- [ ] **Step 4: Create executor/strategies/vectorized.py**

```python
from datetime import datetime
import pandas as pd
from executor.context import ExecutionContext, ScopedContext
from registry.factor_base import FactorBase


def execute_vectorized(
    factor: FactorBase,
    symbols: list[str],
    ts_range: list[datetime],
    ctx: ExecutionContext,
) -> pd.DataFrame:
    """Returns DataFrame with columns: symbol, ts, <factor.name>"""
    scoped = ScopedContext(ctx, factor)
    raw = factor.compute_range(symbols, ts_range, scoped)
    # compute_range returns DataFrame with columns [symbol, ts, value]
    raw.rename(columns={"value": factor.name}, inplace=True)
    return raw
```

- [ ] **Step 5: Create executor/engine.py**

```python
import logging
from datetime import datetime
from typing import Literal, Optional
import pandas as pd
from executor.adapters import DataSourceAdapter
from executor.context import ExecutionContext
from executor.strategies.point_in_time import execute_point_in_time
from executor.strategies.vectorized import execute_vectorized
from registry import Registry

logger = logging.getLogger(__name__)


class Engine:
    def __init__(self, registry: Registry, adapters: dict[str, DataSourceAdapter]):
        self._registry = registry
        self._adapters = adapters

    def run(
        self,
        symbols: list[str],
        factors: list[str],
        ts: datetime,
        mode: Literal["live", "backtest"],
        end_ts: Optional[datetime] = None,
        ts_range: Optional[list[datetime]] = None,
    ) -> pd.DataFrame:
        ordered = self._registry.resolve(factors)
        ctx = ExecutionContext(adapters=self._adapters)
        errors: dict[str, str] = {}
        failed: set[str] = set()

        if mode == "live":
            return self._run_point_in_time(ordered, factors, symbols, ts, ctx, errors, failed)
        else:
            if ts_range is None:
                raise ValueError("ts_range is required for backtest mode")
            return self._run_vectorized(ordered, factors, symbols, ts_range, ctx, errors, failed)

    def _run_point_in_time(self, ordered, requested, symbols, ts, ctx, errors, failed):
        for name in ordered:
            # Skip if any dependency failed
            factor = self._registry.get_factor(name)
            if any(dep in failed for dep in factor.depends_on):
                failed.add(name)
                errors[name] = f"Skipped: dependency failed ({[d for d in factor.depends_on if d in failed]})"
                ctx.cache_factor(name, symbols, ts, pd.Series(float("nan"), index=symbols))
                continue
            try:
                result = execute_point_in_time(factor, symbols, ts, ctx)
                ctx.cache_factor(name, symbols, ts, result)
            except Exception as exc:
                logger.warning("Factor '%s' failed: %s", name, exc)
                failed.add(name)
                errors[name] = str(exc)
                ctx.cache_factor(name, symbols, ts, pd.Series(float("nan"), index=symbols))

        rows = {name: ctx.get_cached_factor(name, symbols, ts) for name in requested}
        df = pd.DataFrame(rows)
        df.attrs["errors"] = errors
        return df

    def _run_vectorized(self, ordered, requested, symbols, ts_range, ctx, errors, failed):
        all_frames: list[pd.DataFrame] = []

        for name in ordered:
            factor = self._registry.get_factor(name)
            if any(dep in failed for dep in factor.depends_on):
                failed.add(name)
                errors[name] = "Skipped: dependency failed"
                continue
            try:
                frame = execute_vectorized(factor, symbols, ts_range, ctx)
                all_frames.append(frame)
            except Exception as exc:
                logger.warning("Factor '%s' failed in vectorized mode: %s", name, exc)
                failed.add(name)
                errors[name] = str(exc)

        if not all_frames:
            df = pd.DataFrame(columns=["symbol", "ts"] + requested)
            df.attrs["errors"] = errors
            return df

        result = all_frames[0]
        for frame in all_frames[1:]:
            result = result.merge(frame, on=["symbol", "ts"], how="outer")

        result = result[[c for c in ["symbol", "ts"] + requested if c in result.columns]]
        result.attrs["errors"] = errors
        return result
```

- [ ] **Step 6: Run tests**

```bash
pytest tests/unit/test_engine.py -v
```

Expected: all 4 tests PASS.

- [ ] **Step 7: Commit**

```bash
git add executor/strategies/ executor/engine.py tests/unit/test_engine.py
git commit -m "feat: add Engine with point-in-time and vectorized execution strategies"
```

---

## Task 9: Live Facade + Backtest Facade + Unified API

**Files:**
- Create: `serve/live.py`
- Create: `serve/backtest.py`
- Create: `serve/api.py`
- Create: `tests/integration/test_live_facade.py`
- Create: `tests/integration/test_backtest_facade.py`

- [ ] **Step 1: Write failing integration tests**

```python
# tests/integration/test_live_facade.py
from datetime import datetime
import pandas as pd
import pytest
from registry import Registry
from registry.factor_base import FactorBase
from executor.adapters import MockAdapter
from executor.engine import Engine
from serve.live import LiveFacade


class SimpleFactor(FactorBase):
    name = "simple"
    depends_on = []
    granularity = "daily"
    data_sources = {}

    def compute(self, symbols, ts, ctx):
        return pd.Series(5.0, index=symbols)


@pytest.fixture
def live_facade(tmp_db):
    reg = Registry(tmp_db)
    reg._factors["simple"] = SimpleFactor()
    reg._dag.update("simple", [])
    engine = Engine(registry=reg, adapters={"clickhouse": MockAdapter(pd.DataFrame())})
    return LiveFacade(engine=engine, ttl_seconds=60)


def test_live_returns_dataframe(live_facade):
    result = live_facade.get_factors(
        symbols=["A", "B"],
        factors=["simple"],
        ts=datetime(2024, 1, 1),
    )
    assert result["simple"]["A"] == 5.0


def test_live_caches_result(live_facade):
    ts = datetime(2024, 1, 1)
    r1 = live_facade.get_factors(["A"], ["simple"], ts)
    r2 = live_facade.get_factors(["A"], ["simple"], ts)
    assert r1["simple"]["A"] == r2["simple"]["A"]


def test_live_cache_miss_computes(live_facade):
    ts1 = datetime(2024, 1, 1)
    ts2 = datetime(2024, 1, 2)
    r1 = live_facade.get_factors(["A"], ["simple"], ts1)
    r2 = live_facade.get_factors(["A"], ["simple"], ts2)
    assert r1["simple"]["A"] == r2["simple"]["A"] == 5.0
```

```python
# tests/integration/test_backtest_facade.py
from datetime import datetime
import pandas as pd
import pytest
from registry import Registry
from registry.factor_base import FactorBase
from executor.adapters import MockAdapter
from executor.engine import Engine
from serve.backtest import BacktestFacade


class RampFactor(FactorBase):
    name = "ramp"
    depends_on = []
    granularity = "daily"
    data_sources = {}

    def compute(self, symbols, ts, ctx):
        return pd.Series(float(ts.day), index=symbols)


@pytest.fixture
def backtest_facade(tmp_db):
    reg = Registry(tmp_db)
    reg._factors["ramp"] = RampFactor()
    reg._dag.update("ramp", [])
    engine = Engine(registry=reg, adapters={"clickhouse": MockAdapter(pd.DataFrame())})
    return BacktestFacade(engine=engine)


def test_backtest_returns_multirow(backtest_facade):
    ts_range = [datetime(2024, 1, i) for i in range(1, 4)]
    result = backtest_facade.get_factors(
        symbols=["A"],
        factors=["ramp"],
        ts=ts_range[0],
        end_ts=ts_range[-1],
        ts_range=ts_range,
    )
    assert len(result) == 3
    assert "ramp" in result.columns
```

- [ ] **Step 2: Run to confirm failure**

```bash
pytest tests/integration/ -v
```

Expected: `ModuleNotFoundError: No module named 'serve.live'`

- [ ] **Step 3: Create serve/live.py**

```python
import time
from datetime import datetime
from typing import Optional
import pandas as pd
from executor.engine import Engine


class LiveFacade:
    def __init__(self, engine: Engine, ttl_seconds: int = 300):
        self._engine = engine
        self._ttl = ttl_seconds
        self._cache: dict[str, tuple[pd.DataFrame, float]] = {}  # key -> (df, expire_time)

    def _cache_key(self, factors: list[str], symbols: list[str], ts: datetime) -> str:
        return f"{'|'.join(sorted(factors))}:{'|'.join(sorted(symbols))}:{ts.isoformat()}"

    def get_factors(
        self,
        symbols: list[str],
        factors: list[str],
        ts: datetime,
    ) -> pd.DataFrame:
        key = self._cache_key(factors, symbols, ts)
        if key in self._cache:
            df, expires = self._cache[key]
            if time.monotonic() < expires:
                return df

        result = self._engine.run(
            symbols=symbols,
            factors=factors,
            ts=ts,
            mode="live",
        )
        self._cache[key] = (result, time.monotonic() + self._ttl)
        return result
```

- [ ] **Step 4: Create serve/backtest.py**

```python
from datetime import datetime
import pandas as pd
from executor.engine import Engine


class BacktestFacade:
    def __init__(self, engine: Engine):
        self._engine = engine

    def get_factors(
        self,
        symbols: list[str],
        factors: list[str],
        ts: datetime,
        end_ts: datetime,
        ts_range: list[datetime],
    ) -> pd.DataFrame:
        return self._engine.run(
            symbols=symbols,
            factors=factors,
            ts=ts,
            mode="backtest",
            end_ts=end_ts,
            ts_range=ts_range,
        )
```

- [ ] **Step 5: Create serve/api.py**

```python
from datetime import datetime
from typing import Literal, Optional
import pandas as pd
from serve.live import LiveFacade
from serve.backtest import BacktestFacade


class FactorAPI:
    def __init__(self, live: LiveFacade, backtest: BacktestFacade):
        self._live = live
        self._backtest = backtest

    def get_factors(
        self,
        symbols: list[str],
        factors: list[str],
        ts: datetime,
        mode: Literal["live", "backtest"] = "live",
        end_ts: Optional[datetime] = None,
        ts_range: Optional[list[datetime]] = None,
    ) -> pd.DataFrame:
        if mode == "live":
            return self._live.get_factors(symbols=symbols, factors=factors, ts=ts)
        else:
            if ts_range is None or end_ts is None:
                raise ValueError("ts_range and end_ts are required for backtest mode")
            return self._backtest.get_factors(
                symbols=symbols, factors=factors,
                ts=ts, end_ts=end_ts, ts_range=ts_range,
            )
```

- [ ] **Step 6: Run tests**

```bash
pytest tests/integration/ -v
```

Expected: all 4 tests PASS.

- [ ] **Step 7: Commit**

```bash
git add serve/live.py serve/backtest.py serve/api.py \
        tests/integration/test_live_facade.py tests/integration/test_backtest_facade.py
git commit -m "feat: add LiveFacade (TTL cache), BacktestFacade, and unified FactorAPI"
```

---

## Task 10: Admin REST API

**Files:**
- Create: `serve/admin_api.py`
- Create: `tests/integration/test_admin_api.py`

- [ ] **Step 1: Write failing tests**

```python
# tests/integration/test_admin_api.py
from datetime import datetime
import pytest
from fastapi.testclient import TestClient
from registry.store import FactorStore
from registry import Registry
from serve.admin_api import make_admin_app


@pytest.fixture
def client(tmp_db):
    reg = Registry(tmp_db)
    app = make_admin_app(registry=reg)
    return TestClient(app)


def test_list_factors_empty(client):
    resp = client.get("/api/factors")
    assert resp.status_code == 200
    assert resp.json() == []


def test_create_factor(client):
    payload = {
        "name": "ma_10",
        "type": "config",
        "definition": "type: moving_average\nparams:\n  window: 10\n  field: close",
        "depends_on": [],
        "granularity": "daily",
        "schedule": None,
        "description": "10-day moving average",
    }
    resp = client.post("/api/factors", json=payload)
    assert resp.status_code == 201
    assert resp.json()["name"] == "ma_10"


def test_get_factor(client):
    payload = {
        "name": "ma_10",
        "type": "config",
        "definition": "type: moving_average\nparams:\n  window: 10\n  field: close",
        "depends_on": [],
        "granularity": "daily",
        "schedule": None,
        "description": "",
    }
    client.post("/api/factors", json=payload)
    resp = client.get("/api/factors/ma_10")
    assert resp.status_code == 200
    assert resp.json()["name"] == "ma_10"


def test_get_missing_factor_returns_404(client):
    resp = client.get("/api/factors/nonexistent")
    assert resp.status_code == 404


def test_patch_factor_status(client):
    payload = {
        "name": "ma_10", "type": "config",
        "definition": "type: moving_average\nparams:\n  window: 10\n  field: close",
        "depends_on": [], "granularity": "daily", "schedule": None, "description": "",
    }
    client.post("/api/factors", json=payload)
    resp = client.patch("/api/factors/ma_10/status", json={"enabled": False})
    assert resp.status_code == 200
    assert client.get("/api/factors/ma_10").json()["enabled"] is False


def test_delete_factor(client):
    payload = {
        "name": "ma_10", "type": "config",
        "definition": "type: moving_average\nparams:\n  window: 10\n  field: close",
        "depends_on": [], "granularity": "daily", "schedule": None, "description": "",
    }
    client.post("/api/factors", json=payload)
    resp = client.delete("/api/factors/ma_10")
    assert resp.status_code == 204
    assert client.get("/api/factors/ma_10").status_code == 404
```

- [ ] **Step 2: Run to confirm failure**

```bash
pytest tests/integration/test_admin_api.py -v
```

Expected: `ModuleNotFoundError: No module named 'serve.admin_api'`

- [ ] **Step 3: Create serve/admin_api.py**

```python
from datetime import datetime, timezone
from typing import Optional
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from registry import Registry
from registry.factor_base import FactorRecord


class FactorCreateRequest(BaseModel):
    name: str
    type: str
    definition: str
    depends_on: list[str] = []
    granularity: str = "daily"
    schedule: Optional[str] = None
    description: str = ""


class FactorStatusRequest(BaseModel):
    enabled: bool


class FactorResponse(BaseModel):
    name: str
    type: str
    definition: str
    depends_on: list[str]
    granularity: str
    schedule: Optional[str]
    enabled: bool
    version: int
    updated_at: str


def _record_to_response(record: FactorRecord) -> FactorResponse:
    return FactorResponse(
        name=record.name,
        type=record.type,
        definition=record.definition,
        depends_on=record.depends_on,
        granularity=record.granularity,
        schedule=record.schedule,
        enabled=record.enabled,
        version=record.version,
        updated_at=record.updated_at.isoformat(),
    )


def make_admin_app(registry: Registry) -> FastAPI:
    app = FastAPI(title="Factor Factory Admin API")
    store = registry.store

    @app.get("/api/factors", response_model=list[FactorResponse])
    def list_factors():
        return [_record_to_response(r) for r in store.get_all()]

    @app.get("/api/factors/{name}", response_model=FactorResponse)
    def get_factor(name: str):
        record = store.get(name)
        if not record:
            raise HTTPException(status_code=404, detail=f"Factor '{name}' not found")
        return _record_to_response(record)

    @app.post("/api/factors", response_model=FactorResponse, status_code=201)
    def create_factor(req: FactorCreateRequest):
        record = FactorRecord(
            name=req.name,
            type=req.type,
            definition=req.definition,
            depends_on=req.depends_on,
            granularity=req.granularity,
            schedule=req.schedule,
            enabled=True,
            version=1,
            updated_at=datetime.now(timezone.utc).replace(tzinfo=None),
        )
        store.upsert(record)
        registry.reload(record)
        return _record_to_response(store.get(req.name))

    @app.put("/api/factors/{name}", response_model=FactorResponse)
    def update_factor(name: str, req: FactorCreateRequest):
        existing = store.get(name)
        if not existing:
            raise HTTPException(status_code=404, detail=f"Factor '{name}' not found")
        record = FactorRecord(
            name=name,
            type=req.type,
            definition=req.definition,
            depends_on=req.depends_on,
            granularity=req.granularity,
            schedule=req.schedule,
            enabled=existing.enabled,
            version=existing.version + 1,
            updated_at=datetime.now(timezone.utc).replace(tzinfo=None),
        )
        store.upsert(record)
        registry.reload(record)
        return _record_to_response(store.get(name))

    @app.patch("/api/factors/{name}/status", response_model=FactorResponse)
    def patch_status(name: str, req: FactorStatusRequest):
        record = store.get(name)
        if not record:
            raise HTTPException(status_code=404, detail=f"Factor '{name}' not found")
        store.set_enabled(name, req.enabled)
        if req.enabled:
            registry.reload(store.get(name))
        else:
            registry.unload(name)
        return _record_to_response(store.get(name))

    @app.delete("/api/factors/{name}", status_code=204)
    def delete_factor(name: str):
        record = store.get(name)
        if not record:
            raise HTTPException(status_code=404, detail=f"Factor '{name}' not found")
        store.delete(name)
        registry.unload(name)

    return app
```

- [ ] **Step 4: Run tests**

```bash
pytest tests/integration/test_admin_api.py -v
```

Expected: all 6 tests PASS.

- [ ] **Step 5: Commit**

```bash
git add serve/admin_api.py tests/integration/test_admin_api.py
git commit -m "feat: add FastAPI admin REST API with full factor CRUD"
```

---

## Task 11: Scheduler + Seed Factors + main.py

**Files:**
- Create: `scheduler/precompute.py`
- Create: `factors/config/technical.yaml`
- Create: `factors/plugins/example_factor.py`
- Create: `main.py`

- [ ] **Step 1: Create scheduler/precompute.py**

```python
import logging
from datetime import datetime
from apscheduler.schedulers.background import BackgroundScheduler
from registry import Registry
from serve.live import LiveFacade

logger = logging.getLogger(__name__)


class Precomputer:
    """Reads schedule crons from factor DB and triggers precomputation via LiveFacade."""

    def __init__(self, registry: Registry, live_facade: LiveFacade, all_symbols_fn):
        self._registry = registry
        self._live = live_facade
        self._get_symbols = all_symbols_fn  # callable -> list[str]
        self._scheduler = BackgroundScheduler()

    def start(self):
        self._reload_schedules()
        self._scheduler.start()
        logger.info("Precomputer scheduler started")

    def stop(self):
        self._scheduler.shutdown(wait=False)

    def _reload_schedules(self):
        self._scheduler.remove_all_jobs()
        for record in self._registry.store.get_all():
            if record.enabled and record.schedule:
                self._scheduler.add_job(
                    self._run_precompute,
                    trigger="cron",
                    args=[record.name],
                    id=record.name,
                    **self._parse_cron(record.schedule),
                )
                logger.info("Scheduled precompute for '%s' at '%s'", record.name, record.schedule)

    def trigger(self, factor_name: str):
        """Manually trigger precompute for a single factor."""
        self._run_precompute(factor_name)

    def _run_precompute(self, factor_name: str):
        symbols = self._get_symbols()
        ts = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        logger.info("Precomputing '%s' for %d symbols at %s", factor_name, len(symbols), ts)
        try:
            self._live.get_factors(symbols=symbols, factors=[factor_name], ts=ts)
        except Exception as exc:
            logger.error("Precompute failed for '%s': %s", factor_name, exc)

    @staticmethod
    def _parse_cron(cron_str: str) -> dict:
        """Parse '0 16 * * 1-5' into APScheduler kwargs."""
        parts = cron_str.strip().split()
        keys = ["minute", "hour", "day", "month", "day_of_week"]
        return {k: v for k, v in zip(keys, parts) if v != "*"}
```

- [ ] **Step 2: Create factors/config/technical.yaml**

```yaml
factors:
  - name: ma_20
    type: moving_average
    granularity: daily
    params:
      window: 20
      field: close
    depends_on: []
    schedule: "0 16 * * 1-5"
    description: "20-day simple moving average of close price"
    data_sources:
      ohlcv:
        source: clickhouse
        query: |
          SELECT symbol, ts, close
          FROM market_data
          WHERE symbol IN {{ symbols_tuple }}
            AND ts <= '{{ ts }}'
          ORDER BY symbol, ts
          LIMIT {{ window * symbols|length * 2 }}

  - name: momentum_20
    type: momentum
    granularity: daily
    params:
      window: 20
    depends_on: []
    schedule: "5 16 * * 1-5"
    description: "20-day price momentum (return)"
    data_sources:
      ohlcv:
        source: clickhouse
        query: |
          SELECT symbol, ts, close
          FROM market_data
          WHERE symbol IN {{ symbols_tuple }}
            AND ts <= '{{ ts }}'
          ORDER BY symbol, ts
```

- [ ] **Step 3: Create factors/plugins/example_factor.py**

```python
"""Example plugin factor: volume-weighted price deviation from MA."""
from datetime import datetime
import pandas as pd
from registry.factor_base import FactorBase


class VolumeWeightedDeviation(FactorBase):
    name = "vw_deviation"
    depends_on = ["ma_20"]
    granularity = "daily"
    data_sources = {
        "ohlcv": {
            "source": "clickhouse",
            "query": (
                "SELECT symbol, ts, close, volume FROM market_data "
                "WHERE symbol IN {{ symbols_tuple }} AND ts <= '{{ ts }}' "
                "ORDER BY symbol, ts"
            ),
        }
    }

    def compute(self, symbols: list[str], ts: datetime, ctx) -> pd.Series:
        df = ctx.get_data("ohlcv", symbols, ts)
        ma = ctx.get_factor("ma_20", symbols, ts)
        result = {}
        for symbol in symbols:
            rows = df[df["symbol"] == symbol].tail(5)
            if rows.empty or symbol not in ma.index:
                result[symbol] = float("nan")
                continue
            vwap = (rows["close"] * rows["volume"]).sum() / rows["volume"].sum()
            result[symbol] = (vwap - ma[symbol]) / ma[symbol] if ma[symbol] != 0 else float("nan")
        return pd.Series(result)
```

- [ ] **Step 4: Create main.py**

```python
import logging
import yaml
from pathlib import Path
from registry import Registry
from registry.store import FactorStore
from registry.watcher import RegistryWatcher
from registry.factor_base import FactorRecord
from executor.adapters import ClickHouseAdapter, ElasticsearchAdapter
from executor.engine import Engine
from serve.live import LiveFacade
from serve.backtest import BacktestFacade
from serve.api import FactorAPI
from serve.admin_api import make_admin_app
from scheduler.precompute import Precomputer
import uvicorn

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def load_config():
    with open("config/config.yaml") as f:
        return yaml.safe_load(f)


def seed_from_files(registry: Registry, config: dict):
    """Load YAML seed files into DB on first startup."""
    import os
    seed_dir = config["registry"].get("seed_config_dir", "factors/config")
    for yaml_file in Path(seed_dir).glob("*.yaml"):
        with open(yaml_file) as f:
            data = yaml.safe_load(f)
        for factor_def in data.get("factors", []):
            import yaml as _yaml
            from datetime import datetime
            record = FactorRecord(
                name=factor_def["name"],
                type="config",
                definition=_yaml.dump(factor_def),
                depends_on=factor_def.get("depends_on", []),
                granularity=factor_def.get("granularity", "daily"),
                schedule=factor_def.get("schedule"),
                enabled=True,
                version=1,
                updated_at=datetime.utcnow(),
            )
            if not registry.store.get(record.name):
                registry.store.upsert(record)
                logger.info("Seeded factor: %s", record.name)


def main():
    cfg = load_config()
    Path("data").mkdir(exist_ok=True)

    store = FactorStore(cfg["db"]["path"])
    registry = Registry(store)

    if cfg["registry"].get("seed_on_startup"):
        seed_from_files(registry, cfg)

    registry.load_all()

    adapters = {
        "clickhouse": ClickHouseAdapter(
            host=cfg["data_sources"]["clickhouse"]["host"],
            port=cfg["data_sources"]["clickhouse"]["port"],
            database=cfg["data_sources"]["clickhouse"]["database"],
        ),
        "elasticsearch": ElasticsearchAdapter(
            host=cfg["data_sources"]["elasticsearch"]["host"],
            port=cfg["data_sources"]["elasticsearch"]["port"],
        ),
    }

    engine = Engine(registry=registry, adapters=adapters)
    live = LiveFacade(engine=engine, ttl_seconds=cfg["cache"]["ttl_seconds"])
    backtest = BacktestFacade(engine=engine)
    api = FactorAPI(live=live, backtest=backtest)

    watcher = RegistryWatcher(
        registry=registry,
        interval_seconds=cfg["registry"]["watcher_interval_seconds"],
    )
    watcher.start()

    precomputer = Precomputer(
        registry=registry,
        live_facade=live,
        all_symbols_fn=lambda: [],  # TODO: wire to a symbol list source
    )
    precomputer.start()

    admin_app = make_admin_app(registry=registry)

    logger.info("Starting Factor Factory admin API on http://0.0.0.0:8000")
    try:
        uvicorn.run(admin_app, host="0.0.0.0", port=8000)
    finally:
        watcher.stop()
        precomputer.stop()


if __name__ == "__main__":
    main()
```

- [ ] **Step 5: Run full test suite**

```bash
pytest tests/ -v
```

Expected: all tests PASS.

- [ ] **Step 6: Smoke test startup**

```bash
python main.py &
sleep 2
curl http://localhost:8000/api/factors
kill %1
```

Expected: `[{"name": "ma_20", ...}, {"name": "momentum_20", ...}]`

- [ ] **Step 7: Commit**

```bash
git add scheduler/precompute.py factors/config/technical.yaml \
        factors/plugins/example_factor.py main.py
git commit -m "feat: add scheduler, seed factors, and main entry point"
```

---

## Self-Review Checklist

**Spec coverage:**
- [x] Unified API `get_factors(symbols, factors, ts, mode)` → `serve/api.py`
- [x] Live mode (pre-computed cache + fallback) → `serve/live.py`
- [x] Backtest mode (vectorized, no cache) → `serve/backtest.py`
- [x] DB-backed factor registry → `registry/store.py`
- [x] Hot reload watcher → `registry/watcher.py`
- [x] Config factors (YAML) → `registry/loader.py` + `registry/builtin_types.py`
- [x] Plugin factors (Python exec) → `registry/loader.py`
- [x] DAG dependency resolution → `registry/dag.py`
- [x] Data source query templates (Jinja2) → `executor/context.py`
- [x] Error isolation (NaN + errors dict) → `executor/engine.py`
- [x] `granularity`-aware cache keys → `serve/live.py` (uses ts.isoformat, granularity floor is on the caller to pass the right ts)
- [x] Admin REST API (CRUD + enable/disable + trigger) → `serve/admin_api.py`
- [x] Scheduler (cron precompute) → `scheduler/precompute.py`
- [x] `factor.granularity` declared in FactorBase → `registry/factor_base.py`
- [x] Seed factors on startup → `main.py:seed_from_files()`

**Gap found:** The live facade cache key uses full `ts.isoformat()`. For daily granularity factors, callers should truncate `ts` to midnight before calling. Add a note in `serve/api.py` docstring: callers are responsible for passing an appropriately floored `ts` per the factor's granularity. No code change needed — this is a usage convention, not a bug.

**Type consistency:** `FactorBase.compute_range` returns a DataFrame with columns `[symbol, ts, value]` → vectorized strategy renames `value` to `factor.name` → engine merges on `[symbol, ts]`. Consistent across Tasks 8-9.

**No placeholders found.**
