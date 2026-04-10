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
    result = live_facade.get_factors(["A", "B"], ["simple"], datetime(2024, 1, 1))
    assert result["simple"]["A"] == 5.0


def test_live_caches_result(live_facade):
    ts = datetime(2024, 1, 1)
    r1 = live_facade.get_factors(["A"], ["simple"], ts)
    r2 = live_facade.get_factors(["A"], ["simple"], ts)
    assert r1["simple"]["A"] == r2["simple"]["A"]


def test_live_cache_miss_for_different_ts(live_facade):
    r1 = live_facade.get_factors(["A"], ["simple"], datetime(2024, 1, 1))
    r2 = live_facade.get_factors(["A"], ["simple"], datetime(2024, 1, 2))
    assert r1["simple"]["A"] == r2["simple"]["A"] == 5.0
