from datetime import datetime
import pandas as pd
import pytest
from registry import Registry
from registry.factor_base import FactorBase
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
        ts_range=ts_range,
    )
    assert "fixed" in result.columns
    assert len(result) == 3
