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


def test_backtest_values_per_ts(backtest_facade):
    ts_range = [datetime(2024, 1, 1), datetime(2024, 1, 5)]
    result = backtest_facade.get_factors(
        symbols=["A"],
        factors=["ramp"],
        ts=ts_range[0],
        end_ts=ts_range[-1],
        ts_range=ts_range,
    )
    day_values = result.set_index("ts")["ramp"].to_dict()
    assert day_values[datetime(2024, 1, 1)] == 1.0
    assert day_values[datetime(2024, 1, 5)] == 5.0
