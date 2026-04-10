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
    assert len(result) == 1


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
