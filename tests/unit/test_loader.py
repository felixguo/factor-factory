from datetime import datetime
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
