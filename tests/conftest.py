import pytest
import pandas as pd
from registry.store import FactorStore


@pytest.fixture
def tmp_db(tmp_path):
    """Temporary SQLite DB, wiped per test."""
    return FactorStore(str(tmp_path / "test_factors.db"))


@pytest.fixture
def mock_ohlcv():
    """Mock OHLCV DataFrame for 2 symbols over 5 days."""
    from datetime import datetime
    symbols = ["000001.SZ", "000002.SZ"]
    dates = [datetime(2024, 1, i) for i in range(1, 6)]
    records = [
        {"symbol": s, "ts": d, "close": 10.0 + i, "volume": 1000.0}
        for s in symbols
        for i, d in enumerate(dates)
    ]
    return pd.DataFrame(records)


@pytest.fixture
def mock_adapter(mock_ohlcv):
    from executor.adapters import MockAdapter
    return MockAdapter(mock_ohlcv)
