from datetime import datetime
from typing import Literal, Optional
import pandas as pd
from serve.live import LiveFacade
from serve.backtest import BacktestFacade


class FactorAPI:
    """Unified public entry point. Callers should floor `ts` to the factor's granularity."""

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
