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
            symbols=symbols, factors=factors,
            ts=ts, mode="backtest",
            end_ts=end_ts, ts_range=ts_range,
        )
