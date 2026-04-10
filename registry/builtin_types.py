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
