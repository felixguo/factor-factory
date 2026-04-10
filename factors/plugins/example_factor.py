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
            if rows.empty or symbol not in ma.index or rows["volume"].sum() == 0:
                result[symbol] = float("nan")
                continue
            vwap = (rows["close"] * rows["volume"]).sum() / rows["volume"].sum()
            result[symbol] = (vwap - ma[symbol]) / ma[symbol] if ma[symbol] != 0 else float("nan")
        return pd.Series(result)
