import time
from datetime import datetime
import pandas as pd
from executor.engine import Engine


class LiveFacade:
    def __init__(self, engine: Engine, ttl_seconds: int = 300):
        self._engine = engine
        self._ttl = ttl_seconds
        self._cache: dict[str, tuple[pd.DataFrame, float]] = {}

    def _cache_key(self, factors: list[str], symbols: list[str], ts: datetime) -> str:
        return f"{'|'.join(sorted(factors))}:{'|'.join(sorted(symbols))}:{ts.isoformat()}"

    def get_factors(self, symbols: list[str], factors: list[str], ts: datetime) -> pd.DataFrame:
        key = self._cache_key(factors, symbols, ts)
        if key in self._cache:
            df, expires = self._cache[key]
            if time.monotonic() < expires:
                return df

        result = self._engine.run(symbols=symbols, factors=factors, ts=ts, mode="live")
        self._cache[key] = (result, time.monotonic() + self._ttl)
        return result
