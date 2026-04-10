from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Optional
import pandas as pd

if TYPE_CHECKING:
    from executor.context import ScopedContext


class FactorBase(ABC):
    name: str
    depends_on: list[str] = []
    granularity: str = "daily"   # 'daily' | 'minute' | 'tick'
    data_sources: dict = {}      # name -> {source, query}

    @abstractmethod
    def compute(self, symbols: list[str], ts: datetime, ctx: "ScopedContext") -> pd.Series:
        """Return Series with index=symbol, values=factor values at ts."""
        ...

    def compute_range(
        self, symbols: list[str], ts_range: list[datetime], ctx: "ScopedContext"
    ) -> pd.DataFrame:
        """Return DataFrame with columns [symbol, ts, value].
        Default: loop over compute(). Override for vectorized optimization."""
        rows = []
        for ts in ts_range:
            series = self.compute(symbols, ts, ctx)
            for symbol, value in series.items():
                rows.append({"symbol": symbol, "ts": ts, "value": value})
        return pd.DataFrame(rows)


@dataclass
class FactorRecord:
    name: str
    type: str              # 'config' | 'plugin'
    definition: str        # YAML text or Python source code
    depends_on: list[str]
    granularity: str
    schedule: Optional[str]
    enabled: bool
    version: int
    updated_at: datetime
