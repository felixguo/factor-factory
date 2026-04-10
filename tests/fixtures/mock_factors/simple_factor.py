from datetime import datetime
import pandas as pd
from registry.factor_base import FactorBase


class ConstantFactor(FactorBase):
    """Returns a constant value for all symbols. Used only in tests."""
    name = "constant_42"
    depends_on = []
    granularity = "daily"
    data_sources = {}

    def compute(self, symbols: list[str], ts: datetime, ctx) -> pd.Series:
        return pd.Series(42.0, index=symbols)
