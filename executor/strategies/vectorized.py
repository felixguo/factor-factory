from datetime import datetime
import pandas as pd
from executor.context import ExecutionContext, ScopedContext
from registry.factor_base import FactorBase


def execute_vectorized(
    factor: FactorBase,
    symbols: list[str],
    ts_range: list[datetime],
    ctx: ExecutionContext,
) -> pd.DataFrame:
    """Returns DataFrame with columns: symbol, ts, <factor.name>"""
    scoped = ScopedContext(ctx, factor)
    raw = factor.compute_range(symbols, ts_range, scoped)
    raw.rename(columns={"value": factor.name}, inplace=True)
    return raw
