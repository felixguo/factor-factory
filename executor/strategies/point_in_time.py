from datetime import datetime
import pandas as pd
from executor.context import ExecutionContext, ScopedContext
from registry.factor_base import FactorBase


def execute_point_in_time(
    factor: FactorBase,
    symbols: list[str],
    ts: datetime,
    ctx: ExecutionContext,
) -> pd.Series:
    scoped = ScopedContext(ctx, factor)
    return factor.compute(symbols, ts, scoped)
