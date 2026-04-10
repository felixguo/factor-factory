import logging
from datetime import datetime
from typing import Literal, Optional
import pandas as pd
from executor.adapters import DataSourceAdapter
from executor.context import ExecutionContext
from executor.strategies.point_in_time import execute_point_in_time
from executor.strategies.vectorized import execute_vectorized

logger = logging.getLogger(__name__)


class Engine:
    def __init__(self, registry, adapters: dict[str, DataSourceAdapter]):
        self._registry = registry
        self._adapters = adapters

    def run(
        self,
        symbols: list[str],
        factors: list[str],
        ts: datetime,
        mode: Literal["live", "backtest"],
        end_ts: Optional[datetime] = None,
        ts_range: Optional[list[datetime]] = None,
    ) -> pd.DataFrame:
        ordered = self._registry.resolve(factors)
        ctx = ExecutionContext(adapters=self._adapters)
        errors: dict[str, str] = {}
        failed: set[str] = set()

        if mode == "live":
            return self._run_point_in_time(ordered, factors, symbols, ts, ctx, errors, failed)
        else:
            if ts_range is None:
                raise ValueError("ts_range is required for backtest mode")
            return self._run_vectorized(ordered, factors, symbols, ts_range, ctx, errors, failed)

    def _run_point_in_time(self, ordered, requested, symbols, ts, ctx, errors, failed):
        for name in ordered:
            factor = self._registry.get_factor(name)
            if any(dep in failed for dep in factor.depends_on):
                failed.add(name)
                errors[name] = f"Skipped: dependency failed"
                ctx.cache_factor(name, symbols, ts, pd.Series(float("nan"), index=symbols))
                continue
            try:
                result = execute_point_in_time(factor, symbols, ts, ctx)
                ctx.cache_factor(name, symbols, ts, result)
            except Exception as exc:
                logger.warning("Factor '%s' failed: %s", name, exc)
                failed.add(name)
                errors[name] = str(exc)
                ctx.cache_factor(name, symbols, ts, pd.Series(float("nan"), index=symbols))

        rows = {name: ctx.get_cached_factor(name, symbols, ts) for name in requested}
        df = pd.DataFrame(rows)
        df.attrs["errors"] = errors
        return df

    def _run_vectorized(self, ordered, requested, symbols, ts_range, ctx, errors, failed):
        all_frames: list[pd.DataFrame] = []

        for name in ordered:
            factor = self._registry.get_factor(name)
            if any(dep in failed for dep in factor.depends_on):
                failed.add(name)
                errors[name] = "Skipped: dependency failed"
                continue
            try:
                frame = execute_vectorized(factor, symbols, ts_range, ctx)
                all_frames.append(frame)
            except Exception as exc:
                logger.warning("Factor '%s' failed in vectorized mode: %s", name, exc)
                failed.add(name)
                errors[name] = str(exc)

        if not all_frames:
            df = pd.DataFrame(columns=["symbol", "ts"] + requested)
            df.attrs["errors"] = errors
            return df

        result = all_frames[0]
        for frame in all_frames[1:]:
            result = result.merge(frame, on=["symbol", "ts"], how="outer")

        result = result[[c for c in ["symbol", "ts"] + requested if c in result.columns]]
        result.attrs["errors"] = errors
        return result
