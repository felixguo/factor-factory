from datetime import datetime
from typing import Any, Optional
import pandas as pd
from jinja2 import Environment, BaseLoader
from executor.adapters import DataSourceAdapter
from registry.factor_base import FactorBase


_jinja_env = Environment(loader=BaseLoader())


def _render_template(template_str: str, symbols: list[str], ts: datetime) -> str:
    """Render a Jinja2 SQL template. Provides symbols_tuple for IN clauses."""
    tmpl = _jinja_env.from_string(template_str)
    symbols_tuple = "('" + "','".join(symbols) + "')"
    return tmpl.render(
        symbols=symbols,
        symbols_tuple=symbols_tuple,
        ts=ts.isoformat(),
        start_ts=ts.replace(hour=0, minute=0, second=0, microsecond=0).isoformat(),
    )


class ExecutionContext:
    """Shared context for one get_factors() request. Holds memo cache and adapters."""

    def __init__(self, adapters: dict[str, DataSourceAdapter]):
        self._adapters = adapters
        self._factor_cache: dict[str, pd.Series] = {}

    def _factor_cache_key(self, name: str, symbols: list[str], ts: datetime) -> str:
        return f"{name}|{'|'.join(sorted(symbols))}|{ts.isoformat()}"

    def cache_factor(self, name: str, symbols: list[str], ts: datetime, value: pd.Series):
        self._factor_cache[self._factor_cache_key(name, symbols, ts)] = value

    def get_cached_factor(self, name: str, symbols: list[str], ts: datetime) -> Optional[pd.Series]:
        return self._factor_cache.get(self._factor_cache_key(name, symbols, ts))

    def fetch_data(self, ds_def: dict, symbols: list[str], ts: datetime) -> pd.DataFrame:
        source = ds_def["source"]
        if source not in self._adapters:
            raise KeyError(f"No adapter registered for source '{source}'")
        adapter = self._adapters[source]
        query = ds_def["query"]
        if isinstance(query, str):
            rendered = _render_template(query, symbols, ts)
            return adapter.fetch(rendered, {})
        else:
            return adapter.fetch(query, {"symbols": symbols, "ts": ts})


class ScopedContext:
    """Per-factor context that resolves data_sources by name."""

    def __init__(self, ctx: ExecutionContext, factor: FactorBase):
        self._ctx = ctx
        self._factor = factor

    def get_data(self, source_name: str, symbols: list[str], ts: datetime) -> pd.DataFrame:
        if source_name not in self._factor.data_sources:
            raise KeyError(
                f"Data source '{source_name}' not declared in factor '{self._factor.name}'. "
                f"Available: {list(self._factor.data_sources)}"
            )
        return self._ctx.fetch_data(self._factor.data_sources[source_name], symbols, ts)

    def get_factor(self, name: str, symbols: list[str], ts: datetime) -> pd.Series:
        cached = self._ctx.get_cached_factor(name, symbols, ts)
        if cached is None:
            raise RuntimeError(
                f"Factor '{name}' not in execution cache. "
                "Ensure it appears before the current factor in the DAG."
            )
        return cached
