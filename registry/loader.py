import yaml
from registry.factor_base import FactorBase, FactorRecord
from registry.builtin_types import CONFIG_FACTOR_TYPES


def load_factor(record: FactorRecord, validate: bool = False) -> FactorBase:
    if record.type == "config":
        return _load_config_factor(record)
    elif record.type == "plugin":
        return _load_plugin_factor(record, validate=validate)
    else:
        raise ValueError(f"Unknown factor type: {record.type!r}")


def _load_config_factor(record: FactorRecord) -> FactorBase:
    defn = yaml.safe_load(record.definition)
    factor_type = defn.get("type")
    if factor_type not in CONFIG_FACTOR_TYPES:
        raise ValueError(
            f"Unknown config factor type: {factor_type!r}. "
            f"Available: {list(CONFIG_FACTOR_TYPES)}"
        )
    cls = CONFIG_FACTOR_TYPES[factor_type]
    return cls(
        name=record.name,
        params=defn.get("params", {}),
        data_sources=defn.get("data_sources", {}),
        granularity=record.granularity,
    )


def _load_plugin_factor(record: FactorRecord, validate: bool = False) -> FactorBase:
    """exec() the plugin source and find the FactorBase subclass inside."""
    namespace: dict = {}
    code = compile(record.definition, filename=f"<factor:{record.name}>", mode="exec")
    exec(code, namespace)  # noqa: S102

    candidates = [
        v for v in namespace.values()
        if isinstance(v, type) and issubclass(v, FactorBase) and v is not FactorBase
    ]
    if not candidates:
        raise ValueError(
            f"Plugin '{record.name}' must define a class that inherits from FactorBase"
        )
    instance = candidates[0]()

    if validate:
        _sandbox_validate(instance)

    return instance


def _sandbox_validate(factor: FactorBase):
    """Run compute() with null context to catch runtime errors before hot-loading."""
    import pandas as pd
    from datetime import datetime

    class _NullCtx:
        def get_data(self, *a, **kw): return pd.DataFrame()
        def get_factor(self, *a, **kw): return pd.Series(dtype=float)

    factor.compute(["TEST.SZ"], datetime(2024, 1, 1), _NullCtx())
