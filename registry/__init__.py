import threading
from registry.factor_base import FactorBase, FactorRecord
from registry.store import FactorStore
from registry.loader import load_factor
from registry.dag import DAG


class Registry:
    """Central registry: loads factors from DB into live FactorBase instances and maintains the DAG."""

    def __init__(self, store: FactorStore):
        self._store = store
        self._dag = DAG()
        self._factors: dict[str, FactorBase] = {}
        self._lock = threading.RLock()

    def load_all(self):
        """Load all enabled factors from DB. Call once at startup."""
        for record in self._store.get_all():
            if record.enabled:
                self._load_record(record)

    def _load_record(self, record: FactorRecord, validate: bool = False):
        factor = load_factor(record, validate=validate)
        with self._lock:
            self._factors[record.name] = factor
            self._dag.update(record.name, record.depends_on)

    def reload(self, record: FactorRecord):
        """Hot-reload a single factor. Validates before swapping."""
        self._load_record(record, validate=True)

    def unload(self, name: str):
        with self._lock:
            self._factors.pop(name, None)
            self._dag.remove(name)

    def get_factor(self, name: str) -> FactorBase:
        with self._lock:
            if name not in self._factors:
                raise KeyError(f"Factor '{name}' not found in registry")
            return self._factors[name]

    def resolve(self, requested: list[str]) -> list[str]:
        with self._lock:
            return self._dag.resolve(requested)

    @property
    def store(self) -> FactorStore:
        return self._store
