import logging
import threading
import time
from datetime import datetime, timezone

logger = logging.getLogger(__name__)


class RegistryWatcher:
    """Polls the DB for factor changes and hot-reloads them into the registry."""

    def __init__(self, registry, interval_seconds: int = 30):
        self._registry = registry
        self._interval = interval_seconds
        self._last_check = datetime.now(timezone.utc).replace(tzinfo=None)
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()

    def start(self):
        self._thread = threading.Thread(target=self._loop, daemon=True, name="registry-watcher")
        self._thread.start()
        logger.info("RegistryWatcher started (interval=%ds)", self._interval)

    def stop(self):
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=5)

    def _loop(self):
        while not self._stop_event.wait(timeout=self._interval):
            self._check_for_updates()

    def _check_for_updates(self):
        try:
            updated = self._registry.store.get_updated_since(self._last_check)
            self._last_check = datetime.now(timezone.utc).replace(tzinfo=None)
            for record in updated:
                if record.enabled:
                    logger.info("Hot-reloading factor: %s (v%d)", record.name, record.version)
                    try:
                        self._registry.reload(record)
                    except Exception as exc:
                        logger.error(
                            "Failed to reload factor '%s': %s — keeping old version",
                            record.name, exc,
                        )
                else:
                    logger.info("Unloading disabled factor: %s", record.name)
                    self._registry.unload(record.name)
        except Exception as exc:
            logger.error("Watcher poll error: %s", exc)
