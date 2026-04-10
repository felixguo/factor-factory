import logging
from datetime import datetime
from apscheduler.schedulers.background import BackgroundScheduler

logger = logging.getLogger(__name__)


class Precomputer:
    """Reads schedule crons from factor DB and triggers precomputation via LiveFacade."""

    def __init__(self, registry, live_facade, all_symbols_fn):
        self._registry = registry
        self._live = live_facade
        self._get_symbols = all_symbols_fn  # callable -> list[str]
        self._scheduler = BackgroundScheduler()

    def start(self):
        self._reload_schedules()
        self._scheduler.start()
        logger.info("Precomputer scheduler started")

    def stop(self):
        self._scheduler.shutdown(wait=False)

    def trigger(self, factor_name: str):
        """Manually trigger precompute for a single factor."""
        self._run_precompute(factor_name)

    def _reload_schedules(self):
        self._scheduler.remove_all_jobs()
        for record in self._registry.store.get_all():
            if record.enabled and record.schedule:
                self._scheduler.add_job(
                    self._run_precompute,
                    trigger="cron",
                    args=[record.name],
                    id=record.name,
                    **self._parse_cron(record.schedule),
                )
                logger.info(
                    "Scheduled precompute for '%s' at '%s'", record.name, record.schedule
                )

    def _run_precompute(self, factor_name: str):
        symbols = self._get_symbols()
        ts = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        logger.info(
            "Precomputing '%s' for %d symbols at %s", factor_name, len(symbols), ts
        )
        try:
            self._live.get_factors(symbols=symbols, factors=[factor_name], ts=ts)
        except Exception as exc:
            logger.error("Precompute failed for '%s': %s", factor_name, exc)

    @staticmethod
    def _parse_cron(cron_str: str) -> dict:
        """Parse '0 16 * * 1-5' into APScheduler kwargs."""
        parts = cron_str.strip().split()
        keys = ["minute", "hour", "day", "month", "day_of_week"]
        return {k: v for k, v in zip(keys, parts) if v != "*"}
