import logging
import yaml
from pathlib import Path
from datetime import datetime, timezone

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def load_config():
    with open("config/config.yaml") as f:
        return yaml.safe_load(f)


def seed_from_files(registry, config: dict):
    """Seed YAML factor definitions from local files into DB (only if not already present)."""
    seed_dir = config["registry"].get("seed_config_dir", "factors/config")
    for yaml_file in Path(seed_dir).glob("*.yaml"):
        with open(yaml_file) as f:
            data = yaml.safe_load(f)
        for factor_def in data.get("factors", []):
            if registry.store.get(factor_def["name"]):
                continue
            from registry.factor_base import FactorRecord
            record = FactorRecord(
                name=factor_def["name"],
                type="config",
                definition=yaml.dump(factor_def),
                depends_on=factor_def.get("depends_on", []),
                granularity=factor_def.get("granularity", "daily"),
                schedule=factor_def.get("schedule"),
                enabled=True,
                version=1,
                updated_at=datetime.now(timezone.utc).replace(tzinfo=None),
            )
            registry.store.upsert(record)
            logger.info("Seeded factor: %s", record.name)


def main():
    cfg = load_config()
    Path("data").mkdir(exist_ok=True)

    from registry.store import FactorStore
    from registry import Registry
    from registry.watcher import RegistryWatcher
    from executor.adapters import ClickHouseAdapter, ElasticsearchAdapter
    from executor.engine import Engine
    from serve.live import LiveFacade
    from serve.backtest import BacktestFacade
    from serve.api import FactorAPI
    from serve.admin_api import make_admin_app
    from scheduler.precompute import Precomputer
    import uvicorn

    store = FactorStore(cfg["db"]["path"])
    registry = Registry(store)

    if cfg["registry"].get("seed_on_startup"):
        seed_from_files(registry, cfg)

    registry.load_all()
    logger.info("Registry loaded with %d factors", len(registry._factors))

    adapters = {
        "clickhouse": ClickHouseAdapter(
            host=cfg["data_sources"]["clickhouse"]["host"],
            port=cfg["data_sources"]["clickhouse"]["port"],
            database=cfg["data_sources"]["clickhouse"]["database"],
        ),
        "elasticsearch": ElasticsearchAdapter(
            host=cfg["data_sources"]["elasticsearch"]["host"],
            port=cfg["data_sources"]["elasticsearch"]["port"],
        ),
    }

    engine = Engine(registry=registry, adapters=adapters)
    live = LiveFacade(engine=engine, ttl_seconds=cfg["cache"]["ttl_seconds"])
    backtest = BacktestFacade(engine=engine)
    api = FactorAPI(live=live, backtest=backtest)  # noqa: F841  (used by downstream importers)

    watcher = RegistryWatcher(
        registry=registry,
        interval_seconds=cfg["registry"]["watcher_interval_seconds"],
    )
    watcher.start()

    precomputer = Precomputer(
        registry=registry,
        live_facade=live,
        all_symbols_fn=lambda: [],  # TODO: wire to a symbol list source
    )
    precomputer.start()

    admin_app = make_admin_app(registry=registry)

    logger.info("Starting Factor Factory admin API on http://0.0.0.0:8000")
    try:
        uvicorn.run(admin_app, host="0.0.0.0", port=8000)
    finally:
        watcher.stop()
        precomputer.stop()


if __name__ == "__main__":
    main()
