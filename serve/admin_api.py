from datetime import datetime, timezone
from typing import Optional
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from registry import Registry
from registry.factor_base import FactorRecord


class FactorCreateRequest(BaseModel):
    name: str
    type: str
    definition: str
    depends_on: list[str] = []
    granularity: str = "daily"
    schedule: Optional[str] = None
    description: str = ""


class FactorStatusRequest(BaseModel):
    enabled: bool


class FactorResponse(BaseModel):
    name: str
    type: str
    definition: str
    depends_on: list[str]
    granularity: str
    schedule: Optional[str]
    enabled: bool
    version: int
    updated_at: str


def _record_to_response(record: FactorRecord) -> FactorResponse:
    return FactorResponse(
        name=record.name,
        type=record.type,
        definition=record.definition,
        depends_on=record.depends_on,
        granularity=record.granularity,
        schedule=record.schedule,
        enabled=record.enabled,
        version=record.version,
        updated_at=record.updated_at.isoformat(),
    )


def make_admin_app(registry: Registry) -> FastAPI:
    app = FastAPI(title="Factor Factory Admin API")
    store = registry.store

    @app.get("/api/factors", response_model=list[FactorResponse])
    def list_factors():
        return [_record_to_response(r) for r in store.get_all()]

    @app.get("/api/factors/{name}", response_model=FactorResponse)
    def get_factor(name: str):
        record = store.get(name)
        if not record:
            raise HTTPException(status_code=404, detail=f"Factor '{name}' not found")
        return _record_to_response(record)

    @app.post("/api/factors", response_model=FactorResponse, status_code=201)
    def create_factor(req: FactorCreateRequest):
        record = FactorRecord(
            name=req.name,
            type=req.type,
            definition=req.definition,
            depends_on=req.depends_on,
            granularity=req.granularity,
            schedule=req.schedule,
            enabled=True,
            version=1,
            updated_at=datetime.now(timezone.utc).replace(tzinfo=None),
        )
        store.upsert(record)
        registry.reload(record)
        return _record_to_response(store.get(req.name))

    @app.put("/api/factors/{name}", response_model=FactorResponse)
    def update_factor(name: str, req: FactorCreateRequest):
        existing = store.get(name)
        if not existing:
            raise HTTPException(status_code=404, detail=f"Factor '{name}' not found")
        record = FactorRecord(
            name=name,
            type=req.type,
            definition=req.definition,
            depends_on=req.depends_on,
            granularity=req.granularity,
            schedule=req.schedule,
            enabled=existing.enabled,
            version=existing.version + 1,
            updated_at=datetime.now(timezone.utc).replace(tzinfo=None),
        )
        store.upsert(record)
        registry.reload(record)
        return _record_to_response(store.get(name))

    @app.patch("/api/factors/{name}/status", response_model=FactorResponse)
    def patch_status(name: str, req: FactorStatusRequest):
        record = store.get(name)
        if not record:
            raise HTTPException(status_code=404, detail=f"Factor '{name}' not found")
        store.set_enabled(name, req.enabled)
        if req.enabled:
            registry.reload(store.get(name))
        else:
            registry.unload(name)
        return _record_to_response(store.get(name))

    @app.delete("/api/factors/{name}", status_code=204)
    def delete_factor(name: str):
        record = store.get(name)
        if not record:
            raise HTTPException(status_code=404, detail=f"Factor '{name}' not found")
        store.delete(name)
        registry.unload(name)

    return app
