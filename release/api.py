"""FastAPI application for batched rolling releases.

Runs alongside the merge-queue API.  It needs the same Git repository and the
path of the merge-queue SQLite database so a candidate can be proven to be an
exact commit the merge queue confirmed as merged and still present on the
target branch.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import APIRouter, FastAPI, HTTPException
from pydantic import BaseModel, Field

from .engine import ReleaseEngine, ReleaseError
from .supervisor import InstanceSupervisor


class EnvironmentBody(BaseModel):
    name: str
    instances: list[str] = Field(min_length=1)
    stable_version: str


class ReleaseBody(BaseModel):
    environment: str
    commit: str
    batches: list[list[str]] = Field(min_length=1)
    request_key: str


def build_router(engine: ReleaseEngine) -> APIRouter:
    router = APIRouter()

    def handle(exc: ReleaseError) -> HTTPException:
        return HTTPException(status_code=exc.status,
                             detail={"code": exc.code, "message": exc.message})

    @router.get("/health")
    def health() -> dict:
        return {"ok": True, "service": "rolling-release",
                "instances_root": engine.instances_root}

    @router.post("/environments", status_code=201)
    def create_environment(body: EnvironmentBody) -> dict:
        try:
            return engine.provision_environment(
                body.name, body.instances, body.stable_version)
        except ReleaseError as exc:
            raise handle(exc)

    @router.get("/environments")
    def list_environments() -> dict:
        return {"environments": engine.environments()}

    @router.get("/environments/{name}")
    def environment_detail(name: str) -> dict:
        try:
            return engine.environment(name)
        except ReleaseError as exc:
            raise handle(exc)

    @router.get("/environments/{name}/instances")
    def environment_instances(name: str) -> dict:
        try:
            return engine.instance_versions(name)
        except ReleaseError as exc:
            raise handle(exc)

    @router.post("/releases", status_code=201)
    def start_release(body: ReleaseBody) -> dict:
        try:
            return engine.start_release(
                environment=body.environment, commit=body.commit,
                batches=body.batches, request_key=body.request_key)
        except ReleaseError as exc:
            raise handle(exc)

    @router.get("/releases")
    def list_releases(environment: Optional[str] = None) -> dict:
        try:
            return {"releases": engine.releases(environment)}
        except ReleaseError as exc:
            raise handle(exc)

    @router.get("/releases/{release_id}")
    def release_detail(release_id: int) -> dict:
        try:
            return engine.release(release_id)
        except ReleaseError as exc:
            raise handle(exc)

    @router.post("/releases/{release_id}/cancel")
    def cancel_release(release_id: int) -> dict:
        try:
            return engine.cancel_release(release_id)
        except ReleaseError as exc:
            raise handle(exc)

    return router


def create_app(
    db_path: str | None = None,
    *,
    instances_root: str | None = None,
    repo_root: str | None = None,
    branch: str = "main",
    merge_queue_db: str | None = None,
    state_dir: str | None = None,
    heartbeat_timeout: float = 2.0,
) -> FastAPI:
    repo = repo_root or os.environ.get("RL_REPO", "")
    database = db_path or os.environ.get("RL_DB", "")
    root = instances_root or os.environ.get("RL_INSTANCES_ROOT", "")
    mq_db = merge_queue_db or os.environ.get("MQ_DB", "")
    if not database or not root:
        raise RuntimeError(
            "db_path/instances_root (or RL_DB/RL_INSTANCES_ROOT) are required")
    engine = ReleaseEngine(
        database, instances_root=root, repo_root=repo or None, branch=branch,
        merge_queue_db=mq_db or None, state_dir=state_dir,
        heartbeat_timeout=heartbeat_timeout,
    )

    @asynccontextmanager
    async def lifespan(_app):
        yield
        engine.close()

    app = FastAPI(title="Batched rolling release", version="0.1.0",
                  lifespan=lifespan)
    app.state.engine = engine
    app.state.supervisor = InstanceSupervisor(root)
    app.include_router(build_router(engine), prefix="/release")
    return app


def app_factory() -> FastAPI:
    """Entry point: uvicorn release.api:app_factory --factory"""
    return create_app()


app = None  # build via app_factory or create_app(...)
