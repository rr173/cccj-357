"""FastAPI application exposing the merge queue.

The service acts on a real local Git repository only; no remote hosting is
contacted.  Long-running test processes are supervised by the engine; the API
can wait for a settled state with ``?settle=1`` (used by the demo and tests).
"""

from __future__ import annotations

import os
from typing import Optional

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

from .engine import Engine, QueueError


class EnqueueBody(BaseModel):
    commit: str
    title: Optional[str] = None
    base_branch: Optional[str] = None


def create_app(
    repo_root: str | None = None,
    db_path: str | None = None,
    *,
    branch: str = "main",
    test_cmd: str | None = None,
    test_timeout: float | None = None,
    state_dir: str | None = None,
) -> FastAPI:
    repo = repo_root or os.environ["MQ_REPO"]
    database = db_path or os.environ.get("MQ_DB") or os.path.join(repo, ".mq.sqlite3")
    engine = Engine(
        repo, database, branch=branch, test_cmd=test_cmd,
        test_timeout=test_timeout, state_dir=state_dir,
    )
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def lifespan(_app):
        yield
        engine.close()

    app = FastAPI(title="Local merge queue", version="0.1.0", lifespan=lifespan)
    app.state.engine = engine

    def handle(exc: QueueError) -> HTTPException:
        return HTTPException(status_code=exc.status, detail=exc.body()["error"])

    @app.get("/health")
    def health() -> dict:
        return {"ok": True, "branch": branch, "repo": engine.repo}

    @app.post("/requests", status_code=201)
    def enqueue(body: EnqueueBody) -> dict:
        if body.base_branch is not None and body.base_branch != branch:
            raise HTTPException(
                status_code=400,
                detail={"code": "unsupported_base",
                        "message": f"this queue only targets {branch!r}"},
            )
        try:
            rid = engine.enqueue(body.commit, title=body.title)
        except QueueError as exc:
            raise handle(exc)
        return {"request_id": rid, "state": "waiting"}

    @app.post("/requests/{request_id}/withdraw")
    def withdraw(request_id: int) -> dict:
        try:
            return engine.withdraw(request_id)
        except QueueError as exc:
            raise handle(exc)

    @app.get("/requests/{request_id}")
    def request_detail(request_id: int) -> dict:
        try:
            return engine.request(request_id)
        except QueueError as exc:
            raise handle(exc)

    @app.get("/queue")
    def queue_state(settle: bool = Query(False)) -> dict:
        if settle:
            return engine.settle()
        return engine.state()

    @app.post("/queue/settle")
    def settle_queue() -> dict:
        return engine.settle()

    @app.get("/attempts")
    def attempts() -> dict:
        return {"attempts": engine.attempts()}

    @app.get("/events")
    def events(limit: int = Query(200, ge=1, le=2000)) -> dict:
        rows = engine.db.all(
            "SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,))
        import json as _json

        return {"events": [
            {"id": r["id"], "ts": r["ts"], "kind": r["kind"],
             "request_id": r["request_id"], "queue_id": r["queue_id"],
             "attempt_no": r["attempt_no"],
             "payload": _json.loads(r["payload_json"]) if r["payload_json"] else None}
            for r in rows
        ]}

    return app


def app_factory() -> FastAPI:
    """Entry point for `uvicorn merge_queue.api:app_factory --factory`."""
    return create_app()


app = None  # build via app_factory or create_app(...)
