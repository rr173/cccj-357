"""FastAPI application for batched rolling releases.

Runs alongside the merge-queue API.  It needs the same Git repository and the
path of the merge-queue SQLite database so a candidate can be proven to be an
exact commit the merge queue confirmed as merged and still present on the
target branch.

Package mode: environments whose instances have no Git can take their build
artefacts from this service.  ``POST /release/packages`` registers a package
for a full commit (streamed to disk, SHA-256 verified), ``GET
/release/packages/{digest}/content`` streams it back and ``DELETE
/release/packages/{digest}`` reclaims it when nothing is using it.  Requests
and responses are streamed chunk by chunk; a package is never held in memory
by the service.
"""

from __future__ import annotations

import os
import threading
from contextlib import asynccontextmanager
from typing import Optional

import httpx
import anyio
from fastapi import APIRouter, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field
from starlette.background import BackgroundTask

from .engine import ReleaseEngine, ReleaseError
from .supervisor import InstanceSupervisor


class EnvironmentBody(BaseModel):
    name: str
    instances: list[str] = Field(min_length=1)
    stable_version: str | None = None
    # Minimum number of instances that must keep accepting new requests while
    # a traffic-protected release drains/switches instances.  Omit/null keeps
    # the original unprotected rolling behaviour.
    min_serving: Optional[int] = Field(default=None, ge=1)
    # Package mode: select with mode='package' and name the initial stable
    # package either by digest (registered first) or inline with bytes.
    mode: str = "commit"
    initial_package: Optional[dict] = None


class TrafficPolicyBody(BaseModel):
    # null disables traffic protection and returns the environment to the
    # original unprotected batch driver for future releases.
    min_serving: Optional[int] = Field(default=None, ge=1)


class ReleaseBody(BaseModel):
    environment: str
    commit: Optional[str] = None
    batches: list[list[str]] = Field(min_length=1)
    request_key: str
    digest: Optional[str] = None
    # The candidate package must be registered through PUT /packages first;
    # the service never accepts a whole package in a JSON body.
    package: Optional[dict] = None


class PackageBody(BaseModel):
    commit: str
    sha256: str
    size: Optional[int] = None


def _query_float(query: str, name: str, *, default: float) -> float:
    """Extract one float query parameter from a raw query string."""
    for part in query.split("&"):
        if not part:
            continue
        key, _, value = part.partition("=")
        if key == name:
            try:
                return float(value)
            except (TypeError, ValueError):
                return default
    return default


def build_router(engine: ReleaseEngine) -> APIRouter:
    router = APIRouter()

    def handle(exc: ReleaseError) -> HTTPException:
        return HTTPException(status_code=exc.status, detail=exc.body())

    @router.get("/health")
    def health() -> dict:
        return {"ok": True, "service": "rolling-release",
                "instances_root": engine.instances_root,
                "package_mode": True}

    # ------------------------------------------------------------- packages
    @router.put("/packages/{digest}")
    async def register_package(digest: str, request: Request,
                               commit: str, sha256: Optional[str] = None,
                               size: Optional[int] = None):
        """Register (or idempotently re-register) a package.

        The commit is the full Git commit the package was built from; the
        request body is the raw package bytes and must hash to the digest in
        the path.  Bytes are handed to custody chunk by chunk as the body
        arrives — never accumulated in memory.  Retrying the same
        registration is safe; binding a different digest to a commit is
        rejected forever.
        """
        if sha256 is not None and sha256.strip().lower() != digest.strip().lower():
            raise HTTPException(status_code=400, detail={
                "code": "digest_mismatch",
                "message": "path digest and sha256 query parameter disagree"})
        expected = None
        cl = request.headers.get("content-length")
        if cl is not None and cl.isdigit():
            expected = int(cl)
        elif size is not None:
            expected = int(size)
        import anyio
        handle = await anyio.to_thread.run_sync(
            lambda: engine.begin_package_upload(commit=commit, digest=digest))
        received = 0
        finishes = False
        try:
            async for chunk in request.stream():
                if not chunk:
                    continue
                received += len(chunk)
                await anyio.to_thread.run_sync(
                    engine.append_package_upload, handle, bytes(chunk))
            finishes = True
            if expected is not None and received != expected:
                raise ReleaseError(
                    400, "length_mismatch",
                    f"received {received} bytes but the request declared"
                    f" {expected}")
            return await anyio.to_thread.run_sync(
                engine.finish_package_upload, handle)
        finally:
            if not finishes:
                # Transport aborted (e.g. a client that stops mid-upload):
                # the package stays incomplete and is never fetchable.
                await anyio.to_thread.run_sync(
                    engine.abort_package_upload, handle)

    @router.get("/packages")
    def list_packages() -> dict:
        return {"packages": engine.packages_list()}

    @router.get("/packages/{digest}")
    def package_detail(digest: str) -> dict:
        try:
            return engine.package(digest)
        except ReleaseError as exc:
            raise handle(exc)

    @router.get("/packages/{digest}/content")
    def package_content(digest: str):
        try:
            opened = engine.fetch_package(digest)
        except ReleaseError as exc:
            raise handle(exc)
        fh = opened["file"]
        import asyncio
        # Optional download throttle (seconds between chunks).  It is also a
        # test hook: it makes a transfer observably in-progress.
        delay = float(getattr(engine, "package_stream_delay", 0) or 0)

        async def chunks():
            try:
                while True:
                    chunk = fh.read(64 * 1024)
                    if not chunk:
                        break
                    yield chunk
                    if delay:
                        await asyncio.sleep(delay)
            finally:
                fh.close()
                engine.end_fetch_package(opened["lease_id"])

        def release_lease():
            # Idempotent: end_fetch_package tolerates a lease already deleted
            # by the streaming generator.
            try:
                engine.end_fetch_package(opened["lease_id"])
            except Exception:
                pass

        headers = {
            "X-Package-Sha256": opened["digest"],
            "X-Package-Commit": opened["commit"],
            "Content-Length": str(opened["size"]),
            "Content-Disposition":
                f'attachment; filename="{opened["digest"]}.pkg"',
        }
        return StreamingResponse(chunks(), media_type="application/octet-stream",
                                 headers=headers,
                                 background=BackgroundTask(release_lease))

    @router.delete("/packages/{digest}")
    def reclaim_package(digest: str) -> dict:
        try:
            return engine.reclaim_package(digest)
        except ReleaseError as exc:
            raise handle(exc)

    # ---------------------------------------------------------- environments
    @router.post("/environments", status_code=201)
    def create_environment(body: EnvironmentBody) -> dict:
        try:
            if body.mode == "package":
                if body.initial_package is None:
                    raise ReleaseError(
                        400, "initial_package_required",
                        "a package-mode environment needs an initial stable"
                        " package")
                return engine.provision_package_environment(
                    body.name, body.instances,
                    initial_package=body.initial_package,
                    min_serving=body.min_serving)
            if body.mode != "commit":
                raise ReleaseError(400, "bad_mode",
                                   f"unknown environment mode {body.mode!r}")
            if not body.stable_version:
                raise ReleaseError(
                    400, "stable_version_required",
                    "a stable_version is required in commit mode")
            return engine.provision_environment(
                body.name, body.instances, body.stable_version,
                min_serving=body.min_serving)
        except ReleaseError as exc:
            raise handle(exc)

    @router.put("/environments/{name}/traffic-policy")
    def set_traffic_policy(name: str, body: TrafficPolicyBody) -> dict:
        """Set or clear the minimum number of traffic-serving instances."""
        try:
            return engine.set_traffic_policy(name, body.min_serving)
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

    # ------------------------------------------------------- traffic data plane
    @router.get("/traffic/{name}")
    def traffic_status(name: str) -> dict:
        """Which instances are serving, draining or waiting to recover, the
        configured minimum and an explicit explanation of any capacity wait."""
        try:
            return engine.traffic_status(name)
        except ReleaseError as exc:
            raise handle(exc)

    @router.get("/traffic/{name}/biz")
    async def traffic_biz(name: str, request: Request) -> JSONResponse:
        """Unified HTTP entry for business traffic.

        The service selects an instance that is currently accepting traffic
        (durable orchestrator state plus a fresh agent gate observation) and
        proxies the request to that *independent instance process*'s own
        business server.  The instance response names the handling instance and
        the version it ran.  A request rejected at an instance's drain gate
        (``503 gate_closed``) is safely retried on another candidate because it
        never reached the business handler; transport/process failures are
        returned to the caller without hand-over (an in-flight request on a
        dead instance is allowed to fail).  When no instance can serve, the
        entry returns 503 with the capacity waiting explanation.
        """
        pinned = request.query_params.get("instance") or None
        try:
            selection = await anyio.to_thread.run_sync(
                lambda: engine.traffic_candidates(name, pinned=pinned))
        except ReleaseError as exc:
            raise handle(exc)

        query = request.url.query
        delay = _query_float(query, "delay", default=0.0)
        timeout = httpx.Timeout(connect=2.0, read=max(30.0, delay + 20.0),
                                write=10.0, pool=5.0)
        attempts = []
        last_gate_closed = None
        async with httpx.AsyncClient(timeout=timeout) as client:
            for target in selection["candidates"]:
                url = f"http://{target['host']}:{target['port']}/biz"
                try:
                    upstream = await client.get(url, params=query)
                except httpx.HTTPError as exc:
                    # The instance process may have died while handling the
                    # request.  Do NOT retry elsewhere: the request may already
                    # be accepted and running there.
                    raise HTTPException(
                        status_code=502, detail={
                            "code": "instance_request_failed",
                            "message": f"business request to instance"
                                       f" {target['instance']} failed: {exc}",
                            "instance": target["instance"],
                            "environment": name,
                            "attempts": attempts + [{
                                "instance": target["instance"],
                                "error": type(exc).__name__}]})
                attempts.append({"instance": target["instance"],
                                 "status": upstream.status_code})
                if upstream.status_code == 503 and \
                        upstream.headers.get("x-traffic-gate") == "closed":
                    last_gate_closed = target["instance"]
                    continue
                try:
                    payload = upstream.json()
                except ValueError:
                    payload = {"ok": False, "code": "bad_instance_response",
                               "body": upstream.text[:500]}
                if isinstance(payload, dict):
                    payload["gateway"] = {
                        "service": "rolling-release",
                        "entry": f"/release/traffic/{name}/biz",
                        "environment": name,
                        "selected_instance": target["instance"],
                        "pinned": pinned,
                        "attempts": attempts,
                    }
                return JSONResponse(status_code=upstream.status_code,
                                     content=payload)
        # Every candidate rejected at its drain gate between selection and
        # forwarding: report explicit unavailability with the wait picture.
        raise HTTPException(status_code=503, detail={
            "code": "no_serving_instance",
            "message": "every candidate closed its traffic gate before the"
                       " request was admitted; the environment is draining or"
                       " switching",
            "environment": name,
            "last_gate_closed_instance": last_gate_closed,
            "traffic": selection.get("waiting"),
        })

    @router.post("/releases", status_code=201)
    def start_release(body: ReleaseBody) -> dict:
        try:
            if body.package is not None:
                raise ReleaseError(
                    400, "inline_package_not_supported",
                    "packages are registered by streaming them to"
                    " PUT /packages/{digest}; a JSON body cannot carry a"
                    " whole package")
            return engine.start_release(
                environment=body.environment, commit=body.commit or "",
                batches=body.batches, request_key=body.request_key,
                digest=body.digest)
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
    package_url: str | None = None,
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
    pump_interval = float(os.environ.get("RL_PUMP_INTERVAL", "0.05"))
    pump_stop = threading.Event()

    def _pump_loop() -> None:
        # The service drives its durable state machine autonomously so a release
        # keeps draining/switching/rolling back even when no client polls.  The
        # engine's own lock + pump re-entrancy guard make this safe alongside
        # request-triggered pumps.
        while not pump_stop.is_set():
            try:
                engine.pump()
            except Exception:  # noqa: BLE001 - a pump failure must not kill the loop
                import logging
                logging.getLogger("release.pump").exception("engine pump failed")
            pump_stop.wait(pump_interval)

    @asynccontextmanager
    async def lifespan(_app):
        pump_thread = threading.Thread(
            target=_pump_loop, name="release-engine-pump", daemon=True)
        pump_thread.start()
        try:
            yield
        finally:
            pump_stop.set()
            pump_thread.join(timeout=3)
            engine.close()

    app = FastAPI(title="Batched rolling release", version="0.2.0",
                  lifespan=lifespan)
    app.state.engine = engine
    app.state.pump_stop = pump_stop
    app.state.supervisor = InstanceSupervisor(
        root, package_url=package_url or os.environ.get("RL_PACKAGE_URL"))
    app.include_router(build_router(engine), prefix="/release")
    return app


def app_factory() -> FastAPI:
    """Entry point: uvicorn release.api:app_factory --factory"""
    return create_app()


app = None  # build via app_factory or create_app(...)
