"""Shared harness for release tests and demos.

Wires together a :class:`~release.engine.ReleaseEngine`, the independent
instance processes (one long-lived agent per instance) and small helpers to
make an instance unhealthy, kill its process (out of contact) and restart it.
"""

from __future__ import annotations

import json
import os
import socket
import threading
import time
from pathlib import Path

from merge_queue.demo_repo import DemoRepo

from release.engine import ReleaseEngine
from release.supervisor import InstanceSupervisor


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class PackageHttpServer:
    """Serve the release API over real HTTP for package-mode instances.

    Instances are independent processes with no Git; they fetch package bytes
    from the service over HTTP.  This runs the very same FastAPI app on a
    loopback port (uvicorn in a background thread) so demos and tests exercise
    the real streaming upload/download paths.
    """

    def __init__(self, app, *, port: int | None = None,
                 stream_delay: float = 0.0):
        self.port = port or _free_port()
        self.base_url = f"http://127.0.0.1:{self.port}/release"
        self.package_url = self.base_url
        self._config = None
        self._server = None
        self._app = app
        if stream_delay:
            app.state.engine.package_stream_delay = stream_delay

    def start(self):
        import uvicorn
        config = uvicorn.Config(self._app, host="127.0.0.1", port=self.port,
                                log_level="warning", lifespan="on",
                                access_log=False)
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)
        self._thread.start()
        deadline = time.time() + 10
        while time.time() < deadline:
            if getattr(self._server, "started", False):
                try:
                    with socket.create_connection(("127.0.0.1", self.port),
                                                  timeout=0.5):
                        return self
                except OSError:
                    pass
            time.sleep(0.02)
        raise RuntimeError("release API did not start on loopback")

    def stop(self):
        if self._server is not None:
            self._server.should_exit = True
            self._thread.join(timeout=10)


class ReleaseHarness:
    def __init__(self, tmp_path: Path, *, repo: DemoRepo, instances: list[str],
                 stable_version: str, poll_interval: float = 0.03,
                 default_check_delay: float = 0.3, mode: str = "commit",
                 initial_package: dict | None = None,
                 package_url: str | None = None,
                 fetch_chunk_delay: float = 0.0,
                 min_serving: int | None = None):
        self.tmp = Path(tmp_path)
        self.repo = repo
        self.default_check_delay = default_check_delay
        self.mode = mode
        self.min_serving = min_serving
        self.instances_root = str(self.tmp / "instances")
        self.state_dir = str(self.tmp / "release-state")
        self.db_path = str(self.tmp / "release.sqlite3")
        self.supervisor = InstanceSupervisor(
            self.instances_root, poll_interval=poll_interval,
            package_url=package_url or os.environ.get("RL_PACKAGE_URL"),
            fetch_chunk_delay=fetch_chunk_delay)
        self.engine = ReleaseEngine(
            self.db_path,
            instances_root=self.instances_root,
            repo_root=repo.path,
            branch="main",
            merge_queue_db=str(self.tmp / "demo" / ".mq.sqlite3"),
            state_dir=self.state_dir,
            heartbeat_timeout=1.0,
        )
        self.environment = "staging"
        self.http_server = None
        self.api_server = None
        if package_url is None and mode == "package":
            # Stand up the real release API over loopback HTTP so the
            # independent instance processes can fetch package bytes.
            self.start_api_server()
        self.stable_digest = None
        if mode == "package":
            initial = self._register_initial(initial_package)
            created = self.engine.provision_package_environment(
                self.environment, instances, initial_package=initial,
                min_serving=min_serving)
            self.stable_version = created["stable_version"]
            self.stable_digest = created["stable_package"]["digest"]
        else:
            self.stable_version = stable_version
            self.engine.provision_environment(
                self.environment, instances, stable_version,
                min_serving=min_serving)
        for inst in instances:
            self.supervisor.provision(
                self.environment, inst, self.stable_version,
                stable_digest=self.stable_digest)
            if default_check_delay:
                self.set_health(inst, check_delay=default_check_delay)
            self.supervisor.start(self.environment, inst)
        self.instances = list(instances)
        self._wait_heartbeats()

    def start_api_server(self, *, port: int | None = None,
                         stream_delay: float = 0.0) -> PackageHttpServer:
        """Run the real FastAPI release app over loopback HTTP and rewire the
        harness to the app-owned engine (which also runs the pump thread)."""
        from release.api import create_app
        app = create_app(
            self.db_path, instances_root=self.instances_root,
            repo_root=self.repo.path, branch="main",
            merge_queue_db=str(self.tmp / "demo" / ".mq.sqlite3"),
            state_dir=self.state_dir, heartbeat_timeout=1.0)
        server = PackageHttpServer(app, port=port, stream_delay=stream_delay).start()
        if self.engine is not app.state.engine:
            self.engine.close()
            self.engine = app.state.engine
        self.api_server = server
        self.http_server = server
        # Agents started afterwards use the same loopback API for packages.
        self.supervisor.package_url = server.package_url
        return server

    @property
    def gateway_base(self) -> str | None:
        """Base URL of the unified traffic entry (includes the /release prefix)."""
        return self.api_server.base_url if self.api_server is not None else None

    def _register_initial(self, spec: dict | None) -> dict:
        """Register the initial stable package through the streaming path.

        ``spec`` may provide ``bytes`` (raw) or ``base64`` for convenience in
        tests; the bytes are streamed into custody here rather than stored in
        the environment record.
        """
        if spec is None:
            raise RuntimeError("package mode needs an initial_package spec")
        data = spec.get("bytes")
        if data is None and spec.get("base64") is not None:
            import base64
            data = base64.b64decode(spec["base64"])
        if data is not None:
            import hashlib
            import io
            digest = spec.get("digest") or hashlib.sha256(data).hexdigest()
            self.engine.register_package_stream(
                commit=spec["commit"], digest=digest,
                stream=io.BytesIO(data), length=len(data))
            return {"digest": digest, "commit": spec["commit"]}
        return {"digest": spec["digest"], "commit": spec["commit"]}

    def _wait_heartbeats(self, timeout: float = 5.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if all(self.engine._reachable(self.environment, i)
                   for i in self.instances):
                return
            time.sleep(0.03)
        raise RuntimeError("instance agents did not become reachable")

    # ------------------------------------------------------------- faults
    def set_health(self, instance: str, *, unhealthy_versions: list[str] | None = None,
                   check_delay: float | None = None,
                   restore_delay: float | None = None) -> None:
        """Change the policy the independent agent consults on its next check.

        Omitting a delay preserves the value already configured for the
        instance (the harness default), so fault injection cannot accidentally
        make a check run earlier than expected.
        """
        path = os.path.join(
            self.supervisor.dir_of(self.environment, instance), "health.json")
        current = {}
        if os.path.exists(path):
            try:
                with open(path, encoding="utf-8") as fh:
                    current = json.load(fh)
            except (OSError, json.JSONDecodeError):
                current = {}
        if check_delay is None:
            check_delay = current.get("check_delay", 0.0)
        if restore_delay is None:
            restore_delay = current.get("restore_delay", 0.0)
        with open(path, "w", encoding="utf-8") as fh:
            json.dump({"unhealthy_versions": unhealthy_versions
                       if unhealthy_versions is not None
                       else current.get("unhealthy_versions", []),
                       "check_delay": check_delay,
                       "restore_delay": restore_delay}, fh)

    def kill_instance(self, instance: str) -> None:
        """Simulate loss of contact: the instance process is gone."""
        self.supervisor.kill(self.environment, instance)

    def restart_instance(self, instance: str) -> None:
        """Simulate the host coming back; the agent reads its version back."""
        self.supervisor.start(self.environment, instance)
        self._wait_heartbeats()

    # ------------------------------------------------------------- traffic plane
    def traffic_view(self) -> dict:
        return self.engine.traffic_status(self.environment)

    def traffic_instance(self, instance: str) -> dict:
        return next(i for i in self.traffic_view()["instances"]
                    if i["instance"] == instance)

    def heartbeat_of(self, instance: str) -> dict:
        return self.engine._read_heartbeat(self.environment, instance)

    def wait_traffic_state(self, instance: str, state: str, *,
                           timeout: float = 20.0) -> dict:
        ok = self.wait_until(
            lambda: self.traffic_instance(instance)["traffic_state"] == state,
            timeout=timeout)
        view = self.traffic_instance(instance)
        assert ok, (f"instance {instance} never reached traffic state {state};"
                    f" last={view['traffic_state']} reason={view['reason']}")
        return view

    def wait_inflight(self, instance: str, count: int = 1, *,
                      timeout: float = 5.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            hb = self.heartbeat_of(instance)
            if int(hb.get("in_flight") or 0) >= count:
                return True
            time.sleep(0.02)
        return False

    def biz_direct_url(self, instance: str, path: str = "/__traffic") -> str:
        ep = self.engine._biz_endpoint(self.environment, instance)
        assert ep, f"instance {instance} has no biz endpoint file"
        return f"http://{ep['host']}:{ep['port']}{path}"

    def invoke_biz(self, *, instance: str | None = None, delay: float = 0.0,
                    request_id: str | None = None, fail: bool = False,
                    timeout: float = 30.0):
        """Call the UNIFIED traffic entry over real HTTP (not the instance
        port directly); returns the httpx response."""
        import httpx
        assert self.gateway_base, "call start_api_server() before invoke_biz"
        params = {"delay": str(delay)}
        if instance is not None:
            params["instance"] = instance
        if request_id is not None:
            params["request_id"] = request_id
        if fail:
            params["fail"] = "1"
        return httpx.get(f"{self.gateway_base}/traffic/{self.environment}/biz",
                         params=params, timeout=timeout)

    def invoke_biz_thread(self, **kwargs):
        """Run invoke_biz in a background thread; returns (thread, result box)."""
        import threading as _t
        box: dict = {}

        def _run():
            try:
                box["response"] = self.invoke_biz(**kwargs)
            except BaseException as exc:  # noqa: BLE001
                box["error"] = exc

        th = _t.Thread(target=_run, daemon=True)
        th.start()
        return th, box

    def kill_all_agents_scoped(self) -> None:
        """Safety net for tests: SIGKILL every agent process whose command line
        references this harness instance root."""
        import subprocess as _sp
        root = self.instances_root
        try:
            out = _sp.run(["pgrep", "-f", "release/agent[.]py"],
                          capture_output=True, text=True, timeout=5).stdout
        except Exception:
            return
        for pid in out.split():
            try:
                cmd = open(f"/proc/{pid}/cmdline", "rb").read().replace(
                    b"\0", b" ").decode(errors="replace")
            except OSError:
                continue
            if root in cmd:
                try:
                    os.kill(int(pid), 9)
                except OSError:
                    pass

    def observed_version(self, instance: str) -> str | None:
        return self.engine._observed_version(self.environment, instance)

    def observed_digest(self, instance: str) -> str | None:
        return self.engine._observe(self.environment, instance).get("digest")

    def local_package(self, instance: str, digest: str) -> str:
        """Where the instance keeps its own verified copy of a package."""
        return os.path.join(self.supervisor.dir_of(self.environment, instance),
                            "packages", f"{digest}.pkg")

    def db_one(self, sql: str, params: tuple = ()):
        return self.engine.db.one(sql, params)

    def wait_until(self, predicate, *, timeout: float = 20.0,
                   step: float = 0.03) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.engine.pump()
            if predicate():
                return True
            time.sleep(step)
        self.engine.pump()
        return bool(predicate())

    def close(self) -> None:
        # Stop the API server first: its lifespan stops the pump thread and
        # closes the app-owned engine (which the harness points at).
        if getattr(self, "api_server", None) is not None:
            try:
                self.api_server.stop()
            finally:
                self.api_server = None
                self.http_server = None
        # Close whatever engine the harness currently holds (the app engine or
        # a replacement installed by a restart test); ReleaseDb.close is
        # idempotent, so the lifespan's own close is safe to repeat.
        try:
            self.engine.close()
        except Exception:
            pass
        self.supervisor.stop_all()
        # Belt-and-braces: any agent from this root that survived a kill race.
        self.kill_all_agents_scoped()
