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
                 fetch_chunk_delay: float = 0.0):
        self.tmp = Path(tmp_path)
        self.repo = repo
        self.default_check_delay = default_check_delay
        self.mode = mode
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
        if package_url is None and mode == "package":
            # Stand up the real release API over loopback HTTP so the
            # independent instance processes can fetch package bytes.
            from release.api import create_app
            app = create_app(
                self.db_path, instances_root=self.instances_root,
                repo_root=repo.path, branch="main",
                merge_queue_db=str(self.tmp / "demo" / ".mq.sqlite3"),
                state_dir=self.state_dir, heartbeat_timeout=1.0)
            server = PackageHttpServer(app).start()
            self.http_server = server
            self.supervisor.package_url = server.package_url
            self.engine.close()
            self.engine = app.state.engine
        self.stable_digest = None
        if mode == "package":
            initial = self._register_initial(initial_package)
            created = self.engine.provision_package_environment(
                self.environment, instances, initial_package=initial)
            self.stable_version = created["stable_version"]
            self.stable_digest = created["stable_package"]["digest"]
        else:
            self.stable_version = stable_version
            self.engine.provision_environment(
                self.environment, instances, stable_version)
        for inst in instances:
            self.supervisor.provision(
                self.environment, inst, self.stable_version,
                stable_digest=self.stable_digest)
            if default_check_delay:
                self.set_health(inst, check_delay=default_check_delay)
            self.supervisor.start(self.environment, inst)
        self.instances = list(instances)
        self._wait_heartbeats()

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
        self.supervisor.stop_all()
        self.engine.close()
        if getattr(self, "http_server", None) is not None:
            self.http_server.stop()
            self.http_server = None
