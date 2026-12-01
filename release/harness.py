"""Shared harness for release tests and demos.

Wires together a :class:`~release.engine.ReleaseEngine`, the independent
instance processes (one long-lived agent per instance) and small helpers to
make an instance unhealthy, kill its process (out of contact) and restart it.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

from merge_queue.demo_repo import DemoRepo

from release.engine import ReleaseEngine
from release.supervisor import InstanceSupervisor


class ReleaseHarness:
    def __init__(self, tmp_path: Path, *, repo: DemoRepo, instances: list[str],
                 stable_version: str, poll_interval: float = 0.03,
                 default_check_delay: float = 0.3):
        self.tmp = Path(tmp_path)
        self.repo = repo
        self.default_check_delay = default_check_delay
        self.instances_root = str(self.tmp / "instances")
        self.state_dir = str(self.tmp / "release-state")
        self.db_path = str(self.tmp / "release.sqlite3")
        self.supervisor = InstanceSupervisor(
            self.instances_root, poll_interval=poll_interval)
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
        self.engine.provision_environment(
            self.environment, instances, stable_version)
        for inst in instances:
            self.supervisor.provision(
                self.environment, inst, stable_version)
            if default_check_delay:
                self.set_health(inst, check_delay=default_check_delay)
            self.supervisor.start(self.environment, inst)
        self.instances = list(instances)
        self._wait_heartbeats()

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
