"""Supervision of the independent instance-agent processes.

The release service never switches versions itself: for every provisioned
instance there is a separate, long-lived OS process running
``release/agent.py``.  This supervisor starts those processes (after building
each instance directory) and tracks their PIDs.  Tests can ``kill`` a process
to simulate an instance going out of contact, and ``start`` it again to
simulate the instance host restarting; the agent reads its durable
``current.json`` back and continues.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

AGENT_SCRIPT = str(Path(__file__).resolve().parent / "agent.py")


class InstanceSupervisor:
    def __init__(self, instances_root: str, *, python: str | None = None,
                 poll_interval: float = 0.05, package_url: str | None = None,
                 fetch_chunk_delay: float = 0.0):
        self.root = os.path.abspath(instances_root)
        os.makedirs(self.root, exist_ok=True)
        self.python = python or sys.executable or "python3"
        self.poll_interval = poll_interval
        # Base URL the agents use to fetch release packages.  Package-mode
        # instances have no Git, so they obtain bytes only from the service.
        self.package_url = package_url or os.environ.get("RL_PACKAGE_URL") or None
        self.fetch_chunk_delay = fetch_chunk_delay
        self._procs: dict[str, subprocess.Popen] = {}

    # ------------------------------------------------------------- layout
    def dir_of(self, environment: str, instance: str) -> str:
        return os.path.join(self.root, environment, instance)

    def provision(self, environment: str, instance: str, stable_version: str,
                  stable_digest: str | None = None) -> str:
        d = self.dir_of(environment, instance)
        os.makedirs(os.path.join(d, "commands"), exist_ok=True)
        os.makedirs(os.path.join(d, "reports"), exist_ok=True)
        os.makedirs(os.path.join(d, "packages"), exist_ok=True)
        current = os.path.join(d, "current.json")
        if not os.path.exists(current):
            bootstrap = {"version": stable_version, "epoch": 0,
                         "token": None, "kind": None}
            if stable_digest:
                bootstrap["digest"] = stable_digest
            tmp = current + ".bootstrap"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(bootstrap, fh, sort_keys=True)
            os.replace(tmp, current)
        return d

    def start(self, environment: str, instance: str) -> subprocess.Popen:
        d = self.dir_of(environment, instance)
        key = f"{environment}/{instance}"
        existing = self._procs.get(key)
        if existing is not None and existing.poll() is None:
            return existing
        log = open(os.path.join(d, "agent.log"), "a", encoding="utf-8")
        argv = [self.python, "-I", AGENT_SCRIPT, "--instance-dir", d,
                "--poll", str(self.poll_interval),
                "--biz-host", "127.0.0.1", "--biz-port", "0"]
        if self.package_url:
            argv += ["--package-url", self.package_url]
        if self.fetch_chunk_delay:
            argv += ["--fetch-chunk-delay", str(self.fetch_chunk_delay)]
        proc = subprocess.Popen(
            argv,
            stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
            env={"PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
                 "PYTHONPATH": str(Path(__file__).resolve().parent.parent),
                 "LC_ALL": "C", "LANG": "C"},
            # Own process group so teardown can signal the whole agent (the
            # embedded business server threads die with the process anyway).
            start_new_session=True,
        )
        self._procs[key] = proc
        return proc

    def stop(self, environment: str, instance: str) -> None:
        proc = self._procs.get(f"{environment}/{instance}")
        if proc is not None and proc.poll() is None:
            self._terminate(proc)

    @staticmethod
    def _terminate(proc: subprocess.Popen) -> None:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except (ProcessLookupError, PermissionError, OSError):
            proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError, OSError):
                proc.kill()
            proc.wait(timeout=5)

    def kill(self, environment: str, instance: str) -> None:
        """Simulate the instance process dying (no graceful shutdown)."""
        proc = self._procs.get(f"{environment}/{instance}")
        if proc is not None and proc.poll() is None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError, OSError):
                proc.kill()
            proc.wait(timeout=5)

    def is_alive(self, environment: str, instance: str) -> bool:
        proc = self._procs.get(f"{environment}/{instance}")
        return proc is not None and proc.poll() is None

    def stop_all(self) -> None:
        for key in list(self._procs):
            env, inst = key.split("/", 1)
            self.stop(env, inst)

    # ------------------------------------------------------------- liveness
    def heartbeat_age(self, environment: str, instance: str) -> float | None:
        path = os.path.join(self.dir_of(environment, instance), "heartbeat.json")
        if not os.path.exists(path):
            return None
        return time.time() - os.path.getmtime(path)
