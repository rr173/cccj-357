"""Simulated service-instance process — independent from the release service.

Each instance is a long-lived independent OS process.  The release service
places command files in the instance's ``commands/`` mailbox; the agent polls
that mailbox, performs the version switch itself, runs a health check against
the switched version, and puts report files in its ``reports/`` mailbox.

The instance's real state lives under its own directory and survives process
restarts:

  ``current.json``   -- the version this process has actually switched to,
                        together with the monotonic command epoch that produced
                        it.  On startup the agent reads it back and (re)emits
                        any report that was lost when the previous process
                        exited after the switch took effect but before the
                        report was delivered.
  ``health.json``    -- per-version health policy (``unhealthy_versions``).
                        Editing it changes the result of the *next* health
                        check, which lets tests make one instance unhealthy.

Delivery model
==============
* Commands are named ``<epoch>-<kind>-<token>.json`` and carry an epoch that is
  monotonic per (environment, instance).  A command whose epoch is not greater
  than the epoch already applied is answered with a ``stale`` report and is
  never applied — a late switch from an old release can never move an instance
  back after it was restored.
* Reports are named with a random UUID and may be duplicated or reordered;
  the release service deduplicates them by ``(token, phase)``.
* Restart reconciliation: after reading ``current.json`` back, the agent
  re-emits the switch/health or restore report for the applied command if the
  corresponding report file is no longer present (delivery was lost).
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import sys
import time
import uuid
from pathlib import Path


def _atomic_write_json(path: str, payload: dict) -> None:
    tmp = f"{path}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, sort_keys=True)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


class InstanceAgent:
    def __init__(self, root: str, *, poll_interval: float = 0.05):
        self.root = os.path.abspath(root)
        self.cmds_dir = os.path.join(self.root, "commands")
        self.reports_dir = os.path.join(self.root, "reports")
        os.makedirs(self.cmds_dir, exist_ok=True)
        os.makedirs(self.reports_dir, exist_ok=True)
        self.current_path = os.path.join(self.root, "current.json")
        self.health_path = os.path.join(self.root, "health.json")
        self.heartbeat_path = os.path.join(self.root, "heartbeat.json")
        self.poll_interval = poll_interval
        self.running = True
        self.current = self._read_current()

    def heartbeat(self) -> None:
        _atomic_write_json(self.heartbeat_path, {
            "pid": os.getpid(), "ts": time.time(),
            "version": self.current["version"], "epoch": self.current["epoch"],
        })

    # ------------------------------------------------------------- state io
    def _read_current(self) -> dict:
        if os.path.exists(self.current_path):
            with open(self.current_path, encoding="utf-8") as fh:
                return json.load(fh)
        return {"version": None, "epoch": 0, "token": None, "kind": None}

    def _write_current(self, payload: dict) -> None:
        _atomic_write_json(self.current_path, payload)
        self.current = payload

    def _health_policy(self) -> dict:
        if os.path.exists(self.health_path):
            try:
                with open(self.health_path, encoding="utf-8") as fh:
                    return json.load(fh)
            except (OSError, json.JSONDecodeError):
                pass
        return {"unhealthy_versions": []}

    # ------------------------------------------------------------- reports
    def emit_report(self, cmd: dict, phase: str, *, ok: bool, detail: str = "",
                    version: str | None = None) -> str:
        report = {
            "token": cmd["token"],
            "release_id": cmd.get("release_id"),
            "environment": cmd["environment"],
            "instance": cmd["instance"],
            "epoch": int(cmd["epoch"]),
            "kind": cmd["kind"],
            "target": cmd["target"],
            "phase": phase,
            "ok": bool(ok),
            "detail": detail,
            "version": version if version is not None else self.current["version"],
            "reported_at": time.time(),
            "agent_pid": os.getpid(),
        }
        path = os.path.join(self.reports_dir, f"{uuid.uuid4().hex}.json")
        _atomic_write_json(path, report)
        return path

    # ------------------------------------------------------------- commands
    def _list_commands(self, *, include_done: bool = False) -> list[dict]:
        patterns = [os.path.join(self.cmds_dir, "*.json")]
        if include_done:
            patterns.append(os.path.join(self.cmds_dir, "*.json.done"))
        out = []
        for pattern in patterns:
            for path in glob.glob(pattern):
                try:
                    with open(path, encoding="utf-8") as fh:
                        cmd = json.load(fh)
                    cmd["_path"] = path
                    out.append(cmd)
                except (OSError, json.JSONDecodeError):
                    continue
        out.sort(key=lambda c: int(c["epoch"]))
        return out

    def _retire_command(self, path: str) -> None:
        """Move a processed command aside so it is never applied twice.

        A restarted agent reconciles from ``current.json`` instead; the
        renamed file stays on disk as an audit trail.
        """
        try:
            os.replace(path, path + ".done")
        except OSError:
            pass

    def _switch_version(self, cmd: dict) -> None:
        """The actual, durable version switch performed by this instance."""
        delay = float(os.environ.get("RL_INSTANCE_DELAY", "0") or 0)
        if delay:
            time.sleep(delay)
        self._write_current({
            "version": cmd["target"],
            "epoch": int(cmd["epoch"]),
            "token": cmd["token"],
            "kind": cmd["kind"],
        })
        self.emit_report(cmd, "switched", ok=True,
                         detail=f"instance switched to {cmd['target']}",
                         version=cmd["target"])

    def _run_health_check(self, cmd: dict) -> None:
        if self.current["version"] != cmd["target"]:
            # The process came back on a different version (an even newer
            # command already ran); the check belongs to a stale command.
            self.emit_report(cmd, "stale", ok=False,
                             detail="current version no longer matches command target",
                             version=self.current["version"])
            return
        policy = self._health_policy()
        unhealthy = list(policy.get("unhealthy_versions") or [])
        delay = float(policy.get("check_delay") or 0.0)
        if delay:
            time.sleep(delay)
        if cmd["target"] in unhealthy:
            self.emit_report(cmd, "health", ok=False,
                             detail=f"health check failed on {cmd['target']}",
                             version=cmd["target"])
        else:
            self.emit_report(cmd, "health", ok=True,
                             detail="health check passed", version=cmd["target"])

    def _restore_version(self, cmd: dict) -> None:
        policy = self._health_policy()
        delay = float(policy.get("restore_delay") or 0.0)
        if delay:
            time.sleep(delay)
        self._write_current({
            "version": cmd["target"],
            "epoch": int(cmd["epoch"]),
            "token": cmd["token"],
            "kind": cmd["kind"],
        })
        self.emit_report(cmd, "restored", ok=True,
                         detail=f"instance restored to {cmd['target']}",
                         version=cmd["target"])

    def apply(self, cmd: dict) -> None:
        epoch = int(cmd["epoch"])
        if epoch <= int(self.current["epoch"]):
            # An old/late command.  Never apply it; tell the service it is stale
            # so the reply cannot be mistaken for a fresh confirmation.
            self.emit_report(
                cmd, "stale", ok=False,
                detail=(f"command epoch {epoch} is not newer than applied epoch "
                        f"{self.current['epoch']}"),
                version=self.current["version"])
            return
        if cmd["kind"] == "switch":
            self._switch_version(cmd)
            self._run_health_check(cmd)
        elif cmd["kind"] == "restore":
            self._restore_version(cmd)
        else:
            self.emit_report(cmd, "stale", ok=False,
                             detail=f"unknown command kind {cmd['kind']!r}")

    def reconcile(self) -> None:
        """Re-emit reports lost when a previous agent process died mid-command."""
        cur = self.current
        if not cur.get("token"):
            return
        for cmd in self._list_commands(include_done=True):
            if cmd["token"] != cur["token"] or int(cmd["epoch"]) != cur["epoch"]:
                continue
            if cur["kind"] == "switch":
                if not self._report_exists(cmd["token"], "switched"):
                    self.emit_report(cmd, "switched", ok=True,
                                     detail="re-emitted after agent restart",
                                     version=cur["version"])
                if not self._report_exists(cmd["token"], "health") and \
                        not self._report_exists(cmd["token"], "stale"):
                    self._run_health_check(cmd)
            elif cur["kind"] == "restore":
                if not self._report_exists(cmd["token"], "restored"):
                    self.emit_report(cmd, "restored", ok=True,
                                     detail="re-emitted after agent restart",
                                     version=cur["version"])
            return

    def _report_exists(self, token: str, phase: str) -> bool:
        for path in glob.glob(os.path.join(self.reports_dir, "*.json")):
            try:
                with open(path, encoding="utf-8") as fh:
                    payload = json.load(fh)
            except (OSError, json.JSONDecodeError):
                continue
            if payload.get("token") == token and payload.get("phase") == phase:
                return True
        return False

    # ------------------------------------------------------------- main loop
    def step(self) -> bool:
        for cmd in self._list_commands():
            self.apply(cmd)
            self._retire_command(cmd["_path"])
        return self.running

    def run_forever(self) -> None:
        self.reconcile()
        while self.running:
            self.step()
            self.heartbeat()
            time.sleep(self.poll_interval)

    def run_once(self) -> None:
        """Process everything currently pending (used by tests/demos)."""
        self.reconcile()
        self.step()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Simulated service instance agent")
    parser.add_argument("--instance-dir", required=True,
                        help="directory holding commands/, reports/, current.json")
    parser.add_argument("--poll", type=float, default=0.05)
    parser.add_argument("--once", action="store_true",
                        help="process pending commands once and exit")
    args = parser.parse_args(argv)
    agent = InstanceAgent(args.instance_dir, poll_interval=args.poll)
    if args.once:
        agent.run_once()
    else:
        agent.run_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
