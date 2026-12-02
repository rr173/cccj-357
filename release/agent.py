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
                        report was delivered.  For package-mode environments it
                        also persists the **effective commit and package digest**
                        and the local path of the verified package copy.
  ``health.json``    -- per-version health policy (``unhealthy_versions``).
                        Editing it changes the result of the *next* health
                        check, which lets tests make one instance unhealthy.
  ``packages/``      -- the instance's own copies of release packages, named by
                        their SHA-256 and verified again after every fetch.

Package mode
============
A command may carry ``target_digest``.  The instance then asks the release
service (``--package-url``) for that package, streams it to a temporary local
file while hashing it (never whole in memory), verifies the SHA-256, moves it
into ``packages/`` and only then switches.  If the package cannot be obtained
or the digest does not match, the instance does **not** switch: it reports
``phase=failed`` and stays on its current version.  The copy is kept locally so
an already-effective version stays intact even if the service later reclaims
the package.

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
import hashlib
import json
import os
import shutil
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

try:  # imported as part of the release package (tests)
    from .bizserver import BusinessServer, TrafficGate
except ImportError:  # executed directly as ``python -I .../release/agent.py``:
    # isolated mode (-I) keeps the script directory off sys.path; add it so the
    # sibling bizserver module (shipped with this service) is importable.
    import sys as _sys
    _sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from bizserver import BusinessServer, TrafficGate

_CHUNK = 64 * 1024


def _atomic_write_json(path: str, payload: dict) -> None:
    tmp = f"{path}.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, sort_keys=True)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


class PackageFetchError(Exception):
    pass


class InstanceAgent:
    def __init__(self, root: str, *, poll_interval: float = 0.05,
                 package_url: str | None = None,
                 fetch_timeout: float = 30.0,
                 fetch_chunk_delay: float = 0.0,
                 biz_host: str = "127.0.0.1", biz_port: int | None = 0):
        self.root = os.path.abspath(root)
        self.cmds_dir = os.path.join(self.root, "commands")
        self.reports_dir = os.path.join(self.root, "reports")
        self.packages_dir = os.path.join(self.root, "packages")
        os.makedirs(self.cmds_dir, exist_ok=True)
        os.makedirs(self.reports_dir, exist_ok=True)
        os.makedirs(self.packages_dir, exist_ok=True)
        self.current_path = os.path.join(self.root, "current.json")
        self.health_path = os.path.join(self.root, "health.json")
        self.heartbeat_path = os.path.join(self.root, "heartbeat.json")
        self.poll_interval = poll_interval
        self.package_url = package_url or os.environ.get("RL_PACKAGE_URL") or None
        self.fetch_timeout = fetch_timeout
        # Optional slow-down between chunks; lets tests hold a transfer open
        # long enough for a concurrent reclaim attempt to be made.
        self.fetch_chunk_delay = fetch_chunk_delay
        self.running = True
        self.current = self._read_current()
        # Every process boot gets a fresh fence identity.  Traffic gate
        # commands carry the boot they were issued for; a restarted process
        # refuses commands fenced to an older boot, so stale resume/health
        # confirmations can never reopen traffic on a not-yet-ready instance.
        self.boot_id = uuid.uuid4().hex
        self._boot_started = time.time()
        self.gate = TrafficGate()
        self.biz_host = biz_host
        # biz_port None disables the embedded business server (--once runs).
        self.biz_port = biz_port
        self.biz: BusinessServer | None = None

    def heartbeat(self) -> None:
        snap = self.gate.snapshot()
        payload = {
            "pid": os.getpid(), "ts": time.time(),
            "boot_id": self.boot_id, "boot_started_at": getattr(self, "_boot_started", time.time()),
            "version": self.current["version"], "epoch": self.current["epoch"],
            "gate": snap["gate"], "in_flight": snap["in_flight"],
            "gate_admitted": snap["total_admitted"],
            "gate_rejected": snap["total_rejected"],
        }
        if self.biz is not None:
            payload["biz_port"] = self.biz.port
            payload["biz_host"] = self.biz.host
        if self.current.get("digest"):
            payload["digest"] = self.current["digest"]
        _atomic_write_json(self.heartbeat_path, payload)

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
                    version: str | None = None, digest: str | None = None) -> str:
        report = {
            "token": cmd["token"],
            "release_id": cmd.get("release_id"),
            "environment": cmd["environment"],
            "instance": cmd["instance"],
            "epoch": int(cmd["epoch"]),
            "kind": cmd["kind"],
            "target": cmd["target"],
            "target_digest": cmd.get("target_digest"),
            "phase": phase,
            "ok": bool(ok),
            "detail": detail,
            "version": version if version is not None else self.current["version"],
            "digest": digest if digest is not None else None,
            "reported_at": time.time(),
            "agent_pid": os.getpid(),
        }
        path = os.path.join(self.reports_dir, f"{uuid.uuid4().hex}.json")
        _atomic_write_json(path, report)
        return path

    # ------------------------------------------------------------- packages
    def local_package(self, digest: str) -> str:
        return os.path.join(self.packages_dir, f"{digest}.pkg")

    def _verify_local(self, digest: str) -> bool:
        """Re-hash the instance's own copy; never trust a file name alone."""
        path = self.local_package(digest)
        if not os.path.isfile(path):
            return False
        h = hashlib.sha256()
        with open(path, "rb") as fh:
            while True:
                chunk = fh.read(_CHUNK)
                if not chunk:
                    break
                h.update(chunk)
        return h.hexdigest() == digest

    def obtain_package(self, digest: str) -> str:
        """Ensure a verified local copy exists; return its path.

        If a previously fetched copy is still present and verifies, reuse it
        (the service may already have reclaimed the package).  Otherwise fetch
        the bytes over HTTP, hashing while writing, and only publish the file
        when the digest matches.
        """
        if self._verify_local(digest):
            return self.local_package(digest)
        if not self.package_url:
            raise PackageFetchError(
                "no package service configured (--package-url)")
        url = (self.package_url.rstrip("/")
               + "/packages/" + digest + "/content")
        suffix = ".partial"
        tmp = os.path.join(
            self.packages_dir,
            f".{digest}.{os.getpid()}.{uuid.uuid4().hex[:8]}{suffix}")
        h = hashlib.sha256()
        try:
            req = urllib.request.Request(url, headers={"accept": "application/octet-stream"})
            with urllib.request.urlopen(req, timeout=self.fetch_timeout) as resp:
                reported = resp.headers.get("X-Package-Sha256")
                expected_len = resp.headers.get("Content-Length")
                with open(tmp, "wb") as out:
                    while True:
                        chunk = resp.read(_CHUNK)
                        if not chunk:
                            break
                        h.update(chunk)
                        out.write(chunk)
                        if self.fetch_chunk_delay:
                            out.flush()
                            time.sleep(self.fetch_chunk_delay)
                    out.flush()
                    os.fsync(out.fileno())
            if reported and reported.lower() != digest:
                raise PackageFetchError(
                    f"service said it served {reported}, requested {digest}")
            got = h.hexdigest()
            if got != digest:
                raise PackageFetchError(
                    f"downloaded bytes hash to {got}, expected {digest}")
            if expected_len is not None and os.path.getsize(tmp) != int(expected_len):
                raise PackageFetchError("download is shorter than announced")
            os.replace(tmp, self.local_package(digest))
            return self.local_package(digest)
        except (urllib.error.URLError, urllib.error.HTTPError, OSError,
                PackageFetchError) as exc:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            reason = getattr(exc, "reason", None) or exc
            raise PackageFetchError(f"could not fetch package {digest}: {reason}")

    def _persist_package_identity(self, digest: str, commit: str,
                                  epoch: int, token: str, kind: str) -> None:
        self._write_current({
            "version": commit,
            "digest": digest,
            "package_path": self.local_package(digest),
            "epoch": int(epoch),
            "token": token,
            "kind": kind,
        })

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

    def _switch_version(self, cmd: dict) -> bool:
        """The actual, durable version switch performed by this instance.

        In package mode the instance first obtains a verified local copy of the
        package; on any failure it reports ``failed`` and never switches.  Only
        after the package is on disk does it write the effective commit + digest
        to ``current.json``.
        """
        digest = cmd.get("target_digest")
        # A version change never leaves the traffic gate open: even if a racing
        # resume command was processed just before this one, the switch itself
        # closes admission until the engine sends a fresh resume after health.
        self.gate.close()
        delay = float(os.environ.get("RL_INSTANCE_DELAY", "0") or 0)
        if delay:
            time.sleep(delay)
        if digest:
            try:
                path = self.obtain_package(digest)
            except PackageFetchError as exc:
                self.emit_report(cmd, "failed", ok=False, detail=str(exc),
                                 version=self.current["version"],
                                 digest=self.current.get("digest"))
                return False
            self._persist_package_identity(digest, cmd["target"],
                                           int(cmd["epoch"]), cmd["token"], cmd["kind"])
            self.emit_report(cmd, "switched", ok=True,
                             detail=f"instance switched to {cmd['target']} with"
                                    f" verified local package {digest}",
                             version=cmd["target"], digest=digest)
        else:
            self._write_current({
                "version": cmd["target"],
                "epoch": int(cmd["epoch"]),
                "token": cmd["token"],
                "kind": cmd["kind"],
            })
            self.emit_report(cmd, "switched", ok=True,
                             detail=f"instance switched to {cmd['target']}",
                             version=cmd["target"])
        return True

    def _run_health_check(self, cmd: dict) -> None:
        if self.current["version"] != cmd["target"]:
            # The process came back on a different version (an even newer
            # command already ran); the check belongs to a stale command.
            self.emit_report(cmd, "stale", ok=False,
                             detail="current version no longer matches command target",
                             version=self.current["version"])
            return
        if cmd.get("target_digest") and not self._verify_local(cmd["target_digest"]):
            # The local package copy vanished or changed under us: the
            # effective version cannot be vouched for.
            self.emit_report(cmd, "health", ok=False,
                             detail="local package copy no longer verifies",
                             version=cmd["target"],
                             digest=cmd.get("target_digest"))
            return
        policy = self._health_policy()
        unhealthy = list(policy.get("unhealthy_versions") or [])
        delay = float(policy.get("check_delay") or 0.0)
        if delay:
            time.sleep(delay)
        if cmd["target"] in unhealthy:
            self.emit_report(cmd, "health", ok=False,
                             detail=f"health check failed on {cmd['target']}",
                             version=cmd["target"],
                             digest=cmd.get("target_digest"))
        else:
            self.emit_report(cmd, "health", ok=True,
                             detail="health check passed", version=cmd["target"],
                             digest=cmd.get("target_digest"))

    def _restore_version(self, cmd: dict) -> None:
        digest = cmd.get("target_digest")
        # Rollback also keeps the gate closed until the baseline is effective
        # and its post-restore health check passes and a fresh resume arrives.
        self.gate.close()
        policy = self._health_policy()
        delay = float(policy.get("restore_delay") or 0.0)
        if delay:
            time.sleep(delay)
        if digest:
            try:
                self.obtain_package(digest)
            except PackageFetchError as exc:
                # Still recovering: stay on the current version and report the
                # failure.  The service re-issues the restore once the package
                # is available again, without ending the release meanwhile.
                self.emit_report(cmd, "failed", ok=False, detail=str(exc),
                                 version=self.current["version"],
                                 digest=self.current.get("digest"))
                return
            self._persist_package_identity(digest, cmd["target"],
                                           int(cmd["epoch"]), cmd["token"], cmd["kind"])
            self.emit_report(cmd, "restored", ok=True,
                             detail=f"instance restored to {cmd['target']} with"
                                    f" verified local package {digest}",
                             version=cmd["target"], digest=digest)
            # A rollback instance may take traffic again only after the
            # pre-release version is actually effective AND this health check
            # passes.  The engine waits for this health report before resume.
            self._run_health_check(cmd)
            return
        self._write_current({
            "version": cmd["target"],
            "epoch": int(cmd["epoch"]),
            "token": cmd["token"],
            "kind": cmd["kind"],
        })
        self.emit_report(cmd, "restored", ok=True,
                         detail=f"instance restored to {cmd['target']}",
                         version=cmd["target"])
        self._run_health_check(cmd)

    def _apply_drain(self, cmd: dict) -> None:
        """Stop admitting new business requests and wait for the requests that
        were already accepted to finish on the version they started on."""
        self.gate.close()
        # Keep the heartbeat fresh while draining so observers see the closed
        # gate and the exact in-flight count instead of a stale liveness file.
        while self.gate.in_flight() > 0:
            time.sleep(0.05)
            self.heartbeat()
        self.heartbeat()
        snap = self.gate.snapshot()
        self.emit_report(
            cmd, "drained", ok=True,
            detail=(f"gate closed; {snap['in_flight']} in-flight requests"
                    " finished on the current version"),
            version=self.current["version"], digest=self.current.get("digest"))

    def _apply_resume(self, cmd: dict) -> None:
        """Reopen the traffic gate after a fresh switch/restore + health pass."""
        self.gate.open()
        self.heartbeat()
        self.emit_report(cmd, "resumed", ok=True,
                         detail="traffic gate opened; instance accepts new"
                                 " requests on the effective version",
                         version=self.current["version"],
                         digest=self.current.get("digest"))

    def apply(self, cmd: dict) -> None:
        # Boot fencing for traffic-gate commands: a drain/resume issued for an
        # older process boot must never drive the gate of the restarted process.
        # The engine re-issues a fresh fenced command after observing the new
        # boot; the stale report is recorded and never opens traffic here.
        fence_boot = cmd.get("boot_id")
        if cmd["kind"] in ("drain", "resume") and fence_boot \
                and fence_boot != self.boot_id:
            self.emit_report(
                cmd, "stale", ok=False,
                detail=(f"gate command fenced to boot {str(fence_boot)[:8]} but"
                        f" this process is boot {self.boot_id[:8]}; refusing"),
                version=self.current["version"],
                digest=self.current.get("digest"))
            return
        epoch = int(cmd["epoch"])
        if epoch <= int(self.current["epoch"]):
            # An old/late command.  Never apply it; tell the service it is stale
            # so the reply cannot be mistaken for a fresh confirmation.
            self.emit_report(
                cmd, "stale", ok=False,
                detail=(f"command epoch {epoch} is not newer than applied epoch "
                        f"{self.current['epoch']}"),
                version=self.current["version"],
                digest=self.current.get("digest"))
            return
        if cmd["kind"] == "switch":
            if self._switch_version(cmd):
                self._run_health_check(cmd)
        elif cmd["kind"] == "restore":
            self._restore_version(cmd)
        elif cmd["kind"] == "recheck":
            # Fresh health check after a process restart; the gate stays closed
            # and the engine sends a new resume only after this reports ok.
            self._run_health_check(cmd)
        elif cmd["kind"] == "drain":
            self._apply_drain(cmd)
        elif cmd["kind"] == "resume":
            self._apply_resume(cmd)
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
                                     version=cur["version"],
                                     digest=cur.get("digest"))
                if not self._report_exists(cmd["token"], "health") and \
                        not self._report_exists(cmd["token"], "stale"):
                    self._run_health_check(cmd)
            elif cur["kind"] == "restore":
                if not self._report_exists(cmd["token"], "restored"):
                    self.emit_report(cmd, "restored", ok=True,
                                     detail="re-emitted after agent restart",
                                     version=cur["version"],
                                     digest=cur.get("digest"))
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
    def start_business_server(self) -> None:
        if self.biz is not None or self.biz_port is None:
            return
        self.biz = BusinessServer(
            instance=os.path.basename(os.path.abspath(self.root)),
            root=self.root, boot_id=self.boot_id, gate=self.gate,
            version_provider=lambda: self.current,
            host=self.biz_host, port=int(self.biz_port)).start()
        # A pristine bootstrap (the environment was just provisioned and this
        # process has never applied a version command) serves immediately.
        # Every later boot (current.json carries an applied token) starts with
        # the gate closed and must wait for a fresh fenced resume command.
        if not self.current.get("token"):
            self.gate.open()
        self.heartbeat()

    def stop_business_server(self) -> None:
        if self.biz is not None:
            self.biz.stop()
            self.biz = None

    def step(self) -> bool:
        for cmd in self._list_commands():
            self.apply(cmd)
            self._retire_command(cmd["_path"])
        return self.running

    def run_forever(self) -> None:
        self.start_business_server()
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
    parser.add_argument("--package-url", default=None,
                        help="base URL of the release package API (e.g."
                             " http://127.0.0.1:8769/release); required for"
                             " package-mode environments")
    parser.add_argument("--fetch-timeout", type=float, default=30.0)
    parser.add_argument("--fetch-chunk-delay", type=float, default=0.0,
                        help="seconds to sleep between download chunks")
    parser.add_argument("--biz-host", default="127.0.0.1",
                        help="loopback host for the embedded business server")
    parser.add_argument("--biz-port", type=int, default=0,
                        help="port for the embedded business server (0 = ephemeral)")
    parser.add_argument("--no-biz", action="store_true",
                        help="do not start the embedded business HTTP server")
    parser.add_argument("--once", action="store_true",
                        help="process pending commands once and exit")
    args = parser.parse_args(argv)
    agent = InstanceAgent(args.instance_dir, poll_interval=args.poll,
                          package_url=args.package_url,
                          fetch_timeout=args.fetch_timeout,
                          fetch_chunk_delay=args.fetch_chunk_delay,
                          biz_host=args.biz_host,
                          biz_port=None if args.no_biz else args.biz_port)
    if args.once:
        agent.run_once()
    else:
        agent.run_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
