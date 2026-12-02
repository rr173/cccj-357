"""Real local business HTTP server embedded in every instance process.

The release service's unified traffic entry (``GET /release/traffic/{env}/biz``)
proxies business requests to the independent instance processes.  Each agent
runs this stdlib-only threaded server on a loopback port and reports its
endpoint in ``biz-endpoint.json`` and in its heartbeat.

The server is the authoritative admission point for the drain boundary:

* :class:`TrafficGate.admit` and :meth:`TrafficGate.close` take the same lock,
  so a request being admitted concurrently with a drain is linearized: it is
  either counted as in-flight while the gate is open, or rejected with
  ``503 gate_closed`` and never reaches the business handler.  A request is
  therefore handled on exactly one side of the boundary.
* A handler captures the instance's effective version **at admission time**
  and keeps running (with a controllable delay) after the gate closes.  The
  drain command waits for the in-flight count to reach zero before the agent
  performs the version switch, so a slow request that crosses the boundary
  completes on the old version and its response names that version.
* The gate is created closed at every process boot.  Only a fresh ``resume``
  command carrying the current boot fence opens it again; an old resume
  command from a previous process boot is refused by the agent.
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


class TrafficGate:
    """Atomic open/close admission counter for one instance."""

    def __init__(self) -> None:
        self._cond = threading.Condition()
        self._open = False
        self._in_flight = 0
        self.total_admitted = 0
        self.total_rejected = 0
        # Monotonic counter of close/open transitions, useful in diagnostics.
        self.transitions = 0

    def admit(self) -> bool:
        """Atomically admit one request.

        Returns True and increments the in-flight count iff the gate is open.
        """
        with self._cond:
            if not self._open:
                self.total_rejected += 1
                return False
            self._in_flight += 1
            self.total_admitted += 1
            return True

    def release(self) -> None:
        with self._cond:
            if self._in_flight > 0:
                self._in_flight -= 1
            if self._in_flight == 0:
                self._cond.notify_all()

    def close(self) -> None:
        with self._cond:
            if self._open:
                self.transitions += 1
            self._open = False

    def open(self) -> None:
        with self._cond:
            if not self._open:
                self.transitions += 1
            self._open = True
            self._cond.notify_all()

    def is_open(self) -> bool:
        with self._cond:
            return self._open

    def in_flight(self) -> int:
        with self._cond:
            return self._in_flight

    def wait_drained(self, timeout: float | None = None) -> bool:
        """Block until no admitted request is still running."""
        with self._cond:
            if self._in_flight == 0:
                return True
            return self._cond.wait_for(lambda: self._in_flight == 0, timeout)

    def snapshot(self) -> dict:
        with self._cond:
            return {
                "gate": "open" if self._open else "closed",
                "in_flight": self._in_flight,
                "total_admitted": self.total_admitted,
                "total_rejected": self.total_rejected,
                "transitions": self.transitions,
            }


class BusinessServer:
    """Threaded loopback HTTP server serving the controllable demo business."""

    def __init__(self, *, instance: str, root: str, boot_id: str,
                 gate: TrafficGate, version_provider,
                 host: str = "127.0.0.1", port: int = 0) -> None:
        self.instance = instance
        self.root = root
        self.boot_id = boot_id
        self.gate = gate
        self._version_provider = version_provider
        self.host = host
        self._requests_dir = os.path.join(root, "requests")
        os.makedirs(self._requests_dir, exist_ok=True)
        self._records: list[dict] = []
        self._records_lock = threading.Lock()
        self.httpd = ThreadingHTTPServer((host, port), self._make_handler())
        self.httpd.daemon_threads = True
        self.port = int(self.httpd.server_address[1])
        self.thread = threading.Thread(
            target=self.httpd.serve_forever, name=f"biz-{instance}", daemon=True)
        self.endpoint_path = os.path.join(root, "biz-endpoint.json")

    # ------------------------------------------------------------- lifecycle
    def start(self) -> "BusinessServer":
        payload = {
            "host": self.host, "port": self.port, "instance": self.instance,
            "boot_id": self.boot_id, "pid": os.getpid(),
            "started_at": time.time(),
        }
        tmp = f"{self.endpoint_path}.tmp-{uuid.uuid4().hex[:8]}"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.endpoint_path)
        self.thread.start()
        return self

    def stop(self) -> None:
        try:
            self.httpd.shutdown()
            self.httpd.server_close()
        except Exception:
            pass
        try:
            os.unlink(self.endpoint_path)
        except OSError:
            pass

    # ------------------------------------------------------------- records
    def _record(self, item: dict) -> None:
        with self._records_lock:
            self._records.append(item)
            if len(self._records) > 500:
                del self._records[:-500]

    def recent_requests(self) -> list[dict]:
        with self._records_lock:
            return list(self._records)

    def _write_marker(self, request_id: str, payload: dict) -> str:
        path = os.path.join(self._requests_dir, f"{request_id}.json")
        tmp = f"{path}.tmp-{uuid.uuid4().hex[:8]}"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        return path

    # ------------------------------------------------------------- handler
    def _make_handler(self):
        server = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_args):  # quiet: agent.log captures nothing here
                return

            def _send_json(self, status: int, payload: dict,
                           extra_headers: dict | None = None) -> None:
                body = json.dumps(payload, sort_keys=True).encode("utf-8")
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(body)))
                for key, value in (extra_headers or {}).items():
                    self.send_header(key, value)
                self.end_headers()
                try:
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def do_GET(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                qs = parse_qs(parsed.query)

                if parsed.path == "/__traffic":
                    snap = server.gate.snapshot()
                    version = server._version_provider()
                    self._send_json(200, {
                        "instance": server.instance,
                        "boot_id": server.boot_id,
                        "pid": os.getpid(),
                        "version": version.get("version") if version else None,
                        "digest": version.get("digest") if version else None,
                        "epoch": version.get("epoch") if version else None,
                        **snap,
                    })
                    return

                if parsed.path == "/__healthz":
                    self._send_json(200, {"ok": True, "instance": server.instance,
                                          "boot_id": server.boot_id})
                    return

                if parsed.path == "/__requests":
                    self._send_json(200, {"requests": server.recent_requests()})
                    return

                if parsed.path != "/biz":
                    self._send_json(404, {"ok": False, "code": "not_found",
                                          "path": parsed.path})
                    return

                delay = _float_arg(qs, "delay", default=0.0, max_value=300.0)
                request_id = (qs.get("request_id", [""])[0].strip()
                              or f"req-{uuid.uuid4().hex[:12]}")
                want_fail = qs.get("fail", ["0"])[0] in ("1", "true", "yes")

                if not server.gate.admit():
                    version = server._version_provider() or {}
                    self._send_json(503, {
                        "ok": False,
                        "code": "gate_closed",
                        "message": "instance is draining and no longer accepts"
                                   " new requests",
                        "instance": server.instance,
                        "version": version.get("version"),
                        "boot_id": server.boot_id,
                        "request_id": request_id,
                    }, extra_headers={"X-Traffic-Gate": "closed"})
                    server._record({"request_id": request_id,
                                    "instance": server.instance,
                                    "outcome": "rejected_gate_closed",
                                    "ts": time.time()})
                    return

                # Admitted: the version is fixed for the whole request, even if
                # a version switch lands while this handler is sleeping.
                current = server._version_provider() or {}
                version_at_start = current.get("version")
                digest_at_start = current.get("digest")
                started_at = time.time()
                marker = {
                    "request_id": request_id, "instance": server.instance,
                    "boot_id": server.boot_id, "pid": os.getpid(),
                    "status": "running", "version": version_at_start,
                    "digest": digest_at_start, "delay": delay,
                    "started_at": started_at,
                }
                try:
                    server._write_marker(request_id, marker)
                except OSError:
                    pass
                server._record({"request_id": request_id,
                                "instance": server.instance,
                                "version": version_at_start,
                                "outcome": "running", "started_at": started_at})

                outcome = "completed"
                status_code = 200
                error = None
                try:
                    # Sleep in small slices so a process kill terminates the
                    # request promptly; the delay itself is the controllable
                    # local business work the demo relies on.
                    deadline = time.time() + delay
                    while True:
                        remaining = deadline - time.time()
                        if remaining <= 0:
                            break
                        time.sleep(min(0.02, remaining))
                    if want_fail:
                        outcome = "business_failure"
                        status_code = 500
                        error = "injected business failure"
                    else:
                        finished_at = time.time()
                        payload = {
                            "ok": True,
                            "instance": server.instance,
                            "version": version_at_start,
                            "digest": digest_at_start,
                            "boot_id": server.boot_id,
                            "pid": os.getpid(),
                            "request_id": request_id,
                            "delay": delay,
                            "started_at": started_at,
                            "finished_at": finished_at,
                            "elapsed": finished_at - started_at,
                            "served_by": "independent-instance-process",
                        }
                        try:
                            server._write_marker(request_id, {
                                **marker, "status": "completed",
                                "finished_at": finished_at,
                                "elapsed": finished_at - started_at,
                            })
                        except OSError:
                            pass
                        server._record({"request_id": request_id,
                                        "instance": server.instance,
                                        "version": version_at_start,
                                        "outcome": "completed",
                                        "started_at": started_at,
                                        "finished_at": finished_at})
                        self._send_json(200, payload)
                        return
                except Exception as exc:  # pragma: no cover - defensive
                    outcome = "handler_error"
                    error = repr(exc)
                    status_code = 500
                finally:
                    server.gate.release()

                finished_at = time.time()
                try:
                    server._write_marker(request_id, {
                        **marker, "status": outcome, "finished_at": finished_at,
                        "error": error})
                except OSError:
                    pass
                server._record({"request_id": request_id,
                                "instance": server.instance,
                                "version": version_at_start,
                                "outcome": outcome,
                                "started_at": started_at,
                                "finished_at": finished_at, "error": error})
                self._send_json(status_code, {
                    "ok": False, "code": outcome, "message": error,
                    "instance": server.instance, "version": version_at_start,
                    "boot_id": server.boot_id, "request_id": request_id,
                    "finished_at": finished_at,
                }, extra_headers={"X-Traffic-Gate": "closed" if False else "open"})

        return Handler


def _float_arg(qs: dict, name: str, *, default: float, max_value: float) -> float:
    try:
        value = float(qs.get(name, [str(default)])[0])
    except (TypeError, ValueError):
        return default
    if value < 0:
        return 0.0
    return min(value, max_value)


def read_endpoint(instance_root: str) -> dict | None:
    """Read the endpoint file written by a running instance agent."""
    path = os.path.join(instance_root, "biz-endpoint.json")
    if not os.path.exists(path):
        return None
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, json.JSONDecodeError):
        return None
