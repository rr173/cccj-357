"""Rolling (batched) release engine.

Model
=====

An environment has a fixed set of instances and one stable version.  A release
names a candidate commit — an exact commit that the merge queue confirmed as
merged and that is still in the target branch's history at request time — and
an ordered, disjoint, exhaustive list of batches covering every instance.

The engine never switches versions itself.  For every switch/restore it writes
a durable command file into the instance's mailbox and records a task in the
database.  Independent instance processes (:mod:`release.agent`) perform the
actual switch, run the health check, and report back with report files.

Safety rules
------------
* At most one non-terminal release per environment.
* Request keys are idempotent: the same key with the same content returns the
  original release; the same key with different content is rejected.
* Candidate and pre-release stable version are fixed when the release starts.
* A batch starts only when every instance of the previous batch has confirmed
  both the switch *and* a healthy check performed after that switch.
* An unhealthy report, or a cancellation while the release is unfinished,
  stops new batches and restores every instance ever given a switch command
  (including ones whose report is still missing) back to the fixed baseline.
* The release ends only after every such instance confirms the restore.  While
  an instance is out of contact it stays visible in ``awaiting_restore``.
* Every command carries a per-instance monotonic epoch.  A late switch command
  (old batch / old release) has a stale epoch and is refused by the agent, so
  it can never move a restored instance back onto the candidate.
* Reports from retired batches or old releases never advance the current
  batch: a report is applied only when its token matches a live task of the
  *current* release in an expected state.
* After a restart the engine re-drives unfinished work from the database and
  re-ingests every report still in the mailboxes; agents re-emit reports that
  were lost when they died after the switch took effect but before reporting.
"""

from __future__ import annotations

import fcntl
import glob
import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path

from merge_queue import gitops

from .db import ReleaseDb, now
from .errors import ReleaseError
from .packages import PackageStore, normalize_digest, require_full_commit

ACTIVE_STATES = ("pending", "running")
TERMINAL_STATES = ("succeeded", "failed", "cancelled")
# Task states that mean "this instance was told to switch (or is about to be)".
SWITCH_GIVEN_STATES = ("pending", "switched", "healthy", "unhealthy", "failed")
# Package states a release may be started from.  'missing' is accepted: the
# bytes are gone but the digest is known and can be restored; the batch then
# fails cleanly when an instance cannot obtain them.
STARTABLE_PACKAGE_STATES = ("active", "missing")


def canonical_content(environment: str, candidate: str,
                      batches: list[list[str]],
                      *, mode: str = "commit", digest: str | None = None) -> bytes:
    """Deterministic byte representation used for idempotency comparison."""
    body = {"environment": environment, "candidate": candidate,
            "batches": [list(b) for b in batches]}
    if digest is not None:
        body["digest"] = digest
        body["mode"] = mode
    return json.dumps(body, sort_keys=True, separators=(",", ":")).encode()


def content_hash(environment: str, candidate: str, batches: list[list[str]],
                 *, mode: str = "commit", digest: str | None = None) -> str:
    return hashlib.sha256(
        canonical_content(environment, candidate, batches,
                          mode=mode, digest=digest)).hexdigest()


class ReleaseEngine:
    def __init__(
        self,
        db_path: str,
        *,
        instances_root: str,
        repo_root: str | None = None,
        branch: str = "main",
        merge_queue_db: str | None = None,
        state_dir: str | None = None,
        heartbeat_timeout: float = 2.0,
    ) -> None:
        self.db = ReleaseDb(db_path)
        self.instances_root = os.path.abspath(instances_root)
        os.makedirs(self.instances_root, exist_ok=True)
        self.state_dir = os.path.abspath(state_dir or os.path.join(
            os.path.dirname(self.instances_root.rstrip("/")), ".releasestate"))
        os.makedirs(self.state_dir, exist_ok=True)
        self._lock_path = os.path.join(self.state_dir, "release-engine.lock")
        self._mutex = threading.RLock()
        self._depth = 0
        self.repo = os.path.abspath(repo_root) if repo_root else None
        self.branch = branch
        self._mq_path = merge_queue_db
        self._mq_conn: sqlite3.Connection | None = None
        self.heartbeat_timeout = heartbeat_timeout
        self._pumping = False
        # Optional throttle between streamed download chunks (seconds).  Set
        # by tests/demos to observe a fetch while it is still in progress.
        self.package_stream_delay = 0.0
        # Package custody lives under the service state directory so it is
        # independent of the (Git-less) instance hosts.
        self.package_root = os.path.join(self.state_dir, "packages")
        self.packages = PackageStore(
            self.db, self.package_root, repo=self.repo,
            lease_timeout=max(heartbeat_timeout * 100.0,
                              float(os.environ.get("RL_PACKAGE_LEASE_TIMEOUT",
                                                   "600"))))

    # ---------------------------------------------------------------- locking
    def locked(self):
        engine = self

        class _Guard:
            def __enter__(self):
                engine._mutex.acquire()
                engine._depth += 1
                if engine._depth == 1:
                    self.fh = open(engine._lock_path, "a+")
                    fcntl.flock(self.fh.fileno(), fcntl.LOCK_EX)
                return engine

            def __exit__(self, exc_type, exc, tb):
                engine._depth -= 1
                if engine._depth == 0:
                    fcntl.flock(self.fh.fileno(), fcntl.LOCK_UN)
                    self.fh.close()
                engine._mutex.release()
                return False

        return _Guard()

    # ------------------------------------------------------------- mq access
    def _mq(self) -> sqlite3.Connection:
        if self._mq_conn is None:
            if not self._mq_path or not os.path.exists(self._mq_path):
                raise ReleaseError(
                    500, "no_merge_queue_db",
                    "merge queue database is not configured; candidate commits"
                    " cannot be verified as queue-merged")
            self._mq_conn = sqlite3.connect(
                "file:" + os.path.abspath(self._mq_path) + "?mode=ro",
                uri=True, check_same_thread=False, timeout=30)
            self._mq_conn.row_factory = sqlite3.Row
        return self._mq_conn

    def _verify_candidate(self, commit: str) -> str:
        """The exact commit, confirmed merged by the merge queue and still on
        the target branch at request time."""
        if self.repo is None:
            raise ReleaseError(500, "no_repo",
                               "no repository configured for candidate verification")
        try:
            info = gitops.commit_info(self.repo, commit)
        except gitops.GitError as exc:
            raise ReleaseError(400, "unknown_commit",
                               f"cannot resolve {commit!r}: {exc.stderr.strip()}")
        oid = info["oid"]
        ref = f"refs/heads/{self.branch}"
        tip = gitops.ref_oid(self.repo, ref)
        if tip is None:
            raise ReleaseError(409, "no_branch",
                               f"target branch {self.branch!r} does not exist")
        row = self._mq().execute(
            "SELECT id FROM queue_entries WHERE state='merged'"
            " AND merge_sha=? LIMIT 1", (oid,)).fetchone()
        if row is None:
            raise ReleaseError(
                400, "not_queue_merged",
                f"commit {oid} is not a merge confirmed by the merge queue"
                f" (no merged queue entry with merge_sha {oid})")
        if not gitops.is_ancestor(self.repo, oid, tip):
            raise ReleaseError(
                409, "no_longer_on_target",
                f"commit {oid} was merged once but is no longer in the history"
                f" of {self.branch} (tip {tip})")
        return oid

    # ------------------------------------------------------------- events
    def event(self, kind: str, *, release_id=None, **payload) -> None:
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO events(ts, kind, release_id, payload_json)"
                " VALUES (?,?,?,?)",
                (now(), kind, release_id and int(release_id),
                 json.dumps(payload, default=str) if payload else None),
            )

    # ------------------------------------------------------------- environments
    def provision_environment(self, name: str, instances: list[str],
                              stable_version: str) -> dict:
        """Create a legacy (commit-versioned) environment."""
        return self._provision(name, instances, mode="commit",
                               stable_version=stable_version)

    def provision_package_environment(self, name: str, instances: list[str], *,
                                      initial_package: dict) -> dict:
        """Create an environment whose instances fetch release packages.

        ``initial_package`` names the initial stable package as
        ``{"digest": <sha256>, "commit": <full 40-hex>}``; the package must
        already have been registered (streamed in via ``PUT /packages``) and
        be complete.  Nothing here ever holds package bytes: registration is
        the only path that accepts bytes, and it streams.
        """
        digest, commit = self._resolve_package_spec(initial_package)
        row = self._lookup_package_identity(digest, commit)
        if row["state"] not in STARTABLE_PACKAGE_STATES:
            raise ReleaseError(
                409, "package_not_available",
                f"initial stable package {digest} is {row['state']}; register"
                " it before creating the environment")
        return self._provision(name, instances, mode="package",
                               stable_version=commit, package=(digest, commit))

    def _resolve_package_spec(self, spec: dict) -> tuple[str, str]:
        if not isinstance(spec, dict):
            raise ReleaseError(400, "bad_initial_package",
                               "initial_package must be an object")
        digest = normalize_digest(spec.get("digest"))
        commit = require_full_commit(spec.get("commit"))
        return digest, commit

    def _lookup_package_identity(self, digest: str, commit: str) -> dict:
        """Validate that a package digest is bound to the given commit."""
        row = self.packages._row(digest)
        if row is None:
            raise ReleaseError(404, "package_not_found",
                               f"no package has digest {digest}; register it"
                               " first")
        if row["commit_sha"] != commit:
            raise ReleaseError(
                409, "package_commit_mismatch",
                f"package {digest} belongs to commit {row['commit_sha']}, not"
                f" {commit}")
        return {"digest": digest, "commit": commit,
                "state": row["state"], "size": int(row["size"])}

    def _provision(self, name: str, instances: list[str], *, mode: str,
                   stable_version: str,
                   package: tuple[str, str] | None = None) -> dict:
        with self.locked():
            existing = self.db.one(
                "SELECT * FROM environments WHERE name=?", (name,))
            if existing is not None:
                raise ReleaseError(409, "environment_exists",
                                   f"environment {name!r} already exists")
            if not instances:
                raise ReleaseError(400, "empty_instances",
                                   "an environment needs at least one instance")
            if len(set(instances)) != len(instances):
                raise ReleaseError(400, "duplicate_instances",
                                   "instance ids must be unique")
            if mode == "package":
                digest, commit = package
                row = self.packages._row(digest)
                if row is None or row["commit_sha"] != commit:
                    raise ReleaseError(
                        404, "package_not_found",
                        f"initial stable package {digest} is not registered"
                        f" for commit {commit}")
                if row["state"] not in STARTABLE_PACKAGE_STATES:
                    raise ReleaseError(
                        409, "package_not_available",
                        f"initial stable package {digest} is {row['state']};"
                        " a complete package is required to create an"
                        " environment")
            ts = now()
            root = os.path.join(self.instances_root, name)
            os.makedirs(root, exist_ok=True)
            for inst in instances:
                os.makedirs(os.path.join(root, inst, "commands"), exist_ok=True)
                os.makedirs(os.path.join(root, inst, "reports"), exist_ok=True)
                current = os.path.join(root, inst, "current.json")
                if not os.path.exists(current):
                    bootstrap = {"version": stable_version, "epoch": 0,
                                 "token": None, "kind": None}
                    if mode == "package":
                        bootstrap["digest"] = package[0]
                    with open(current + ".bootstrap", "w",
                              encoding="utf-8") as fh:
                        json.dump(bootstrap, fh, sort_keys=True)
                    os.replace(current + ".bootstrap", current)
            with self.db.tx() as c:
                c.execute(
                    "INSERT INTO environments(name, stable_version, instances_json,"
                    " root_dir, created_at, updated_at) VALUES (?,?,?,?,?,?)",
                    (name, stable_version, json.dumps(list(instances)), root, ts, ts),
                )
                if mode == "package":
                    c.execute(
                        "INSERT INTO environment_packages(environment,"
                        " stable_digest, stable_commit, release_mode, created_at,"
                        " updated_at) VALUES (?,?,?,?,?,?)",
                        (name, package[0], package[1], "package", ts, ts))
                    for inst in instances:
                        c.execute(
                            "INSERT INTO instance_versions(environment, instance,"
                            " version, digest, release_id, epoch, confirmed_at)"
                            " VALUES (?,?,?,?,NULL,0,?)",
                            (name, inst, stable_version, package[0], ts))
            self.event("environment_created", environment=name,
                       instances=list(instances), stable_version=stable_version,
                       mode=mode,
                       **({"initial_package": package[0]} if package else {}))
            return self.environment(name)

    # ---------------------------------------------------------- package custody
    def begin_package_upload(self, *, commit: str, digest: str) -> dict:
        with self.locked():
            return self.packages.begin_upload(commit, digest)

    def append_package_upload(self, handle: dict, chunk: bytes) -> None:
        """Append one body chunk.  Claimed-byte accounting is durable."""
        with self.locked():
            self.packages.append(handle, chunk)

    def finish_package_upload(self, handle: dict) -> dict:
        with self.locked():
            return self.packages.finish_upload(handle)

    def abort_package_upload(self, handle: dict) -> None:
        with self.locked():
            self.packages.abort(handle)

    def register_package_stream(self, *, commit: str, digest: str,
                                stream, length: int | None = None) -> dict:
        """Register a package from a byte stream (never buffered whole).

        The commit must be a full id existing in the repository; the received
        bytes must hash to ``digest``.  Repeating an identical registration is
        idempotent; after reclaim or loss the same digest can be restored.
        """
        handle = None
        with self.locked():
            handle = self.packages.begin_upload(commit, digest)
        try:
            received = 0
            while True:
                chunk = stream.read(64 * 1024)
                if not chunk:
                    break
                received += len(chunk)
                self.packages.append(handle, chunk)
            with self.locked():
                if length is not None and received != length:
                    self.packages.abort(handle)
                    handle = None
                    raise ReleaseError(
                        400, "length_mismatch",
                        f"received {received} bytes but Content-Length said"
                        f" {length}")
                return self.packages.finish_upload(handle)
        except BaseException:
            if handle is not None:
                with self.locked():
                    self.packages.abort(handle)
            raise

    def register_package_bytes(self, *, commit: str, digest: str, stream,
                               length: int | None = None) -> dict:
        """Convenience wrapper; still streams from ``stream``."""
        with self.locked():
            return self.register_package_stream(
                commit=commit, digest=digest, stream=stream, length=length)

    def fetch_package(self, digest: str) -> dict:
        """Open a verified package for streaming.

        The returned lease keeps reclaim away for the duration of the
        transfer; the caller must pass it to :meth:`end_fetch_package`.
        """
        with self.locked():
            self.packages.prune_leases()
            lease, info = self.packages.begin_fetch(digest)
            # Re-verify under the same lock at the moment of answering: the
            # bytes we announce are exactly what the caller will stream.
            try:
                fh = open(info["path"], "rb")
            except OSError:
                self.packages.end_fetch(lease)
                with self.db.tx() as c:
                    c.execute("UPDATE packages SET state='missing', updated_at=?"
                              " WHERE digest=?", (now(), digest))
                raise ReleaseError(409, "package_missing",
                                   f"package {digest} bytes could not be opened")
            return {"lease_id": lease, "file": fh, "digest": info["digest"],
                    "commit": info["commit"], "size": info["size"]}

    def end_fetch_package(self, lease_id: str) -> None:
        with self.locked():
            self.packages.end_fetch(lease_id)

    def reclaim_package(self, digest: str) -> dict:
        with self.locked():
            return self.packages.reclaim(digest)

    def package(self, digest: str) -> dict:
        with self.locked():
            self.pump()
            return self.packages.public(digest)

    def packages_list(self) -> list[dict]:
        with self.locked():
            self.pump()
            return self.packages.list_public()

    def _load_environment(self, name: str):
        row = self.db.one("SELECT * FROM environments WHERE name=?", (name,))
        if row is None:
            raise ReleaseError(404, "environment_not_found",
                               f"environment {name!r} does not exist")
        return row

    def environment(self, name: str) -> dict:
        with self.locked():
            self.pump()
            row = self._load_environment(name)
            return self._environment_public(row)

    def environments(self) -> list[dict]:
        with self.locked():
            self.pump()
            return [self._environment_public(r)
                    for r in self.db.all(
                        "SELECT * FROM environments ORDER BY name")]

    def _environment_public(self, row) -> dict:
        instances = json.loads(row["instances_json"])
        active = self.db.one(
            "SELECT id, state FROM releases WHERE environment=?"
            " AND state IN ('pending','running') ORDER BY id", (row["name"],))
        pkg = self.db.one(
            "SELECT * FROM environment_packages WHERE environment=?",
            (row["name"],))
        out = {
            "name": row["name"],
            "stable_version": row["stable_version"],
            "instances": instances,
            "active_release_id": active["id"] if active else None,
            "mode": pkg["release_mode"] if pkg else "commit",
        }
        if pkg is not None:
            out["stable_package"] = {
                "digest": pkg["stable_digest"],
                "commit": pkg["stable_commit"],
                "available": self.packages.is_available(pkg["stable_digest"]),
            }
        return out

    # ------------------------------------------------------------- releases
    def start_release(self, *, environment: str, commit: str | None = None,
                      batches: list[list[str]], request_key: str,
                      digest: str | None = None) -> dict:
        """Start a batched release.

        Legacy environments (no package mode) take ``commit`` only.  Package
        environments must name the candidate package by ``digest``; it must
        have been registered (streamed in) beforehand.  Batch validation,
        request-key idempotency and existing release eligibility all still
        apply.
        """
        if not isinstance(request_key, str) or not request_key.strip():
            raise ReleaseError(400, "bad_request_key",
                               "request_key must be a non-empty string")
        if not isinstance(batches, list) or not batches:
            raise ReleaseError(400, "bad_batches",
                               "batches must be a non-empty ordered list")
        spec_digest = normalize_digest(digest) if digest is not None else None
        with self.locked():
            env = self._load_environment(environment)
            pkg_env = self.db.one(
                "SELECT * FROM environment_packages WHERE environment=?",
                (environment,))
            if pkg_env is not None and spec_digest is None:
                raise ReleaseError(
                    400, "candidate_package_required",
                    f"environment {environment!r} is in package mode and needs"
                    " a candidate package; register one and name its digest")
            fixed_instances = set(json.loads(env["instances_json"]))
            norm_batches: list[list[str]] = []
            seen: set[str] = set()
            for i, batch in enumerate(batches):
                if not isinstance(batch, list) or not batch:
                    raise ReleaseError(400, "bad_batches",
                                       f"batch {i} must be a non-empty instance list")
                for inst in batch:
                    if not isinstance(inst, str) or not inst:
                        raise ReleaseError(400, "bad_batches",
                                           "instance ids must be non-empty strings")
                    if inst not in fixed_instances:
                        raise ReleaseError(
                            400, "unknown_instance",
                            f"instance {inst!r} is not part of environment"
                            f" {environment!r}")
                    if inst in seen:
                        raise ReleaseError(
                            400, "overlapping_batches",
                            f"instance {inst!r} appears in more than one batch")
                    seen.add(inst)
                norm_batches.append(list(batch))
            if seen != fixed_instances:
                missing = sorted(fixed_instances - seen)
                extra = sorted(seen - fixed_instances)
                raise ReleaseError(
                    400, "batches_not_exhaustive",
                    f"batches must cover every instance exactly once;"
                    f" missing={missing} extra={extra}")

            # Idempotency first: the same key always resolves the same way,
            # regardless of any other validation outcome.  A request that
            # names no digest hashes exactly as the legacy request shape, so
            # retrying an old key still resolves.
            existing = self.db.one(
                "SELECT * FROM releases WHERE request_key=?", (request_key,))
            if spec_digest is None:
                digest_hash = content_hash(environment, commit, norm_batches)
            else:
                digest_hash = content_hash(
                    environment, commit or "", norm_batches,
                    mode="package", digest=spec_digest)
            if existing is not None:
                if existing["content_hash"] != digest_hash:
                    raise ReleaseError(
                        409, "request_key_conflict",
                        f"request_key {request_key!r} was already used with"
                        " different content")
                return self.release(existing["id"])

            active = self.db.one(
                "SELECT id FROM releases WHERE environment=?"
                " AND state IN ('pending','running')", (environment,))
            if active is not None:
                raise ReleaseError(
                    409, "release_in_progress",
                    f"environment {environment!r} already has release"
                    f" {active['id']} in progress")

            if pkg_env is not None:
                return self._start_package_release(
                    env, pkg_env, environment=environment, commit=commit,
                    spec_digest=spec_digest,
                    norm_batches=norm_batches, request_key=request_key,
                    digest_hash=digest_hash)

            candidate = self._verify_candidate(commit)
            baseline = env["stable_version"]
            ts = now()
            with self.db.tx() as c:
                cur = c.execute(
                    "INSERT INTO releases(request_key, content_hash, content_json,"
                    " environment, candidate, baseline, batches_json, state,"
                    " current_batch, created_at, updated_at)"
                    " VALUES (?,?,?,?,?,?,?, 'pending', 0, ?, ?)",
                    (request_key, digest_hash,
                     json.dumps({"environment": environment, "candidate": candidate,
                                 "batches": norm_batches}),
                     environment, candidate, baseline,
                     json.dumps(norm_batches), ts, ts),
                )
                rid = cur.lastrowid
            self.event("release_created", release_id=rid, environment=environment,
                       candidate=candidate, baseline=baseline,
                       batches=norm_batches, request_key=request_key)
            self.pump()
            return self.release(rid)

    def _start_package_release(self, env, pkg_env, *, environment, commit,
                               spec_digest, norm_batches,
                               request_key, digest_hash) -> dict:
        """Package-mode release: fixed candidate package + fixed stable package.

        The candidate commit still has to pass the existing eligibility check
        (merge-queue confirmed and on the target branch).  The candidate bytes
        must be complete now; the rollback target is the environment's stable
        package (which must also be complete to be able to roll back).
        """
        commit_for_check = commit
        if not commit_for_check:
            # The package's permanent binding names its commit.
            bound = self.packages._row(spec_digest)
            if bound is not None:
                commit_for_check = bound["commit_sha"]
        if not commit_for_check:
            raise ReleaseError(400, "candidate_commit_required",
                               "a package release needs the full candidate commit")
        oid = self._verify_candidate(commit_for_check)
        self._lookup_package_identity(spec_digest, oid)

        cand = self.packages._row(spec_digest)
        if cand["commit_sha"] != oid:
            raise ReleaseError(
                409, "package_commit_mismatch",
                f"candidate package {spec_digest} belongs to commit"
                f" {cand['commit_sha']}, not {oid}")
        if cand["state"] not in STARTABLE_PACKAGE_STATES:
            raise ReleaseError(
                409, "candidate_package_unavailable",
                f"candidate package {spec_digest} is {cand['state']}; upload"
                " it before starting a release")
        base_digest = pkg_env["stable_digest"]
        base_commit = pkg_env["stable_commit"]
        base = self.packages._row(base_digest)
        if base is None or base["state"] not in STARTABLE_PACKAGE_STATES:
            raise ReleaseError(
                409, "baseline_package_unavailable",
                f"stable package {base_digest} of environment"
                f" {environment!r} is missing; it is the rollback target,"
                " so re-register it before releasing")
        ts = now()
        batch_tag = json.dumps({"environment": environment, "candidate": oid,
                                "digest": spec_digest,
                                "batches": norm_batches})
        with self.db.tx() as c:
            cur = c.execute(
                "INSERT INTO releases(request_key, content_hash, content_json,"
                " environment, candidate, baseline, batches_json, state,"
                " current_batch, mode, candidate_digest, baseline_digest,"
                " created_at, updated_at)"
                " VALUES (?,?,?,?,?,?,?, 'pending', 0, 'package', ?, ?, ?, ?)",
                (request_key, digest_hash, batch_tag, environment, oid,
                 base_commit, json.dumps(norm_batches), spec_digest, base_digest,
                 ts, ts),
            )
            rid = cur.lastrowid
        self.event("release_created", release_id=rid, environment=environment,
                   candidate=oid, baseline=base_commit, mode="package",
                   candidate_digest=spec_digest, baseline_digest=base_digest,
                   batches=norm_batches, request_key=request_key)
        self.pump()
        return self.release(rid)

    def cancel_release(self, release_id: int) -> dict:
        with self.locked():
            r = self._load_release(release_id)
            if r["state"] in TERMINAL_STATES:
                raise ReleaseError(
                    409, "release_finished",
                    f"release {release_id} is already {r['state']} and cannot"
                    " be cancelled")
            with self.db.tx() as c:
                c.execute(
                    "UPDATE releases SET cancel_requested=1, updated_at=?"
                    " WHERE id=?", (now(), release_id))
            self.event("cancel_requested", release_id=release_id)
            self.pump()
            return self.release(release_id)

    def _load_release(self, release_id: int):
        row = self.db.one("SELECT * FROM releases WHERE id=?", (release_id,))
        if row is None:
            raise ReleaseError(404, "release_not_found",
                               f"release {release_id} not found")
        return row

    # ------------------------------------------------------------- mailboxes
    def _instance_dir(self, environment: str, instance: str) -> str:
        return os.path.join(self.instances_root, environment, instance)

    def _next_epoch(self, environment: str, instance: str) -> int:
        row = self.db.one(
            "SELECT COALESCE(MAX(epoch),0)+1 AS n FROM instance_tasks"
            " WHERE environment=? AND instance=?", (environment, instance))
        return int(row["n"])

    def _write_command(self, task) -> None:
        d = self._instance_dir(task["environment"], task["instance"])
        os.makedirs(os.path.join(d, "commands"), exist_ok=True)
        cmd = {
            "token": task["token"],
            "release_id": task["release_id"],
            "environment": task["environment"],
            "instance": task["instance"],
            "epoch": int(task["epoch"]),
            "kind": task["kind"],
            "target": task["target"],
            "issued_at": now(),
        }
        if "target_digest" in task.keys() and task["target_digest"]:
            cmd["target_digest"] = task["target_digest"]
        path = os.path.join(
            d, "commands",
            f"{int(task['epoch']):08d}-{task['kind']}-{task['token']}.json")
        tmp = path + f".tmp-{uuid.uuid4().hex[:8]}"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(cmd, fh, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)

    def _create_task(self, release_id: int, environment: str, instance: str,
                     kind: str, target: str, batch_index: int | None,
                     target_digest: str | None = None) -> str:
        epoch = self._next_epoch(environment, instance)
        token = f"r{release_id}-{environment}-{instance}-e{epoch}-{kind}"
        ts = now()
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO instance_tasks(release_id, environment, instance,"
                " epoch, kind, target, target_digest, batch_index, token, state,"
                " created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?, 'pending', ?, ?)",
                (release_id, environment, instance, epoch, kind, target,
                 target_digest, batch_index, token, ts, ts),
            )
        row = self.db.one("SELECT * FROM instance_tasks WHERE token=?", (token,))
        # Durable task first, mailbox command second.  On crash between the two,
        # pump() re-writes the missing command from the database.
        self._write_command(row)
        self.event("command_issued", release_id=release_id, token=token,
                   environment=environment, instance=instance, epoch=epoch,
                   task_kind=kind, target=target, target_digest=target_digest,
                   batch=batch_index)
        return token

    def _ingest_reports(self) -> int:
        """Read every report file in every mailbox exactly once (durable)."""
        ingested = 0
        pattern = os.path.join(self.instances_root, "*", "*", "reports", "*.json")
        for path in sorted(glob.glob(pattern)):
            try:
                with open(path, encoding="utf-8") as fh:
                    payload = json.load(fh)
            except (OSError, json.JSONDecodeError):
                continue
            required = {"token", "environment", "instance", "epoch", "kind",
                        "target", "phase", "ok"}
            if not required <= set(payload):
                continue
            with self.db.tx() as c:
                cur = c.execute(
                    "INSERT OR IGNORE INTO reports(token, release_id, environment,"
                    " instance, epoch, kind, target, target_digest, phase, ok,"
                    " detail, version, digest, received_at)"
                    " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (payload["token"], payload.get("release_id"),
                     payload["environment"], payload["instance"],
                     int(payload["epoch"]), payload["kind"], payload["target"],
                     payload.get("target_digest"), payload["phase"],
                     1 if payload["ok"] else 0,
                     payload.get("detail"), payload.get("version"),
                     payload.get("digest"), now()),
                )
                if cur.rowcount:
                    ingested += 1
        return ingested

    def _apply_reports(self) -> None:
        rows = self.db.all(
            "SELECT * FROM reports WHERE applied=0 AND ignored=0 ORDER BY id")
        for rep in rows:
            self._apply_one_report(rep)

    def _apply_one_report(self, rep) -> None:
        task = self.db.one(
            "SELECT * FROM instance_tasks WHERE token=?", (rep["token"],))
        if task is None:
            # Report for a command this database has never known (old release
            # whose database is gone, foreign mailbox, ...).  Keep, never apply.
            self._mark_report(rep["id"], ignored=1)
            self.event("report_ignored", token=rep["token"],
                       reason="unknown_token", phase=rep["phase"])
            return
        release = self.db.one("SELECT * FROM releases WHERE id=?",
                              (task["release_id"],))
        if release is None or release["state"] in TERMINAL_STATES:
            # The release this command belongs to is finished.  A late reply
            # (including a switch report from an old release) is stored for
            # audit but must never move any current batch forward.
            self._mark_report(rep["id"], ignored=1)
            self.event("report_ignored", release_id=task["release_id"],
                       token=rep["token"], reason="release_terminal",
                       phase=rep["phase"])
            return
        self._mark_report(rep["id"], applied=1)
        phase = rep["phase"]
        ok = bool(rep["ok"])
        version = rep["version"]
        detail = rep["detail"]
        task_digest = task["target_digest"] if "target_digest" in task.keys() else None
        if phase == "stale":
            # The agent refused a late command.  Record it; it must not be
            # counted as a switch/restore confirmation, and it must never
            # regress a task that was already confirmed by a newer command.
            if task["state"] == "pending":
                self._set_task(task["id"], "stale", detail=detail)
            self.event("stale_command_refused", release_id=task["release_id"],
                       token=rep["token"], instance=task["instance"],
                       detail=detail, task_state=task["state"])
            return
        if phase == "failed" and task["state"] == "pending":
            # The instance could not obtain/verify the package for this
            # switch (or restore).  The task is failed, not confirmed; the
            # release engine turns a failed candidate fetch into a clean
            # rollback of everything already switched.
            self._set_task(task["id"], "failed", detail=detail)
            self.event("package_task_failed", release_id=task["release_id"],
                       token=rep["token"], instance=task["instance"],
                       task_kind=task["kind"], target_digest=task_digest,
                       detail=detail)
            return
        if task["kind"] == "switch":
            if phase == "switched" and task["state"] == "pending":
                self._set_task(task["id"], "switched", detail=detail)
                self._confirm_version(task, version)
                self.event("instance_switched", release_id=task["release_id"],
                           token=rep["token"], instance=task["instance"],
                           version=version)
            elif phase == "health" and task["state"] == "switched":
                new_state = "healthy" if ok else "unhealthy"
                self._set_task(task["id"], new_state, detail=detail)
                if ok:
                    self._confirm_version(task, version)
                self.event("instance_health", release_id=task["release_id"],
                           token=rep["token"], instance=task["instance"],
                           ok=ok, detail=detail)
            else:
                # Duplicate or out-of-order reply for a task already past this
                # phase (e.g. health report after the task was restored).  Kept
                # in history; it cannot move the current batch forward.
                self.event("late_report", release_id=task["release_id"],
                           token=rep["token"], instance=task["instance"],
                           phase=phase, task_state=task["state"])
        elif task["kind"] == "restore":
            if phase == "restored" and task["state"] == "pending":
                self._set_task(task["id"], "restored", detail=detail)
                self._confirm_version(task, version)
                self.event("instance_restored", release_id=task["release_id"],
                           token=rep["token"], instance=task["instance"],
                           version=version)
            else:
                self.event("late_report", release_id=task["release_id"],
                           token=rep["token"], instance=task["instance"],
                           phase=phase, task_state=task["state"])

    def _mark_report(self, report_id: int, *, applied: int = 0,
                     ignored: int = 0) -> None:
        with self.db.tx() as c:
            c.execute("UPDATE reports SET applied=?, ignored=? WHERE id=?",
                      (applied, ignored, report_id))

    def _set_task(self, task_id: int, state: str, *, detail=None) -> None:
        with self.db.tx() as c:
            c.execute(
                "UPDATE instance_tasks SET state=?, detail=?, updated_at=?"
                " WHERE id=?", (state, detail, now(), task_id))

    def _confirm_version(self, task, version: str | None,
                         digest: str | None = None) -> None:
        if not version:
            return
        task_digest = None
        if "target_digest" in task.keys():
            task_digest = task["target_digest"]
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO instance_versions(environment, instance, version,"
                " digest, release_id, epoch, confirmed_at)"
                " VALUES (?,?,?,?,?,?,?)"
                " ON CONFLICT(environment, instance) DO UPDATE SET"
                " version=excluded.version, digest=excluded.digest,"
                " release_id=excluded.release_id, epoch=excluded.epoch,"
                " confirmed_at=excluded.confirmed_at",
                (task["environment"], task["instance"], version,
                 digest if digest is not None else task_digest,
                 task["release_id"], task["epoch"], now()),
            )

    # ------------------------------------------------------------- state machine
    def pump(self) -> bool:
        """Ingest reports and drive every release's batch/restore state machine.

        Safe to call repeatedly; all state transitions are idempotent and the
        whole engine is single-writer via an inter-process file lock.
        """
        with self.locked():
            if self._pumping:
                return False
            self._pumping = True
            try:
                changed = 0
                changed += self._ingest_reports()
                self._apply_reports()
                # Re-issue commands that never reached their mailboxes (crash
                # between the durable task insert and the command write).
                self._repair_missing_commands()
                changed += self._retry_blocked_restores()
                for r in self.db.all(
                    "SELECT * FROM releases WHERE state IN ('pending','running')"
                    " ORDER BY id"
                ):
                    changed += self._drive_release(r)
                return changed > 0
            finally:
                self._pumping = False

    def _repair_missing_commands(self) -> None:
        for task in self.db.all(
            "SELECT * FROM instance_tasks WHERE state='pending' ORDER BY id"
        ):
            d = self._instance_dir(task["environment"], task["instance"])
            present = glob.glob(os.path.join(d, "commands", f"*-{task['token']}.json*"))
            if not present:
                self._write_command(task)
                self.event("command_reissued", release_id=task["release_id"],
                           token=task["token"], reason="missing_from_mailbox")

    def _drive_release(self, r) -> int:
        changed = 0
        if r["state"] == "pending":
            changed += self._start_batch(r, 0)
            with self.db.tx() as c:
                c.execute(
                    "UPDATE releases SET state='running', current_batch=0,"
                    " updated_at=? WHERE id=? AND state='pending'",
                    (now(), r["id"]))
            self.event("release_started", release_id=r["id"])
            return changed + 1
        # running
        if bool(r["cancel_requested"]):
            changed += self._begin_rollback(
                r, "cancelled", "release cancelled before completion")
            return changed
        batches = json.loads(r["batches_json"])
        idx = int(r["current_batch"])
        tasks = self.db.all(
            "SELECT * FROM instance_tasks WHERE release_id=? AND kind='switch'"
            " AND batch_index=? ORDER BY id", (r["id"], idx))
        states = [t["state"] for t in tasks]
        if any(s == "failed" for s in states):
            bad = next(t for t in tasks if t["state"] == "failed")
            changed += self._begin_rollback(
                r, "failed",
                f"instance {bad['instance']} could not obtain its candidate"
                f" package: {bad['detail']}",
                failure_kind="package_unavailable")
            return changed
        if any(s == "unhealthy" for s in states):
            bad = next(t for t in tasks if t["state"] == "unhealthy")
            changed += self._begin_rollback(
                r, "failed",
                f"instance {bad['instance']} reported unhealthy: {bad['detail']}")
            return changed
        if len(tasks) == len(batches[idx]) and \
                all(s == "healthy" for s in states):
            # Whole batch switched and passed the post-switch health check.
            self.event("batch_passed", release_id=r["id"], batch=idx)
            if idx + 1 >= len(batches):
                self._finish_success(r)
                return changed + 1
            changed += self._start_batch(r, idx + 1)
            with self.db.tx() as c:
                c.execute(
                    "UPDATE releases SET current_batch=?, updated_at=? WHERE id=?",
                    (idx + 1, now(), r["id"]))
            self.event("batch_started", release_id=r["id"], batch=idx + 1)
            return changed + 1
        # Still waiting for switch/health confirmations in the current batch.
        return changed

    def _start_batch(self, r, index: int) -> int:
        batches = json.loads(r["batches_json"])
        issued = 0
        for inst in batches[index]:
            exists = self.db.one(
                "SELECT id FROM instance_tasks WHERE release_id=? AND instance=?"
                " AND kind='switch'", (r["id"], inst))
            if exists is None:
                self._create_task(r["id"], r["environment"], inst, "switch",
                                  r["candidate"], index,
                                  r["candidate_digest"]
                                  if "candidate_digest" in r.keys() else None)
                issued += 1
        return issued

    def _begin_rollback(self, r, terminal_state: str, reason: str,
                        *, failure_kind: str | None = None) -> int:
        """Stop opening new batches and restore every instance given a switch.

        Includes instances whose switch command was issued but whose report has
        not arrived: the restore command gets a strictly higher epoch, so the
        agent will either switch straight back (if it never applied the switch)
        or restore after it.  The release cannot end until all of them confirm.
        """
        switches = self.db.all(
            "SELECT * FROM instance_tasks WHERE release_id=? AND kind='switch'"
            " ORDER BY id", (r["id"],))
        issued = 0
        for t in switches:
            already = self.db.one(
                "SELECT id FROM instance_tasks WHERE release_id=? AND instance=?"
                " AND kind='restore'", (r["id"], t["instance"]))
            if already is None:
                self._create_task(r["id"], r["environment"], t["instance"],
                                  "restore", r["baseline"], None,
                                  r["baseline_digest"]
                                  if "baseline_digest" in r.keys() else None)
                issued += 1
        self.event("rollback_started", release_id=r["id"], reason=reason,
                   terminal_state=terminal_state,
                   instances=[t["instance"] for t in switches])
        if not switches or self._rollback_complete(r):
            self._finish_rollback(r, terminal_state, reason, failure_kind)
        return issued

    def _retry_blocked_restores(self) -> int:
        """Re-issue restore commands whose rollback target package was
        unavailable.  The release stays in ``rolling-back`` meanwhile: a
        superseded task never counts as a confirmed restore, and the fresh
        task keeps the release open until it really is restored."""
        retried = 0
        for task in self.db.all(
            "SELECT t.*, r.state AS release_state FROM instance_tasks t"
            " JOIN releases r ON r.id = t.release_id"
            " WHERE t.kind='restore' AND t.state='failed'"
            " AND r.state IN ('pending','running') ORDER BY t.id"):
            digest = task["target_digest"] if "target_digest" in task.keys() else None
            if not digest or not self.packages.is_available(digest):
                continue
            self._set_task(task["id"], "superseded",
                           detail="package restored; a new restore command was"
                                  " issued")
            self._create_task(task["release_id"], task["environment"],
                              task["instance"], "restore", task["target"],
                              None, digest)
            self.event("restore_reissued", release_id=task["release_id"],
                       instance=task["instance"], target_digest=digest,
                       reason="rollback_package_available_again")
            retried += 1
        return retried

    def _rollback_complete(self, r) -> bool:
        row = self.db.one(
            "SELECT COUNT(*) n FROM instance_tasks WHERE release_id=?"
            " AND kind='restore' AND state NOT IN ('restored','superseded')",
            (r["id"],))
        return int(row["n"]) == 0

    def _finish_rollback(self, r, terminal_state: str, reason: str,
                         failure_kind: str | None = None) -> None:
        kind = failure_kind or ("unhealthy" if terminal_state == "failed"
                                else "cancelled")
        with self.db.tx() as c:
            c.execute(
                "UPDATE releases SET state=?, failure_kind=?, detail=?,"
                " updated_at=? WHERE id=? AND state IN ('pending','running')",
                (terminal_state, kind, reason, now(), r["id"]),
            )
        self.event("release_ended", release_id=r["id"], state=terminal_state,
                   reason=reason, stable_unchanged=r["baseline"],
                   stable_package_unchanged=r["baseline_digest"]
                   if "baseline_digest" in r.keys() else None)

    def _finish_success(self, r) -> None:
        pkg = self.db.one(
            "SELECT * FROM environment_packages WHERE environment=?",
            (r["environment"],))
        with self.db.tx() as c:
            c.execute(
                "UPDATE releases SET state='succeeded', failure_kind=NULL,"
                " detail=NULL, updated_at=? WHERE id=?", (now(), r["id"]))
            c.execute(
                "UPDATE environments SET stable_version=?, updated_at=?"
                " WHERE name=?", (r["candidate"], now(), r["environment"]))
            if pkg is not None and "candidate_digest" in r.keys() \
                    and r["candidate_digest"]:
                # The environment now holds the new stable package; the old
                # stable package stops being held by this environment.
                c.execute(
                    "UPDATE environment_packages SET stable_digest=?,"
                    " stable_commit=?, updated_at=? WHERE environment=?",
                    (r["candidate_digest"], r["candidate"], now(),
                     r["environment"]))
        self.event("release_ended", release_id=r["id"], state="succeeded",
                   new_stable=r["candidate"],
                   new_stable_package=r["candidate_digest"]
                   if "candidate_digest" in r.keys() else None)

    # ------------------------------------------------------------- queries
    def release(self, release_id: int) -> dict:
        with self.locked():
            self.pump()
            r = self._load_release(release_id)
            return self._release_public(r)

    def releases(self, environment: str | None = None) -> list[dict]:
        with self.locked():
            self.pump()
            if environment is None:
                rows = self.db.all("SELECT * FROM releases ORDER BY id")
            else:
                self._load_environment(environment)
                rows = self.db.all(
                    "SELECT * FROM releases WHERE environment=? ORDER BY id",
                    (environment,))
            return [self._release_public(r) for r in rows]

    def _release_public(self, r) -> dict:
        tasks = self.db.all(
            "SELECT * FROM instance_tasks WHERE release_id=? ORDER BY id",
            (r["id"],))
        batches = json.loads(r["batches_json"])
        awaiting_switch, awaiting_health, awaiting_restore = [], [], []
        batch_views = []
        current = int(r["current_batch"]) if r["state"] in ("pending", "running") \
            else None
        restore_states = {t["instance"]: t["state"] for t in tasks
                          if t["kind"] == "restore"}
        for index, members in enumerate(batches):
            statuses = []
            for inst in members:
                task = next((t for t in tasks
                             if t["instance"] == inst and t["kind"] == "switch"), None)
                state = task["state"] if task else "pending"
                # During rollback the restore task is the live operation; show
                # it instead of the historical switch outcome.
                if inst in restore_states:
                    state = f"restore:{restore_states[inst]}"
                statuses.append({"instance": inst, "state": state,
                                 "reachable": self._reachable(r["environment"], inst)})
                # Only the batch currently in progress can be awaited.
                if index == current and r["state"] == "running":
                    if state == "pending":
                        awaiting_switch.append(inst)
                    elif state == "switched":
                        awaiting_health.append(inst)
            batch_views.append({"batch": index, "instances": statuses})
        for t in tasks:
            if t["kind"] == "restore" and t["state"] not in ("restored", "superseded"):
                awaiting_restore.append(t["instance"])
        phase = None
        if r["state"] == "running":
            if awaiting_restore or bool(r["cancel_requested"]) or \
                    any(t["state"] in ("unhealthy", "failed") for t in tasks):
                phase = "rolling-back"
            else:
                phase = f"batch-{r['current_batch']}"
        elif r["state"] == "pending":
            phase = "starting"
        view = {
            "release_id": r["id"],
            "request_key": r["request_key"],
            "environment": r["environment"],
            "candidate": r["candidate"],
            "baseline": r["baseline"],
            "batches": batches,
            "state": r["state"],
            "phase": phase,
            "cancel_requested": bool(r["cancel_requested"]),
            "current_batch": r["current_batch"],
            "failure_kind": r["failure_kind"],
            "detail": r["detail"],
            "batch_status": batch_views,
            "awaiting_switch": awaiting_switch,
            "awaiting_health_check": awaiting_health,
            "awaiting_restore": awaiting_restore,
            "created_at": r["created_at"],
            "updated_at": r["updated_at"],
        }
        if "mode" in r.keys():
            view["mode"] = r["mode"]
            view["candidate_digest"] = r["candidate_digest"]
            view["baseline_digest"] = r["baseline_digest"]
        return view

    def instance_versions(self, environment: str) -> dict:
        with self.locked():
            self.pump()
            env = self._load_environment(environment)
            pkg = self.db.one(
                "SELECT * FROM environment_packages WHERE environment=?",
                (environment,))
            out = []
            for inst in json.loads(env["instances_json"]):
                row = self.db.one(
                    "SELECT * FROM instance_versions WHERE environment=?"
                    " AND instance=?", (environment, inst))
                observed = self._observe(environment, inst)
                out.append({
                    "instance": inst,
                    "confirmed_version": row["version"] if row else env["stable_version"],
                    "confirmed_digest": (row["digest"] if row and "digest" in
                                         row.keys() and row["digest"]
                                         else (pkg["stable_digest"] if pkg else None)),
                    "confirmed_at": row["confirmed_at"] if row else None,
                    "observed_version": observed.get("version"),
                    "observed_digest": observed.get("digest"),
                    "reachable": self._reachable(environment, inst),
                })
            return {"environment": environment,
                    "stable_version": env["stable_version"],
                    "stable_digest": pkg["stable_digest"] if pkg else None,
                    "mode": pkg["release_mode"] if pkg else "commit",
                    "instances": out}

    def _observed_version(self, environment: str, instance: str) -> str | None:
        return self._observe(environment, instance).get("version")

    def _observe(self, environment: str, instance: str) -> dict:
        """What the instance says about itself, read from its own state file."""
        path = os.path.join(self._instance_dir(environment, instance),
                            "current.json")
        if not os.path.exists(path):
            return {}
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
            return {"version": data.get("version"), "digest": data.get("digest"),
                    "epoch": data.get("epoch")}
        except (OSError, json.JSONDecodeError, AttributeError):
            return {}

    def _reachable(self, environment: str, instance: str) -> bool:
        hb = os.path.join(self._instance_dir(environment, instance),
                          "heartbeat.json")
        if not os.path.exists(hb):
            return False
        return (time.time() - os.path.getmtime(hb)) <= self.heartbeat_timeout

    def settle(self, *, timeout: float = 30.0) -> dict:
        """Drive releases until no release is active or the timeout elapses."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            with self.locked():
                self.pump()
                active = self.db.all(
                    "SELECT id FROM releases WHERE state IN ('pending','running')")
            if not active:
                break
            time.sleep(0.03)
        with self.locked():
            self.pump()
        return {"settled": not self.db.one(
            "SELECT 1 FROM releases WHERE state IN ('pending','running') LIMIT 1")}

    def close(self) -> None:
        if self._mq_conn is not None:
            self._mq_conn.close()
        self.db.close()
