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
        # Round-robin tie-break counters for the unified traffic entry.
        self._rr: dict[tuple[str, str], int] = {}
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
                              stable_version: str, *,
                              min_serving: int | None = None) -> dict:
        """Create a legacy (commit-versioned) environment.

        ``min_serving`` enables traffic-protected releases: the release driver
        never stops traffic on an instance if doing so would leave fewer than
        ``min_serving`` instances able to serve new requests.  ``None`` keeps
        the original unprotected batched behaviour.
        """
        return self._provision(name, instances, mode="commit",
                               stable_version=stable_version,
                               min_serving=min_serving)

    def provision_package_environment(self, name: str, instances: list[str], *,
                                      initial_package: dict,
                                      min_serving: int | None = None) -> dict:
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
                               stable_version=commit, package=(digest, commit),
                               min_serving=min_serving)

    def set_traffic_policy(self, name: str,
                           min_serving: int | None) -> dict:
        """Enable, change or disable the minimum-serving traffic protection.

        ``min_serving=None`` disables protection; future releases then use the
        original unprotected batch driver.  An in-flight protected release
        keeps the value it snapshotted at start.
        """
        with self.locked():
            env = self._load_environment(name)
            instances = json.loads(env["instances_json"])
            if min_serving is not None:
                if not isinstance(min_serving, int) or isinstance(min_serving, bool):
                    raise ReleaseError(400, "bad_min_serving",
                                       "min_serving must be an integer")
                if min_serving < 1:
                    raise ReleaseError(400, "bad_min_serving",
                                       "min_serving must be at least 1")
                if min_serving > len(instances):
                    raise ReleaseError(
                        400, "min_serving_exceeds_instances",
                        f"min_serving={min_serving} is larger than the"
                        f" {len(instances)} instances of environment {name!r}")
            with self.db.tx() as c:
                c.execute(
                    "UPDATE environments SET min_serving=?, updated_at=?"
                    " WHERE name=?", (min_serving, now(), name))
            self.event("traffic_policy_updated", environment=name,
                       min_serving=min_serving)
            return self.traffic_status(name)

    def _validate_min_serving(self, min_serving: int | None,
                              instance_count: int) -> int | None:
        if min_serving is None:
            return None
        if not isinstance(min_serving, int) or isinstance(min_serving, bool):
            raise ReleaseError(400, "bad_min_serving",
                               "min_serving must be an integer or null")
        if min_serving < 1:
            raise ReleaseError(400, "bad_min_serving",
                               "min_serving must be at least 1")
        if min_serving > instance_count:
            raise ReleaseError(
                400, "min_serving_exceeds_instances",
                f"min_serving={min_serving} is larger than the"
                f" {instance_count} instances")
        return min_serving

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
                   package: tuple[str, str] | None = None,
                   min_serving: int | None = None) -> dict:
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
            min_serving = self._validate_min_serving(
                min_serving, len(instances))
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
                    " root_dir, min_serving, created_at, updated_at)"
                    " VALUES (?,?,?,?,?,?,?)",
                    (name, stable_version, json.dumps(list(instances)), root,
                     min_serving, ts, ts),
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
            "min_serving": row["min_serving"] if "min_serving" in row.keys() else None,
        }
        out["traffic_protected"] = out["min_serving"] is not None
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
            policy_min = env["min_serving"] if "min_serving" in env.keys() else None
            ts = now()
            with self.db.tx() as c:
                cur = c.execute(
                    "INSERT INTO releases(request_key, content_hash, content_json,"
                    " environment, candidate, baseline, batches_json, state,"
                    " current_batch, min_serving, created_at, updated_at)"
                    " VALUES (?,?,?,?,?,?,?, 'pending', 0, ?, ?, ?)",
                    (request_key, digest_hash,
                     json.dumps({"environment": environment, "candidate": candidate,
                                 "batches": norm_batches}),
                     environment, candidate, baseline,
                     json.dumps(norm_batches), policy_min, ts, ts),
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
        policy_min = env["min_serving"] if "min_serving" in env.keys() else None
        batch_tag = json.dumps({"environment": environment, "candidate": oid,
                                "digest": spec_digest,
                                "batches": norm_batches})
        with self.db.tx() as c:
            cur = c.execute(
                "INSERT INTO releases(request_key, content_hash, content_json,"
                " environment, candidate, baseline, batches_json, state,"
                " current_batch, mode, candidate_digest, baseline_digest,"
                " min_serving, created_at, updated_at)"
                " VALUES (?,?,?,?,?,?,?, 'pending', 0, 'package', ?, ?, ?, ?, ?)",
                (request_key, digest_hash, batch_tag, environment, oid,
                 base_commit, json.dumps(norm_batches), spec_digest, base_digest,
                 policy_min, ts, ts),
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
        if task["kind"] in ("drain", "resume"):
            # Fence the gate command to the process boot the engine currently
            # observes.  A restarted agent refuses a command carrying an older
            # boot id, so a stale resume can never reopen its traffic gate.
            hb = self._read_heartbeat(task["environment"], task["instance"])
            if hb.get("boot_id"):
                cmd["boot_id"] = hb["boot_id"]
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
        if task["release_id"] is None:
            # System steady-state traffic-recovery task (no owning release).
            release = None
        else:
            release = self.db.one("SELECT * FROM releases WHERE id=?",
                                  (task["release_id"],))
        if release is not None and release["state"] in TERMINAL_STATES:
            # Version reports from finished releases must never move anything.
            # Gate-plane tasks (drain/resume/recheck) created by a later
            # steady-state recovery cycle are still driven by the traffic
            # reconciler, so their replies are applied to the task ledger.
            if task["kind"] not in ("drain", "resume", "recheck"):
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
            elif phase == "health" and task["state"] == "pending":
                # The switched confirmation is still unapplied (reports were
                # ingested out of order).  Requeue the health report so it is
                # applied after the switch state instead of being lost.
                self._mark_report(rep["id"], applied=0)
                return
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
            elif phase == "health" and task["state"] == "restored":
                # Post-restore health check against the pre-release version:
                # the instance may reopen traffic only when this is ok.
                new_state = "healthy" if ok else "unhealthy"
                self._set_task(task["id"], new_state, detail=detail)
                if ok:
                    self._confirm_version(task, version)
                self.event("restore_health", release_id=task["release_id"],
                            token=rep["token"], instance=task["instance"],
                            ok=ok, detail=detail)
            elif phase == "health" and task["state"] == "pending":
                # Restored confirmation not applied yet; requeue the health
                # report until the restore state advances.
                self._mark_report(rep["id"], applied=0)
                return
            else:
                self.event("late_report", release_id=task["release_id"],
                           token=rep["token"], instance=task["instance"],
                           phase=phase, task_state=task["state"])
        elif task["kind"] == "drain":
            if phase == "drained" and task["state"] == "pending":
                self._set_task(task["id"], "drained", detail=detail)
                self.event("instance_drained", release_id=task["release_id"],
                           token=rep["token"], instance=task["instance"],
                           detail=detail)
            else:
                self.event("late_report", release_id=task["release_id"],
                           token=rep["token"], instance=task["instance"],
                           phase=phase, task_state=task["state"])
        elif task["kind"] == "resume":
            if phase == "resumed" and task["state"] == "pending":
                self._set_task(task["id"], "resumed", detail=detail)
                self._confirm_version(task, version)
                self._mark_serving(task["environment"], task["instance"],
                                   release_id=task["release_id"],
                                   reason="traffic gate confirmed open")
                self.event("instance_resumed_traffic",
                           release_id=task["release_id"], token=rep["token"],
                           instance=task["instance"], version=version)
            else:
                self.event("late_report", release_id=task["release_id"],
                           token=rep["token"], instance=task["instance"],
                           phase=phase, task_state=task["state"])
        elif task["kind"] == "recheck":
            # Fresh health check requested after an instance process reboot.
            if phase == "health" and task["state"] == "pending":
                new_state = "healthy" if ok else "unhealthy"
                self._set_task(task["id"], new_state, detail=detail)
                if ok:
                    self._confirm_version(task, version)
                self.event("instance_recheck_health",
                           release_id=task["release_id"], token=rep["token"],
                           instance=task["instance"], ok=ok, detail=detail)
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
                # Refresh live traffic-gate observations before driving so gate
                # commands are fenced to the boot the engine currently sees.
                self._sync_traffic_observations()
                # Re-issue commands that never reached their mailboxes (crash
                # between the durable task insert and the command write).
                self._repair_missing_commands()
                changed += self._retry_blocked_restores()
                for r in self.db.all(
                    "SELECT * FROM releases WHERE state IN ('pending','running')"
                    " ORDER BY id"
                ):
                    changed += self._drive_release(r)
                changed += self._reconcile_steady_state_traffic()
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

    def _protected_release(self, r) -> bool:
        """A release is traffic-protected iff it snapshotted a min_serving
        policy.  Rows written before this feature (or legacy envs) have NULL
        and keep the original batch driver exactly."""
        return "min_serving" in r.keys() and r["min_serving"] is not None

    def _drive_release(self, r) -> int:
        changed = 0
        if r["state"] == "pending":
            if self._protected_release(r):
                with self.db.tx() as c:
                    c.execute(
                        "UPDATE releases SET state='running', current_batch=0,"
                        " updated_at=? WHERE id=? AND state='pending'",
                        (now(), r["id"]))
                self.event("release_started", release_id=r["id"],
                           traffic_protected=True,
                           min_serving=r["min_serving"])
                r = self._load_release(r["id"])
                return 1 + self._drive_protected(r)
            changed += self._start_batch(r, 0)
            with self.db.tx() as c:
                c.execute(
                    "UPDATE releases SET state='running', current_batch=0,"
                    " updated_at=? WHERE id=? AND state='pending'",
                    (now(), r["id"]))
            self.event("release_started", release_id=r["id"])
            return changed + 1
        if self._protected_release(r):
            return self._drive_protected(r)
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

    # ====================================================== traffic protection
    # The protected driver advances each instance through the same durable
    # command/report vocabulary as the legacy driver, but inserts an explicit
    # drain -> switch(+health) -> resume pipeline and enforces the environment
    # minimum-serving floor before every drain.  Within one batch instances may
    # be drained in several rounds as capacity frees; the next batch starts
    # only after the whole current batch is healthy and resumed.
    def _latest_task(self, release_id: int, instance: str, kind: str):
        return self.db.one(
            "SELECT * FROM instance_tasks WHERE release_id=? AND instance=?"
            " AND kind=? ORDER BY id DESC LIMIT 1",
            (release_id, instance, kind))

    def _set_traffic_state(self, environment: str, instance: str, state: str,
                          *, release_id: int | None = None,
                          reason: str | None = None) -> None:
        row = self._traffic_row(environment, instance)
        if row is not None and row["state"] == state and reason is None \
                and (release_id is None or row["release_id"] == release_id):
            return
        self._traffic_set(environment, instance, state,
                          release_id=release_id, reason=reason)

    def _mark_serving(self, environment: str, instance: str, *,
                      release_id: int | None = None,
                      reason: str = "gate open on the effective version") -> None:
        """Record that the instance is serving and pin the boot whose gate is
        open.  A later heartbeat with a different boot id means the process
        restarted and must be re-checked before traffic returns."""
        hb = self._read_heartbeat(environment, instance)
        boot = hb.get("boot_id") if self._heartbeat_fresh(hb) else None
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO instance_traffic(environment, instance, release_id,"
                " state, reason, gate_observed, gate_boot_id, in_flight, boot_id,"
                " updated_at) VALUES (?,?,?, 'serving', ?, 'open', ?, 0, ?, ?)"
                " ON CONFLICT(environment, instance) DO UPDATE SET"
                " state='serving', reason=excluded.reason,"
                " gate_observed='open', gate_boot_id=excluded.gate_boot_id,"
                " boot_id=COALESCE(excluded.boot_id, instance_traffic.boot_id),"
                " updated_at=excluded.updated_at",
                (environment, instance, release_id, reason, boot, boot, now()))

    def _capacity_allows_drain(self, r, inst: str) -> tuple[bool, dict]:
        """True iff draining ``inst`` keeps the live serving count at/above the
        configured floor.

        The ledger is the durable traffic row state (a drain is recorded as
        ``draining`` in the same pump it is issued), so two drains issued in
        one pump cannot both assume the old count.  Heartbeat gate observation
        is required too: a lost/restarted instance is never counted as serving.
        """
        env = r["environment"]
        instances = json.loads(self.db.one(
            "SELECT instances_json FROM environments WHERE name=?",
            (env,))["instances_json"])
        live = self._live_serving_instances(env, instances)
        m = int(r["min_serving"])
        if inst not in live:
            return False, {"min_serving": m, "serving_now": len(live),
                           "target": inst,
                           "message": f"instance {inst} is not currently"
                                      " accepting traffic; waiting for it to"
                                      " become ready"}
        if len(live) - 1 < m:
            return False, {
                "min_serving": m, "serving_now": len(live),
                "would_leave": len(live) - 1, "target": inst,
                "message": (f"draining {inst} would leave {len(live) - 1} "
                            f"serving instances, below the minimum {m}; waiting"
                            " for an in-progress switch/restore to return an"
                            " instance or for a lost instance to recover")}
        return True, {"min_serving": m, "serving_now": len(live),
                      "would_leave": len(live) - 1, "target": inst}

    def _forward_instance_done(self, r, inst: str) -> bool:
        sw = self._latest_task(r["id"], inst, "switch")
        resume = self._latest_task(r["id"], inst, "resume")
        tr = self._traffic_row(r["environment"], inst)
        return bool(sw and sw["state"] == "healthy"
                    and resume and resume["state"] == "resumed"
                    and tr and tr["state"] == "serving")

    def _drive_protected(self, r) -> int:
        # Abort detection: failure of a candidate switch/recheck or an operator
        # cancel stops all new candidate progression and moves every touched
        # instance onto the drain/restore back-path.
        if r["traffic_phase"] != "rollback":
            reason = self._protected_abort_reason(r)
            if reason is not None:
                with self.db.tx() as c:
                    c.execute(
                        "UPDATE releases SET traffic_phase='rollback',"
                        " updated_at=? WHERE id=?", (now(), r["id"]))
                self.event("traffic_rollback_started", release_id=r["id"],
                            reason=reason)
                r = self._load_release(r["id"])
        changed = self._reconcile_boot_recovery(r)
        if r["traffic_phase"] == "rollback":
            return changed + self._drive_protected_rollback(r)
        return changed + self._drive_protected_forward(r)

    def _protected_abort_reason(self, r) -> str | None:
        bad = self.db.one(
            "SELECT * FROM instance_tasks WHERE release_id=? AND kind='switch'"
            " AND state IN ('unhealthy','failed') ORDER BY id LIMIT 1",
            (r["id"],))
        if bad is not None:
            return (f"instance {bad['instance']} did not pass the candidate"
                    f" check: {bad['detail'] or bad['state']}")
        bad_recheck = self.db.one(
            "SELECT * FROM instance_tasks WHERE release_id=? AND kind='recheck'"
            " AND state IN ('unhealthy','failed') ORDER BY id LIMIT 1",
            (r["id"],))
        if bad_recheck is not None:
            return (f"instance {bad_recheck['instance']} failed its fresh"
                    f" post-restart health check: {bad_recheck['detail'] or bad_recheck['state']}")
        if bool(r["cancel_requested"]):
            return "release cancelled while traffic-protected rollout"
        return None

    def _reconcile_boot_recovery(self, r) -> int:
        """Recover an instance whose process restarted after its gate was opened.

        A restarted agent always starts with its gate closed and must not trust
        old health/resume confirmations.  Here the engine observes the new boot
        id, issues a fresh ``recheck`` health command against the version the
        instance actually reports, and only after it passes issues a new
        boot-fenced ``resume``.  This runs in both forward and rollback phases.
        """
        changed = 0
        env = r["environment"]
        env_row = self._load_environment(env)
        instances = json.loads(env_row["instances_json"])
        for inst in instances:
            row = self._traffic_row(env, inst)
            recheck = self._latest_task(r["id"], inst, "recheck")
            hb = self._read_heartbeat(env, inst)
            fresh = self._heartbeat_fresh(hb)
            boot = hb.get("boot_id") if fresh else None
            rebooted = bool(row and row["gate_boot_id"] and boot
                            and boot != row["gate_boot_id"])

            if recheck is None:
                if row is not None and row["state"] == "serving" and rebooted:
                    target = hb.get("version") or (
                        r["candidate"] if r["traffic_phase"] == "forward"
                        else r["baseline"])
                    self._create_task(r["id"], env, inst, "recheck", target, None)
                    self._set_traffic_state(
                        env, inst, "rechecking", release_id=r["id"],
                        reason="instance process restarted; running a fresh"
                               " health check before returning traffic")
                    changed += 1
                continue

            if recheck["state"] in ("stale", "superseded"):
                if rebooted or (row and row["state"] == "rechecking"):
                    target = hb.get("version") or r["candidate"]
                    self._create_task(r["id"], env, inst, "recheck", target, None)
                    changed += 1
                continue
            if recheck["state"] == "pending":
                self._set_traffic_state(
                    env, inst, "rechecking", release_id=r["id"],
                    reason="fresh post-restart health check in progress")
                continue
            if recheck["state"] in ("unhealthy", "failed"):
                continue  # the abort scan promotes the release to rollback
            if recheck["state"] == "healthy":
                resume = self._latest_task(r["id"], inst, "resume")
                if resume is None or resume["id"] < recheck["id"] \
                        or resume["state"] in ("stale", "superseded"):
                    target = hb.get("version") or (
                        r["candidate"] if r["traffic_phase"] == "forward"
                        else r["baseline"])
                    self._create_task(r["id"], env, inst, "resume", target, None)
                    self._set_traffic_state(
                        env, inst, "resuming", release_id=r["id"],
                        reason="post-restart health passed; reopening traffic"
                               " with a fresh fenced resume")
                    changed += 1
                elif resume["state"] == "pending":
                    self._set_traffic_state(
                        env, inst, "resuming", release_id=r["id"],
                        reason="waiting for the post-restart gate confirmation")
                elif resume["state"] == "resumed":
                    self._mark_serving(env, inst, release_id=r["id"],
                                        reason="recovered after instance restart")
                    changed += 1
        return changed

    def _reconcile_steady_state_traffic(self) -> int:
        """Boot recovery for protected environments that have no active release.

        After a release finishes, a later instance process restart still starts
        with a closed gate.  This reconciler runs the same fresh-recheck ->
        fenced-resume chain using system tasks (``release_id IS NULL``) so the
        instance returns to traffic only after a fresh health check.  Environments
        with an active release are owned by ``_reconcile_boot_recovery``.
        """
        changed = 0
        for env_row in self.db.all(
                "SELECT name, instances_json, min_serving FROM environments"):
            policy = env_row["min_serving"] if "min_serving" in env_row.keys() else None
            if policy is None:
                continue
            active = self.db.one(
                "SELECT 1 FROM releases WHERE environment=? AND"
                " state IN ('pending','running') LIMIT 1", (env_row["name"],))
            if active is not None:
                continue
            for inst in json.loads(env_row["instances_json"]):
                changed += self._reconcile_steady_instance(env_row["name"], inst)
        return changed

    def _reconcile_steady_instance(self, env: str, inst: str) -> int:
        row = self._traffic_row(env, inst)
        hb = self._read_heartbeat(env, inst)
        fresh = self._heartbeat_fresh(hb)
        boot = hb.get("boot_id") if fresh else None
        recheck = self.db.one(
            "SELECT * FROM instance_tasks WHERE environment=? AND instance=?"
            " AND kind='recheck' ORDER BY id DESC LIMIT 1", (env, inst))

        if recheck is None:
            if row is not None and row["state"] == "serving" \
                    and row["gate_boot_id"] and boot \
                    and boot != row["gate_boot_id"]:
                target = hb.get("version") or "unknown"
                self._create_task(None, env, inst, "recheck", target, None)
                self._set_traffic_state(
                    env, inst, "rechecking",
                    reason="instance process restarted; running a fresh health"
                           " check before returning traffic")
                return 1
            return 0

        state = recheck["state"]
        if state in ("stale", "superseded"):
            self._create_task(None, env, inst, "recheck",
                              hb.get("version") or "unknown", None)
            return 1
        if state == "pending":
            self._set_traffic_state(
                env, inst, "rechecking",
                reason="fresh post-restart health check in progress")
            return 0
        if state in ("unhealthy", "failed"):
            # Do not reopen on an unhealthy version; retry the recheck after a
            # cooldown so an operator fixing the health policy can recover it.
            if time.time() - float(recheck["updated_at"]) >= 2.0:
                self._set_task(recheck["id"], "superseded",
                               detail="steady-state recheck failed; retrying")
                self._create_task(None, env, inst, "recheck",
                                  hb.get("version") or "unknown", None)
                return 1
            self._set_traffic_state(
                env, inst, "blocked",
                reason="post-restart health check failed; waiting for recovery")
            return 0
        if state == "healthy":
            resume = self.db.one(
                "SELECT * FROM instance_tasks WHERE environment=? AND instance=?"
                " AND kind='resume' AND id>? ORDER BY id DESC LIMIT 1",
                (env, inst, recheck["id"]))
            if resume is None or resume["state"] in ("stale", "superseded"):
                self._create_task(None, env, inst, "resume",
                                  hb.get("version") or "unknown", None)
                self._set_traffic_state(
                    env, inst, "resuming",
                    reason="post-restart health passed; reopening traffic")
                return 1
            if resume["state"] == "pending":
                self._set_traffic_state(
                    env, inst, "resuming",
                    reason="waiting for the post-restart gate confirmation")
                return 0
            if resume["state"] == "resumed":
                self._mark_serving(env, inst,
                                    reason="recovered after instance restart")
                return 1
        return 0

    def _drive_protected_forward(self, r) -> int:
        batches = json.loads(r["batches_json"])
        idx = int(r["current_batch"])
        if idx >= len(batches):
            idx = len(batches) - 1
        members = batches[idx]
        changed = 0
        # Advance every member of the CURRENT batch one step.  Capacity may
        # park some members until earlier members return to traffic; members of
        # later batches are never touched before this whole batch passes.
        for inst in members:
            if self._forward_instance_done(r, inst):
                continue
            changed += self._advance_forward_instance(r, idx, inst)
        if all(self._forward_instance_done(r, inst) for inst in members):
            self.event("batch_passed", release_id=r["id"], batch=idx,
                       traffic_protected=True)
            if idx + 1 >= len(batches):
                self._finish_success(r)
                return changed + 1
            with self.db.tx() as c:
                c.execute(
                    "UPDATE releases SET current_batch=?, updated_at=? WHERE id=?",
                    (idx + 1, now(), r["id"]))
            self.event("batch_started", release_id=r["id"], batch=idx + 1,
                       traffic_protected=True)
            return changed + 1
        return changed

    def _advance_forward_instance(self, r, batch_index: int, inst: str) -> int:
        env = r["environment"]
        drain = self._latest_task(r["id"], inst, "drain")
        sw = self._latest_task(r["id"], inst, "switch")
        resume = self._latest_task(r["id"], inst, "resume")
        dead_gate = lambda t: t is not None and t["state"] in ("stale", "superseded")

        # Step 1: stop taking new traffic and wait for accepted requests.
        if drain is None or dead_gate(drain):
            allowed, info = self._capacity_allows_drain(r, inst)
            if not allowed:
                self._set_traffic_state(env, inst,
                                         self._traffic_row(env, inst)["state"]
                                         if self._traffic_row(env, inst) else "blocked",
                                         release_id=r["id"], reason=info["message"])
                return 0
            self._create_task(r["id"], env, inst, "drain", r["baseline"],
                              batch_index)
            self._set_traffic_state(env, inst, "draining", release_id=r["id"],
                                    reason="gate closed; waiting for in-flight"
                                           " requests to finish on the current"
                                           " version")
            return 1
        if drain["state"] == "pending":
            self._set_traffic_state(env, inst, "draining", release_id=r["id"],
                                    reason="waiting for in-flight requests to"
                                           " finish before the switch")
            return 0
        if drain["state"] != "drained":
            return 0  # stale/superseded handled by the dead_gate branch next pump

        # Step 2: install the candidate and run the post-switch health check.
        if sw is None or dead_gate(sw):
            self._create_task(r["id"], env, inst, "switch", r["candidate"],
                              batch_index,
                              r["candidate_digest"]
                              if "candidate_digest" in r.keys() else None)
            self._set_traffic_state(env, inst, "switching", release_id=r["id"],
                                    reason="installing candidate and running the"
                                           " post-switch health check")
            return 1
        if sw["state"] in ("pending", "switched"):
            self._set_traffic_state(env, inst, "switching", release_id=r["id"],
                                    reason="candidate switch/health check in"
                                           " progress")
            return 0
        if sw["state"] in ("unhealthy", "failed", "stale"):
            # The abort scan promotes the release to rollback on the next pump.
            return 0
        if sw["state"] == "healthy":
            # Step 3: only now reopen traffic.
            if resume is None or dead_gate(resume):
                self._create_task(r["id"], env, inst, "resume", r["candidate"],
                                  batch_index)
                self._set_traffic_state(env, inst, "resuming", release_id=r["id"],
                                        reason="candidate passed its health"
                                               " check; reopening traffic")
                return 1
            if resume["state"] == "pending":
                self._set_traffic_state(env, inst, "resuming", release_id=r["id"],
                                        reason="waiting for the instance to"
                                               " confirm its gate is open")
                return 0
            if resume["state"] == "resumed":
                self._mark_serving(env, inst, release_id=r["id"],
                                    reason="serving the candidate")
                return 1
        return 0

    # ------------------------------------------------------------- rollback
    def _affected_instances(self, r) -> list[str]:
        """Instances the release actually issued a traffic/version command for,
        in declared batch order.  Instances never touched stay on the baseline
        and keep serving; they are not pulled into rollback."""
        batches = json.loads(r["batches_json"])
        touched = {row["instance"] for row in self.db.all(
            "SELECT DISTINCT instance FROM instance_tasks WHERE release_id=?",
            (r["id"],))}
        ordered = [inst for batch in batches for inst in batch if inst in touched]
        for inst in touched:
            if inst not in ordered:
                ordered.append(inst)
        return ordered

    def _drive_protected_rollback(self, r) -> int:
        m = int(r["min_serving"])
        changed = 0
        for inst in self._affected_instances(r):
            if self._rollback_instance_done(r, inst):
                continue
            changed += self._advance_rollback_instance(r, inst, m)
        if all(self._rollback_instance_done(r, inst)
               for inst in self._affected_instances(r)):
            self._finish_protected_rollback(r)
            return changed + 1
        return changed

    def _rollback_instance_done(self, r, inst: str) -> bool:
        tr = self._traffic_row(r["environment"], inst)
        if tr is None or tr["state"] != "serving":
            return False
        switches = self.db.all(
            "SELECT * FROM instance_tasks WHERE release_id=? AND instance=?"
            " AND kind='switch' ORDER BY id", (r["id"], inst))
        restores = self.db.all(
            "SELECT * FROM instance_tasks WHERE release_id=? AND instance=?"
            " AND kind='restore' ORDER BY id", (r["id"], inst))
        if switches:
            # An instance that was (or was about to be) switched to the
            # candidate must be drained, restored to the fixed baseline, pass
            # the post-restore health check and only then be resumed.  The
            # forward drain/resume pair alone never counts as rollback done.
            if not restores:
                return False
            rst = restores[-1]
            if rst["state"] != "healthy":
                return False
            later_resumes = self.db.all(
                "SELECT * FROM instance_tasks WHERE release_id=? AND instance=?"
                " AND kind='resume' AND id>? ORDER BY id",
                (r["id"], inst, rst["id"]))
            if not later_resumes or later_resumes[-1]["state"] != "resumed":
                return False
            return True
        # No switch was ever issued: the instance only went through a drain and
        # is resumed back on its unchanged baseline.
        drains = self.db.all(
            "SELECT * FROM instance_tasks WHERE release_id=? AND instance=?"
            " AND kind='drain' ORDER BY id", (r["id"], inst))
        resumes = self.db.all(
            "SELECT * FROM instance_tasks WHERE release_id=? AND instance=?"
            " AND kind='resume' ORDER BY id", (r["id"], inst))
        return bool(drains and drains[-1]["state"] == "drained"
                    and resumes and resumes[-1]["state"] == "resumed")

    def _create_restore(self, r, inst: str) -> None:
        self._create_task(r["id"], r["environment"], inst, "restore",
                          r["baseline"], None,
                          r["baseline_digest"]
                          if "baseline_digest" in r.keys() else None)

    def _advance_rollback_instance(self, r, inst: str, m: int) -> int:
        env = r["environment"]
        restores = self.db.all(
            "SELECT * FROM instance_tasks WHERE release_id=? AND instance=?"
            " AND kind='restore' ORDER BY id", (r["id"], inst))
        resumes = self.db.all(
            "SELECT * FROM instance_tasks WHERE release_id=? AND instance=?"
            " AND kind='resume' ORDER BY id", (r["id"], inst))
        drains = self.db.all(
            "SELECT * FROM instance_tasks WHERE release_id=? AND instance=?"
            " AND kind='drain' ORDER BY id", (r["id"], inst))
        last_restore = restores[-1] if restores else None
        last_resume = resumes[-1] if resumes else None
        last_drain = drains[-1] if drains else None

        # Drive an existing restore chain through restored -> health -> resume.
        if last_restore is not None:
            state = last_restore["state"]
            if state == "pending":
                self._set_traffic_state(env, inst, "restoring", release_id=r["id"],
                                        reason="restore command issued; waiting"
                                               " for the baseline to take effect")
                return 0
            if state == "restored":
                self._set_traffic_state(env, inst, "restoring", release_id=r["id"],
                                        reason="baseline effective; running the"
                                               " post-restore health check")
                return 0
            if state == "unhealthy":
                # The restored baseline failed its health check.  Re-issue the
                # restore with a fresh epoch after a short cooldown instead of
                # reopening traffic on an unhealthy version.
                if time.time() - float(last_restore["updated_at"]) >= 1.0:
                    self._set_task(last_restore["id"], "superseded",
                                   detail="post-restore health failed; a fresh"
                                          " restore command was issued")
                    self._create_restore(r, inst)
                    self.event("restore_reissued", release_id=r["id"],
                               instance=inst, reason="restore_health_unhealthy")
                    return 1
                return 0
            if state == "failed":
                # Package restore failure is retried by _retry_blocked_restores
                # once the package is available again.
                self._set_traffic_state(env, inst, "restoring", release_id=r["id"],
                                        reason="restore package unavailable;"
                                               " waiting for it to become"
                                               " available")
                return 0
            if state in ("stale", "superseded"):
                self._create_restore(r, inst)
                return 1
            if state == "healthy":
                later = [t for t in resumes if t["id"] > last_restore["id"]]
                if not later or later[-1]["state"] in ("stale", "superseded"):
                    self._create_task(r["id"], env, inst, "resume",
                                      r["baseline"], None)
                    self._set_traffic_state(env, inst, "restore_resuming",
                                            release_id=r["id"],
                                            reason="baseline passed health;"
                                                   " reopening traffic")
                    return 1
                if later[-1]["state"] == "pending":
                    self._set_traffic_state(env, inst, "restore_resuming",
                                            release_id=r["id"],
                                            reason="waiting for the resumed"
                                                   " gate confirmation")
                    return 0
                if later[-1]["state"] == "resumed":
                    self._mark_serving(env, inst, release_id=r["id"],
                                        reason="serving the pre-release baseline"
                                               " again")
                    return 1
            return 0

        # No restore yet: first make sure the instance is out of traffic.
        if last_drain is not None and last_drain["state"] == "pending":
            self._set_traffic_state(env, inst, "rollback_draining",
                                    release_id=r["id"],
                                    reason="rollback drain in progress; waiting"
                                           " for in-flight requests")
            return 0
        if last_drain is not None and last_drain["state"] in ("stale", "superseded"):
            last_drain = None  # issue a fresh fenced drain below
        hb = self._read_heartbeat(env, inst)
        gate_open_now = self._heartbeat_fresh(hb) and hb.get("gate") == "open"
        reopened_after_drain = bool(
            last_resume is not None and last_resume["state"] == "resumed"
            and (last_drain is None or last_resume["id"] > last_drain["id"]))
        drain_confirmed_closed = (
            last_drain is not None and last_drain["state"] == "drained"
            and not gate_open_now and not reopened_after_drain)
        if drain_confirmed_closed:
            # Already paused (e.g. mid-switch when the abort hit): restoring it
            # consumes no additional capacity slot.
            self._create_restore(r, inst)
            self._set_traffic_state(env, inst, "restoring", release_id=r["id"],
                                    reason="instance already paused; restoring"
                                           " the pre-release version")
            return 1

        # The instance may still be taking traffic (candidate resumed, or a
        # resume in flight): drain it under the same capacity floor.
        allowed, info = self._capacity_allows_drain(r, inst)
        if not allowed:
            self._set_traffic_state(env, inst,
                                    self._traffic_row(env, inst)["state"]
                                    if self._traffic_row(env, inst) else "blocked",
                                    release_id=r["id"], reason=info["message"])
            return 0
        self._create_task(r["id"], env, inst, "drain", r["baseline"], None)
        self._set_traffic_state(env, inst, "rollback_draining", release_id=r["id"],
                                reason="rollback drain: stopping new requests"
                                       " before restoring the baseline")
        return 1

    def _finish_protected_rollback(self, r) -> None:
        cancelled = bool(r["cancel_requested"])
        if cancelled:
            terminal_state, kind = "cancelled", "cancelled"
            reason = "release cancelled; every touched instance drained and" \
                     " restored to the pre-release version with a passing" \
                     " health check"
        else:
            terminal_state = "failed"
            bad = self.db.one(
                "SELECT * FROM instance_tasks WHERE release_id=? AND kind='switch'"
                " AND state IN ('unhealthy','failed') ORDER BY id LIMIT 1",
                (r["id"],))
            if bad is not None and bad["state"] == "failed":
                kind = "package_unavailable"
                reason = (f"instance {bad['instance']} could not obtain its"
                          f" candidate: {bad['detail']}")
            elif bad is not None:
                kind = "unhealthy"
                reason = (f"instance {bad['instance']} reported unhealthy:"
                          f" {bad['detail']}")
            else:
                kind = "traffic_protected_abort"
                reason = "traffic-protected release aborted; instances restored"
        with self.db.tx() as c:
            c.execute(
                "UPDATE releases SET state=?, failure_kind=?, detail=?,"
                " updated_at=? WHERE id=? AND state IN ('pending','running')",
                (terminal_state, kind, reason, now(), r["id"]))
            # Traffic rows return to their steady serving observation; stale
            # waiting explanations are cleared now that the rollback is closed.
            c.execute(
                "UPDATE instance_traffic SET reason=NULL, updated_at=?"
                " WHERE environment=?", (now(), r["environment"]))
        self.event("release_ended", release_id=r["id"], state=terminal_state,
                   reason=reason, stable_unchanged=r["baseline"],
                   traffic_protected=True)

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
        # A restore task is done only after the agent's post-restore health
        # check passed ('healthy') or the task was superseded by a fresh one.
        row = self.db.one(
            "SELECT COUNT(*) n FROM instance_tasks WHERE release_id=?"
            " AND kind='restore' AND state NOT IN ('healthy','superseded')",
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
            c.execute(
                "UPDATE instance_traffic SET reason=NULL, updated_at=?"
                " WHERE environment=?", (now(), r["environment"]))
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
        awaiting_drain, awaiting_resume = [], []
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
            if t["kind"] == "restore" and t["state"] not in (
                    "healthy", "superseded"):
                awaiting_restore.append(t["instance"])
        for t in tasks:
            if t["kind"] == "drain" and t["state"] == "pending":
                awaiting_drain.append(t["instance"])
            if t["kind"] == "resume" and t["state"] == "pending":
                awaiting_resume.append(t["instance"])
        phase = None
        if r["state"] == "running":
            if awaiting_restore or bool(r["cancel_requested"]) or \
                    any(t["state"] in ("unhealthy", "failed") for t in tasks):
                phase = "rolling-back"
            elif self._protected_release(r):
                phase = f"traffic-batch-{r['current_batch']}"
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
            "awaiting_drain": awaiting_drain,
            "awaiting_resume": awaiting_resume,
            "created_at": r["created_at"],
            "updated_at": r["updated_at"],
        }
        if self._protected_release(r):
            view["traffic_protected"] = True
            view["min_serving"] = r["min_serving"]
            view["traffic_phase"] = r["traffic_phase"] \
                if "traffic_phase" in r.keys() else "forward"
            try:
                env_row = self._load_environment(r["environment"])
                view["traffic"] = self._traffic_public(env_row)
            except ReleaseError:
                pass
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

    def _read_heartbeat(self, environment: str, instance: str) -> dict:
        """The latest heartbeat payload written by the instance agent."""
        path = os.path.join(self._instance_dir(environment, instance),
                            "heartbeat.json")
        if not os.path.exists(path):
            return {}
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
            return data if isinstance(data, dict) else {}
        except (OSError, json.JSONDecodeError):
            return {}

    def _heartbeat_fresh(self, hb: dict) -> bool:
        ts = hb.get("ts")
        return isinstance(ts, (int, float)) and \
            (time.time() - float(ts)) <= self.heartbeat_timeout

    def _biz_endpoint(self, environment: str, instance: str) -> dict:
        from release.bizserver import read_endpoint
        return read_endpoint(self._instance_dir(environment, instance)) or {}

    # ------------------------------------------------------------- traffic state
    def _traffic_row(self, environment: str, instance: str):
        return self.db.one(
            "SELECT * FROM instance_traffic WHERE environment=? AND instance=?",
            (environment, instance))

    def _traffic_set(self, environment: str, instance: str, state: str, *,
                     release_id: int | None = None, reason: str | None = None,
                     gate_observed: str | None = None,
                     in_flight: int | None = None,
                     boot_id: str | None = None) -> None:
        """Upsert the durable traffic-phase row.  Omitted observation fields
        keep their previous values."""
        row = self._traffic_row(environment, instance)
        ts = now()
        if row is None:
            with self.db.tx() as c:
                c.execute(
                    "INSERT INTO instance_traffic(environment, instance,"
                    " release_id, state, reason, gate_observed, in_flight,"
                    " boot_id, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                    (environment, instance, release_id, state, reason,
                     gate_observed, in_flight or 0, boot_id, ts))
            return
        with self.db.tx() as c:
            c.execute(
                "UPDATE instance_traffic SET state=?, reason=COALESCE(?, reason),"
                " release_id=COALESCE(?, release_id),"
                " gate_observed=COALESCE(?, gate_observed),"
                " in_flight=COALESCE(?, in_flight), boot_id=COALESCE(?, boot_id),"
                " updated_at=? WHERE environment=? AND instance=?",
                (state, reason, release_id, gate_observed, in_flight,
                 boot_id, ts, environment, instance))

    def _sync_traffic_observations(self) -> None:
        """Refresh gate/in-flight/boot observations from heartbeats and create
        rows for instances that have never been recorded.  This never flips the
        orchestration state machine by itself; it only records what the
        independent processes currently report."""
        for env_row in self.db.all(
                "SELECT name, instances_json, min_serving FROM environments"):
            policy = env_row["min_serving"] if "min_serving" in env_row.keys() else None
            if policy is None:
                continue
            for inst in json.loads(env_row["instances_json"]):
                hb = self._read_heartbeat(env_row["name"], inst)
                fresh = self._heartbeat_fresh(hb)
                gate = hb.get("gate") if fresh else None
                row = self._traffic_row(env_row["name"], inst)
                if row is None:
                    state = "serving" if gate == "open" else "starting"
                    self._traffic_set(
                        env_row["name"], inst, state,
                        reason="instance agent boot observed; gate open"
                        if gate == "open" else "waiting for agent to become"
                        " ready",
                        gate_observed=gate,
                        in_flight=int(hb.get("in_flight") or 0) if fresh else 0,
                        boot_id=hb.get("boot_id"))
                else:
                    if row["state"] == "starting" and gate == "open":
                        # The agent booted and opened its pristine gate; the
                        # durable row catches up to the observed serving state.
                        with self.db.tx() as c:
                            c.execute(
                                "UPDATE instance_traffic SET state='serving',"
                                " reason=NULL, gate_observed=?,"
                                " gate_boot_id=?, in_flight=?, boot_id=?,"
                                " updated_at=? WHERE environment=? AND instance=?",
                                (gate, hb.get("boot_id"),
                                 int(hb.get("in_flight") or 0) if fresh else 0,
                                 hb.get("boot_id"), now(),
                                 env_row["name"], inst))
                    else:
                        self._traffic_set(
                            env_row["name"], inst, row["state"],
                            gate_observed=gate,
                            in_flight=int(hb.get("in_flight") or 0) if fresh else None,
                            boot_id=hb.get("boot_id"))

    def _live_serving_instances(self, environment: str,
                                instances: list[str]) -> list[str]:
        """Instances that can genuinely take a NEW business request right now:
        durable orchestration state 'serving', fresh heartbeat and the agent's
        own gate reported open.  A lost/restarting instance never counts."""
        live = []
        for inst in instances:
            row = self._traffic_row(environment, inst)
            if row is None or row["state"] != "serving":
                continue
            hb = self._read_heartbeat(environment, inst)
            if not self._heartbeat_fresh(hb) or hb.get("gate") != "open":
                continue
            if not self._biz_endpoint(environment, inst):
                continue
            live.append(inst)
        return live

    def traffic_status(self, environment: str) -> dict:
        """Full traffic-protection view: policy, capacity and per-instance
        phase plus an explicit explanation of what capacity waits on."""
        with self.locked():
            self.pump()
            env = self._load_environment(environment)
            return self._traffic_public(env)

    def _traffic_public(self, env_row) -> dict:
        name = env_row["name"]
        instances = json.loads(env_row["instances_json"])
        policy = env_row["min_serving"] if "min_serving" in env_row.keys() else None
        active = self.db.one(
            "SELECT id, state, traffic_phase, min_serving FROM releases"
            " WHERE environment=? AND state IN ('pending','running')"
            " ORDER BY id", (name,))
        out_instances = []
        live = []
        for inst in instances:
            row = self._traffic_row(name, inst)
            hb = self._read_heartbeat(name, inst)
            reachable = self._heartbeat_fresh(hb)
            endpoint = self._biz_endpoint(name, inst)
            observed = self._observe(name, inst)
            state = row["state"] if row else ("starting" if reachable else "unavailable")
            gate_open = bool(reachable and hb.get("gate") == "open")
            routable = state == "serving" and gate_open and bool(endpoint)
            if routable:
                live.append(inst)
            out_instances.append({
                "instance": inst,
                "traffic_state": state,
                "reason": row["reason"] if row else None,
                "gate_open": gate_open,
                "reachable": reachable,
                "in_flight": int(hb.get("in_flight") or 0) if reachable else 0,
                "boot_id": hb.get("boot_id") if reachable else None,
                "biz_url": (f"http://{endpoint['host']}:{endpoint['port']}"
                            if endpoint else None),
                "observed_version": observed.get("version"),
                "observed_digest": observed.get("digest"),
                "routable": routable,
            })
        waiting = self._capacity_waiting(name, instances, policy, active,
                                         out_instances)
        headroom = (len(live) - policy) if policy is not None else None
        return {
            "environment": name,
            "traffic_protected": policy is not None,
            "min_serving": policy,
            "active_release_id": active["id"] if active else None,
            "release_traffic_phase": active["traffic_phase"] if active else None,
            "serving_count": len(live),
            "headroom": headroom,
            "can_drain_one": (policy is not None and len(live) - 1 >= policy),
            "waiting": waiting,
            "instances": out_instances,
        }

    def _capacity_waiting(self, name, instances, policy, active,
                          view_instances) -> list[dict]:
        """Human/API-readable list of what is currently blocking progress."""
        waits: list[dict] = []
        by_inst = {i["instance"]: i for i in view_instances}
        for i in view_instances:
            if i["traffic_state"] in ("draining", "drained", "switching",
                                      "resuming", "rollback_draining",
                                      "restoring", "restore_resuming",
                                      "rechecking", "blocked", "starting",
                                      "unavailable"):
                waits.append({
                    "instance": i["instance"],
                    "kind": "instance_busy",
                    "traffic_state": i["traffic_state"],
                    "reachable": i["reachable"],
                    "reason": i["reason"] or self._default_wait_reason(i),
                })
        if policy is not None:
            live_n = sum(1 for i in view_instances if i["routable"])
            if live_n - 1 < policy and active is not None:
                # A drain is (or may soon be) requested; explain the floor.
                waits.append({
                    "kind": "capacity_headroom",
                    "min_serving": policy,
                    "serving_now": live_n,
                    "would_leave": max(live_n - 1, 0),
                    "message": (
                        f"draining one instance would leave {max(live_n - 1, 0)}"
                        f" serving, below the configured minimum {policy}; waiting"
                        " for an in-progress switch/restore to return an instance"
                        " to traffic or for a lost instance to recover"),
                })
        return waits

    @staticmethod
    def _default_wait_reason(i: dict) -> str:
        return {
            "starting": "instance agent is starting",
            "unavailable": "instance heartbeat is stale (process lost or stopped)",
            "draining": "stopping new requests and waiting for in-flight"
                        " requests to finish",
            "drained": "drain complete; preparing the version switch",
            "switching": "installing the candidate and running its health check",
            "resuming": "candidate passed health; reopening traffic",
            "rollback_draining": "draining candidate traffic before rollback",
            "restoring": "restoring the pre-release version and checking it",
            "restore_resuming": "baseline passed health; reopening traffic",
            "rechecking": "instance restarted; running a fresh health check"
                          " before returning traffic",
            "blocked": "waiting for capacity or instance recovery",
        }.get(i["traffic_state"], i["traffic_state"])

    def traffic_candidates(self, environment: str,
                           pinned: str | None = None) -> dict:
        """Ordered routable targets for the unified entry.

        Returns an empty candidate list with an explicit ``waiting`` explanation
        when no instance may take the request.  Selection prefers the instance
        with the fewest in-flight requests and round-robins ties.
        """
        with self.locked():
            self.pump()
            env = self._load_environment(environment)
            policy = env["min_serving"] if "min_serving" in env.keys() else None
            if policy is None:
                raise ReleaseError(
                    409, "traffic_protection_disabled",
                    f"environment {environment!r} has no min_serving policy;"
                    " use the original /release management API for it")
            instances = json.loads(env["instances_json"])
            if pinned is not None and pinned not in instances:
                raise ReleaseError(404, "unknown_instance",
                                   f"instance {pinned!r} is not part of"
                                   f" environment {environment!r}")
            status = self._traffic_public(env)
            candidates = []
            for i in status["instances"]:
                if pinned is not None and i["instance"] != pinned:
                    continue
                if not i["routable"]:
                    continue
                endpoint = self._biz_endpoint(environment, i["instance"])
                candidates.append({
                    "instance": i["instance"],
                    "host": endpoint["host"], "port": endpoint["port"],
                    "in_flight": i["in_flight"],
                    "version": i["observed_version"],
                    "boot_id": i["boot_id"],
                })
            candidates.sort(key=lambda c: (c["in_flight"],
                                          self._rr_index(environment, c["instance"])))
            if pinned is not None and not candidates:
                pinned_view = next(i for i in status["instances"]
                                  if i["instance"] == pinned)
                raise ReleaseError(
                    503, "pinned_instance_not_serving",
                    f"pinned instance {pinned!r} is not accepting traffic"
                    f" (state={pinned_view['traffic_state']},"
                    f" reachable={pinned_view['reachable']},"
                    f" gate_open={pinned_view['gate_open']})",
                    details={"traffic": status})
            if not candidates:
                raise ReleaseError(
                    503, "no_serving_instance",
                    f"environment {environment!r} has no instance accepting new"
                    " requests; traffic protection is waiting for drains,"
                    " switches or recovery",
                    details={"traffic": status})
            return {"environment": environment, "pinned": pinned,
                    "min_serving": policy, "candidates": candidates,
                    "waiting": status["waiting"]}

    def _rr_index(self, environment: str, instance: str) -> int:
        key = (environment, instance)
        idx = self._rr.get(key, 0)
        self._rr[key] = idx + 1
        return idx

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
