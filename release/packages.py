"""Custody of release packages (build artefacts) for instances without Git.

What this layer provides
========================

* **Register** a package for a full Git commit: the service verifies the
  commit exists in the repository and that the received bytes hash to the
  advertised SHA-256.  The bytes are *streamed* to a file next to the
  database — a package is never held in memory here or in the HTTP layer.
* **One commit binds exactly one digest, forever.**  The binding survives
  reclaiming and loss; a later upload of a different package for the same
  commit is rejected even after the original bytes were reclaimed, so the
  same commit can never silently swap packages.
* **Fetch** only a completed package, streamed from its custody file.  A
  download lease is inserted in the same transaction that proves the package
  is available.  Reclaim refuses while any lease is live, so once the service
  has started answering a fetch it finishes serving the original package even
  if a reclaim is attempted during the transfer.
* **Reclaim** only when nothing uses the digest: no package-mode environment
  has it as its stable version, no unfinished release has it as candidate or
  rollback target, and no download is in progress.  Terminal release records
  do not hold packages.  Reclaim removes the bytes but keeps the
  digest→commit binding; the same bytes can be registered again later.
* Incomplete uploads (``uploading``) are never fetchable.  Files whose bytes
  are lost are detected (size mismatch / missing) and marked ``missing`` so a
  re-registration of the same digest repairs them.

All custody state is durable in SQLite; only the bytes live in files.
"""

from __future__ import annotations

import hashlib
import json
import os
import uuid

from merge_queue import gitops

from .db import ReleaseDb, now
from .errors import ReleaseError

_HEX = set("0123456789abcdef")


def normalize_digest(value: str | None) -> str:
    if not isinstance(value, str):
        raise ReleaseError(400, "bad_digest", "sha256 must be a hex string")
    v = value.strip().lower()
    if len(v) != 64 or any(ch not in _HEX for ch in v):
        raise ReleaseError(400, "bad_digest",
                           f"{value!r} is not a SHA-256 digest (64 hex chars)")
    return v


def require_full_commit(value: str | None) -> str:
    if not isinstance(value, str):
        raise ReleaseError(400, "bad_commit",
                           "commit must be a full Git commit id")
    v = value.strip().lower()
    if len(v) != 40 or any(ch not in _HEX for ch in v):
        raise ReleaseError(
            400, "commit_not_full",
            f"{value!r} is not a full 40-hex Git commit id; abbreviated ids"
            " cannot be registered as package identity")
    return v


class PackageStore:
    """Durable package custody; call these under the engine's inter-process lock."""

    def __init__(self, db: ReleaseDb, root: str, *, repo: str | None = None,
                 lease_timeout: float = 600.0) -> None:
        self.db = db
        self.root = os.path.abspath(root)
        os.makedirs(self.root, exist_ok=True)
        os.makedirs(os.path.join(self.root, ".uploads"), exist_ok=True)
        self.repo = os.path.abspath(repo) if repo else None
        self.lease_timeout = lease_timeout

    # ------------------------------------------------------------- helpers
    def path_for(self, digest: str) -> str:
        return os.path.join(self.root, f"{digest}.pkg")

    def _row(self, digest: str):
        return self.db.one("SELECT * FROM packages WHERE digest=?", (digest,))

    def _verify_commit_exists(self, commit: str) -> str:
        if self.repo is None:
            raise ReleaseError(500, "no_repo",
                               "no repository configured for package registration")
        try:
            oid = gitops.resolve_commit(self.repo, commit)
        except gitops.GitError as exc:
            raise ReleaseError(400, "unknown_commit",
                               f"cannot resolve {commit!r}: {exc.stderr.strip()}")
        return oid

    def file_ok(self, row) -> bool:
        """True when the custody file exists with exactly the recorded size."""
        path = row["path"]
        try:
            return (os.path.isfile(path)
                    and os.path.getsize(path) == int(row["size"]))
        except OSError:
            return False

    def is_available(self, digest: str | None) -> bool:
        if not digest:
            return False
        row = self._row(digest)
        return (row is not None and row["state"] == "active"
                and self.file_ok(row))

    # -------------------------------------------------------------- upload
    def begin_upload(self, commit: str, digest: str) -> dict:
        digest = normalize_digest(digest)
        commit = require_full_commit(commit)
        oid = self._verify_commit_exists(commit)
        row_d = self._row(digest)
        if row_d is not None and row_d["commit_sha"] != oid:
            raise ReleaseError(
                409, "digest_commit_conflict",
                f"package {digest} is already bound to commit"
                f" {row_d['commit_sha']}; it cannot be registered for {oid}")
        # NOTE: a commit already bound to another digest is not rejected here.
        # The reservation is not visible while uploading, the digest-header
        # checks still apply, and finish_upload re-checks the binding *after*
        # the bytes have been verified to hash to `digest` — so a bad digest
        # is reported as `digest_mismatch`, while a genuinely different but
        # valid package for the same commit is reported as
        # `commit_digest_conflict` and still never replaces the binding.

        upload_id = uuid.uuid4().hex
        tmp_path = os.path.join(self.root, ".uploads", f"{upload_id}.part")
        fh = open(tmp_path, "wb")
        created = False
        with self.db.tx() as c:
            if row_d is None:
                # The row is a reservation only; state 'uploading' is never
                # fetchable and the commit binding only becomes visible once
                # the bytes are verified.  An identical-but-unverified
                # reservation left by an abandoned attempt is reused, never
                # duplicated.
                stale = self.db.one(
                    "SELECT * FROM packages WHERE commit_sha=? AND state='uploading'"
                    " AND digest<>?", (oid, digest))
                if stale is not None:
                    try:
                        os.unlink(stale["path"])
                    except OSError:
                        pass
                    c.execute("DELETE FROM packages WHERE digest=?",
                              (stale["digest"],))
                c.execute(
                    "INSERT INTO packages(digest, commit_sha, size, state, path,"
                    " upload_owner, upload_offset, created_at, updated_at)"
                    " VALUES (?,?,?,? ,?,?,?,?,?)",
                    (digest, oid, 0, "uploading", self.path_for(digest),
                     upload_id, 0, now(), now()))
                created = True
            else:
                # A retry supersedes any earlier attempt for the same digest;
                # an already-active package stays fetchable while its bytes
                # are re-verified and replaced atomically.
                c.execute(
                    "UPDATE packages SET upload_owner=?, upload_offset=0,"
                    " updated_at=? WHERE digest=?",
                    (upload_id, now(), digest))
        return {
            "digest": digest,
            "commit": oid,
            "upload_id": upload_id,
            "tmp_path": tmp_path,
            "file": fh,
            "hasher": hashlib.sha256(),
            "size": 0,
            "created": created,
            "previous_state": row_d["state"] if row_d else None,
        }

    def append(self, handle: dict, chunk: bytes) -> None:
        if not chunk:
            return
        handle["file"].write(chunk)
        handle["hasher"].update(chunk)
        handle["size"] += len(chunk)

    def _discard(self, handle: dict) -> None:
        try:
            handle["file"].close()
        except OSError:
            pass
        try:
            os.unlink(handle["tmp_path"])
        except OSError:
            pass

    def abort(self, handle: dict) -> None:
        self._discard(handle)
        digest = handle["digest"]
        with self.db.tx() as c:
            if handle["created"]:
                row = self.db.one("SELECT * FROM packages WHERE digest=?", (digest,))
                if row is not None and row["upload_owner"] == handle["upload_id"] \
                        and row["state"] == "uploading":
                    c.execute("DELETE FROM packages WHERE digest=?", (digest,))
            else:
                c.execute(
                    "UPDATE packages SET upload_owner=NULL, updated_at=?"
                    " WHERE digest=? AND upload_owner=?",
                    (now(), digest, handle["upload_id"]))

    def finish_upload(self, handle: dict) -> dict:
        digest = handle["digest"]
        try:
            handle["file"].flush()
            os.fsync(handle["file"].fileno())
            handle["file"].close()
        except OSError as exc:
            self.abort(handle)
            raise ReleaseError(500, "package_io_error",
                               f"could not persist uploaded bytes: {exc}")
        actual = handle["hasher"].hexdigest()
        size = handle["size"]
        if actual != digest:
            self.abort(handle)
            raise ReleaseError(
                400, "digest_mismatch",
                f"received {size} bytes hashing to {actual}, but the request"
                f" declared {digest}")

        with self.db.tx() as c:
            row = self.db.one("SELECT * FROM packages WHERE digest=?", (digest,))
            if row is None or row["upload_owner"] != handle["upload_id"]:
                # A newer retry took over while this upload was streaming.
                self._discard(handle)
                raise ReleaseError(
                    409, "upload_superseded",
                    "another registration attempt for this digest superseded"
                    " this upload")
            row_c = self.db.one("SELECT * FROM packages WHERE commit_sha=?",
                                (handle["commit"],))
            if row_c is not None and row_c["digest"] != digest:
                self._discard(handle)
                raise ReleaseError(409, "commit_digest_conflict",
                                   f"commit {handle['commit']} is bound to"
                                   f" {row_c['digest']}")
            try:
                os.replace(handle["tmp_path"], self.path_for(digest))
            except OSError as exc:
                self._discard(handle)
                raise ReleaseError(500, "package_io_error",
                                   f"could not store package bytes: {exc}")
            c.execute(
                "UPDATE packages SET commit_sha=?, size=?, state='active',"
                " upload_owner=NULL, upload_offset=0, reclaimed_at=NULL,"
                " updated_at=? WHERE digest=?",
                (handle["commit"], size, now(), digest))
        self.event("package_registered", digest=digest, commit=handle["commit"],
                   size=size,
                   recreated=bool(handle["created"]),
                   previous_state=handle["previous_state"])
        return {"digest": digest, "commit": handle["commit"], "size": size,
                "state": "active", "created": bool(handle["created"]),
                "repaired_from": handle["previous_state"]}

    # --------------------------------------------------------------- fetch
    def begin_fetch(self, digest: str) -> tuple[str, dict]:
        digest = normalize_digest(digest)
        lease_id = uuid.uuid4().hex
        with self.db.tx() as c:
            row = self.db.one("SELECT * FROM packages WHERE digest=?", (digest,))
            if row is None:
                raise ReleaseError(404, "package_not_found",
                                   f"no package has digest {digest}")
            if row["state"] != "active":
                raise ReleaseError(
                    409, "package_not_available",
                    f"package {digest} is {row['state']} and cannot be fetched"
                    " (incomplete uploads are never served)")
            if not self.file_ok(row):
                # Bytes were lost or truncated: record the loss so the same
                # digest can be re-registered later.  Never serve short bytes.
                c.execute("UPDATE packages SET state='missing', updated_at=?"
                          " WHERE digest=?", (now(), digest))
                self.event("package_lost", digest=digest,
                           commit=row["commit_sha"], reason="file_missing_or_short")
                raise ReleaseError(
                    409, "package_missing",
                    f"package {digest} bytes are missing or truncated;"
                    " register the same digest again to restore it")
            c.execute(
                "INSERT INTO package_leases(digest, lease_id, created_at)"
                " VALUES (?,?,?)", (digest, lease_id, now()))
        return lease_id, {"digest": digest, "commit": row["commit_sha"],
                          "size": int(row["size"]), "path": row["path"]}

    def end_fetch(self, lease_id: str) -> None:
        with self.db.tx() as c:
            c.execute("DELETE FROM package_leases WHERE lease_id=?", (lease_id,))

    def prune_leases(self) -> int:
        cutoff = now() - self.lease_timeout
        rows = self.db.all("SELECT lease_id FROM package_leases WHERE created_at<?",
                           (cutoff,))
        if rows:
            with self.db.tx() as c:
                c.execute("DELETE FROM package_leases WHERE created_at<?",
                          (cutoff,))
        return len(rows)

    # -------------------------------------------------------------- usage
    def users_of(self, digest: str) -> list[dict]:
        """Everything that currently holds this digest, with human labels."""
        users: list[dict] = []
        for row in self.db.all(
            "SELECT environment FROM environment_packages"
            " WHERE stable_digest=? ORDER BY environment", (digest,)):
            users.append({"kind": "environment", "environment": row["environment"],
                          "role": "stable"})
        for row in self.db.all(
            "SELECT id, environment, state, candidate_digest, baseline_digest"
            " FROM releases WHERE state IN ('pending','running')"
            " AND (candidate_digest=? OR baseline_digest=?) ORDER BY id",
            (digest, digest)):
            if row["candidate_digest"] == digest:
                users.append({"kind": "release", "release_id": row["id"],
                              "environment": row["environment"],
                              "release_state": row["state"],
                              "role": "candidate"})
            if row["baseline_digest"] == digest:
                users.append({"kind": "release", "release_id": row["id"],
                              "environment": row["environment"],
                              "release_state": row["state"],
                              "role": "rollback_target"})
        for row in self.db.all(
            "SELECT lease_id, created_at FROM package_leases WHERE digest=?"
            " ORDER BY id", (digest,)):
            users.append({"kind": "download", "lease_id": row["lease_id"]})
        return users

    def _describe_users(self, users: list[dict]) -> str:
        parts = []
        for u in users:
            if u["kind"] == "environment":
                parts.append(f"environment {u['environment']!r} (stable version)")
            elif u["kind"] == "release":
                parts.append(f"release {u['release_id']} on"
                             f" {u['environment']!r} ({u['role']})")
            elif u["kind"] == "download":
                parts.append("an in-flight download")
        return ", ".join(parts)

    def reclaim(self, digest: str) -> dict:
        digest = normalize_digest(digest)
        self.prune_leases()
        with self.db.tx() as c:
            row = self.db.one("SELECT * FROM packages WHERE digest=?", (digest,))
            if row is None:
                raise ReleaseError(404, "package_not_found",
                                   f"no package has digest {digest}")
            if row["state"] == "uploading":
                raise ReleaseError(
                    409, "upload_in_progress",
                    f"package {digest} has an incomplete upload; it cannot be"
                    " reclaimed")
            users = self.users_of(digest)
            if users:
                raise ReleaseError(
                    409, "package_in_use",
                    f"package {digest} is still in use by"
                    f" {self._describe_users(users)}; it cannot be reclaimed",
                    {"users": users})
            if row["state"] == "reclaimed":
                return {"digest": digest, "commit": row["commit_sha"],
                        "state": "reclaimed", "already": True,
                        "reclaimed_at": row["reclaimed_at"]}
            c.execute(
                "UPDATE packages SET state='reclaimed', reclaimed_at=?,"
                " upload_owner=NULL, updated_at=? WHERE digest=?",
                (now(), now(), digest))
        removed = False
        try:
            os.unlink(row["path"])
            removed = True
        except FileNotFoundError:
            pass
        except OSError as exc:
            raise ReleaseError(500, "package_io_error",
                               f"package marked reclaimed but bytes could not"
                               f" be removed: {exc}")
        self.event("package_reclaimed", digest=digest, commit=row["commit_sha"],
                   bytes_removed=removed)
        return {"digest": digest, "commit": row["commit_sha"], "state": "reclaimed",
                "already": False, "bytes_removed": removed}

    # -------------------------------------------------------------- queries
    def public(self, digest: str) -> dict:
        digest = normalize_digest(digest)
        row = self._row(digest)
        if row is None:
            raise ReleaseError(404, "package_not_found",
                               f"no package has digest {digest}")
        return self._public_row(row)

    def list_public(self) -> list[dict]:
        return [self._public_row(r) for r in self.db.all(
            "SELECT * FROM packages ORDER BY created_at, digest")]

    def _public_row(self, row) -> dict:
        return {
            "digest": row["digest"],
            "commit": row["commit_sha"],
            "size": int(row["size"]),
            "state": row["state"],
            "available": self.is_available(row["digest"]),
            "users": self.users_of(row["digest"]),
            "created_at": row["created_at"],
            "reclaimed_at": row["reclaimed_at"],
        }

    def event(self, kind: str, **payload) -> None:
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO package_events(ts, kind, digest, commit_sha, payload_json)"
                " VALUES (?,?,?,?,?)",
                (now(), kind, payload.get("digest"), payload.get("commit"),
                 json.dumps(payload, default=str) if payload else None))
