"""Rolling-release persistence (durable facts only).

The release database is separate from the merge-queue database.  It records
environments, releases, per-instance switch/restore tasks, agent reports and
the last *confirmed* version of every instance.  The actual version an
instance process is running lives in that process's own state file and is the
source of truth for the instance; this database only records what agents have
reported back.

It also durably records custody of release packages: which full Git commit a
package belongs to, its SHA-256, incomplete/appending uploads, package
lifecycle (uploading/active/missing/reclaimed) and in-flight download leases.
Package bytes themselves live in files next to the database, never in SQLite.
"""

from __future__ import annotations

import sqlite3
import threading
import time
from contextlib import contextmanager

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=FULL;

CREATE TABLE IF NOT EXISTS environments (
    name           TEXT PRIMARY KEY,
    stable_version TEXT NOT NULL,   -- fixed at creation; only a fully passed release can move it
    instances_json TEXT NOT NULL,   -- JSON list of fixed instance ids
    root_dir       TEXT NOT NULL,   -- directory holding one subdirectory per instance
    -- Traffic protection: minimum number of instances that must keep accepting
    -- new requests while a release drains/switches instances.  NULL means the
    -- environment keeps the legacy (unprotected) rolling behaviour.
    min_serving    INTEGER,
    created_at     REAL NOT NULL,
    updated_at     REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS releases (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    request_key   TEXT NOT NULL UNIQUE,
    content_hash  TEXT NOT NULL,
    content_json  TEXT NOT NULL,
    environment   TEXT NOT NULL,
    candidate     TEXT NOT NULL,    -- fixed once the release starts
    baseline      TEXT NOT NULL,    -- stable version fixed once the release starts
    batches_json  TEXT NOT NULL,    -- JSON list of instance-id lists, ordered and disjoint
    state         TEXT NOT NULL,    -- pending|running|succeeded|failed|cancelled
    current_batch INTEGER NOT NULL DEFAULT 0,  -- 0-based index of the batch in progress
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    failure_kind  TEXT,
    detail        TEXT,
    -- Package mode: the exact package fixed as candidate / pre-release stable.
    -- Legacy (commit) releases leave these NULL.
    mode            TEXT NOT NULL DEFAULT 'commit',  -- commit|package
    candidate_digest TEXT,
    baseline_digest  TEXT,
    -- Traffic-protected release: the environment's minimum serving count
    -- snapshotted at start (NULL = legacy unprotected release).
    min_serving     INTEGER,
    -- forward = draining/switching batches toward the candidate;
    -- rollback = draining/restoring affected instances to the baseline.
    traffic_phase   TEXT NOT NULL DEFAULT 'forward',
    created_at    REAL NOT NULL,
    updated_at    REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS instance_tasks (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    release_id  INTEGER,   -- NULL for steady-state traffic-recovery tasks
    environment TEXT NOT NULL,
    instance    TEXT NOT NULL,
    epoch       INTEGER NOT NULL,   -- per (environment, instance) monotonic command number
    kind        TEXT NOT NULL,      -- switch|restore
    target      TEXT NOT NULL,
    target_digest TEXT,             -- package tasks: digest to fetch and verify
    batch_index INTEGER,            -- switch tasks only
    token       TEXT NOT NULL UNIQUE,
    state       TEXT NOT NULL,      -- pending|switched|healthy|unhealthy|restored|stale
    detail      TEXT,
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS reports (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    token       TEXT NOT NULL,
    release_id  INTEGER,
    environment TEXT NOT NULL,
    instance    TEXT NOT NULL,
    epoch       INTEGER NOT NULL,
    kind        TEXT NOT NULL,
    target      TEXT NOT NULL,
    target_digest TEXT,
    phase       TEXT NOT NULL,      -- switched|health|restored|stale
    ok          INTEGER NOT NULL,
    detail      TEXT,
    version     TEXT,
    digest      TEXT,
    applied     INTEGER NOT NULL DEFAULT 0,
    ignored     INTEGER NOT NULL DEFAULT 0,
    received_at REAL NOT NULL,
    UNIQUE(token, phase)
);

CREATE TABLE IF NOT EXISTS instance_versions (
    environment  TEXT NOT NULL,
    instance     TEXT NOT NULL,
    version      TEXT NOT NULL,     -- last version *confirmed* by an agent report
    digest       TEXT,              -- package digest confirmed with that version
    release_id   INTEGER,
    epoch        INTEGER,
    confirmed_at REAL NOT NULL,
    PRIMARY KEY (environment, instance)
);

CREATE TABLE IF NOT EXISTS events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    ts           REAL NOT NULL,
    kind         TEXT NOT NULL,
    release_id   INTEGER,
    payload_json TEXT
);

-- Package custody.  One commit binds exactly one package digest, forever
-- (even after the bytes are reclaimed); the digest itself belongs to exactly
-- one commit.  Bytes are kept in files, never in this database.
CREATE TABLE IF NOT EXISTS packages (
    digest       TEXT PRIMARY KEY,  -- SHA-256 of the package bytes (lowercase hex)
    commit_sha   TEXT NOT NULL,     -- full 40-hex Git commit the package belongs to
    size         INTEGER NOT NULL,  -- bytes, as verified on registration
    state        TEXT NOT NULL,     -- uploading|active|missing|reclaimed
    path         TEXT NOT NULL,     -- where the verified bytes live
    upload_owner TEXT,              -- opaque token while state='uploading'
    upload_offset INTEGER NOT NULL DEFAULT 0, -- bytes durably appended so far
    reclaimed_at REAL,
    created_at   REAL NOT NULL,
    updated_at   REAL NOT NULL
);

-- A finalized package binds a commit uniquely, but in-flight reservations
-- (state='uploading') are not yet bindings: they may be superseded.
CREATE UNIQUE INDEX IF NOT EXISTS idx_packages_commit ON packages(commit_sha)
    WHERE state <> 'uploading';

-- Live download leases.  A lease is inserted in the same transaction that
-- re-checks the package is available, so a reclaim that reads the package
-- state is ordered either wholly before or wholly after the lease exists.
CREATE TABLE IF NOT EXISTS package_leases (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    digest      TEXT NOT NULL,
    lease_id    TEXT NOT NULL UNIQUE,
    created_at  REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS package_events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    ts           REAL NOT NULL,
    kind         TEXT NOT NULL,
    digest       TEXT,
    commit_sha   TEXT,
    payload_json TEXT
);

-- Exactly one row per environment: the package digest fixed as its stable
-- version.  Environments without a package have no row (legacy mode).
CREATE TABLE IF NOT EXISTS environment_packages (
    environment     TEXT PRIMARY KEY,
    stable_digest   TEXT NOT NULL,
    stable_commit   TEXT NOT NULL,
    release_mode    TEXT NOT NULL,  -- package
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tasks_release ON instance_tasks(release_id, state);
CREATE INDEX IF NOT EXISTS idx_tasks_instance ON instance_tasks(environment, instance, epoch);
CREATE INDEX IF NOT EXISTS idx_releases_env ON releases(environment, state);
CREATE INDEX IF NOT EXISTS idx_reports_pending ON reports(applied, id);
CREATE INDEX IF NOT EXISTS idx_package_leases_digest ON package_leases(digest);

-- Per-instance traffic-gate state for traffic-protected releases.  This is the
-- orchestrator's durable view of who may receive new business requests; the
-- agent's heartbeat/biz endpoint is the live observation.  State vocabulary:
--   starting            agent boot observed but gate not yet open
--   serving             gate open (confirmed by resume / pristine bootstrap)
--   draining            drain command issued; gate closing / in-flight finishing
--   drained             drain confirmed, switch/restore may proceed
--   switching           candidate switch issued, awaiting switch+health
--   resuming            candidate healthy; resume command issued
--   rollback_draining   rollback drain issued for a candidate-serving instance
--   restoring           baseline restore issued, awaiting restored+health
--   restore_resuming    baseline healthy; resume command issued
--   blocked             waiting for capacity / contact / recovery (reason says why)
CREATE TABLE IF NOT EXISTS instance_traffic (
    environment   TEXT NOT NULL,
    instance      TEXT NOT NULL,
    release_id    INTEGER,
    state         TEXT NOT NULL,
    reason        TEXT,
    gate_observed TEXT,           -- last gate value read from heartbeat: open|closed
    gate_boot_id  TEXT,           -- agent boot whose gate is currently open/confirmed
    in_flight     INTEGER NOT NULL DEFAULT 0,
    boot_id       TEXT,            -- last observed agent boot
    updated_at    REAL NOT NULL,
    PRIMARY KEY (environment, instance)
);

CREATE INDEX IF NOT EXISTS idx_traffic_env ON instance_traffic(environment, state);
"""

# Columns added after the initial schema existed; applied idempotently to
# databases created by older versions.
_MIGRATIONS = [
    ("environments", "min_serving", "INTEGER"),
    ("releases", "min_serving", "INTEGER"),
    ("releases", "traffic_phase", "TEXT NOT NULL DEFAULT 'forward'"),
    ("instance_traffic", "gate_boot_id", "TEXT"),
]

ACTIVE_RELEASE_STATES = ("pending", "running")
TERMINAL_RELEASE_STATES = ("succeeded", "failed", "cancelled")


class ReleaseDb:
    def __init__(self, path: str):
        self.path = str(path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.path, check_same_thread=False, timeout=30)
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(SCHEMA)
        self._migrate()
        self._conn.commit()

    def _migrate(self) -> None:
        existing = {
            table: {r[1] for r in self._conn.execute(f"PRAGMA table_info({table})")}
            for table in ("environments", "releases", "instance_traffic")
        }
        for table, column, declaration in _MIGRATIONS:
            if column not in existing.get(table, set()):
                self._conn.execute(
                    f"ALTER TABLE {table} ADD COLUMN {column} {declaration}")

    @contextmanager
    def tx(self):
        with self._lock:
            try:
                yield self._conn
                self._conn.commit()
            except BaseException:
                self._conn.rollback()
                raise

    def one(self, sql: str, params: tuple = ()) -> sqlite3.Row | None:
        with self._lock:
            return self._conn.execute(sql, params).fetchone()

    def all(self, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(sql, params).fetchall()

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except sqlite3.Error:
                pass


def now() -> float:
    return time.time()
