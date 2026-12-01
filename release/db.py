"""Rolling-release persistence (durable facts only).

The release database is separate from the merge-queue database.  It records
environments, releases, per-instance switch/restore tasks, agent reports and
the last *confirmed* version of every instance.  The actual version an
instance process is running lives in that process's own state file and is the
source of truth for the instance; this database only records what agents have
reported back.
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
    created_at    REAL NOT NULL,
    updated_at    REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS instance_tasks (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    release_id  INTEGER NOT NULL,
    environment TEXT NOT NULL,
    instance    TEXT NOT NULL,
    epoch       INTEGER NOT NULL,   -- per (environment, instance) monotonic command number
    kind        TEXT NOT NULL,      -- switch|restore
    target      TEXT NOT NULL,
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
    phase       TEXT NOT NULL,      -- switched|health|restored|stale
    ok          INTEGER NOT NULL,
    detail      TEXT,
    version     TEXT,
    applied     INTEGER NOT NULL DEFAULT 0,
    ignored     INTEGER NOT NULL DEFAULT 0,
    received_at REAL NOT NULL,
    UNIQUE(token, phase)
);

CREATE TABLE IF NOT EXISTS instance_versions (
    environment  TEXT NOT NULL,
    instance     TEXT NOT NULL,
    version      TEXT NOT NULL,     -- last version *confirmed* by an agent report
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

CREATE INDEX IF NOT EXISTS idx_tasks_release ON instance_tasks(release_id, state);
CREATE INDEX IF NOT EXISTS idx_tasks_instance ON instance_tasks(environment, instance, epoch);
CREATE INDEX IF NOT EXISTS idx_releases_env ON releases(environment, state);
CREATE INDEX IF NOT EXISTS idx_reports_pending ON reports(applied, id);
"""

ACTIVE_RELEASE_STATES = ("pending", "running")
TERMINAL_RELEASE_STATES = ("succeeded", "failed", "cancelled")


class ReleaseDb:
    def __init__(self, path: str):
        self.path = str(path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.path, check_same_thread=False, timeout=30)
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(SCHEMA)
        self._conn.commit()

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
            self._conn.close()


def now() -> float:
    return time.time()
