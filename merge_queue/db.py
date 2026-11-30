"""SQLite persistence.  Durable facts only; Git is the source of truth."""

from __future__ import annotations

import sqlite3
import threading
import time
from contextlib import contextmanager
from pathlib import Path

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=FULL;

CREATE TABLE IF NOT EXISTS requests (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    title       TEXT NOT NULL,
    commit_oid  TEXT NOT NULL,
    author_name TEXT,
    author_email TEXT,
    state       TEXT NOT NULL,   -- waiting|testing|passed|blocked|failed|merged|withdrawn
    reason      TEXT,
    merged_sha  TEXT,
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS queue_entries (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    state             TEXT NOT NULL,  -- pending|testing|ready|advancing|merged|failed|blocked|superseded
    request_id        INTEGER NOT NULL,
    parent_oid        TEXT NOT NULL,  -- baseline commit the candidate commit is built on
    candidate_oid     TEXT NOT NULL,  -- real merge commit in the repository
    candidate_tree    TEXT NOT NULL,  -- FULL tree id of that commit
    chain_request_ids TEXT NOT NULL,  -- JSON list: requests merged into this tree
    assembly          TEXT NOT NULL,  -- JSON list of per-request merge notes
    patch_key         TEXT NOT NULL DEFAULT '', -- identity of the ordered patch set
    failure_kind      TEXT,
    detail            TEXT,
    tested_attempt    INTEGER,
    tested_tree       TEXT,
    merge_sha         TEXT,
    merge_tree        TEXT,
    created_at        REAL NOT NULL,
    updated_at        REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS attempts (
    attempt_no     INTEGER PRIMARY KEY,
    queue_id       INTEGER NOT NULL,
    repo_root      TEXT NOT NULL,
    parent_oid     TEXT NOT NULL,
    candidate_oid  TEXT NOT NULL,
    candidate_tree TEXT NOT NULL,
    patch_key      TEXT NOT NULL DEFAULT '',
    command        TEXT NOT NULL,
    state          TEXT NOT NULL,   -- reserved|running|passed|failed
    exit_code      INTEGER,
    output         TEXT,
    retired        INTEGER NOT NULL DEFAULT 0,
    detail         TEXT,
    created_at     REAL NOT NULL,
    finished_at    REAL
);

CREATE TABLE IF NOT EXISTS test_results (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    attempt_no    INTEGER NOT NULL,
    queue_id      INTEGER NOT NULL,
    repo_root     TEXT NOT NULL,
    candidate_oid TEXT NOT NULL,
    baseline_oid  TEXT NOT NULL,
    tree_id       TEXT NOT NULL,
    patch_key     TEXT NOT NULL DEFAULT '',
    verdict_key   TEXT NOT NULL,   -- tree + patch set + command (success reuse key)
    verdict       TEXT NOT NULL,   -- success|failure
    exit_code     INTEGER,
    output        TEXT,
    created_at    REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    ts           REAL NOT NULL,
    kind         TEXT NOT NULL,
    request_id   INTEGER,
    queue_id     INTEGER,
    attempt_no   INTEGER,
    payload_json TEXT
);

CREATE INDEX IF NOT EXISTS idx_entries_live ON queue_entries(state, id);
CREATE INDEX IF NOT EXISTS idx_requests_state ON requests(state, id);
CREATE INDEX IF NOT EXISTS idx_results_key ON test_results(verdict_key, verdict);
CREATE INDEX IF NOT EXISTS idx_attempts_queue ON attempts(queue_id, state);
"""


class Db:
    def __init__(self, path: str | Path):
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
