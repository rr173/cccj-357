"""Merge queue engine.

Model
=====

A change request is exactly one immutable commit.  Active requests (ordered by
enqueue time) form a *chain* of real merge commits::

    C0 = target tip
    Ck = commit(tree = merge(C(k-1).tree, request_k), parents C(k-1), request_k)

so the tree of Ck is exactly "requests 1..k merged in queue order on top of the
target".  Candidates are assembled with git's own three-way merge
(`git merge-tree --write-tree`); nothing is checked out.

A request whose patch conflicts on content is not merged: it is marked
`blocked` and the chain continues from the previous clean candidate, so later
requests are evaluated on a complete tree that excludes the conflicting patch
and are never credited with its pass.

Only the queue head (the earliest live candidate) may advance the branch, and
only when the live branch tip equals the parent it was assembled and tested
against.  The advance is a single compare-and-swap `git update-ref` (with a
reflog entry); the database is written afterwards.

Testing runs in a separate process (`tester.py`) which executes only the
repository-preset controlled command on a throwaway checkout of the candidate's
exact tree, and reports the attempt number, tested commit and full tree id.

Rules
-----
* A success is reusable only for the identical full tree and command
  (verdict key = tree id + command).  The same patch on a different baseline
  yields a different tree and is tested again.
* Withdrawing, blocking, failing or externally advancing the target supersedes
  every later candidate and rebuilds the remaining active requests; only
  successes whose full tree identity is unchanged are reused.
* A result is applied only when it belongs to the candidate's *current*
  attempt and its tree id equals the candidate tree.  Late results are stored
  in attempt history but never approve another tree.
* Reconciliation uses real refs as truth:
  - git advanced, database did not record it -> adopt (never merge twice);
  - database recorded a merge git does not contain -> retract, report failed;
  - a withdraw that races an already performed advance returns "merged".
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

from . import gitops
from .db import Db, now

CANDIDATE_REF = "refs/merge-queue/candidate"
LIVE_ENTRY_STATES = ("pending", "testing", "ready", "advancing")

STATUS = {
    "pending": "waiting-test",
    "testing": "testing",
    "ready": "test-passed",
    "advancing": "advancing",
    "merged": "merged",
    "failed": "failed",
    "blocked": "conflict",
    "superseded": "superseded",
    "withdrawn": "withdrawn",
}


class QueueError(Exception):
    def __init__(self, status: int, code: str, message: str):
        self.status = status
        self.code = code
        self.message = message
        super().__init__(message)

    def body(self) -> dict:
        return {"error": {"code": self.code, "message": self.message}}


class SimulatedCrash(RuntimeError):
    """Demo-only: emulates the process dying between Git and SQLite steps."""


def sha16(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def patch_identity(repo: str, commits: list[str]) -> str:
    """Identity of the ordered patch set that produced a candidate tree."""
    parts = []
    for oid in commits:
        info = gitops.commit_info(repo, oid)
        if info["parents"]:
            diff = gitops.run_git(
                repo, ["diff", "--full-index", info["parents"][0], oid]
            ).stdout
        else:
            diff = "(root)"
        parts.append(sha16(diff))
    return json.dumps(parts, sort_keys=True)


def verdict_key(tree: str, command: str, patch_key: str = "") -> str:
    """Reuse identity: the exact full tree, patch set, and controlled command.

    The tree already changes when a patch is applied to a different baseline,
    so the patch component is redundant for correctness but makes the reuse
    key self-describing in the database and audit trail.
    """
    return f"{tree}:{sha16(patch_key)}:{sha16(command)}"


class Engine:
    def __init__(
        self,
        repo_root: str,
        db_path: str,
        *,
        branch: str = "main",
        test_cmd: str | None = None,
        test_timeout: float | None = None,
        tester_python: str | None = None,
        tester_script: str | None = None,
        state_dir: str | None = None,
        test_env: dict[str, str] | None = None,
    ) -> None:
        self.repo = os.path.abspath(repo_root)
        self.branch = branch
        self.ref = f"refs/heads/{branch}"
        self.state_dir = os.path.abspath(
            state_dir or os.path.join(os.path.dirname(self.repo.rstrip("/")), ".mqstate")
        )
        os.makedirs(self.state_dir, exist_ok=True)
        cfg = {}
        cfg_path = os.path.join(self.repo, ".merge-queue.json")
        if os.path.exists(cfg_path):
            cfg = json.loads(Path(cfg_path).read_text())
        self.test_cmd = test_cmd or cfg.get("test_cmd")
        if not self.test_cmd:
            raise QueueError(
                500,
                "no_test_command",
                "repository has no preset controlled test command "
                "(.merge-queue.json test_cmd); the queue never runs ad-hoc commands",
            )
        self.test_timeout = float(
            test_timeout if test_timeout is not None else cfg.get("timeout", 30)
        )
        self.test_env = dict(cfg.get("env") or {})
        if test_env:
            self.test_env.update(test_env)
        self.tester_python = tester_python or sys.executable or "python3"
        self.tester_script = tester_script or str(
            Path(__file__).resolve().parent / "tester.py"
        )
        self.db = Db(db_path)
        self._lock_path = os.path.join(self.state_dir, "engine.lock")
        self._mutex = threading.RLock()
        self._depth = 0
        self._procs: dict[int, tuple[subprocess.Popen, str]] = {}
        self._pumping = False
        self._worker: threading.Thread | None = None
        self._stop_worker = threading.Event()
        # Demo hook: raise after the target ref update, before the DB write.
        self.fault_after_ref_update = False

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

    # ---------------------------------------------------------------- basics
    def tip(self) -> str:
        oid = gitops.ref_oid(self.repo, self.ref)
        if oid is None:
            raise QueueError(409, "no_branch", f"branch {self.branch!r} does not exist")
        return oid

    def event(self, kind: str, *, request_id=None, queue_id=None, attempt_no=None,
              **payload) -> None:
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO events(ts, kind, request_id, queue_id, attempt_no,"
                " payload_json) VALUES (?,?,?,?,?,?)",
                (now(), kind, request_id, queue_id, attempt_no,
                 json.dumps(payload, default=str) if payload else None),
            )

    def _load_request(self, request_id: int):
        r = self.db.one("SELECT * FROM requests WHERE id=?", (request_id,))
        if r is None:
            raise QueueError(404, "not_found", f"request {request_id} not found")
        return r

    def _set_request(self, request_id: int, state: str, *, reason=None,
                     merged_sha=None) -> None:
        with self.db.tx() as c:
            c.execute(
                "UPDATE requests SET state=?, reason=?, merged_sha=?, updated_at=?"
                " WHERE id=?", (state, reason, merged_sha, now(), request_id),
            )

    def _entry(self, queue_id: int):
        return self.db.one("SELECT * FROM queue_entries WHERE id=?", (queue_id,))

    def _live_entries(self):
        return self.db.all(
            "SELECT * FROM queue_entries WHERE state IN"
            " ('pending','testing','ready','advancing') ORDER BY id"
        )

    def _entry_for_request(self, request_id: int):
        return self.db.one(
            "SELECT * FROM queue_entries WHERE request_id=? AND state IN"
            " ('pending','testing','ready','advancing','merged')"
            " ORDER BY id DESC LIMIT 1",
            (request_id,),
        )

    # ---------------------------------------------------------------- actions
    def enqueue(self, commit: str, *, title: str | None = None) -> int:
        with self.locked():
            self._recover()
            try:
                info = gitops.commit_info(self.repo, commit)
            except gitops.GitError as exc:
                raise QueueError(400, "unknown_commit",
                                 f"cannot resolve {commit!r}: {exc.stderr.strip()}")
            if len(info["parents"]) != 1:
                raise QueueError(
                    400,
                    "not_single_commit",
                    "a change request must be exactly one single non-merge commit;"
                    " the queue never rewrites or squashes it",
                )
            dup = self.db.one(
                "SELECT id, state FROM requests WHERE commit_oid=?"
                " AND state <> 'withdrawn'", (info["oid"],)
            )
            if dup:
                raise QueueError(409, "already_enqueued",
                                 f"commit {info['oid']} is already request"
                                 f" {dup['id']} ({dup['state']})")
            if gitops.is_ancestor(self.repo, info["oid"], self.tip()):
                raise QueueError(409, "already_merged",
                                 f"commit {info['oid']} is already in {self.branch}")
            ts = now()
            with self.db.tx() as c:
                cur = c.execute(
                    "INSERT INTO requests(title, commit_oid, author_name,"
                    " author_email, state, created_at, updated_at)"
                    " VALUES (?,?,?,?,?,?,?)",
                    (title or info["oid"][:10], info["oid"], info["author_name"],
                     info["author_email"], "waiting", ts, ts),
                )
                rid = cur.lastrowid
            self.event("enqueued", request_id=rid, commit=info["oid"])
            self._sync_chain()
            return rid

    def withdraw(self, request_id: int) -> dict:
        with self.locked():
            # Reconcile before deciding: the advance may already have happened
            # in Git even if the database has not caught up.
            self._recover()
            r = self._load_request(request_id)
            if r["state"] == "merged":
                return self._already_merged(r)
            if r["state"] == "withdrawn":
                return {"request_id": request_id, "status": "withdrawn",
                        "detail": "already withdrawn"}
            entry = self._entry_for_request(request_id)
            if entry is not None and entry["state"] == "merged":
                return self._already_merged(r, entry)
            if entry is not None and entry["state"] == "advancing":
                # Reconciliation above decided: if git applied the advance the
                # request is already merged; otherwise the candidate is live.
                entry = self._entry(entry["id"])
                if entry["state"] == "merged":
                    return self._already_merged(r, entry)
            if entry is not None and entry["state"] in LIVE_ENTRY_STATES:
                self._supersede(entry, "request withdrawn by its author")
                for later in self.db.all(
                    "SELECT * FROM queue_entries WHERE id>? AND state IN"
                    " ('pending','testing','ready','advancing') ORDER BY id",
                    (entry["id"],),
                ):
                    self._supersede(later, "predecessor request was withdrawn")
            self._set_request(request_id, "withdrawn", reason="withdrawn by author")
            self.event("withdrawn", request_id=request_id,
                       queue_id=entry["id"] if entry else None)
            self._sync_chain()
            return {"request_id": request_id, "status": "withdrawn"}

    def _already_merged(self, r, entry=None) -> dict:
        entry = entry or self._entry_for_request(r["id"])
        sha = entry["merge_sha"] if entry is not None else r["merged_sha"]
        return {"request_id": r["id"], "status": "merged",
                "detail": "already merged; a withdrawal cannot undo the merge",
                "merge_sha": sha}

    # ---------------------------------------------------------------- state
    def state(self) -> dict:
        with self.locked():
            # Collect any tester that already finished (never block here), so a
            # read reflects reality rather than a stale "testing" row.
            self.drain(wait=False)
            self._recover()
            return self._state_locked()

    def _state_locked(self) -> dict:
        entries = self.db.all("SELECT * FROM queue_entries ORDER BY id")
        return {
            "branch": self.branch,
            "tip": self.tip(),
            "queue_point": self._queue_point(entries),
            "requests": [self._request_public(r) for r in
                         self.db.all("SELECT * FROM requests ORDER BY id")],
            "queue_entries": [self._entry_public(e) for e in entries],
        }

    def request(self, request_id: int) -> dict:
        with self.locked():
            self.drain(wait=False)
            self._recover()
            return self._request_public(self._load_request(request_id))

    def attempts(self) -> list[dict]:
        with self.locked():
            self.drain(wait=False)
            out = []
            for a in self.db.all(
                "SELECT * FROM attempts WHERE state <> 'reserved' ORDER BY attempt_no"
            ):
                item = self._attempt_public(a)
                item["results"] = [
                    {"id": r["id"], "verdict": r["verdict"], "tree_id": r["tree_id"],
                     "verdict_key": r["verdict_key"], "exit_code": r["exit_code"]}
                    for r in self.db.all(
                        "SELECT * FROM test_results WHERE attempt_no=? ORDER BY id",
                        (a["attempt_no"],))
                ]
                out.append(item)
            return out

    def settle(self, *, timeout: float | None = None) -> dict:
        """Drive the queue until nothing is running (demo/console helper)."""
        deadline = time.time() + (timeout or self.test_timeout + 15)
        stable = 0
        while time.time() < deadline:
            with self.locked():
                collected = self.drain(wait=False)["collected"]
                self._recover()
                changed = self._sync_chain()
            if self._procs:
                self.drain(wait=True, timeout=0.25)
                stable = 0
                continue
            if collected or changed:
                stable = 0
                continue
            stable += 1
            if stable >= 2:
                break
            time.sleep(0.05)
        with self.locked():
            self._recover()
            return self._state_locked()

    # ---------------------------------------------------------------- chain
    def _active_requests(self):
        return self.db.all(
            "SELECT * FROM requests WHERE state IN ('waiting','testing','passed')"
            " ORDER BY id"
        )

    def _sync_chain(self) -> bool:
        """Build/supersede candidates so the chain matches active requests.

        Returns True if anything changed.
        """
        if self._pumping:
            return False
        self._pumping = True
        changed = False
        try:
            self._recover()
            active = self._active_requests()
            prev_oid = self.tip()
            prev_tree = gitops.tree_of(self.repo, prev_oid)
            chain_ids: list[int] = []
            for r in active:
                oid = r["commit_oid"]
                try:
                    info = gitops.commit_info(self.repo, oid)
                except gitops.GitError:
                    self._block(r, "commit no longer exists in the repository")
                    changed = True
                    continue
                res = gitops.merge_patch(self.repo, info["parents"][0], prev_tree, oid)
                if not res.clean:
                    # Content conflict: keep the tree free of this patch,
                    # block the request, and evaluate later ones without it.
                    entry = self._live_entry_for(r["id"])
                    if entry is not None:
                        self._supersede(entry, "content conflict")
                        changed = True
                    if r["state"] != "blocked":
                        self._block(r, "content conflict: " + ", ".join(res.conflicts),
                                    conflicts=res.conflicts)
                        changed = True
                    continue
                chain_ids = chain_ids + [r["id"]]
                entry = self._live_entry_for(r["id"])
                if entry is not None and entry["parent_oid"] == prev_oid and \
                        entry["candidate_tree"] == res.tree:
                    prev_oid = entry["candidate_oid"]
                    prev_tree = res.tree
                    continue
                if entry is not None:
                    self._supersede(entry, "rebuilt on a new baseline/predecessor")
                    changed = True
                entry = self._create_candidate(prev_oid, r, res.tree, chain_ids)
                prev_oid = entry["candidate_oid"]
                prev_tree = res.tree
                changed = True
                self._start_testing(entry)
            # Supersede any live entry whose request is no longer active.
            active_ids = {r["id"] for r in active}
            for e in self._live_entries():
                if e["request_id"] not in active_ids:
                    self._supersede(e, "request no longer active")
                    changed = True
            self._advance_head()
            return changed
        finally:
            self._pumping = False

    def _live_entry_for(self, request_id: int):
        return self.db.one(
            "SELECT * FROM queue_entries WHERE request_id=? AND state IN"
            " ('pending','testing','ready','advancing')"
            " ORDER BY id DESC LIMIT 1",
            (request_id,),
        )

    def _create_candidate(self, parent_oid: str, r, tree: str, chain_ids: list[int]):
        msg = (f"merge-queue candidate for request {r['id']}\n\n"
               f"Request commit: {r['commit_oid']}\n"
               f"Parent: {parent_oid}")
        cand = gitops.create_candidate_commit(
            self.repo, tree, [parent_oid, r["commit_oid"]], msg,
            ident_extra={"GIT_AUTHOR_DATE": "1234567890 +0000",
                         "GIT_COMMITTER_DATE": "1234567890 +0000"},
        )
        ts = now()
        with self.db.tx() as c:
            cur = c.execute(
                "INSERT INTO queue_entries(state, request_id, parent_oid,"
                " candidate_oid, candidate_tree, chain_request_ids, assembly,"
                " patch_key, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (
                    "pending", r["id"], parent_oid, cand, tree,
                    json.dumps(chain_ids),
                    json.dumps([{"request_id": i, "result": "clean"} for i in chain_ids]),
                    patch_identity(self.repo, [
                        self.db.one("SELECT commit_oid FROM requests WHERE id=?", (i,))["commit_oid"]
                        for i in chain_ids
                    ]),
                    ts, ts,
                ),
            )
            eid = cur.lastrowid
        gitops.run_git(self.repo,
                       ["update-ref", f"{CANDIDATE_REF}/{eid}", cand], check=False)
        self.event("candidate_created", queue_id=eid, request_id=r["id"],
                   tree=tree, parent=parent_oid, candidate=cand)
        return self._entry(eid)

    # ---------------------------------------------------------------- testing
    def _start_testing(self, entry) -> None:
        key = verdict_key(entry["candidate_tree"], self.test_cmd, entry["patch_key"])
        reusable = self.db.one(
            "SELECT * FROM test_results WHERE verdict_key=? AND verdict='success'"
            " AND tree_id=? ORDER BY id DESC LIMIT 1",
            (key, entry["candidate_tree"]),
        )
        if reusable is not None:
            with self.db.tx() as c:
                c.execute(
                    "UPDATE queue_entries SET state='ready', tested_tree=?,"
                    " tested_attempt=?, detail=?, updated_at=? WHERE id=?",
                    (entry["candidate_tree"], reusable["attempt_no"],
                     json.dumps({"reused_from_attempt": reusable["attempt_no"],
                                 "reused_result_id": reusable["id"]}),
                     now(), entry["id"]),
                )
            self.event("result_reused", queue_id=entry["id"],
                       tree=entry["candidate_tree"],
                       from_attempt=reusable["attempt_no"])
            self._advance_head()
            return
        attempt = self._reserve_attempt()
        ts = now()
        with self.db.tx() as c:
            c.execute(
                "UPDATE attempts SET queue_id=?, parent_oid=?, candidate_oid=?,"
                " candidate_tree=?, patch_key=?, command=?, state='running'"
                " WHERE attempt_no=?",
                (entry["id"], entry["parent_oid"], entry["candidate_oid"],
                 entry["candidate_tree"], entry["patch_key"], self.test_cmd, attempt),
            )
            c.execute(
                "UPDATE queue_entries SET state='testing', tested_attempt=?,"
                " tested_tree=?, updated_at=? WHERE id=?",
                (attempt, entry["candidate_tree"], ts, entry["id"]),
            )
        self.event("attempt_started", queue_id=entry["id"], attempt_no=attempt,
                   tree=entry["candidate_tree"], candidate=entry["candidate_oid"])
        self._spawn_tester(attempt)

    def _reserve_attempt(self) -> int:
        row = self.db.one("SELECT COALESCE(MAX(attempt_no),0)+1 AS n FROM attempts")
        n = int(row["n"])
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO attempts(attempt_no, queue_id, repo_root, parent_oid,"
                " candidate_oid, candidate_tree, patch_key, command, state,"
                " created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (n, 0, self.repo, "", "", "", "", "", "reserved", now()),
            )
        return n

    def _spawn_tester(self, attempt: int) -> None:
        if attempt in self._procs:
            return
        a = self.db.one("SELECT * FROM attempts WHERE attempt_no=?", (attempt,))
        payload = {
            "attempt_no": attempt,
            "repo_root": self.repo,
            "candidate_oid": a["candidate_oid"],
            "candidate_tree": a["candidate_tree"],
            "test_cmd": self.test_cmd,
            "timeout": self.test_timeout,
        }
        log_path = os.path.join(self.state_dir, f"attempt-{attempt}.log")
        argv = [self.tester_python, "-I", self.tester_script,
                "--repo", self.repo, "--test-cmd", self.test_cmd,
                "--timeout", str(self.test_timeout)]
        for k, v in self.test_env.items():
            argv += ["--env", f"{k}={v}"]
        env = {
            "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            "PYTHONPATH": str(Path(__file__).resolve().parent.parent),
            "LANG": "C",
            "LC_ALL": "C",
        }
        with open(log_path, "w") as logf:
            proc = subprocess.Popen(
                argv, stdin=subprocess.PIPE, stdout=logf, stderr=subprocess.STDOUT,
                text=True, env=env,
            )
            proc.stdin.write(json.dumps(payload) + "\n")
            proc.stdin.close()
        self._procs[attempt] = (proc, log_path)

    def drain(self, *, wait: bool = False, timeout: float = 0.0) -> dict:
        deadline = time.time() + timeout
        collected = 0
        while True:
            with self.locked():
                finished = [(a, p, log) for a, (p, log) in list(self._procs.items())
                            if p.poll() is not None]
                for a, p, log in finished:
                    self._procs.pop(a, None)
                    self._finalize(a, p, log)
                    collected += 1
                if finished:
                    self._sync_chain()
                    continue
                if not wait or not self._procs or time.time() >= deadline:
                    break
            time.sleep(0.02)
        with self.locked():
            return {"collected": collected, "running": sorted(self._procs)}

    def _finalize(self, attempt: int, proc: subprocess.Popen, log_path: str) -> None:
        a = self.db.one("SELECT * FROM attempts WHERE attempt_no=?", (attempt,))
        if a is None or a["state"] != "running":
            return
        output = Path(log_path).read_text(errors="replace") if os.path.exists(log_path) \
            else ""
        result = None
        for line in reversed(output.splitlines()):
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                cand = json.loads(line)
            except json.JSONDecodeError:
                continue
            if {"attempt_no", "tree_id", "verdict"} <= set(cand):
                result = cand
                break
        ts = now()
        if result is None:
            tree_id = a["candidate_tree"]
            verdict = "failure"
            exit_code = proc.returncode
            out = f"tester produced no result (exit {proc.returncode})\n{output}"[-20000:]
            kind = "tester_lost"
        else:
            tree_id = result["tree_id"]
            exit_code = result.get("exit_code")
            out = (result.get("output") or "")[-20000:]
            kind = "test"
            verdict = "success" if result.get("verdict") == "success" else "failure"
            if result.get("attempt_no") != attempt:
                verdict = "failure"
                kind = "identity_mismatch"
                out = (f"result reports attempt {result.get('attempt_no')}, "
                       f"expected {attempt}\n" + out)
            elif tree_id != a["candidate_tree"]:
                verdict = "failure"
                kind = "identity_mismatch"
                out = (f"result reports tree {tree_id}, candidate tree is "
                       f"{a['candidate_tree']}\n" + out)
        key = verdict_key(tree_id, a["command"], a["patch_key"])
        with self.db.tx() as c:
            c.execute(
                "INSERT INTO test_results(attempt_no, queue_id, repo_root,"
                " candidate_oid, baseline_oid, tree_id, patch_key, verdict_key,"
                " verdict, exit_code, output, created_at)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (attempt, a["queue_id"], self.repo, a["candidate_oid"],
                 a["parent_oid"], tree_id, a["patch_key"], key, verdict,
                 exit_code, out, ts),
            )
            c.execute(
                "UPDATE attempts SET state=?, exit_code=?, output=?, finished_at=?,"
                " detail=? WHERE attempt_no=?",
                ("passed" if verdict == "success" else "failed", exit_code, out, ts,
                 None if kind == "test" else kind, attempt),
            )
        self.event("result_recorded", attempt_no=attempt, queue_id=a["queue_id"],
                   verdict=verdict, tree=tree_id, result_kind=kind)
        self._apply_result(a, attempt, tree_id, verdict, kind)

    def _apply_result(self, a, attempt: int, tree_id: str, verdict: str,
                      kind: str) -> None:
        entry = self._entry(a["queue_id"])
        if entry is None:
            return
        if (a["retired"] or entry["state"] != "testing"
                or entry["tested_attempt"] != attempt
                or entry["candidate_tree"] != tree_id):
            # Late result: keep it in history, never apply it to another tree.
            self.event("late_result", attempt_no=attempt, queue_id=entry["id"],
                       result_tree=tree_id, entry_state=entry["state"],
                       entry_tree=entry["candidate_tree"], retired=bool(a["retired"]))
            return
        if verdict == "success":
            with self.db.tx() as c:
                c.execute(
                    "UPDATE queue_entries SET state='ready', tested_tree=?,"
                    " tested_attempt=?, failure_kind=NULL, detail=NULL, updated_at=?"
                    " WHERE id=?", (tree_id, attempt, now(), entry["id"]),
                )
            self._set_request(entry["request_id"], "passed")
            self._advance_head()
            return
        reason = "tests failed" if kind == "test" else f"tester failure: {kind}"
        with self.db.tx() as c:
            c.execute(
                "UPDATE queue_entries SET state='failed', failure_kind=?, detail=?,"
                " tested_tree=?, tested_attempt=?, updated_at=? WHERE id=?",
                ("test_failure" if kind == "test" else "tester_lost",
                 reason, tree_id, attempt, now(), entry["id"]),
            )
        self._fail_request(entry["request_id"], reason, queue_id=entry["id"])
        self._sync_chain()

    # ---------------------------------------------------------------- advancing
    def _advance_head(self) -> bool:
        """Advance the target with the queue-head candidate, atomically."""
        entries = self._live_entries()
        if not entries:
            return False
        head = entries[0]
        if head["state"] != "ready":
            return False
        if head["tested_tree"] != head["candidate_tree"]:
            return False
        tested = self.db.one("SELECT * FROM attempts WHERE attempt_no=?",
                             (head["tested_attempt"],)) if head["tested_attempt"] else None
        if tested is not None and tested["parent_oid"] != head["parent_oid"]:
            self._supersede(head, "tested attempt belongs to a different parent")
            return True
        live = self.tip()
        if live != head["parent_oid"]:
            self._supersede(head, "target advanced after the tree was tested")
            return True
        parent, new = head["parent_oid"], head["candidate_oid"]
        if not new or parent == new:
            return False
        if not gitops.is_ancestor(self.repo, parent, new):
            self._supersede(head, "candidate is not descended from the tested parent")
            return True
        queue_ref = f"{CANDIDATE_REF}/{head['id']}"
        old_queue = gitops.rev_parse(self.repo, queue_ref)
        updates = [(self.ref, new, parent)]
        if old_queue:
            updates.append((queue_ref, new, old_queue))
        # Record the intent before touching Git.  A crash leaves 'advancing',
        # which recovery resolves strictly from the actual ref state.
        with self.db.tx() as c:
            c.execute(
                "UPDATE queue_entries SET state='advancing', updated_at=?"
                " WHERE id=? AND state='ready'", (now(), head["id"]),
            )
        self.event("advance_started", queue_id=head["id"], target=parent, new=new)
        if not gitops.update_refs_transaction(
            self.repo, updates,
            f"merge-queue: request {head['request_id']} candidate {head['id']}"
            f" -> {head['candidate_oid'][:10]}",
        ):
            # Compare-and-swap failed: the target moved concurrently, nothing
            # was changed.  The candidate must be rebuilt against the new tip.
            with self.db.tx() as c:
                c.execute(
                    "UPDATE queue_entries SET state='ready', updated_at=?"
                    " WHERE id=? AND state='advancing'", (now(), head["id"]),
                )
            self.event("advance_cas_lost", queue_id=head["id"], live=self.tip())
            self._supersede(head, "target moved concurrently; candidate rebuilt")
            return True
        if self.fault_after_ref_update:
            raise SimulatedCrash("crashed after ref update, before database write")
        self._record_merge(head, new)
        return True

    def _record_merge(self, entry, sha: str) -> None:
        tree = gitops.tree_of(self.repo, sha)
        with self.db.tx() as c:
            c.execute(
                "UPDATE queue_entries SET state='merged', merge_sha=?, merge_tree=?,"
                " updated_at=? WHERE id=?", (sha, tree, now(), entry["id"]),
            )
            c.execute(
                "UPDATE requests SET state='merged', merged_sha=?, updated_at=?"
                " WHERE id=?", (sha, now(), entry["request_id"]),
            )
        self.event("merged", queue_id=entry["id"],
                   request_id=entry["request_id"], sha=sha, tree=tree)

    # ---------------------------------------------------------------- recovery
    def _recover(self) -> None:
        """Reconcile the database against real Git refs (Git wins)."""
        live = self.tip()
        for e in self.db.all("SELECT * FROM queue_entries ORDER BY id"):
            state = e["state"]
            if state == "advancing":
                # An advance was started.  Git's update-ref is atomic, so the
                # candidate is either in the target or it is not.
                if gitops.is_ancestor(self.repo, e["candidate_oid"], live):
                    self.event("recovered_merge", queue_id=e["id"],
                               sha=e["candidate_oid"],
                               note="introspective recovery of an interrupted advance")
                    self._record_merge(e, e["candidate_oid"])
                    live = self.tip()
                else:
                    # Not applied: the advance simply did not happen.  Put the
                    # candidate back so it can be re-validated against the tip.
                    with self.db.tx() as c:
                        c.execute(
                            "UPDATE queue_entries SET state='ready', updated_at=?"
                            " WHERE id=?", (now(), e["id"]),
                        )
                    self.event("advance_rolled_back", queue_id=e["id"],
                               note="interrupted before git applied the update")
                continue
            if state in LIVE_ENTRY_STATES and e["candidate_oid"] and \
                    gitops.is_ancestor(self.repo, e["candidate_oid"], live) and \
                    gitops.is_ancestor(
                        self.repo,
                        self.db.one("SELECT commit_oid FROM requests WHERE id=?",
                                    (e["request_id"],))["commit_oid"],
                        live):
                # Git has this candidate; the row was not updated (crash
                # between the ref update and the DB write).  Adopt it; never
                # merge the same candidate again.
                req = self.db.one("SELECT * FROM requests WHERE id=?",
                                  (e["request_id"],))
                if req is not None and req["state"] != "merged":
                    self.event("recovered_merge", queue_id=e["id"],
                               sha=e["candidate_oid"],
                               note="git advanced before the database write")
                    self._record_merge(e, e["candidate_oid"])
                else:
                    with self.db.tx() as c:
                        c.execute(
                            "UPDATE queue_entries SET state='merged', merge_sha=?,"
                            " merge_tree=?, updated_at=? WHERE id=?",
                            (e["candidate_oid"], e["candidate_tree"], now(), e["id"]),
                        )
                live = self.tip()
                continue
            if state == "merged":
                if not e["merge_sha"] or not gitops.is_ancestor(
                    self.repo, e["merge_sha"], live
                ):
                    # DB claims a merge Git does not contain: retract it.
                    with self.db.tx() as c:
                        c.execute(
                            "UPDATE queue_entries SET state='failed',"
                            " failure_kind='db_git_divergence', detail=?, updated_at=?"
                            " WHERE id=?",
                            ("database recorded a merge git does not contain",
                             now(), e["id"]),
                        )
                        c.execute(
                            "UPDATE requests SET state='failed', merged_sha=NULL,"
                            " reason='db/git divergence', updated_at=? WHERE id=?",
                            (now(), e["request_id"]),
                        )
                    self.event("db_git_divergence", queue_id=e["id"],
                               merge_sha=e["merge_sha"])
                continue
            if state == "testing" and e["tested_attempt"] not in self._procs:
                a = self.db.one("SELECT * FROM attempts WHERE attempt_no=?",
                                (e["tested_attempt"],)) if e["tested_attempt"] else None
                if a is not None and a["state"] == "running":
                    with self.db.tx() as c:
                        c.execute(
                            "UPDATE attempts SET state='failed',"
                            " detail='tester process lost', finished_at=?"
                            " WHERE attempt_no=?", (now(), a["attempt_no"]),
                        )
                    self._fail_entry(e, "tester process lost", "tester_lost")

    def _fail_entry(self, e, detail: str, failure_kind: str) -> None:
        with self.db.tx() as c:
            c.execute(
                "UPDATE queue_entries SET state='failed', failure_kind=?, detail=?,"
                " updated_at=? WHERE id=? AND state IN"
                " ('pending','testing','ready','advancing')",
                (failure_kind, detail, now(), e["id"]),
            )
        self._fail_request(e["request_id"], detail, queue_id=e["id"])

    def _supersede(self, e, reason: str) -> None:
        if e["state"] not in LIVE_ENTRY_STATES:
            return
        with self.db.tx() as c:
            c.execute(
                "UPDATE queue_entries SET state='superseded', failure_kind='superseded',"
                " detail=?, updated_at=? WHERE id=?", (reason, now(), e["id"]),
            )
            c.execute(
                "UPDATE attempts SET retired=1, detail=? WHERE queue_id=?"
                " AND state='running'", (reason, e["id"]),
            )
        req = self.db.one("SELECT * FROM requests WHERE id=?", (e["request_id"],))
        if req is not None and req["state"] in ("testing", "passed"):
            self._set_request(e["request_id"], "waiting", reason=reason)
        self.event("candidate_superseded", queue_id=e["id"], reason=reason)

    def _fail_request(self, request_id: int, reason: str, *, queue_id=None) -> None:
        self._set_request(request_id, "failed", reason=reason)
        self.event("request_failed", request_id=request_id, queue_id=queue_id,
                   reason=reason)
        if queue_id is not None:
            for later in self.db.all(
                "SELECT * FROM queue_entries WHERE id>? AND state IN"
                " ('pending','testing','ready','advancing') ORDER BY id", (queue_id,)
            ):
                self._supersede(later, "predecessor request failed")

    def _block(self, r, reason: str, *, conflicts=None) -> None:
        with self.db.tx() as c:
            c.execute(
                "UPDATE requests SET state='blocked', reason=?, updated_at=?"
                " WHERE id=?", (reason, now(), r["id"]),
            )
        self.event("blocked", request_id=r["id"], reason=reason,
                   conflicts=conflicts)

    # ---------------------------------------------------------------- views
    def _request_public(self, r) -> dict:
        entry = self._entry_for_request(r["id"])
        out = {
            "request_id": r["id"],
            "title": r["title"],
            "commit": r["commit_oid"],
            "author": {"name": r["author_name"], "email": r["author_email"]},
            "state": r["state"],
            "status": self._request_status(r, entry),
            "reason": r["reason"],
            "merge_sha": r["merged_sha"],
            "queue_id": entry["id"] if entry else None,
        }
        if entry is not None:
            out["test_evidence"] = self._evidence(entry)
        return out

    def _request_status(self, r, entry) -> str:
        if r["state"] == "merged":
            return "merged"
        if r["state"] == "blocked":
            return "conflict"
        if r["state"] in ("failed", "withdrawn"):
            return r["state"]
        if entry is not None:
            return STATUS.get(entry["state"], entry["state"])
        return "waiting-test"

    def _entry_public(self, e) -> dict:
        return {
            "queue_id": e["id"],
            "status": STATUS.get(e["state"], e["state"]),
            "state": e["state"],
            "request_id": e["request_id"],
            "parent_oid": e["parent_oid"],
            "candidate_oid": e["candidate_oid"],
            "candidate_tree": e["candidate_tree"],
            "chain_requests": json.loads(e["chain_request_ids"]),
            "assembly": json.loads(e["assembly"] or "[]"),
            "failure_kind": e["failure_kind"],
            "detail": e["detail"],
            "tested_tree": e["tested_tree"],
            "tested_attempt": e["tested_attempt"],
            "merge_sha": e["merge_sha"],
            "test_evidence": self._evidence(e),
        }

    def _attempt_public(self, a) -> dict:
        return {
            "attempt": a["attempt_no"],
            "queue_id": a["queue_id"],
            "parent_oid": a["parent_oid"],
            "candidate_oid": a["candidate_oid"],
            "tree": a["candidate_tree"],
            "command": a["command"],
            "state": a["state"],
            "exit_code": a["exit_code"],
            "retired": bool(a["retired"]),
            "detail": a["detail"],
            "output_tail": (a["output"] or "")[-1500:],
            "finished_at": a["finished_at"],
        }

    def _evidence(self, e) -> dict:
        out = {
            "queue_id": e["id"],
            "candidate_oid": e["candidate_oid"],
            "candidate_tree": e["candidate_tree"],
            "tested_tree": e["tested_tree"],
            "tested_attempt": e["tested_attempt"],
            "chain_requests": json.loads(e["chain_request_ids"]),
            "patch_key": e["patch_key"],
            "verdict_key": verdict_key(e["candidate_tree"], self.test_cmd, e["patch_key"]),
            "reused_from_attempt": None,
        }
        if (e["detail"] or "").startswith("{"):
            out["reused_from_attempt"] = json.loads(e["detail"]).get("reused_from_attempt")
        attempt_no = e["tested_attempt"]
        if attempt_no:
            a = self.db.one("SELECT * FROM attempts WHERE attempt_no=?", (attempt_no,))
            if a is not None:
                out["test"] = {
                    "attempt": a["attempt_no"], "tree": a["candidate_tree"],
                    "command": a["command"], "state": a["state"],
                    "exit_code": a["exit_code"], "finished_at": a["finished_at"],
                }
                res = self.db.one(
                    "SELECT * FROM test_results WHERE attempt_no=? AND tree_id=?"
                    " ORDER BY id DESC LIMIT 1", (attempt_no, a["candidate_tree"]))
                if res is not None:
                    out["result"] = {"id": res["id"], "verdict": res["verdict"],
                                     "tree_id": res["tree_id"]}
        return out

    def _queue_point(self, entries) -> int | None:
        for e in entries:
            if e["state"] in LIVE_ENTRY_STATES:
                return e["id"]
        return None

    def close(self) -> None:
        for proc, _ in list(self._procs.values()):
            if proc.poll() is None:
                proc.kill()
        self.db.close()
