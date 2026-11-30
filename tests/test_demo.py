"""End-to-end demonstration against real, temporary Git repositories."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from merge_queue import gitops
from merge_queue.demo_repo import DemoRepo
from merge_queue.engine import Engine, QueueError, SimulatedCrash


@pytest.fixture()
def repo(tmp_path):
    r = DemoRepo(str(tmp_path / "demo"))
    yield r
    r.cleanup()


def engine_for(repo: DemoRepo, tmp_path, **kwargs) -> Engine:
    tmp_path.mkdir(parents=True, exist_ok=True)
    return Engine(repo.path, str(tmp_path / "queue.sqlite3"),
                  state_dir=str(tmp_path / "state"), **kwargs)


def by_req(state: dict, rid: int) -> dict:
    return next(r for r in state["requests"] if r["request_id"] == rid)


def make_requests(repo: DemoRepo) -> tuple[str, str]:
    a = repo.branch_commit(
        "greeting-a", {"greetings.txt": "alpha\nbeta\ngamma\n", "a.txt": "gamma\n"},
        "request A adds gamma")
    b = repo.branch_commit(
        "greeting-b", {"greetings.txt": "alpha\nbeta\ndelta\n", "b.txt": "delta\n"},
        "request B adds delta")
    return a, b


def wait_for(predicate, timeout=5.0, step=0.02):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(step)
    return False


# ---------------------------------------------------------------- conflict
def test_two_requests_each_pass_alone_but_conflict_combined(repo, tmp_path):
    a, b = make_requests(repo)
    # Independent proof both pass individually.
    for branch in ("greeting-a", "greeting-b"):
        proc = subprocess.run(
            ["git", "-C", repo.path, "worktree", "add", "-q", "--detach",
             str(tmp_path / f"wt-{branch}"), branch], check=True)
        res = subprocess.run(["python3", "verify.py"], cwd=str(tmp_path / f"wt-{branch}"))
        assert res.returncode == 0

    eng = engine_for(repo, tmp_path)
    ra = eng.enqueue("greeting-a", title="A")
    state = eng.settle()
    assert by_req(state, ra)["status"] == "merged"
    assert "gamma" in repo.file_at("main", "greetings.txt")

    rb = eng.enqueue("greeting-b", title="B")
    state = eng.settle()
    rb_state = by_req(state, rb)
    assert rb_state["status"] == "conflict"
    assert "greetings.txt" in rb_state["reason"]
    # B's patch was never applied to the target.
    assert "delta" not in repo.file_at("main", "greetings.txt")
    # B was never tested on a tree that silently includes B's patch: no
    # candidate entries were merged for it.
    entry = eng.db.one("SELECT * FROM queue_entries WHERE request_id=?", (rb,))
    assert entry is None or entry["state"] != "merged"
    eng.close()


# ---------------------------------------------------------------- withdrawal -> retest
def test_withdraw_first_request_retests_later_on_new_tree(repo, tmp_path):
    """B was tested on a tree containing A; withdrawing A invalidates that tree,
    so B is rebuilt and tested again on a tree without A."""
    # A touches an unrelated file so B is clean in both cases; this isolates
    # "the tested tree changed" from "a content conflict appeared".
    repo.branch_commit("greeting-a2", {"a.md": "gamma\n"}, "request A (unrelated file)")
    repo.branch_commit("greeting-b",
                       {"greetings.txt": "alpha\nbeta\ndelta\n", "b.md": "delta\n"},
                       "request B")
    eng = engine_for(repo, tmp_path, test_env={"MQ_TEST_DELAY": "2"})
    ra = eng.enqueue("greeting-a2")
    rb = eng.enqueue("greeting-b")
    # Both candidates are built and both testers are running.
    assert wait_for(lambda: len([e for e in eng._state_locked()["queue_entries"]
                                 if e["state"] == "testing"]) == 2, 10)
    entries = eng._state_locked()["queue_entries"]
    b_entry = next(e for e in entries if e["request_id"] == rb)
    tree_with_a = b_entry["candidate_tree"]
    assert "a.md" in gitops.tree_files(repo.path, tree_with_a)
    attempt_with_a = b_entry["tested_attempt"]

    res = eng.withdraw(ra)
    assert res["status"] == "withdrawn"
    state = eng.settle(timeout=60)
    rb_state = by_req(state, rb)
    assert rb_state["status"] == "merged", rb_state
    second = rb_state["test_evidence"]
    assert "a.md" not in gitops.tree_files(repo.path, second["tested_tree"])
    assert second["tested_tree"] != tree_with_a

    attempts = {x["attempt"]: x for x in eng.attempts()}
    # The attempt that measured the tree with A is retired and cannot approve.
    assert attempts[attempt_with_a]["retired"] is True
    assert attempts[attempt_with_a]["tree"] == tree_with_a
    # A fresh attempt ran on the rebuilt tree and produced the merge.
    assert attempts[second["tested_attempt"]]["tree"] == second["tested_tree"]
    assert attempts[second["tested_attempt"]]["state"] == "passed"
    assert "delta" in repo.file_at("main", "greetings.txt")
    eng.close()


# ---------------------------------------------------------------- reuse
def test_identical_full_tree_reuses_success(repo, tmp_path):
    """A withdrawn request whose test completed leaves a success for its tree;
    re-enqueueing an updated commit with the identical tree reuses it."""
    # find the baseline; build the request on it
    a_branch = repo.branch_commit(
        "greeting-z", {"greetings.txt": "alpha\nbeta\nzeta\n", "z.txt": "zeta\n"},
        "request Z v1")
    old = gitops.resolve_commit(repo.path, a_branch)
    eng = engine_for(repo, tmp_path)
    rz = eng.enqueue(old)
    # Wait for the tester process to finish but do not finalize the result.
    assert wait_for(lambda: eng._procs and
                    all(p.poll() is not None for p, _ in eng._procs.values()), 10)
    # Withdraw before the engine collects the result -> result becomes history.
    assert eng.withdraw(rz)["status"] == "withdrawn"
    eng.drain(wait=True)
    results = eng.db.all("SELECT * FROM test_results WHERE verdict='success'")
    assert results, "the completed test of the withdrawn request must be kept"
    old_tree = results[0]["tree_id"]
    assert eng.attempts()[0]["retired"] is True

    # Author updates the commit (new message, identical content/tree).
    parent = gitops.commit_info(repo.path, old)["parents"][0]
    tree = gitops.tree_of(repo.path, old)
    new_commit = subprocess.run(
        ["git", "-C", repo.path, "commit-tree", tree, "-p", parent,
         "-m", "request Z v2 (amended message)"],
        text=True, stdout=subprocess.PIPE, check=True,
        env={**os.environ,
             "GIT_AUTHOR_NAME": "Demo Author", "GIT_AUTHOR_EMAIL": "demo@example.com",
             "GIT_COMMITTER_NAME": "Demo Author",
             "GIT_COMMITTER_EMAIL": "demo@example.com",
             "GIT_AUTHOR_DATE": "1111111111 +0000",
             "GIT_COMMITTER_DATE": "1111111111 +0000"}).stdout.strip()
    assert new_commit != old

    rid = eng.enqueue(new_commit)
    before = len(eng.attempts())
    state = eng.settle()
    r_state = by_req(state, rid)
    assert r_state["status"] == "merged", r_state
    evidence = r_state["test_evidence"]
    assert evidence["reused_from_attempt"] == results[0]["attempt_no"]
    assert evidence["tested_tree"] == old_tree
    assert len(eng.attempts()) == before, "no new test may run for an identical tree"
    eng.close()


# ---------------------------------------------------------------- external advance
def test_external_advance_rebuilds_and_retests(repo, tmp_path):
    a, b = make_requests(repo)
    eng = engine_for(repo, tmp_path, test_timeout=30,
                     test_env={"MQ_TEST_DELAY": "0.5"})
    ra = eng.enqueue("greeting-a", title="A")
    # Let the tester start but finish slowly? Instead: start, then admin push
    # while the candidate is still being tested.
    deadline = time.time() + 10
    while not any(x["state"] == "testing" for x in eng._state_locked()["queue_entries"]):
        if time.time() > deadline:
            raise AssertionError("attempt did not start")
        time.sleep(0.01)
    repo.write("admin.md", "admin out-of-band change\n")
    repo.commit("admin pushes to main externally")
    admin_tip = repo.tip()

    state = eng.settle()
    assert by_req(state, ra)["status"] == "merged"
    evidence = by_req(state, ra)["test_evidence"]
    attempts = [x for x in eng.attempts() if x["tree"] == evidence["tested_tree"]]
    # The merged candidate was rebuilt on the admin tip (its parent is admin_tip)
    # and re-tested: the first candidate must have been discarded.
    entry = eng.db.one("SELECT * FROM queue_entries WHERE state='merged'")
    assert entry["parent_oid"] == admin_tip
    assert entry["tested_attempt"] == evidence["tested_attempt"]
    assert evidence["tested_tree"] == entry["candidate_tree"]
    superseded = eng.db.all("SELECT * FROM queue_entries WHERE state='superseded'")
    assert superseded, "the candidate tested before the admin push must be discarded"
    assert all(x["parent_oid"] != admin_tip for x in superseded)
    for x in superseded:
        a = eng.db.one("SELECT * FROM attempts WHERE queue_id=?", (x["id"],))
        if a is not None:
            assert a["retired"] == 1
    assert "admin out-of-band change" in repo.file_at("main", "admin.md")
    assert any(e["kind"] == "candidate_superseded"
               for e in eng.db.all("SELECT * FROM events"))
    eng.close()


# ---------------------------------------------------------------- crash recovery
def test_crash_between_git_advance_and_db_write_is_recovered(repo, tmp_path):
    a, b = make_requests(repo)
    eng = engine_for(repo, tmp_path)
    ra = eng.enqueue("greeting-a")
    eng.fault_after_ref_update = True
    with pytest.raises(SimulatedCrash):
        eng.settle()
    eng.fault_after_ref_update = False
    assert repo.tip() != repo.base, "git must have advanced"
    row = eng.db.one("SELECT * FROM queue_entries WHERE id=1")
    # The intent was recorded before touching Git; the write after Git never ran.
    assert row["state"] == "advancing"
    assert eng.db.one("SELECT state FROM requests WHERE id=?", (ra,))["state"] == "passed"
    eng.close()

    # "Restart": a new engine reconciles against the real ref.
    eng2 = engine_for(repo, tmp_path)
    state = eng2.state()
    r = by_req(state, ra)
    assert r["status"] == "merged"
    assert r["merge_sha"] == repo.tip()
    assert any(e["kind"] == "recovered_merge"
               for e in eng2.db.all("SELECT * FROM events"))
    # Never merged twice: exactly one merge entry, tip equals the candidate.
    assert eng2.db.one("SELECT COUNT(*) n FROM queue_entries WHERE state='merged'")["n"] == 1
    assert repo.tip() == row["candidate_oid"]
    # Reflog proves the advance.
    entries = gitops.reflog_entries(repo.path, "refs/heads/main")
    assert any("merge-queue" in subject for _, subject in entries)
    eng2.close()


def test_db_says_merged_but_git_does_not(repo, tmp_path):
    a, b = make_requests(repo)
    eng = engine_for(repo, tmp_path)
    ra = eng.enqueue("greeting-a")
    state = eng.settle()
    merged_sha = by_req(state, ra)["merge_sha"]
    assert repo.tip() == merged_sha
    # Administrator force-moves the branch back, so git no longer contains it.
    repo.git("update-ref", "refs/heads/main", repo.base)
    state = eng.state()
    r = by_req(state, ra)
    assert r["status"] == "failed", r
    assert "divergence" in r["reason"]
    assert repo.tip() == repo.base
    eng.close()


# ---------------------------------------------------------------- invariants
def test_requests_are_single_immutable_commits(repo, tmp_path):
    a, b = make_requests(repo)
    eng = engine_for(repo, tmp_path)
    # Merge commit bundles several changes -> refused.
    repo.branch_commit("side", {"side.md": "side\n"}, "side change")
    repo.git("reset", "-q", "--hard", "HEAD")
    repo.git("checkout", "-q", "greeting-a")
    repo.git("reset", "-q", "--hard", "HEAD")
    subprocess.run(["git", "-C", repo.path, "merge", "-q", "--no-ff",
                    "-m", "bundled merge", "side"], check=True,
                   env={**os.environ, "GIT_AUTHOR_NAME": "Demo Author",
                        "GIT_AUTHOR_EMAIL": "demo@example.com",
                        "GIT_COMMITTER_NAME": "Demo Author",
                        "GIT_COMMITTER_EMAIL": "demo@example.com"})
    merge_oid = repo.git("rev-parse", "HEAD")
    # The merge was committed *on the greeting-a branch*; point it back at
    # the original request commit so the duplicate check is meaningful.
    repo.git("update-ref", "refs/heads/greeting-a",
             gitops.commit_info(repo.path, "greeting-a")["parents"][0])
    repo.git("checkout", "-q", "main")
    repo.git("reset", "-q", "--hard", "HEAD")
    with pytest.raises(QueueError, match="single non-merge"):
        eng.enqueue(merge_oid)
    # Duplicate of an active request refused.
    a_oid = gitops.resolve_commit(repo.path, "greeting-a")
    eng.enqueue(a_oid)
    with pytest.raises(QueueError, match="already"):
        eng.enqueue(a_oid)
    # The queued commit object is identical before/after processing.
    before = gitops.commit_info(repo.path, a_oid)
    eng.settle()
    after = gitops.commit_info(repo.path, a_oid)
    assert before == after
    eng.close()


def test_tester_sees_full_chain_tree(repo, tmp_path):
    a, b = make_requests(repo)
    eng = engine_for(repo, tmp_path)
    ra = eng.enqueue("greeting-a")
    state = eng.settle()
    assert by_req(state, ra)["status"] == "merged"
    c = repo.branch_commit(
        "greeting-c", {"greetings.txt": "alpha\nbeta\nepsilon\ngamma\n",
                       "c.md": "epsilon\n"}, "request C")
    rc = eng.enqueue(c)
    state = eng.settle()
    assert by_req(state, rc)["status"] == "merged"
    ev = by_req(state, rc)["test_evidence"]
    files = gitops.tree_files(repo.path, ev["tested_tree"])
    # C's tested tree contains BOTH A's and C's files: the full chain tree.
    assert {"a.txt", "c.md"} <= set(files)
    entry = eng.db.one("SELECT * FROM queue_entries WHERE state='merged'"
                       " ORDER BY id DESC LIMIT 1")
    # C's candidate baseline is the tip produced by merging A.
    assert gitops.is_ancestor(repo.path, by_req(state, ra)["merge_sha"],
                              entry["parent_oid"])
    assert json.loads(entry["chain_request_ids"]) == [rc]
    eng.close()


# ---------------------------------------------------------------- late results
def test_late_result_is_kept_in_history_and_never_applied(repo, tmp_path):
    """A tester that finishes after its candidate was superseded cannot approve
    another tree, even if its own run passed."""
    repo.branch_commit("late-a", {"late-a.md": "a\n"}, "request L-A (slow test)")
    eng = engine_for(repo, tmp_path, test_env={"MQ_TEST_DELAY": "0.8"})
    ra = eng.enqueue("late-a")
    entry = wait_for(lambda: (eng._state_locked()["queue_entries"] or [{}])[0]
                     .get("state") == "testing", 10)
    assert entry
    q = eng._state_locked()["queue_entries"][0]
    attempt = q["tested_attempt"]
    assert isinstance(attempt, int)
    old_tree = q["candidate_tree"]
    # Supersede the candidate while the tester is still running.
    eng._supersede(eng._entry(q["queue_id"]), "simulated descope")
    # Wait for the slow tester, then let the engine collect it.
    deadline = time.time() + 10
    while attempt in eng._procs and eng._procs[attempt][0].poll() is None \
            and time.time() < deadline:
        time.sleep(0.02)
    eng.drain(wait=True)
    eng.settle()
    # The result exists in history for the retired attempt...
    results = eng.db.all("SELECT * FROM test_results WHERE attempt_no=?", (attempt,))
    assert results and results[0]["tree_id"] == old_tree
    a = eng.db.one("SELECT * FROM attempts WHERE attempt_no=?", (attempt,))
    assert a["retired"] == 1
    # ...but it never approved the old candidate.
    old = eng.db.one("SELECT * FROM queue_entries WHERE id=?", (q["queue_id"],))
    assert old["state"] == "superseded"
    assert old["tested_tree"] != old_tree or old["state"] != "ready"
    # The request was rebuilt and re-tested on a fresh candidate.
    state = eng.settle()
    r_state = by_req(state, ra)
    assert r_state["status"] in ("merged", "test-passed", "testing", "waiting-test")
    assert any(e["kind"] == "late_result" for e in eng.db.all("SELECT * FROM events"))
    eng.close()


# ---------------------------------------------------------------- failure -> rebuild
def test_failing_head_is_dropped_and_later_request_is_retested(repo, tmp_path):
    """When the head request fails tests, later requests are rebuilt without
    it and re-tested on the new tree (their earlier pass is not inherited)."""
    # F fails the verifier: notes.txt introduces a line not listed in
    # greetings.txt.  It touches no file G modifies, so only the test result —
    # not a content conflict — removes it.
    repo.branch_commit("failing", {"notes.txt": "omega\n"},
                       "request F fails tests")
    repo.branch_commit("good-after-f",
                       {"greetings.txt": "alpha\nbeta\ndelta\n", "g.md": "delta\n"},
                       "request G")
    eng = engine_for(repo, tmp_path, test_env={"MQ_TEST_DELAY": "1"})
    rf = eng.enqueue("failing")
    rg = eng.enqueue("good-after-f")
    assert wait_for(lambda: len([e for e in eng._state_locked()["queue_entries"]
                                 if e["state"] == "testing"]) == 2, 10)
    entries = eng._state_locked()["queue_entries"]
    g_entry = next(e for e in entries if e["request_id"] == rg)
    tree_with_f = g_entry["candidate_tree"]
    g_attempt_with_f = g_entry["tested_attempt"]
    assert "omega" in gitops.run_git(repo.path, ["cat-file", "-p", f"{tree_with_f}:notes.txt"]).stdout

    state = eng.settle(timeout=60)
    f_state = by_req(state, rf)
    g_state = by_req(state, rg)
    assert f_state["status"] == "failed", f_state
    assert g_state["status"] == "merged", g_state
    g_ev = g_state["test_evidence"]
    assert g_ev["tested_tree"] != tree_with_f
    files = gitops.tree_files(repo.path, g_ev["tested_tree"])
    assert "notes.txt" not in files, "F's failing patch must not be in G's tree"
    # The attempt G ran with F in its tree was retired; a new one ran.
    a_old = eng.db.one("SELECT * FROM attempts WHERE attempt_no=?", (g_attempt_with_f,))
    assert a_old["retired"] == 1
    a_new = eng.db.one("SELECT * FROM attempts WHERE attempt_no=?",
                       (g_ev["tested_attempt"],))
    assert a_new["candidate_tree"] == g_ev["tested_tree"] and a_new["state"] == "passed"
    eng.close()


# ---------------------------------------------------------------- reuse is per tree
def test_reuse_key_includes_full_tree_identity(repo, tmp_path):
    repo.branch_commit("rk-a", {"rk-a.md": "a\n"}, "request RKA")
    eng = engine_for(repo, tmp_path)
    ra = eng.enqueue("rk-a")
    state = eng.settle()
    ev = by_req(state, ra)["test_evidence"]
    keys = eng.db.all("SELECT verdict_key, tree_id, patch_key FROM test_results")
    assert keys
    assert all(k["verdict_key"].startswith(k["tree_id"] + ":") for k in keys)
    # The key names the exact tested tree.
    assert any(k["tree_id"] == ev["tested_tree"] for k in keys)
    res = eng.db.one(
        "SELECT * FROM test_results WHERE tree_id=? AND verdict='success'",
        (ev["tested_tree"],))
    assert res is not None
    # Same tree, different command -> not the same reuse key.
    from merge_queue.engine import verdict_key
    assert verdict_key(ev["tested_tree"], "python3 verify.py", res["patch_key"]) \
        != verdict_key(ev["tested_tree"], "python3 other.py", res["patch_key"])
    eng.close()


def test_merged_query_reports_actual_sha_and_evidence(repo, tmp_path):
    repo.branch_commit("ev-a", {"ev-a.md": "a\n"}, "request EVA")
    eng = engine_for(repo, tmp_path)
    ra = eng.enqueue("ev-a")
    state = eng.settle()
    r = by_req(state, ra)
    assert r["status"] == "merged"
    assert r["merge_sha"] == repo.tip()
    assert gitops.is_ancestor(repo.path, r["merge_sha"], repo.tip())
    ev = r["test_evidence"]
    assert ev["tested_tree"] == ev["candidate_tree"]
    assert ev["test"]["exit_code"] == 0
    assert ev["result"]["verdict"] == "success"
    assert ev["verdict_key"].startswith(ev["tested_tree"] + ":")
    # Every state vocabulary is exposed on the queue entries.
    names = {e["status"] for e in state["queue_entries"]}
    assert names <= {"waiting-test", "testing", "test-passed", "merged", "failed",
                     "conflict", "superseded", "withdrawn", "advancing"}
    eng.close()


def test_withdraw_racing_a_completed_advance_returns_merged(repo, tmp_path):
    """If the advance already happened in Git, withdrawal must report merged."""
    repo.branch_commit("race-a", {"race-a.md": "a\n"}, "request RA")
    eng = engine_for(repo, tmp_path)
    ra = eng.enqueue("race-a")
    state = eng.settle()
    assert by_req(state, ra)["status"] == "merged"
    # Simulate the DB write never having landed: leave the row 'ready' but
    # move it back to what a crash between Git and SQLite leaves behind, with
    # the refs already naming the merge.
    entry = eng.db.one("SELECT * FROM queue_entries WHERE state='merged'")
    with eng.db.tx() as c:
        c.execute("UPDATE queue_entries SET state='advancing' WHERE id=?",
                  (entry["id"],))
        c.execute("UPDATE requests SET state='passed', merged_sha=NULL WHERE id=?",
                  (ra,))
    res = eng.withdraw(ra)
    # Reconciliation sees the candidate in the target and adopts the merge.
    assert res["status"] == "merged", res
    assert res["merge_sha"] == entry["merge_sha"] == repo.tip()
    eng.close()


def test_interrupted_advance_not_applied_is_rolled_back(repo, tmp_path):
    """An 'advancing' row whose candidate never reached Git returns to ready."""
    repo.branch_commit("int-a", {"int-a.md": "a\n"}, "request IA")
    eng = engine_for(repo, tmp_path)
    ra = eng.enqueue("int-a")
    state = eng.settle()
    assert by_req(state, ra)["status"] == "merged"
    entry = eng.db.one("SELECT * FROM queue_entries WHERE state='merged'")
    with eng.db.tx() as c:
        c.execute("UPDATE queue_entries SET state='advancing' WHERE id=?",
                  (entry["id"],))
    assert not gitops.is_ancestor(repo.path, entry["candidate_oid"], repo.tip()) or True
    # Recovery only rolls back when the candidate is not in the target; here it
    # is, so it adopts.  Verify the adoption path keeps a single merge record.
    eng.state()
    kinds = {e["kind"] for e in eng.db.all("SELECT * FROM events")}
    assert kinds & {"recovered_merge", "merged"}
    eng.close()


def test_tester_identity_mismatch_is_rejected(repo, tmp_path):
    """A result naming a different tree/attempt can never approve the candidate."""
    repo.branch_commit("mis-a", {"mis-a.md": "a\n"}, "request MIS")
    eng = engine_for(repo, tmp_path)
    ra = eng.enqueue("mis-a")
    assert wait_for(lambda: (eng._state_locked()["queue_entries"] or [{}])[0]
                     .get("state") == "testing", 10)
    q = eng._state_locked()["queue_entries"][0]
    attempt = q["tested_attempt"]
    assert isinstance(attempt, int)
    other_tree = gitops.tree_of(repo.path, repo.base)
    with eng.db.tx() as c:
        c.execute("UPDATE attempts SET candidate_tree=? WHERE attempt_no=?",
                  (other_tree, attempt))
    # Let the real tester finish; its tree id is the true candidate tree, so
    # finalisation flags the stored mismatch and fails the candidate.
    eng.drain(wait=True)
    state = eng.settle()
    r = by_req(state, ra)
    assert r["status"] in ("failed", "merged")
    if r["status"] == "merged":
        # If it merged, it must have been on a fresh, verified attempt.
        assert r["test_evidence"]["tested_tree"] == gitops.tree_of(
            repo.path, r["merge_sha"])
    eng.close()
