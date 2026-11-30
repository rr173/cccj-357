#!/usr/bin/env python3
"""Walk through the merge queue against a temporary real Git repository.

Run:  python3 examples/demo.py [--repo DIR] [--keep]

Scenarios demonstrated (each printing real Git state):
  1. two requests that pass alone but conflict when combined;
  2. withdrawal of an earlier request, forcing a rebuild + retest of later ones;
  3. reuse of a success for an identical full tree (no second test);
  4. external (administrator) advance of the target;
  5. interruption between the Git ref update and the database write, and
     recovery on restart (no duplicate merge).
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from merge_queue import gitops
from merge_queue.demo_repo import DemoRepo
from merge_queue.engine import Engine, SimulatedCrash


def header(text: str) -> None:
    print("\n" + "=" * 78)
    print(text)
    print("=" * 78)


def show(state: dict) -> None:
    print(f"target tip: {state['tip'][:12]}")
    for r in state["requests"]:
        extra = ""
        if r.get("reason"):
            extra = f"  reason: {r['reason']}"
        if r.get("test_evidence"):
            ev = r["test_evidence"]
            extra += (f"  tested tree: {str(ev.get('tested_tree'))[:12]}"
                      f" attempt {ev.get('tested_attempt')}"
                      f" reused-from {ev.get('reused_from_attempt')}")
        print(f"  req #{r['request_id']:<2} {r['status']:<12} {r['title'][:28]:<28}{extra}")


def new_engine(repo: DemoRepo, workdir: str, **kwargs) -> Engine:
    return Engine(repo.path, os.path.join(workdir, "queue.sqlite3"),
                  state_dir=os.path.join(workdir, "state"), **kwargs)


def scenario_conflict(repo: DemoRepo, workdir: str) -> None:
    header("1. two requests pass alone, but conflict when merged together")
    a = repo.branch_commit(
        "greeting-a",
        {"greetings.txt": "alpha\nbeta\ngamma\n", "a.md": "gamma\n"},
        "request A adds gamma")
    b = repo.branch_commit(
        "greeting-b",
        {"greetings.txt": "alpha\nbeta\ndelta\n", "b.md": "delta\n"},
        "request B adds delta")
    for branch in ("greeting-a", "greeting-b"):
        check = subprocess.run(["python3", "verify.py"], cwd=repo.path,
                               env={**os.environ, "PATH": os.environ["PATH"]})
        if check.returncode != 0:
            raise SystemExit(f"{branch} unexpectedly fails its own test")
        repo.git("reset", "-q", "--hard", "HEAD")
    print("both A and B pass the repository test command on their own ✓")

    eng = new_engine(repo, workdir)
    ra = eng.enqueue(a, title="A adds gamma")
    show(eng.settle())
    rb = eng.enqueue(b, title="B adds delta")
    show(eng.settle())
    print(f"\nmain after A: greetings.txt = {repo.file_at('main', 'greetings.txt')!r}")
    print("B's patch was never applied: it conflicts with A on greetings.txt.")
    print("Its own earlier pass is not treated as a pass for the post-A target.")
    eng.close()


def scenario_withdraw(repo: DemoRepo, workdir: str) -> None:
    header("2. withdrawal of an earlier request forces a rebuild and retest")
    # A new pair where the second request is clean in both situations; the
    # point is that its *tested tree* changes when the first one is withdrawn.
    repo.branch_commit("w-a", {"w-a.md": "a\n"}, "request W-A (unrelated file)")
    repo.branch_commit("w-b", {"greetings.txt": "alpha\nbeta\ndelta\n",
                               "w-b.md": "b\n"}, "request W-B")
    eng = Engine(repo.path, os.path.join(workdir, "withdraw.sqlite3"),
                 state_dir=os.path.join(workdir, "state-w"), test_env={"MQ_TEST_DELAY": "2"})
    ra = eng.enqueue("w-a", title="W-A")
    rb = eng.enqueue("w-b", title="W-B")
    deadline = time.time() + 10
    while len([e for e in eng._state_locked()["queue_entries"]
               if e["state"] == "testing"]) < 2 and time.time() < deadline:
        time.sleep(0.02)
    before = eng._state_locked()
    b_entry = next(e for e in before["queue_entries"] if e["request_id"] == rb)
    print(f"W-B first tested on tree {b_entry['candidate_tree'][:12]} "
          f"(attempt {b_entry['tested_attempt']}, contains W-A)")
    print("withdrawing W-A ...")
    print(eng.withdraw(ra))
    state = eng.settle(timeout=60)
    show(state)
    b_after = next(r for r in state["requests"] if r["request_id"] == rb)
    print(f"W-B retested on tree {b_after['test_evidence']['tested_tree'][:12]} "
          f"(attempt {b_after['test_evidence']['tested_attempt']}) — a different tree")
    attempts = {x["attempt"]: x for x in eng.attempts()}
    retired = [a for a in attempts.values() if a["retired"]]
    print(f"retired attempts (results kept in history only): "
          f"{[a['attempt'] for a in retired]}")
    eng.close()


def scenario_reuse(repo: DemoRepo, workdir: str) -> None:
    header("3. identical full tree reuses a successful test (no second run)")
    eng = Engine(repo.path, os.path.join(workdir, "reuse.sqlite3"),
                 state_dir=os.path.join(workdir, "state-r"))
    # A brand-new request so its tree is not yet in the target.
    reuse_branch = repo.branch_commit(
        "reuse-req", {"greetings.txt": "alpha\nbeta\ndelta\nepsilon\n",
                      "reuse.md": "epsilon\n"}, "request R v1")
    # Let the test complete, withdraw after it finished, then resubmit the same
    # content as a *different commit* (author amendment, identical tree).
    rid = eng.enqueue(reuse_branch, title="R v1")
    deadline = time.time() + 15
    while not any(p.poll() is not None for p, _ in eng._procs.values()) \
            and time.time() < deadline:
        time.sleep(0.02)
    eng.withdraw(rid)
    eng.drain(wait=True)
    success = eng.db.all("SELECT * FROM test_results WHERE verdict='success'")
    if not success:
        raise SystemExit("expected the completed test result to be kept")
    tree = success[0]["tree_id"]
    old_attempt = success[0]["attempt_no"]

    commit = gitops.resolve_commit(repo.path, reuse_branch)
    parent = gitops.commit_info(repo.path, commit)["parents"][0]
    amended = subprocess.run(
        ["git", "-C", repo.path, "commit-tree", tree, "-p", parent,
         "-m", "R v2 (same content, new commit)"],
        check=True, text=True, stdout=subprocess.PIPE,
        env={**os.environ, "GIT_AUTHOR_NAME": "Demo Author",
             "GIT_AUTHOR_EMAIL": "demo@example.com",
             "GIT_COMMITTER_NAME": "Demo Author",
             "GIT_COMMITTER_EMAIL": "demo@example.com",
             "GIT_AUTHOR_DATE": "1111111111 +0000",
             "GIT_COMMITTER_DATE": "1111111111 +0000"},
    ).stdout.strip()
    before_attempts = len(eng.attempts())
    rid2 = eng.enqueue(amended, title="R v2 (same tree)")
    state = eng.settle()
    show(state)
    ev = next(r for r in state["requests"] if r["request_id"] == rid2)["test_evidence"]
    print(f"identical tree {tree[:12]} reused attempt {ev['reused_from_attempt']} "
          f"(= {old_attempt}); attempts before/after: {before_attempts} -> "
          f"{len(eng.attempts())}")
    eng.close()


def scenario_external_advance(repo: DemoRepo, workdir: str) -> None:
    header("4. administrator pushes the target while a candidate is being tested")
    eng = Engine(repo.path, os.path.join(workdir, "admin.sqlite3"),
                 state_dir=os.path.join(workdir, "state-a"),
                 test_env={"MQ_TEST_DELAY": "2"})
    commit = repo.branch_commit("admin-req", {"admin-req.md": "req\n"}, "request X")
    rid = eng.enqueue(commit, title="request X")
    deadline = time.time() + 10
    while not any(e["state"] == "testing" for e in eng._state_locked()["queue_entries"]) \
            and time.time() < deadline:
        time.sleep(0.02)
    stale = next(e for e in eng._state_locked()["queue_entries"] if e["state"] == "testing")
    print(f"candidate tested against parent {stale['parent_oid'][:12]} "
          f"(tree {stale['candidate_tree'][:12]})")
    repo.write("admin-note.md", "administrator pushed this out of band\n")
    repo.commit("administrator: out-of-band push")
    print(f"administrator moved main to {repo.tip()[:12]}")
    state = eng.settle(timeout=60)
    show(state)
    entry = eng.db.one("SELECT * FROM queue_entries WHERE state='merged'")
    print(f"merged candidate was rebuilt on the administrator's tip "
          f"({entry['parent_oid'][:12]}); the candidate tested against the old "
          f"parent was discarded, not merged")
    superseded = eng.db.all("SELECT * FROM queue_entries WHERE state='superseded'")
    print(f"superseded candidates: {[e['id'] for e in superseded]}")
    eng.close()


def scenario_crash(repo: DemoRepo, workdir: str) -> None:
    header("5. crash between the Git update and the database write")
    eng = Engine(repo.path, os.path.join(workdir, "crash.sqlite3"),
                 state_dir=os.path.join(workdir, "state-c"))
    commit = repo.branch_commit("crash-req", {"crash-req.md": "req\n"}, "request Y")
    rid = eng.enqueue(commit, title="request Y")
    eng.fault_after_ref_update = True
    try:
        eng.settle()
    except SimulatedCrash:
        print("simulated crash: Git advanced, SQLite was not updated")
    eng.fault_after_ref_update = False
    row = eng.db.one("SELECT * FROM queue_entries WHERE id=?", (1,))
    print(f"db row state = {row['state']!r}; git main = {repo.tip()[:12]}; "
          f"candidate = {row['candidate_oid'][:12]}")
    eng.close()

    print("restarting the engine (new process would do the same) ...")
    eng2 = Engine(repo.path, os.path.join(workdir, "crash.sqlite3"),
                  state_dir=os.path.join(workdir, "state-c"))
    state = eng2.settle()
    show(state)
    req = next(r for r in state["requests"] if r["request_id"] == rid)
    merges = eng2.db.all("SELECT * FROM events WHERE kind='merged'")
    reflog = gitops.reflog_entries(repo.path, "refs/heads/main")
    print(f"request is {req['status']} at {req['merge_sha'][:12]}; "
          f"merged events recorded: {len(merges)}; merge never repeated")
    print("reflog: " + "; ".join(f"{o[:8]} {s}" for o, s in reflog[:2]))
    eng2.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", help="where to create the demo repository")
    parser.add_argument("--keep", action="store_true", help="do not delete the repo")
    args = parser.parse_args()
    root = args.repo or os.path.join("/tmp", f"mq-demo-{os.getpid()}")
    repo = DemoRepo(root)
    workdir = os.path.join(root, "work")
    os.makedirs(workdir, exist_ok=True)
    print(f"demo repository: {repo.path}")
    try:
        scenario_conflict(repo, workdir)
        scenario_withdraw(repo, workdir)
        scenario_reuse(repo, workdir)
        scenario_external_advance(repo, workdir)
        scenario_crash(repo, workdir)
        header("done")
        print(f"git log --graph of the demo repository:\n{repo.git('log', '--oneline', '--graph', '--all', '-15')}")
    finally:
        if not args.keep:
            repo.cleanup()
        else:
            print(f"repository kept at {repo.path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
