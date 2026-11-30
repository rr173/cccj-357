"""Controlled tester — an independent process from the API server.

It runs exactly the repository-preset test command (never an arbitrary command
supplied by a caller) inside a throwaway checkout of the attempt's exact
commit tree, and reports the attempt number, tested commit and full tree id
with the verdict.  One JSON attempt on stdin, one JSON result on stdout.

Exit status 2 means the request itself was unusable; a failing test is a
normal result with verdict "failure", not a tester error.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from merge_queue import gitops  # noqa: E402


def isolated_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {
        "PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        "LC_ALL": "C",
        "LANG": "C",
        "HOME": tempfile.mkdtemp(prefix="mq-tester-home-"),
        "TMPDIR": tempfile.mkdtemp(prefix="mq-tester-tmp-"),
        "GIT_TERMINAL_PROMPT": "0",
        "PYTHONHASHSEED": "0",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONNOUSERSITE": "1",
    }
    if extra:
        env.update(extra)
    return env


def run_attempt(req: dict, test_cmd: str, timeout: float,
                env_extra: dict[str, str] | None = None) -> dict:
    repo = req["repo_root"]
    oid = req["candidate_oid"]
    tree = req["candidate_tree"]
    started = time.time()
    workroot = tempfile.mkdtemp(prefix="mq-worktree-")
    workdir = os.path.join(workroot, "tree")
    try:
        # Re-derive the identity from the object database; the tester refuses
        # to test a commit whose tree is not the one it was asked about.
        actual = gitops.tree_of(repo, oid)
        if actual != tree:
            return {
                "attempt_no": req["attempt_no"], "candidate_oid": oid,
                "tree_id": actual, "verdict": "failure", "exit_code": None,
                "output": f"identity mismatch: asked for tree {tree}, commit {oid}"
                          f" is {actual}",
                "duration_ms": int((time.time() - started) * 1000),
            }
        gitops.checkout_tree(repo, oid, workdir)
        env = isolated_env(env_extra)
        env.update({"MQ_REPO": repo, "MQ_TREE": tree, "MQ_COMMIT": oid,
                    "MQ_ATTEMPT": str(req["attempt_no"])})
        try:
            result = subprocess.run(
                ["sh", "-c", test_cmd], cwd=workdir, env=env, text=True,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout,
            )
        except subprocess.TimeoutExpired as exc:
            output = exc.stdout if isinstance(exc.stdout, str) else ""
            return {
                "attempt_no": req["attempt_no"], "candidate_oid": oid,
                "tree_id": tree, "verdict": "failure", "exit_code": None,
                "output": f"timed out after {timeout}s\n{output}"[-20000:],
                "duration_ms": int((time.time() - started) * 1000),
                "timed_out": True,
            }
        return {
            "attempt_no": req["attempt_no"], "candidate_oid": oid,
            "tree_id": tree,
            "verdict": "success" if result.returncode == 0 else "failure",
            "exit_code": result.returncode,
            "output": (result.stdout or "")[-20000:],
            "command": test_cmd,
            "duration_ms": int((time.time() - started) * 1000),
        }
    except Exception as exc:  # noqa: BLE001 - report, never crash silently
        return {
            "attempt_no": req["attempt_no"], "candidate_oid": oid,
            "tree_id": tree, "verdict": "failure", "exit_code": None,
            "output": f"tester error: {exc!r}",
            "duration_ms": int((time.time() - started) * 1000),
        }
    finally:
        shutil.rmtree(workroot, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Merge-queue controlled tester")
    parser.add_argument("--repo", required=True)
    parser.add_argument("--test-cmd", required=True,
                        help="the repository-preset controlled test command")
    parser.add_argument("--timeout", type=float, default=60.0)
    parser.add_argument("--env", action="append", default=[],
                        help="KEY=VALUE added to the test environment (repeatable)")
    args = parser.parse_args(argv)

    line = sys.stdin.readline()
    try:
        req = json.loads(line)
    except json.JSONDecodeError as exc:
        print(json.dumps({"error": f"bad attempt json: {exc}"}), file=sys.stderr)
        return 2
    repo = os.path.abspath(args.repo)
    if os.path.abspath(req.get("repo_root") or repo) != repo:
        print(json.dumps({"error": "attempt names a different repository"}),
              file=sys.stderr)
        return 2
    if req.get("test_cmd") and req["test_cmd"] != args.test_cmd:
        print(json.dumps({"error": "attempt test command does not match configured"}),
              file=sys.stderr)
        return 2
    req["repo_root"] = repo

    extra = {}
    for item in args.env:
        if "=" in item:
            k, v = item.split("=", 1)
            extra[k] = v
    result = run_attempt(req, args.test_cmd, args.timeout, extra)
    result.setdefault("command", args.test_cmd)
    sys.stdout.write(json.dumps(result, sort_keys=True) + "\n")
    sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
