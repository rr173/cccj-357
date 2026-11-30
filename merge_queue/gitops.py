"""Thin wrapper over the Git CLI.

Everything the queue knows about commits and trees comes from real Git
objects and refs.  There is no in-memory stand-in for commits.  All functions
take an explicit repository path and never touch the repository's checked-out
worktree, index or HEAD (except `checkout_tree`, which materialises an exact
tree into a throwaway directory for the tester).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import tempfile
from dataclasses import dataclass, field

ZERO_OID = "0" * 40


class GitError(RuntimeError):
    def __init__(self, argv: list[str], returncode: int, stderr: str):
        self.argv = argv
        self.returncode = returncode
        self.stderr = stderr
        super().__init__(f"{' '.join(argv)} failed ({returncode}): {stderr.strip()}")


def _env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "HOME": os.environ.get("MQ_GIT_HOME", os.environ.get("HOME", "/tmp")),
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_CONFIG_NOSYSTEM": "1",
        "LC_ALL": "C",
        "LANG": "C",
    }
    if extra:
        env.update(extra)
    return env


def run_git(repo: str, args: list[str], *, check: bool = True,
            env: dict[str, str] | None = None,
            input_text: str | None = None) -> subprocess.CompletedProcess:
    argv = ["git", "-C", repo, *args]
    proc = subprocess.run(argv, env=_env(env), input=input_text, text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if check and proc.returncode != 0:
        raise GitError(argv, proc.returncode, proc.stderr)
    return proc


# ---------------------------------------------------------------- queries
def rev_parse(repo: str, rev: str) -> str | None:
    proc = run_git(repo, ["rev-parse", "--verify", "--quiet", f"{rev}^{{commit}}"],
                   check=False)
    if proc.returncode != 0:
        return None
    return proc.stdout.strip()


def resolve_commit(repo: str, rev: str) -> str:
    oid = rev_parse(repo, rev)
    if oid is None:
        raise GitError(["rev-parse", rev], 128, f"cannot resolve {rev!r} to a commit")
    return oid


def ref_oid(repo: str, ref: str) -> str | None:
    proc = run_git(repo, ["show-ref", "--verify", "--hash", ref], check=False)
    if proc.returncode != 0:
        return None
    return proc.stdout.strip()


def is_ancestor(repo: str, ancestor: str, descendant: str) -> bool:
    if not ancestor or not descendant:
        return False
    return run_git(repo, ["merge-base", "--is-ancestor", ancestor, descendant],
                   check=False).returncode == 0


def commit_info(repo: str, rev: str) -> dict:
    proc = run_git(repo, ["show", "-s", "--format=%T%x00%P%x00%an%x00%ae%x00%aI", rev])
    tree, parents, name, email, date = proc.stdout.rstrip("\n").split("\x00")
    return {
        "oid": resolve_commit(repo, rev),
        "tree": tree,
        "parents": parents.split(),
        "author_name": name,
        "author_email": email,
        "author_date": date,
    }


def tree_of(repo: str, rev: str) -> str:
    return run_git(repo, ["rev-parse", f"{rev}^{{tree}}"]).stdout.strip()


def tree_files(repo: str, tree: str) -> list[str]:
    return run_git(repo, ["ls-tree", "-r", "--name-only", "-z", tree]).stdout.split("\0")


# ---------------------------------------------------------------- refs
def update_ref(repo: str, ref: str, new_oid: str, old_oid: str, message: str,
               *, reflog: bool = False) -> bool:
    """Compare-and-swap one ref.  Returns False if `old_oid` no longer matches."""
    args = ["update-ref", ref, new_oid, old_oid]
    if reflog:
        args += ["-m", message]
    return run_git(repo, args, check=False).returncode == 0


def update_refs_transaction(repo: str, updates: list[tuple[str, str, str | None]],
                            message: str) -> bool:
    """Atomically apply several ref updates (or none)."""
    parts = ["start"]
    for refname, new_oid, old_oid in updates:
        parts += ["update " + refname, new_oid, old_oid or ZERO_OID]
    parts.append("commit")
    payload = "\0".join(parts) + "\0"
    proc = run_git(
        repo, ["update-ref", "--stdin", "-z", "-m", message],
        check=False, input_text=payload,
        env={"GIT_COMMITTER_NAME": "Merge Queue",
             "GIT_COMMITTER_EMAIL": "merge-queue@localhost"},
    )
    return proc.returncode == 0


def reflog_entries(repo: str, ref: str) -> list[tuple[str, str]]:
    proc = run_git(repo, ["reflog", "show", "--format=%H%x00%gs", ref], check=False)
    if proc.returncode != 0:
        return []
    out = []
    for line in proc.stdout.splitlines():
        if "\x00" in line:
            oid, subject = line.split("\x00", 1)
            out.append((oid.strip(), subject))
    return out


# ---------------------------------------------------------------- merging
@dataclass
class MergeResult:
    tree: str
    clean: bool
    conflicts: list[str] = field(default_factory=list)


def merge_patch(repo: str, request_parent: str, accumulated_tree: str,
                request_commit: str) -> MergeResult:
    """Replay exactly one request's patch onto an accumulated full tree.

    Three-way merge with base = the request's own parent tree, ours = the
    accumulated tree, theirs = the request's tree.  Implemented with
    `git read-tree -m -i --aggressive` into a scratch index; conflicts leave
    unmerged entries and produce no tree.  The repository index, HEAD and
    worktree are untouched.
    """
    base_tree = tree_of(repo, request_parent)
    theirs_tree = tree_of(repo, request_commit)
    tmp = tempfile.mkdtemp(prefix="mq-merge-")
    env = {"GIT_INDEX_FILE": os.path.join(tmp, "index")}
    try:
        run_git(repo, ["read-tree", "--empty"], env=env)
        proc = run_git(
            repo, ["read-tree", "-m", "-i", "--aggressive",
                   base_tree, accumulated_tree, theirs_tree],
            check=False, env=env,
        )
        if proc.returncode != 0:
            raise GitError(["read-tree", "-m"], proc.returncode, proc.stderr)
        unmerged = run_git(repo, ["ls-files", "--unmerged", "-z"], env=env).stdout
        if unmerged:
            paths = sorted({rec.split("\t", 1)[1] for rec in unmerged.split("\0")
                            if "\t" in rec})
            return MergeResult(tree="", clean=False, conflicts=paths)
        tree = run_git(repo, ["write-tree"], env=env).stdout.strip()
        return MergeResult(tree=tree, clean=True)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------------------------------- commits
_CANDIDATE_IDENT = {
    "GIT_AUTHOR_NAME": "Merge Queue",
    "GIT_AUTHOR_EMAIL": "merge-queue@localhost",
    "GIT_COMMITTER_NAME": "Merge Queue",
    "GIT_COMMITTER_EMAIL": "merge-queue@localhost",
}


def create_candidate_commit(repo: str, tree: str, parents: list[str],
                            message: str, *, ident_extra: dict | None = None) -> str:
    env = dict(_CANDIDATE_IDENT)
    if ident_extra:
        env.update(ident_extra)
    args = ["commit-tree", tree]
    for parent in parents:
        args += ["-p", parent]
    args += ["-m", message]
    return run_git(repo, args, env=env).stdout.strip()


# ---------------------------------------------------------------- worktree
def checkout_tree(repo: str, oid: str, worktree: str) -> None:
    """Materialise the exact tree of `oid` into `worktree` (throwaway)."""
    os.makedirs(worktree, exist_ok=True)
    for entry in os.listdir(worktree):
        path = os.path.join(worktree, entry)
        if os.path.isdir(path) and not os.path.islink(path):
            shutil.rmtree(path)
        else:
            os.unlink(path)
    # Keep the scratch index outside the checked-out tree so a repository file
    # named like our index can never collide with it.
    fd, index_file = tempfile.mkstemp(prefix="mq-index-")
    os.close(fd)
    os.unlink(index_file)  # git creates the index itself; the path must be free
    env = {"GIT_INDEX_FILE": index_file}
    try:
        run_git(repo, ["read-tree", oid], env=env)
        run_git(repo, ["checkout-index", "--all", "--force",
                       "--prefix", worktree.rstrip("/") + "/"], env=env)
    finally:
        if os.path.exists(index_file):
            os.unlink(index_file)
