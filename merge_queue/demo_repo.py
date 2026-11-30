"""Helpers to build throwaway Git repositories for the demo and the tests."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path


def _git(repo: str, *args: str, env: dict | None = None) -> str:
    full_env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "HOME": os.environ.get("HOME", "/tmp"),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "Demo Author",
        "GIT_AUTHOR_EMAIL": "demo@example.com",
        "GIT_COMMITTER_NAME": "Demo Author",
        "GIT_COMMITTER_EMAIL": "demo@example.com",
        "LC_ALL": "C",
    }
    if env:
        full_env.update(env)
    proc = subprocess.run(["git", "-C", repo, *args], env=full_env, text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if proc.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)}: {proc.stderr.strip()}")
    return proc.stdout.strip()


class DemoRepo:
    """A small real repository with a preset controlled test command."""

    def __init__(self, root: str | None = None):
        self.root = root or tempfile.mkdtemp(prefix="mq-demo-")
        self.path = os.path.join(self.root, "repo")
        os.makedirs(self.path, exist_ok=True)
        self.state_dir = os.path.join(self.root, "state")
        os.makedirs(self.state_dir, exist_ok=True)
        _git(self.path, "init", "-q", "-b", "main")
        # The repository owns the controlled test command.  It validates the
        # checked-out tree with an independent Python script (never the code
        # under test directly).
        self._write(
            ".merge-queue.json",
            json.dumps({"test_cmd": "python3 verify.py", "timeout": 30}, indent=2),
        )
        self._write(
            "verify.py",
            "import os, pathlib, sys, time\n"
            "\n"
            "time.sleep(float(os.environ.get('MQ_TEST_DELAY', '0')))\n"
            "failures = []\n"
            "\n"
            "def check(cond, msg):\n"
            "    if not cond:\n"
            "        failures.append(msg)\n"
            "\n"
            "def read(name):\n"
            "    p = pathlib.Path(name)\n"
            "    return p.read_text() if p.exists() else ''\n"
            "\n"
            "# Module A: GREETINGS must contain the union of lines from its\n"
            "# producers; module B defines one of them.\n"
            "greetings = [l.strip() for l in read('greetings.txt').splitlines()\n"
            "             if l.strip()]\n"
            "check(greetings == sorted(greetings), 'greetings.txt must be sorted')\n"
            "check(len(greetings) == len(set(greetings)), 'greetings must be unique')\n"
            "\n"
            "texts = list(pathlib.Path('.').glob('*.txt'))\n"
            "for t in texts:\n"
            "    for line in t.read_text().splitlines():\n"
            "        if line.strip() and not line.strip().startswith('#'):\n"
            "            check(line.strip() in greetings,\n"
            "                  f'{t.name}: unknown line {line.strip()!r}')\n"
            "\n"
            "if failures:\n"
            "    print('\\n'.join(failures))\n"
            "    sys.exit(1)\n"
            "print('ok')\n",
        )
        self._write("main.txt", "alpha\nbeta\n")
        self._write("greetings.txt", "alpha\nbeta\n")
        self.commit("bootstrap queue repo")
        self.base = _git(self.path, "rev-parse", "HEAD")

    # ---------------------------------------------------------------- helpers
    def _write(self, name: str, text: str) -> None:
        path = os.path.join(self.path, name)
        Path(path).write_text(text)

    def write(self, name: str, text: str) -> None:
        self._write(name, text)

    def commit(self, message: str) -> str:
        _git(self.path, "add", "-A")
        _git(self.path, "commit", "-q", "-m", message)
        return _git(self.path, "rev-parse", "HEAD")

    def branch_commit(self, branch: str, files: dict[str, str], message: str) -> str:
        """Create a branch off the current HEAD, write files, commit, return oid.

        The working branch is restored to its previous value.
        """
        previous = _git(self.path, "rev-parse", "--abbrev-ref", "HEAD")
        _git(self.path, "checkout", "-q", "-B", branch)
        # The queue advances refs directly; the worktree may lag behind HEAD.
        _git(self.path, "reset", "-q", "--hard", "HEAD")
        for name, text in files.items():
            self._write(name, text)
        oid = self.commit(message)
        _git(self.path, "checkout", "-q", previous)
        _git(self.path, "reset", "-q", "--hard", "HEAD")
        return oid

    def git(self, *args: str) -> str:
        return _git(self.path, *args)

    def tip(self) -> str:
        return _git(self.path, "rev-parse", "main")

    def file_at(self, rev: str, name: str) -> str:
        proc = subprocess.run(
            ["git", "-C", self.path, "cat-file", "-p", f"{rev}:{name}"],
            text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        if proc.returncode != 0:
            raise RuntimeError(proc.stderr.strip())
        return proc.stdout

    def files_at(self, rev: str) -> list[str]:
        out = _git(self.path, "ls-tree", "-r", "--name-only", rev)
        return [l for l in out.splitlines() if l]

    def admin_push(self, files: dict[str, str], message: str = "admin push") -> str:
        """Simulate an administrator pushing to the target branch out of band."""
        _git(self.path, "reset", "-q", "--hard", "HEAD")
        for name, text in files.items():
            self._write(name, text)
        return self.commit(message)

    def cleanup(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)


def make_changes(repo: DemoRepo, name: str) -> dict[str, str]:
    """Two requests that pass individually but conflict when combined."""
    if name == "greeting-a":
        return {"greetings.txt": "alpha\nbeta\ngamma\n", "a.txt": "gamma\n"}
    if name == "greeting-b":
        return {"greetings.txt": "alpha\nbeta\ndelta\n", "b.txt": "delta\n"}
    raise KeyError(name)
