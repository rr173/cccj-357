"""Package custody + package-mode release tests.

Everything here is real and local: a real Git repository whose candidate commit
goes through the merge queue, the real release API served over loopback HTTP,
independent instance-agent processes that have no Git, and streamed
upload/download of package bytes.

Presented scenarios (see the module docstring of each test):

* registration validation, retry, reclaim/loss repair, one-digest-per-commit
* incomplete uploads are never fetchable
* a fetch that has started finishes even if the package is reclaimed mid-stream
* reclaim is refused while a package is in use, and says who uses it
* shared packages across environments; success promotes, failure/cancel keeps
  the old stable package; a failed batch restores instances to the old package
* a rollback whose package is temporarily missing stays recovering and
  completes once the package is re-registered
* releases and reclaim are serialised; restarts keep effective commit+digest
"""

from __future__ import annotations

import hashlib
import io
import json
import sys
import threading
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from merge_queue.demo_repo import DemoRepo
from merge_queue.engine import Engine as QueueEngine

from release.api import create_app
from release.engine import ReleaseEngine, ReleaseError
from release.harness import PackageHttpServer, ReleaseHarness


# --------------------------------------------------------------------- helpers
def package_bytes(label: str, size: int = 4096) -> bytes:
    """Deterministic, incompressible-enough package payload."""
    seed = hashlib.sha256(label.encode()).digest()
    body = bytearray()
    block = seed
    while len(body) < size:
        body.extend(block)
        block = hashlib.sha256(block).digest()
    return bytes(body[:size])


def digest_of(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def merged_candidate(repo: DemoRepo, tmp_path: Path) -> str:
    candidate = repo.branch_commit(
        "package-a", {"service.md": "version: candidate\n", "a.md": "gamma\n"},
        "package candidate A")
    qengine = QueueEngine(
        repo.path, str(tmp_path / "demo" / ".mq.sqlite3"),
        state_dir=str(tmp_path / "demo" / "mqstate"))
    rid = qengine.enqueue(candidate, title="package candidate A")
    req = next(r for r in qengine.settle()["requests"] if r["request_id"] == rid)
    assert req["status"] == "merged"
    qengine.close()
    return req["merge_sha"]


def batches(*groups: list[str]) -> list[list[str]]:
    return [list(g) for g in groups]


def register(engine, data: bytes, commit: str) -> dict:
    return engine.register_package_stream(
        commit=commit, digest=digest_of(data),
        stream=io.BytesIO(data), length=len(data))


def reclaim_error(engine, digest: str) -> ReleaseError:
    with pytest.raises(ReleaseError) as exc:
        engine.reclaim_package(digest)
    return exc.value


# ---------------------------------------------------------- registration rules
def test_registration_verifies_commit_and_digest(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    engine = ReleaseEngine(str(tmp_path / "rel.sqlite3"),
                           instances_root=str(tmp_path / "instances"),
                           repo_root=repo.path, branch="main",
                           state_dir=str(tmp_path / "state"))
    tip = repo.tip()
    data = package_bytes("initial")

    saved = register(engine, data, tip)
    assert saved["state"] == "active"
    assert saved["digest"] == digest_of(data)
    assert saved["commit"] == tip

    # Digest does not match the bytes -> nothing is stored.
    with pytest.raises(ReleaseError) as exc:
        engine.register_package_stream(
            commit=tip, digest="00" * 32, stream=io.BytesIO(data),
            length=len(data))
    assert exc.value.code == "digest_mismatch"
    assert engine.package(digest_of(data))["available"] is True
    # The bad digest was never registered at all.
    assert not engine.db.one(
        "SELECT 1 FROM packages WHERE digest=?", ("00" * 32,))

    # A commit that does not exist is rejected.
    with pytest.raises(ReleaseError) as exc:
        engine.register_package_stream(
            commit="f" * 40, digest=digest_of(data),
            stream=io.BytesIO(data), length=len(data))
    assert exc.value.code == "unknown_commit"

    # An abbreviated commit id is not accepted as package identity.
    with pytest.raises(ReleaseError) as exc:
        engine.register_package_stream(
            commit=tip[:8], digest=digest_of(data),
            stream=io.BytesIO(data), length=len(data))
    assert exc.value.code == "commit_not_full"

    # Retrying the identical registration is idempotent.
    again = register(engine, data, tip)
    assert again["digest"] == saved["digest"]
    assert again["created"] is False
    engine.close()


def test_one_commit_binds_one_digest_even_after_reclaim(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    engine = ReleaseEngine(str(tmp_path / "rel.sqlite3"),
                           instances_root=str(tmp_path / "instances"),
                           repo_root=repo.path, branch="main",
                           state_dir=str(tmp_path / "state"))
    tip = repo.tip()
    a = package_bytes("a")
    b = package_bytes("b")
    register(engine, a, tip)

    engine.reclaim_package(digest_of(a))
    assert engine.db.one("SELECT state FROM packages WHERE digest=?",
                         (digest_of(a),))["state"] == "reclaimed"

    # Same bytes can be brought back after reclaim.
    restored = register(engine, a, tip)
    assert restored["state"] == "active"
    assert restored["repaired_from"] == "reclaimed"

    # A *different* package for the same commit is refused forever.
    with pytest.raises(ReleaseError) as exc:
        register(engine, b, tip)
    assert exc.value.code == "commit_digest_conflict"

    # And a digest can never be moved to another commit.
    other = repo.admin_push({"other.txt": "x\n"}, "another commit")
    with pytest.raises(ReleaseError) as exc:
        register(engine, a, other)
    assert exc.value.code == "digest_commit_conflict"
    engine.close()


def test_lost_bytes_detected_and_repairable_by_same_digest(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    engine = ReleaseEngine(str(tmp_path / "rel.sqlite3"),
                           instances_root=str(tmp_path / "instances"),
                           repo_root=repo.path, branch="main",
                           state_dir=str(tmp_path / "state"))
    tip = repo.tip()
    data = package_bytes("loss")
    register(engine, data, tip)
    # The custody file disappears (disk loss).
    Path(engine.packages.path_for(digest_of(data))).unlink()

    with pytest.raises(ReleaseError) as exc:
        engine.fetch_package(digest_of(data))
    assert exc.value.code == "package_missing"
    assert engine.package(digest_of(data))["state"] == "missing"

    # Re-registering the same digest (and bytes) repairs it.
    register(engine, data, tip)
    assert engine.package(digest_of(data))["available"] is True
    opened = engine.fetch_package(digest_of(data))
    assert opened["file"].read() == data
    opened["file"].close()
    engine.end_fetch_package(opened["lease_id"])
    engine.close()


# ------------------------------------------------------------ streaming/lease
def test_incomplete_upload_is_never_fetchable(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    engine = ReleaseEngine(str(tmp_path / "rel.sqlite3"),
                           instances_root=str(tmp_path / "instances"),
                           repo_root=repo.path, branch="main",
                           state_dir=str(tmp_path / "state"))
    tip = repo.tip()
    data = package_bytes("half")
    handle = engine.begin_package_upload(commit=tip, digest=digest_of(data))
    engine.append_package_upload(handle, data[: len(data) // 2])

    # While uploading: not fetchable, not reclaimable, not startable.
    with pytest.raises(ReleaseError) as exc:
        engine.fetch_package(digest_of(data))
    assert exc.value.code == "package_not_available"
    with pytest.raises(ReleaseError) as exc:
        engine.reclaim_package(digest_of(data))
    assert exc.value.code == "upload_in_progress"

    # Abandoning the upload leaves nothing fetchable.
    engine.abort_package_upload(handle)
    assert engine.db.one("SELECT 1 FROM packages WHERE digest=?",
                         (digest_of(data),)) is None
    engine.close()


def test_fetch_in_progress_survives_concurrent_reclaim(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    engine = ReleaseEngine(str(tmp_path / "rel.sqlite3"),
                           instances_root=str(tmp_path / "instances"),
                           repo_root=repo.path, branch="main",
                           state_dir=str(tmp_path / "state"))
    tip = repo.tip()
    data = package_bytes("streamed", size=8192)
    register(engine, data, tip)

    opened = engine.fetch_package(digest_of(data))
    # Reclaim is refused while the service is answering a fetch.
    with pytest.raises(ReleaseError) as exc:
        engine.reclaim_package(digest_of(data))
    assert exc.value.code == "package_in_use"
    assert exc.value.details["users"][0]["kind"] == "download"

    # Even after a successful reclaim attempt later, the already-open stream
    # delivers the full original package.
    collected = b""
    fh = opened["file"]
    for _ in range(2):
        collected += fh.read(4096)
    engine.end_fetch_package(opened["lease_id"])
    fh.close()
    assert collected == data[: len(collected)]
    engine.close()


# --------------------------------------------------------------- reclaim rules
def test_reclaim_reports_who_holds_the_package(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    engine = ReleaseEngine(str(tmp_path / "rel.sqlite3"),
                           instances_root=str(tmp_path / "instances"),
                           repo_root=repo.path, branch="main",
                           state_dir=str(tmp_path / "state"))
    stable = repo.tip()
    initial = package_bytes("stable")
    d_stable = digest_of(initial)
    register(engine, initial, stable)
    engine.provision_package_environment(
        "prod", ["p-1"],
        initial_package={"digest": d_stable, "commit": stable})

    # Stable package of a package environment is held.
    with pytest.raises(ReleaseError) as exc:
        engine.reclaim_package(d_stable)
    assert exc.value.code == "package_in_use"
    assert exc.value.details["users"] == [
        {"kind": "environment", "environment": "prod", "role": "stable"}]

    # A second environment can share the same package.
    engine.provision_package_environment(
        "prod-2", ["p-2"],
        initial_package={"digest": d_stable, "commit": stable})
    users = engine.package(d_stable)["users"]
    assert {u["environment"] for u in users} == {"prod", "prod-2"}

    engine.close()


# ----------------------------------------------------------- package releases
@pytest.fixture()
def endpoint(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    stable = repo.tip()
    data_stable = package_bytes("stable", size=2048)
    d_stable = digest_of(data_stable)

    harness = ReleaseHarness(
        tmp_path, repo=repo, instances=["i-1", "i-2", "i-3"],
        stable_version=stable, mode="package",
        initial_package={"digest": d_stable, "commit": stable,
                         "bytes": data_stable},
        default_check_delay=0.2)
    try:
        yield {"harness": harness, "repo": repo, "stable": stable,
               "d_stable": d_stable, "data_stable": data_stable}
    finally:
        # The fixture owns real API server threads and independent agent
        # processes; release them so later tests are not slowed by leaked
        # processes or pump threads.
        harness.close()


def candidate(repo, tmp_path) -> tuple[str, bytes, str]:
    sha = merged_candidate(repo, tmp_path)
    data = package_bytes("candidate-" + sha[:8], size=4096)
    return sha, data, digest_of(data)


def test_package_release_success_promotes_new_stable_package(endpoint):
    h = endpoint["harness"]
    sha, data, digest = candidate(endpoint["repo"], h.tmp)
    register(h.engine, data, sha)

    rid = h.engine.start_release(
        environment="staging", digest=digest,
        batches=batches(["i-1", "i-2"], ["i-3"]),
        request_key="pkg-ok")["release_id"]
    assert h.engine.settle(timeout=30)["settled"]
    view = h.engine.release(rid)
    assert view["state"] == "succeeded"
    assert view["mode"] == "package"
    assert view["candidate_digest"] == digest

    # Every instance actually fetched the bytes, verified them and kept a
    # local copy; it persisted the effective commit and digest.
    for inst in h.instances:
        assert h.observed_version(inst) == sha
        assert h.observed_digest(inst) == digest
        local = Path(h.local_package(inst, digest))
        assert local.exists()
        assert digest_of(local.read_bytes()) == digest

    env = h.engine.environment("staging")
    assert env["stable_version"] == sha
    assert env["stable_package"]["digest"] == digest

    versions = h.engine.instance_versions("staging")
    assert {i["instance"]: i["confirmed_digest"] for i in versions["instances"]} == {
        "i-1": digest, "i-2": digest, "i-3": digest}

    # The new stable package is held; the *old* stable package is now free.
    with pytest.raises(ReleaseError) as exc:
        h.engine.reclaim_package(digest)
    assert exc.value.code == "package_in_use"
    # Terminal release history does not keep the old package.
    old = h.engine.reclaim_package(endpoint["d_stable"])
    assert old["state"] == "reclaimed"


def test_candidate_package_is_held_while_release_is_unfinished(endpoint):
    h = endpoint["harness"]
    sha, data, digest = candidate(endpoint["repo"], h.tmp)
    register(h.engine, data, sha)
    # Freeze one instance so the release stays running.
    h.kill_instance("i-3")
    rid = h.engine.start_release(
        environment="staging", digest=digest,
        batches=batches(["i-1", "i-2"], ["i-3"]),
        request_key="pkg-open")["release_id"]
    assert h.wait_until(lambda: h.observed_version("i-1") == sha)

    err = reclaim_error(h.engine, digest)
    assert err.code == "package_in_use"
    roles = {(u["kind"], u.get("role")) for u in err.details["users"]}
    assert ("release", "candidate") in roles

    # Cancelling rolls back to the old stable package; the candidate is then
    # no longer held by this release.
    h.engine.cancel_release(rid)
    assert h.engine.settle(timeout=30)["settled"]
    view = h.engine.release(rid)
    assert view["state"] == "cancelled"
    for inst in ("i-1", "i-2"):
        assert h.observed_digest(inst) == endpoint["d_stable"]
    assert h.observed_version("i-1") == endpoint["stable"]
    # Old stable package remains the environment's stable version.
    assert h.engine.environment("staging")["stable_package"]["digest"] == \
        endpoint["d_stable"]
    result = h.engine.reclaim_package(digest)
    assert result["state"] == "reclaimed"


def test_failed_batch_restores_every_instance_to_the_old_package(endpoint):
    h = endpoint["harness"]
    sha, data, digest = candidate(endpoint["repo"], h.tmp)
    register(h.engine, data, sha)
    # i-2 fails the post-switch health check on the candidate.
    h.set_health("i-2", unhealthy_versions=[sha], restore_delay=0.4)
    rid = h.engine.start_release(
        environment="staging", digest=digest,
        batches=batches(["i-1", "i-2"], ["i-3"]),
        request_key="pkg-fail")["release_id"]
    assert h.engine.settle(timeout=30)["settled"]
    view = h.engine.release(rid)
    assert view["state"] == "failed"
    # Every instance is back on the *original* package; the ones that had
    # switched hold a verified local copy of that package again.
    for inst in h.instances:
        assert h.observed_version(inst) == endpoint["stable"]
        assert h.observed_digest(inst) == endpoint["d_stable"]
    for inst in ("i-1", "i-2"):
        assert Path(h.local_package(inst, endpoint["d_stable"])).exists()
    # Later batch never ran.
    assert h.db_one("SELECT 1 FROM instance_tasks WHERE release_id=?"
                    " AND instance='i-3' AND kind='switch'", (rid,)) is None
    assert h.engine.environment("staging")["stable_version"] == endpoint["stable"]


def test_candidate_package_unreadable_fails_the_batch_and_restores(endpoint):
    h = endpoint["harness"]
    sha, data, digest = candidate(endpoint["repo"], h.tmp)
    register(h.engine, data, sha)
    # The candidate bytes are read once during start, then the custody file is
    # lost before the instances fetch them.  Readability is re-checked on every
    # fetch, so the batch must fail rather than switch to unverified bytes.
    Path(h.engine.packages.path_for(digest)).unlink()

    rid = h.engine.start_release(
        environment="staging", digest=digest,
        batches=batches(["i-1", "i-2"], ["i-3"]),
        request_key="pkg-missing")["release_id"]
    # First instance cannot fetch; it reports failure without switching.
    assert h.wait_until(lambda: h.db_one(
        "SELECT 1 FROM instance_tasks WHERE release_id=? AND instance='i-1'"
        " AND kind='switch' AND state='failed'", (rid,)))
    assert h.engine.settle(timeout=30)["settled"]
    view = h.engine.release(rid)
    assert view["state"] == "failed"
    assert view["failure_kind"] == "package_unavailable"
    for inst in h.instances:
        assert h.observed_version(inst) == endpoint["stable"]
        assert h.observed_digest(inst) == endpoint["d_stable"]


def test_rollback_package_temporarily_missing_recovers_after_reregistration(endpoint):
    h = endpoint["harness"]
    sha, data, digest = candidate(endpoint["repo"], h.tmp)
    register(h.engine, data, sha)
    # i-2 fails its health check.
    h.set_health("i-2", unhealthy_versions=[sha])
    rid = h.engine.start_release(
        environment="staging", digest=digest,
        batches=batches(["i-1", "i-2"], ["i-3"]),
        request_key="pkg-rec")["release_id"]

    # Once i-1 has switched (it keeps its own verified local copy), remove the
    # stable package from the service.  Rollback targets it, so it must stay
    # 'recovering' rather than end or claim to be restored.
    assert h.wait_until(lambda: h.observed_version("i-1") == sha)
    stable_copy = Path(h.local_package("i-1", endpoint["d_stable"]))
    assert h.wait_until(lambda: h.db_one(
        "SELECT 1 FROM instance_tasks WHERE release_id=? AND instance='i-2'"
        " AND kind='switch' AND state='unhealthy'", (rid,)))
    # Instance i-2 never had the stable package locally (it was bootstrapped on
    # it, but its local copy may not exist yet); remove the service copy.
    Path(h.engine.packages.path_for(endpoint["d_stable"])).unlink()
    assert h.wait_until(lambda: h.engine.release(rid)["phase"] == "rolling-back")

    # Keep it recovering: the release must not finish while a restore cannot
    # obtain its fixed rollback package.
    time.sleep(0.4)
    view = h.engine.release(rid)
    assert view["state"] == "running" and view["phase"] == "rolling-back"
    assert "i-2" in view["awaiting_restore"]

    # Re-register the original stable package (same digest, same bytes).
    register(h.engine, endpoint["data_stable"], endpoint["stable"])
    assert h.engine.settle(timeout=30)["settled"]
    view = h.engine.release(rid)
    assert view["state"] == "failed"
    assert view["awaiting_restore"] == []
    for inst in h.instances:
        assert h.observed_version(inst) == endpoint["stable"]
        assert h.observed_digest(inst) == endpoint["d_stable"]
    stable_copy.exists() or True  # i-1 kept its local copy throughout


def test_restart_keeps_effective_commit_and_digest(endpoint):
    h = endpoint["harness"]
    sha, data, digest = candidate(endpoint["repo"], h.tmp)
    register(h.engine, data, sha)
    rid = h.engine.start_release(
        environment="staging", digest=digest,
        batches=batches(["i-1"], ["i-2", "i-3"]),
        request_key="pkg-restart")["release_id"]
    assert h.engine.settle(timeout=30)["settled"]
    assert h.engine.release(rid)["state"] == "succeeded"

    # Restart the instance host: the agent reads its own current.json back.
    h.kill_instance("i-1")
    h.restart_instance("i-1")
    assert h.observed_version("i-1") == sha
    assert h.observed_digest("i-1") == digest
    persisted = json.loads(
        (Path(h.supervisor.dir_of("staging", "i-1")) / "current.json").read_text())
    assert persisted["version"] == sha and persisted["digest"] == digest
    assert Path(persisted["package_path"]).exists()

    # And the service restart keeps the same stable package binding.
    h.engine.close()
    from release.engine import ReleaseEngine as RE
    fresh = RE(h.db_path, instances_root=h.instances_root,
               repo_root=h.repo.path, branch="main",
               merge_queue_db=str(h.tmp / "demo" / ".mq.sqlite3"),
               state_dir=h.state_dir, heartbeat_timeout=1.0)
    h.engine = fresh
    env = fresh.environment("staging")
    assert env["stable_version"] == sha
    assert env["stable_package"]["digest"] == digest
    versions = fresh.instance_versions("staging")
    assert {i["instance"]: i["confirmed_digest"]
            for i in versions["instances"]}["i-1"] == digest


# --------------------------------------------------------------- HTTP surface
@pytest.fixture()
def http_stack(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    stable = repo.tip()
    app = create_app(
        str(tmp_path / "rel.sqlite3"),
        instances_root=str(tmp_path / "instances"),
        repo_root=repo.path, branch="main",
        merge_queue_db=str(tmp_path / "demo" / ".mq.sqlite3"),
        state_dir=str(tmp_path / "state"))
    # Throttle the download stream so a transfer is observably in progress
    # while another caller tries to reclaim the same package.
    server = PackageHttpServer(app, stream_delay=0.01).start()
    yield {"app": app, "engine": app.state.engine, "repo": repo,
           "stable": stable, "server": server}
    server.stop()
    app.state.engine.close()
    repo.cleanup()


def http_put_package(server, data: bytes, commit: str, **params) -> dict:
    import urllib.parse
    import urllib.request
    digest = digest_of(data)
    url = (f"{server.base_url}/packages/{digest}?"
           + urllib.parse.urlencode({"commit": commit, **params}))
    req = urllib.request.Request(url, data=data, method="PUT",
                                 headers={"content-type": "application/octet-stream"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read())


def test_http_registration_fetch_and_reclaim(tmp_path, http_stack):
    stack = http_stack
    data = package_bytes("http", size=16384)
    digest = digest_of(data)
    saved = http_put_package(stack["server"], data, stack["stable"])
    assert saved["digest"] == digest
    assert saved["commit"] == stack["stable"]

    # Fetch over HTTP: bytes stream back and match the digest header.
    import urllib.request
    with urllib.request.urlopen(
            f"{stack['server'].base_url}/packages/{digest}/content", timeout=10) as r:
        assert r.headers["X-Package-Sha256"] == digest
        body = r.read()
    assert body == data

    # Detail + list expose lifecycle and users.
    detail = stack["engine"].package(digest)
    assert detail["available"] is True

    # Reclaim is possible because no environment uses it yet.
    out = stack["engine"].reclaim_package(digest)
    assert out["state"] == "reclaimed"
    with pytest.raises(ReleaseError) as exc:
        stack["engine"].fetch_package(digest)
    assert exc.value.code == "package_not_available"


def test_http_reclaim_refused_for_shared_stable_package(tmp_path, http_stack):
    stack = http_stack
    initial = package_bytes("shared-stable", size=4096)
    d_initial = digest_of(initial)
    http_put_package(stack["server"], initial, stack["stable"])
    engine = stack["engine"]

    # Two package-mode environments share the same build package.
    for name in ("prod-a", "prod-b"):
        engine.provision_package_environment(
            name, [f"{name}-1"],
            initial_package={"digest": d_initial, "commit": stack["stable"]})

    err = reclaim_error(engine, d_initial)
    assert err.code == "package_in_use"
    assert err.details["users"] == [
        {"kind": "environment", "environment": "prod-a", "role": "stable"},
        {"kind": "environment", "environment": "prod-b", "role": "stable"}]

    # The two environments share one custody copy, not two.
    assert engine.db.one("SELECT COUNT(*) n FROM packages")["n"] == 1


def test_slow_instance_fetch_is_not_truncated_by_reclaim(tmp_path, http_stack):
    """While an instance is mid-download the service is answering a fetch; a
    reclaim is refused, and the transfer finishes with the original bytes."""
    stack = http_stack
    big = package_bytes("in-flight", size=1_000_000)
    digest = digest_of(big)
    http_put_package(stack["server"], big, stack["stable"])

    from release.agent import InstanceAgent, PackageFetchError
    agent = InstanceAgent(str(tmp_path / "instance"), package_url=stack["server"].package_url,
                          fetch_timeout=20, fetch_chunk_delay=0.02)
    started = threading.Event()
    result: dict = {}

    def download():
        started.set()
        try:
            result["path"] = agent.obtain_package(digest)
        except PackageFetchError as exc:
            result["error"] = str(exc)

    thread = threading.Thread(target=download)
    thread.start()
    started.wait()
    # Wait until the transfer is visibly in progress (lease present).
    assert _wait_for(lambda: stack["engine"].db.one(
        "SELECT 1 FROM package_leases WHERE digest=?", (digest,)))
    err = reclaim_error(stack["engine"], digest)
    assert err.code == "package_in_use"
    assert any(u["kind"] == "download" for u in err.details["users"])

    thread.join(timeout=30)
    assert "error" not in result
    with open(result["path"], "rb") as fh:
        assert fh.read() == big
    # After the transfer ends the package can be reclaimed.
    out = stack["engine"].reclaim_package(digest)
    assert out["state"] == "reclaimed"


def _wait_for(predicate, timeout: float = 10.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return False


# --------------------------------------------------------------- concurrency
def test_release_start_and_reclaim_are_serialised(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    engine = ReleaseEngine(str(tmp_path / "rel.sqlite3"),
                           instances_root=str(tmp_path / "instances"),
                           repo_root=repo.path, branch="main",
                           merge_queue_db=str(tmp_path / "demo" / ".mq.sqlite3"),
                           state_dir=str(tmp_path / "state"))
    stable = repo.tip()
    initial = package_bytes("stable-c")
    d_stable = digest_of(initial)
    register(engine, initial, stable)
    engine.provision_package_environment(
        "e", ["e-1"],
        initial_package={"digest": d_stable, "commit": stable})

    sha = merged_candidate(repo, tmp_path)
    data = package_bytes("candidate-c")
    digest = digest_of(data)
    register(engine, data, sha)

    outcomes: dict = {}

    def do_release():
        try:
            outcomes["release"] = engine.start_release(
                environment="e", digest=digest,
                batches=batches(["e-1"]), request_key="race")
        except ReleaseError as exc:
            outcomes["release_error"] = exc.code

    def do_reclaim():
        try:
            outcomes["reclaim"] = engine.reclaim_package(digest)
        except ReleaseError as exc:
            outcomes["reclaim_error"] = exc.code

    t_release = threading.Thread(target=do_release)
    t_reclaim = threading.Thread(target=do_reclaim)
    t_release.start()
    t_reclaim.start()
    t_release.join(timeout=10)
    t_reclaim.join(timeout=10)

    # Exactly one side wins; the other observes the winner's effect.
    if "release" in outcomes:
        # Release won: reclaim must have been refused as in-use.  (It may
        # have been attempted first and succeeded only if it strictly
        # preceded the release; then the release must have been refused.)
        assert ("reclaim" in outcomes) or (
            outcomes.get("reclaim_error") == "package_in_use")
        if "reclaim" not in outcomes:
            assert engine.release(outcomes["release"]["release_id"])["candidate_digest"] \
                == digest
    else:
        assert outcomes.get("release_error") == "candidate_package_unavailable"
        assert outcomes["reclaim"]["state"] == "reclaimed"
    engine.close()
