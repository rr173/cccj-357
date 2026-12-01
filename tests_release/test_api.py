"""HTTP-level tests for the rolling-release API.

The full stack runs here: a real Git repository with a merge-queue merge, the
FastAPI release app, and independent long-lived instance-agent processes.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from merge_queue.demo_repo import DemoRepo
from merge_queue.engine import Engine as QueueEngine

from release.api import create_app
from release.harness import ReleaseHarness


@pytest.fixture()
def stack(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    stable = repo.tip()
    candidate = repo.branch_commit(
        "release-a", {"service.md": "version: candidate\n", "a.md": "gamma\n"},
        "release candidate A")
    qengine = QueueEngine(
        repo.path, str(tmp_path / "demo" / ".mq.sqlite3"),
        state_dir=str(tmp_path / "demo" / "mqstate"))
    rid = qengine.enqueue(candidate, title="release A")
    req = next(r for r in qengine.settle()["requests"] if r["request_id"] == rid)
    assert req["status"] == "merged"
    sha = req["merge_sha"]
    qengine.close()

    harness = ReleaseHarness(tmp_path, repo=repo,
                             instances=["i-1", "i-2", "i-3"],
                             stable_version=stable, default_check_delay=0.2)
    # The app owns the engine; point the harness at it instead of the harness's
    # own, so a single engine backs both the HTTP layer and test assertions.
    harness.engine.close()
    app = create_app(
        str(tmp_path / "release.sqlite3"),
        instances_root=harness.instances_root,
        repo_root=repo.path, branch="main",
        merge_queue_db=str(tmp_path / "demo" / ".mq.sqlite3"),
        state_dir=harness.state_dir)
    with TestClient(app) as client:
        client.harness = harness
        client.sha = sha
        client.baseline = stable
        client.app_engine = app.state.engine
        harness.engine = app.state.engine
        yield client
    harness.supervisor.stop_all()
    repo.cleanup()


def wait_terminal(client, rid: int) -> dict:
    deadline = time.time() + 20
    while time.time() < deadline:
        view = client.get(f"/release/releases/{rid}").json()
        if view["state"] in ("succeeded", "failed", "cancelled"):
            return view
        time.sleep(0.05)
    raise AssertionError("release did not finish")


def test_environment_lifecycle_over_http(stack):
    client = stack
    created = client.post("/release/environments", json={
        "name": "canary", "instances": ["c-1", "c-2"],
        "stable_version": client.baseline})
    assert created.status_code == 201, created.text
    assert created.json()["instances"] == ["c-1", "c-2"]
    # Provision real instance directories/processes so the env is usable.
    for inst in ("c-1", "c-2"):
        client.harness.supervisor.provision("canary", inst, client.baseline)
        client.harness.supervisor.start("canary", inst)
    detail = client.get("/release/environments/canary").json()
    assert detail["stable_version"] == client.baseline
    assert {e["name"] for e in client.get("/release/environments").json()[
        "environments"]} >= {"staging", "canary"}
    missing = client.get("/release/environments/nope")
    assert missing.status_code == 404


def test_full_release_over_http(stack):
    client = stack
    # The harness already provisioned the "staging" environment.
    dup = client.post("/release/environments", json={
        "name": "staging", "instances": ["i-1"], "stable_version": client.baseline})
    assert dup.status_code == 409
    assert dup.json()["detail"]["code"] == "environment_exists"

    body = {"environment": "staging", "commit": client.sha,
            "batches": [["i-1"], ["i-2", "i-3"]], "request_key": "http-1"}
    r1 = client.post("/release/releases", json=body)
    assert r1.status_code == 201, r1.text
    rid = r1.json()["release_id"]
    # Idempotent retry: same key + same content returns the same release.
    r_again = client.post("/release/releases", json=body)
    assert r_again.status_code == 201
    assert r_again.json()["release_id"] == rid

    view = wait_terminal(client, rid)
    assert view["state"] == "succeeded"
    assert view["awaiting_switch"] == []
    assert view["awaiting_health_check"] == []
    assert view["awaiting_restore"] == []

    # The candidate is now the environment's stable version.
    env = client.get("/release/environments/staging").json()
    assert env["stable_version"] == client.sha
    assert env["active_release_id"] is None

    versions = client.get("/release/environments/staging/instances").json()
    assert {i["instance"]: i["confirmed_version"]
            for i in versions["instances"]} == {
        "i-1": client.sha, "i-2": client.sha, "i-3": client.sha}
    assert all(i["reachable"] for i in versions["instances"])


def test_request_key_conflict_and_concurrency_rejection(stack):
    client = stack
    base = {"environment": "staging", "commit": client.sha,
            "batches": [["i-1"], ["i-2", "i-3"]]}
    r1 = client.post("/release/releases",
                     json={**base, "request_key": "k-1"})
    assert r1.status_code == 201
    # Same key, different batches -> conflict.
    bad = client.post("/release/releases", json={
        **base, "batches": [["i-1", "i-2", "i-3"]], "request_key": "k-1"})
    assert bad.status_code == 409
    assert bad.json()["detail"]["code"] == "request_key_conflict"
    # Different key while a release is active -> rejected.
    busy = client.post("/release/releases", json={**base, "request_key": "k-2"})
    assert busy.status_code == 409
    assert busy.json()["detail"]["code"] == "release_in_progress"
    wait_terminal(client, r1.json()["release_id"])


def test_candidate_validation_over_http(stack):
    client = stack
    # Unknown environment.
    r = client.post("/release/releases", json={
        "environment": "ghost", "commit": client.sha,
        "batches": [["i-1"]], "request_key": "x1"})
    assert r.status_code == 404
    # A commit that never went through the merge queue.
    stray = client.harness.repo.branch_commit(
        "stray", {"stray.md": "x\n"}, "never queued")
    r = client.post("/release/releases", json={
        "environment": "staging", "commit": stray,
        "batches": [["i-1"], ["i-2"], ["i-3"]], "request_key": "x2"})
    assert r.status_code == 400
    assert r.json()["detail"]["code"] == "not_queue_merged"
    # Overlapping batches are rejected.
    r = client.post("/release/releases", json={
        "environment": "staging", "commit": client.sha,
        "batches": [["i-1", "i-2"], ["i-2", "i-3"]], "request_key": "x3"})
    assert r.status_code == 400
    assert r.json()["detail"]["code"] == "overlapping_batches"


def test_unhealthy_release_rolls_back_over_http(stack):
    client = stack
    harness = client.harness
    # i-2 will fail its health check on the candidate.
    harness.set_health("i-2", unhealthy_versions=[client.sha], restore_delay=0.5)
    r = client.post("/release/releases", json={
        "environment": "staging", "commit": client.sha,
        "batches": [["i-1", "i-2"], ["i-3"]], "request_key": "http-fail"})
    rid = r.json()["release_id"]
    view = wait_terminal(client, rid)
    assert view["state"] == "failed"
    assert view["awaiting_restore"] == []
    # No later batch opened: i-3 never left the baseline.
    assert harness.observed_version("i-3") == client.baseline
    assert harness.observed_version("i-1") == client.baseline
    assert harness.observed_version("i-2") == client.baseline
    # Stable version is unchanged.
    env = client.get("/release/environments/staging").json()
    assert env["stable_version"] == client.baseline
    # The audit list still exposes the finished release.
    listed = client.get("/release/releases",
                        params={"environment": "staging"}).json()["releases"]
    assert any(x["release_id"] == rid and x["state"] == "failed" for x in listed)
