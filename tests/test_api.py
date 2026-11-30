"""HTTP-level tests for the FastAPI layer (real Git repo, real tester)."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from merge_queue.api import create_app
from merge_queue.demo_repo import DemoRepo


@pytest.fixture()
def client(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    app = create_app(
        repo.path,
        str(tmp_path / "queue.sqlite3"),
        state_dir=str(tmp_path / "state"),
    )
    with TestClient(app) as c:
        c.demo = repo
        yield c
    repo.cleanup()


def test_enqueue_and_settle_over_http(client):
    repo = client.demo
    a = repo.branch_commit(
        "greeting-a", {"greetings.txt": "alpha\nbeta\ngamma\n", "a.md": "gamma\n"},
        "request A")
    b = repo.branch_commit(
        "greeting-b", {"greetings.txt": "alpha\nbeta\ndelta\n", "b.md": "delta\n"},
        "request B")
    r1 = client.post("/requests", json={"commit": a, "title": "A"}).json()
    state = client.get("/queue", params={"settle": 1}).json()
    req_a = next(r for r in state["requests"] if r["request_id"] == r1["request_id"])
    assert req_a["status"] == "merged"
    assert req_a["merge_sha"] == repo.tip()
    assert req_a["test_evidence"]["result"]["verdict"] == "success"

    r2 = client.post("/requests", json={"commit": b, "title": "B"}).json()
    state = client.get("/queue", params={"settle": 1}).json()
    req_b = next(r for r in state["requests"] if r["request_id"] == r2["request_id"])
    assert req_b["status"] == "conflict"

    # Withdrawing a merged request reports merged, not withdrawn.
    res = client.post(f"/requests/{r1['request_id']}/withdraw").json()
    assert res["status"] == "merged"
    assert res["merge_sha"] == req_a["merge_sha"]

    attempts = client.get("/attempts").json()["attempts"]
    assert attempts and attempts[0]["tree"]


def test_http_rejections(client):
    repo = client.demo
    a = repo.branch_commit("greeting-a",
                           {"greetings.txt": "alpha\nbeta\ngamma\n", "a.md": "gamma\n"},
                           "A")
    r = client.post("/requests", json={"commit": a}).json()
    dup = client.post("/requests", json={"commit": a})
    assert dup.status_code == 409
    assert dup.json()["detail"]["code"] == "already_enqueued"
    missing = client.post("/requests", json={"commit": "0" * 40})
    assert missing.status_code == 400
    unknown_req = client.get("/requests/9999")
    assert unknown_req.status_code == 404
