"""Traffic-protected releases and the unified HTTP traffic entry.

These tests exercise the whole data plane with real independent instance
processes:

* each instance agent runs a threaded business HTTP server with a controllable
  request duration and an atomic admit/drain gate;
* the release service exposes one unified entry
  (``GET /release/traffic/{env}/biz``) that proxies to a currently serving
  instance and answers with the handling instance id and its version;
* a slow request that crosses the stop-traffic boundary completes on the
  version it was admitted on;
* the minimum-serving floor is enforced before every drain, waits when
  capacity is gone (lost instance / in-progress switch) and the query explains
  what it is waiting for;
* cancellation after a candidate has taken traffic drains the candidate first
  (slow candidate request finishes on the candidate), then restores the
  baseline with a health check and only then reopens traffic;
* service/instance restarts resume the wait/switch/rollback and stale
  confirmations can never reopen a restarted gate.

Run:  python3 -m pytest tests_release/test_traffic.py -q
"""

from __future__ import annotations

import json
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from merge_queue.demo_repo import DemoRepo
from merge_queue.engine import Engine as QueueEngine

from release.bizserver import TrafficGate
from release.harness import ReleaseHarness


# --------------------------------------------------------------------- helpers
def merged_candidate(repo: DemoRepo, tmp_path: Path, label: str = "traffic") -> str:
    candidate = repo.branch_commit(
        f"{label}-a",
        {"service.md": f"version: {label} candidate\n"},
        f"{label} candidate")
    qengine = QueueEngine(
        repo.path, str(tmp_path / "demo" / ".mq.sqlite3"),
        state_dir=str(tmp_path / "demo" / "mqstate"))
    rid = qengine.enqueue(candidate, title=label)
    req = next(r for r in qengine.settle()["requests"] if r["request_id"] == rid)
    assert req["status"] == "merged", req
    qengine.close()
    return req["merge_sha"]


def build_stack(tmp_path: Path, min_serving: int) -> SimpleNamespace:
    repo = DemoRepo(str(tmp_path / "demo"))
    stable = repo.tip()
    sha = merged_candidate(repo, tmp_path, label=f"t{min_serving}")
    h = ReleaseHarness(
        tmp_path, repo=repo,
        instances=["i-1", "i-2", "i-3", "i-4"],
        stable_version=stable, default_check_delay=0.1,
        min_serving=min_serving, poll_interval=0.03)
    h.start_api_server()
    assert h.wait_until(
        lambda: all(i["routable"] for i in h.traffic_view()["instances"]),
        timeout=10), "all instances should start serving the baseline"
    return SimpleNamespace(h=h, sha=sha, baseline=stable, tmp=tmp_path, repo=repo)


@pytest.fixture()
def stack(request, tmp_path):
    min_serving = getattr(request, "param", 3)
    built = build_stack(tmp_path, min_serving)
    try:
        yield built
    finally:
        built.h.close()
        built.repo.cleanup()


def wait_terminal(h: ReleaseHarness, rid: int, timeout: float = 40.0) -> dict:
    assert h.wait_until(
        lambda: h.engine.release(rid)["state"] in
        ("succeeded", "failed", "cancelled"), timeout=timeout)
    return h.engine.release(rid)


def direct_biz_url(h: ReleaseHarness, inst: str, path: str = "/biz") -> str:
    ep = h.engine._biz_endpoint(h.environment, inst)
    assert ep, f"no biz endpoint for {inst}"
    return f"http://{ep['host']}:{ep['port']}{path}"


# ------------------------------------------------------------- gate primitive
def test_traffic_gate_admit_close_and_drain_are_linearizable():
    gate = TrafficGate()
    # A freshly booted gate is closed: nothing can take traffic yet.
    assert gate.admit() is False
    gate.open()
    assert gate.admit() is True

    drained = threading.Event()
    result: dict = {}

    def drainer():
        gate.close()
        result["waited_drained"] = gate.wait_drained(timeout=5)
        drained.set()

    worker = threading.Thread(target=drainer)
    worker.start()
    time.sleep(0.05)
    # Close is atomic with admit: after close returns no new request enters.
    assert gate.is_open() is False
    assert gate.admit() is False
    assert gate.in_flight() == 1
    gate.release()
    assert drained.wait(5)
    assert result["waited_drained"] is True
    worker.join()

    # Stress: many concurrent admit/release cycles racing a single close.
    race = TrafficGate()
    race.open()
    errors: list[Exception] = []

    def loop(_n: int):
        try:
            for _ in range(200):
                if race.admit():
                    time.sleep(0.0005)
                    race.release()
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=16) as pool:
        futs = [pool.submit(loop, n) for n in range(16)]
        time.sleep(0.05)
        race.close()
        assert race.wait_drained(timeout=5)
        for fut in futs:
            fut.result(timeout=10)
    assert not errors
    assert race.snapshot()["in_flight"] == 0


# --------------------------------------------- slow request crosses the boundary
@pytest.mark.parametrize("stack", [3], indirect=True)
def test_slow_request_crosses_drain_boundary_on_original_version(stack):
    h, sha, baseline = stack.h, stack.sha, stack.baseline

    samples: list[tuple[float, int, list[str]]] = []
    stop_sampler = threading.Event()

    def sampler():
        while not stop_sampler.is_set():
            try:
                tv = h.traffic_view()
                samples.append((time.time(), tv["serving_count"],
                                [w.get("kind") for w in tv["waiting"]]))
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.01)

    sampler_thread = threading.Thread(target=sampler, daemon=True)
    sampler_thread.start()
    try:
        # A controllable slow business request pinned to i-1, admitted before
        # the release starts draining it.
        th, box = h.invoke_biz_thread(
            instance="i-1", delay=1.0, request_id="cross-fwd-1")
        assert h.wait_inflight("i-1", 1, timeout=5)

        rid = h.engine.start_release(
            environment="staging", commit=sha,
            batches=[["i-1", "i-2"], ["i-3", "i-4"]],
            request_key="traffic-cross-fwd")["release_id"]

        # The driver stops i-1 before switching it; the slow request is still
        # running and the drain waits for it.
        assert h.wait_traffic_state("i-1", "draining", timeout=10)

        th.join(timeout=15)
        assert "error" not in box, box.get("error")
        resp = box["response"]
        assert resp.status_code == 200, resp.text
        body = resp.json()
        # The response confirms the handling instance AND the version it ran:
        # the pre-release baseline, not the candidate.
        assert body["instance"] == "i-1"
        assert body["version"] == baseline
        assert body["elapsed"] >= 0.9

        # The request's completion is durably recorded before i-1's switch task
        # was created: the drain really did wait for this request.
        marker_path = Path(
            h.supervisor.dir_of("staging", "i-1"),
            "requests", "cross-fwd-1.json")
        marker = json.loads(marker_path.read_text())
        assert marker["status"] == "completed"
        # The engine ingests the drained report and creates the switch task a
        # little after the HTTP response arrives; wait for it, then prove the
        # request finished before the switch was issued.
        assert h.wait_until(
            lambda: h.db_one(
                "SELECT created_at FROM instance_tasks WHERE release_id=? AND"
                " instance='i-1' AND kind='switch'", (rid,)) is not None,
            timeout=10)
        switch = h.db_one(
            "SELECT created_at FROM instance_tasks WHERE release_id=? AND"
            " instance='i-1' AND kind='switch'", (rid,))
        assert marker["finished_at"] <= switch["created_at"] + 0.5

        # Within batch 0, i-2 is staged in a later round: the capacity wait is
        # visible in the query explanation, and the live serving count never
        # drops below the configured floor of 3.
        assert any("capacity_headroom" in kinds for _, _, kinds in samples)
        assert min(count for _, count, _ in samples) >= 3

        view = wait_terminal(h, rid)
        assert view["state"] == "succeeded"
        assert view["awaiting_drain"] == [] and view["awaiting_resume"] == []
        assert all(h.observed_version(i) == sha for i in h.instances)

        tv = h.traffic_view()
        assert all(i["traffic_state"] == "serving" and i["routable"]
                   for i in tv["instances"])

        # The unified entry now hands requests to candidate instances and the
        # response identifies both instance and version.
        r = h.invoke_biz(delay=0, request_id="after-fwd")
        assert r.status_code == 200, r.text
        served = r.json()
        assert served["version"] == sha
        assert served["instance"] in h.instances
        assert served["gateway"]["selected_instance"] == served["instance"]
    finally:
        stop_sampler.set()
        sampler_thread.join(timeout=2)


# ------------------------------------------------------------- capacity floor
@pytest.mark.parametrize("stack", [3], indirect=True)
def test_capacity_floor_waits_for_lost_instance_and_recovers(stack):
    h, sha = stack.h, stack.sha

    # i-4 is out of contact before the release: only 3 instances can serve.
    h.kill_instance("i-4")
    assert h.wait_until(
        lambda: h.traffic_instance("i-4")["reachable"] is False, timeout=6)

    rid = h.engine.start_release(
        environment="staging", commit=sha,
        batches=[["i-1", "i-2", "i-3", "i-4"]],
        request_key="cap-lost")["release_id"]

    # The floor cannot be held, so the driver waits and explains why.
    assert h.wait_until(
        lambda: any(w.get("kind") == "capacity_headroom"
                    for w in h.traffic_view()["waiting"]), timeout=8)
    time.sleep(0.4)
    # No drain/switch command may have been issued while there was no margin.
    assert h.engine.db.all(
        "SELECT 1 FROM instance_tasks WHERE release_id=?", (rid,)) == []
    cap = next(w for w in h.traffic_view()["waiting"]
               if w["kind"] == "capacity_headroom")
    assert cap["min_serving"] == 3
    assert cap["serving_now"] == 3
    assert cap["would_leave"] == 2
    assert h.traffic_instance("i-1")["traffic_state"] == "serving"

    # The lost host comes back; the wait resolves and the release rolls out.
    h.restart_instance("i-4")
    assert h.wait_until(
        lambda: h.traffic_instance("i-4")["reachable"] is True, timeout=8)
    view = wait_terminal(h, rid, timeout=45)
    assert view["state"] == "succeeded"
    assert all(h.observed_version(i) == sha for i in h.instances)


# ------------------------------------------------------------- no instance up
@pytest.mark.parametrize("stack", [3], indirect=True)
def test_unified_entry_returns_503_when_no_instance_can_serve(stack):
    h = stack.h
    for inst in h.instances:
        h.kill_instance(inst)
    assert h.wait_until(
        lambda: all(not h.traffic_instance(i)["reachable"] for i in h.instances),
        timeout=8)

    r = h.invoke_biz(delay=0, timeout=10)
    assert r.status_code == 503
    assert r.json()["detail"]["code"] == "no_serving_instance"
    assert "waiting" in r.json()["detail"] or "traffic" in r.json()["detail"]

    r_pinned = h.invoke_biz(instance="i-1", timeout=10)
    assert r_pinned.status_code == 503
    assert r_pinned.json()["detail"]["code"] == "pinned_instance_not_serving"


# ---- an instance dying while handling a request fails that request and the
# gateway never hands it to another instance; other instances keep serving
@pytest.mark.parametrize("stack", [3], indirect=True)
def test_dead_instance_in_flight_request_fails_without_handover(stack):
    h = stack.h
    box: dict = {}

    def call():
        try:
            box["r"] = h.invoke_biz(instance="i-1", delay=2.0,
                                     request_id="death-inflight-1", timeout=15)
        except BaseException as exc:  # noqa: BLE001
            box["e"] = exc

    th = threading.Thread(target=call, daemon=True)
    th.start()
    assert h.wait_inflight("i-1", 1, timeout=5)
    # Kill the instance process while the slow business request is running.
    h.kill_instance("i-1")
    th.join(timeout=20)
    assert "e" not in box, box.get("e")
    resp = box["r"]
    assert resp.status_code == 502, resp.text
    detail = resp.json()["detail"]
    assert detail["code"] == "instance_request_failed"
    # Pinned to the dead instance: exactly one upstream attempt, no hand-over.
    assert len(detail["attempts"]) == 1
    assert detail["attempts"][0]["instance"] == "i-1"
    assert h.wait_until(
        lambda: h.traffic_instance("i-1")["reachable"] is False, timeout=6)
    # The remaining instances still take new requests through the unified entry.
    r = h.invoke_biz(delay=0, request_id="after-death")
    assert r.status_code == 200, r.text
    assert r.json()["instance"] in ("i-2", "i-3", "i-4")


# --------------------------------------- concurrent admit vs stop at the gate
@pytest.mark.parametrize("stack", [3], indirect=True)
def test_concurrent_requests_each_land_on_one_side_of_drain(stack):
    h, sha, baseline = stack.h, stack.sha, stack.baseline
    port = h.engine._biz_endpoint("staging", "i-1")["port"]

    # One slow request held directly on i-1 keeps its drain occupied.
    holder_box: dict = {}

    def holder():
        try:
            holder_box["r"] = httpx.get(
                f"http://127.0.0.1:{port}/biz",
                params={"delay": "1.2", "request_id": "race-holder"},
                timeout=15)
        except BaseException as exc:  # noqa: BLE001
            holder_box["e"] = exc

    holder_thread = threading.Thread(target=holder, daemon=True)
    holder_thread.start()
    assert h.wait_inflight("i-1", 1, timeout=5)

    rid = h.engine.start_release(
        environment="staging", commit=sha,
        batches=[["i-1"], ["i-2", "i-3", "i-4"]],
        request_key="race-drain")["release_id"]

    # Wait until the agent's own gate is observably closed with the holder in
    # flight; only then fire the burst so every new request hits the closed gate.
    assert h.wait_until(lambda: httpx.get(
        h.biz_direct_url("i-1", "/__traffic"), timeout=2).json().get("gate")
        == "closed"
        and httpx.get(h.biz_direct_url("i-1", "/__traffic"), timeout=2).json()
        .get("in_flight", 0) >= 1, timeout=8)

    def one_burst(n: int) -> httpx.Response:
        return httpx.get(
            f"http://127.0.0.1:{port}/biz",
            params={"request_id": f"race-burst-{n}", "delay": "0.02"},
            timeout=10)

    with ThreadPoolExecutor(max_workers=24) as pool:
        responses = list(pool.map(one_burst, range(24)))
    assert all(r.status_code == 503
               and r.json().get("code") == "gate_closed" for r in responses)

    holder_thread.join(timeout=15)
    assert "e" not in holder_box
    assert holder_box["r"].status_code == 200
    assert holder_box["r"].json()["version"] == baseline

    view = wait_terminal(h, rid)
    assert view["state"] == "succeeded"
    assert h.observed_version("i-1") == sha


# ----------------- cancellation after candidate traffic: drain then rollback
@pytest.mark.parametrize("stack", [3], indirect=True)
def test_cancel_after_candidate_took_traffic_drains_then_restores(stack):
    h, sha, baseline = stack.h, stack.sha, stack.baseline

    rid = h.engine.start_release(
        environment="staging", commit=sha,
        batches=[["i-1"], ["i-2"], ["i-3"], ["i-4"]],
        request_key="cancel-traffic-1")["release_id"]

    # i-1 is the first batch: it switches, passes health, resumes and serves
    # the candidate through the unified entry.
    assert h.wait_until(lambda: (lambda r: r is not None
                                and r.status_code == 200
                                and r.json().get("version") == sha)(
        h.invoke_biz(instance="i-1", timeout=10)), timeout=25)

    # A slow request on the candidate is started through the unified entry and
    # we wait for ITS OWN admission marker (not the global in-flight counter,
    # which the just-finished probe could still be sampled): once the running
    # marker exists the gateway has forwarded it and the instance gate counts
    # it, so the rollback drain below is guaranteed to wait for this request.
    slow_marker = Path(
        h.supervisor.dir_of("staging", "i-1"), "requests",
        "cancel-cross-1.json")
    th, box = h.invoke_biz_thread(
        instance="i-1", delay=2.0, request_id="cancel-cross-1")

    def slow_admitted() -> bool:
        try:
            return json.loads(slow_marker.read_text()).get("status") == "running"
        except (OSError, json.JSONDecodeError):
            return False

    assert h.wait_until(slow_admitted, timeout=8)

    t_cancel = time.time()
    h.engine.cancel_release(rid)

    th.join(timeout=25)
    assert "error" not in box, box.get("error")
    slow = box["response"]
    assert slow.status_code == 200, slow.text
    slow_body = slow.json()
    # It crosses the rollback drain boundary and finishes on the CANDIDATE.
    assert slow_body["instance"] == "i-1"
    assert slow_body["version"] == sha
    assert slow_body["elapsed"] >= 1.9

    view = wait_terminal(h, rid, timeout=45)
    assert view["state"] == "cancelled"
    assert view["awaiting_restore"] == []
    assert view["awaiting_drain"] == []
    assert view["awaiting_resume"] == []

    # Every instance is safely back on the pre-release version and serving.
    assert all(h.observed_version(i) == baseline for i in h.instances)
    tv = h.traffic_view()
    assert all(i["traffic_state"] == "serving" and i["routable"]
               for i in tv["instances"])
    r = h.invoke_biz(instance="i-1")
    assert r.status_code == 200
    assert r.json()["version"] == baseline

    # Durable ordering on i-1: rollback drain -> drained -> restore healthy ->
    # a fresh resume after the restore.
    tasks = h.engine.db.all(
        "SELECT * FROM instance_tasks WHERE release_id=? AND instance='i-1'"
        " ORDER BY id", (rid,))
    drains = [t for t in tasks if t["kind"] == "drain"]
    restores = [t for t in tasks if t["kind"] == "restore"]
    assert len(drains) >= 2, [dict(t) for t in tasks]
    rb_drain = drains[-1]
    restore = restores[-1]
    assert rb_drain["state"] == "drained"
    assert restore["state"] == "healthy"  # post-restore health passed
    rb_resumes = [t for t in tasks if t["kind"] == "resume"
                  and t["id"] > restore["id"]]
    assert rb_resumes and rb_resumes[-1]["state"] == "resumed"
    assert int(rb_drain["epoch"]) > int(drains[0]["epoch"])

    marker = json.loads(Path(
        h.supervisor.dir_of("staging", "i-1"), "requests",
        "cancel-cross-1.json").read_text())
    assert marker["status"] == "completed" and marker["version"] == sha
    # The slow candidate request finished before the baseline restore was
    # issued: the rollback really drained it first.
    assert marker["finished_at"] <= restore["created_at"] + 0.5
    assert rb_drain["created_at"] >= t_cancel - 1.0


# ----------------- protected unhealthy candidate -> drain/restore rollback
@pytest.mark.parametrize("stack", [3], indirect=True)
def test_protected_unhealthy_candidate_rolls_back_to_baseline(stack):
    h, sha, baseline = stack.h, stack.sha, stack.baseline
    # i-1 fails its post-switch health check on the candidate only.
    h.set_health("i-1", unhealthy_versions=[sha])

    rid = h.engine.start_release(
        environment="staging", commit=sha,
        batches=[["i-1"], ["i-2", "i-3", "i-4"]],
        request_key="traffic-unhealthy-1")["release_id"]

    view = wait_terminal(h, rid, timeout=45)
    assert view["state"] == "failed"
    assert "unhealthy" in (view["detail"] or "")
    # No later batch ever switched: the other instances stay on the baseline.
    assert all(h.observed_version(i) == baseline
               for i in ("i-2", "i-3", "i-4"))
    # The failed i-1 was restored through the same drain/health/resume path.
    assert h.observed_version("i-1") == baseline
    tasks = h.engine.db.all(
        "SELECT kind,state FROM instance_tasks WHERE release_id=? AND"
        " instance='i-1' ORDER BY id", (rid,))
    by_kind = {}
    for t in tasks:
        by_kind.setdefault(t["kind"], []).append(t["state"])
    assert "unhealthy" in by_kind["switch"]
    assert by_kind["restore"][-1] == "healthy"  # post-restore health passed
    assert by_kind["resume"][-1] == "resumed"
    tv = h.traffic_view()
    assert all(i["traffic_state"] == "serving" and i["routable"]
               for i in tv["instances"])
    r = h.invoke_biz(instance="i-1")
    assert r.status_code == 200 and r.json()["version"] == baseline
    # Stable version never moved.
    assert h.engine.environment("staging")["stable_version"] == baseline


# --------------------------------------- service restart mid-drain is not done
def test_service_restart_keeps_unfinished_drain(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    stable = repo.tip()
    sha = merged_candidate(repo, tmp_path, label="drain-crash")
    h = ReleaseHarness(
        tmp_path, repo=repo, instances=["i-1", "i-2", "i-3", "i-4"],
        stable_version=stable, default_check_delay=0.1,
        min_serving=3, poll_interval=0.03)
    holder_box: dict = {}
    try:
        port = h.engine._biz_endpoint("staging", "i-1")["port"]

        def holder():
            try:
                holder_box["r"] = httpx.get(
                    f"http://127.0.0.1:{port}/biz",
                    params={"delay": "1.2", "request_id": "drain-crash-holder"},
                    timeout=15)
            except BaseException as exc:  # noqa: BLE001
                holder_box["e"] = exc

        th = threading.Thread(target=holder, daemon=True)
        th.start()
        assert h.wait_inflight("i-1", 1, timeout=5)

        rid = h.engine.start_release(
            environment="staging", commit=sha,
            batches=[["i-1", "i-2"], ["i-3", "i-4"]],
            request_key="drain-crash-1")["release_id"]
        assert h.wait_traffic_state("i-1", "draining", timeout=10)
        drain_task = h.db_one(
            "SELECT * FROM instance_tasks WHERE release_id=? AND instance='i-1'"
            " AND kind='drain' ORDER BY id DESC LIMIT 1", (rid,))
        assert drain_task["state"] == "pending"

        # Restart the release SERVICE while the drain is unfinished and the
        # request is still alive in the independent instance process.
        h.engine.close()
        from release.engine import ReleaseEngine as RE
        fresh = RE(
            h.db_path, instances_root=h.instances_root, repo_root=repo.path,
            branch="main",
            merge_queue_db=str(tmp_path / "demo" / ".mq.sqlite3"),
            state_dir=h.state_dir, heartbeat_timeout=1.0)
        h.engine = fresh
        fresh.pump()
        view = fresh.release(rid)
        assert view["state"] == "running"
        assert h.traffic_instance("i-1")["traffic_state"] == "draining"
        assert h.db_one(
            "SELECT state FROM instance_tasks WHERE id=?",
            (drain_task["id"],))["state"] == "pending", \
            "an unfinished drain must not be treated as finished by restart"

        th.join(timeout=15)
        assert "e" not in holder_box
        assert holder_box["r"].json()["version"] == stable

        view = wait_terminal(h, rid, timeout=45)
        assert view["state"] == "succeeded"
        assert all(h.observed_version(i) == sha for i in h.instances)
        fresh.close()
        # Keep harness teardown working against the replaced engine.
        h.engine = fresh
    finally:
        h.close()


# --------------------------- instance + service restart: recheck then resume
def test_instance_restart_requires_fresh_health_before_traffic(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    stable = repo.tip()
    sha = merged_candidate(repo, tmp_path, label="boot-recovery")
    h = ReleaseHarness(
        tmp_path, repo=repo, instances=["i-1", "i-2", "i-3", "i-4"],
        stable_version=stable, default_check_delay=0.1,
        min_serving=2, poll_interval=0.03)
    try:
        # Keep batch 1's health checks slow so the release is still active when
        # i-1 (batch 0, already on the candidate) is killed and restarted.
        for inst in ("i-2", "i-3", "i-4"):
            h.set_health(inst, check_delay=4.0)

        rid = h.engine.start_release(
            environment="staging", commit=sha,
            batches=[["i-1"], ["i-2", "i-3", "i-4"]],
            request_key="boot-recovery-1")["release_id"]
        assert h.wait_traffic_state("i-1", "serving", timeout=25)
        assert h.observed_version("i-1") == sha
        old_boot = h.heartbeat_of("i-1").get("boot_id")

        # Lose the i-1 process and restart the release service.
        h.kill_instance("i-1")
        assert h.wait_until(
            lambda: h.traffic_instance("i-1")["reachable"] is False, timeout=6)
        h.engine.close()
        from release.engine import ReleaseEngine as RE
        fresh = RE(
            h.db_path, instances_root=h.instances_root, repo_root=repo.path,
            branch="main",
            merge_queue_db=str(tmp_path / "demo" / ".mq.sqlite3"),
            state_dir=h.state_dir, heartbeat_timeout=1.0)
        h.engine = fresh
        fresh.pump()
        assert h.traffic_instance("i-1")["routable"] is False

        # Bring the i-1 host back directly (batch-1 agents may be inside their
        # slow health sleeps, so do not wait for every instance heartbeat).
        h.supervisor.start("staging", "i-1")
        assert h.wait_until(
            lambda: h.engine._reachable("staging", "i-1"), timeout=8)
        new_boot = h.heartbeat_of("i-1").get("boot_id")
        assert new_boot and new_boot != old_boot
        assert h.wait_until(
            lambda: h.heartbeat_of("i-1").get("gate") == "closed", timeout=5)

        # The ACTIVE release's boot reconciliation runs a fresh recheck health
        # check, then a new boot-fenced resume, before i-1 is serving again.
        assert h.wait_until(
            lambda: h.traffic_instance("i-1")["traffic_state"] == "serving"
            and h.traffic_instance("i-1")["gate_open"], timeout=30)
        recheck = h.db_one(
            "SELECT * FROM instance_tasks WHERE release_id=? AND instance='i-1'"
            " AND kind='recheck' ORDER BY id DESC LIMIT 1", (rid,))
        assert recheck is not None and recheck["state"] == "healthy"
        new_resume = h.db_one(
            "SELECT * FROM instance_tasks WHERE release_id=? AND instance='i-1'"
            " AND kind='resume' ORDER BY id DESC LIMIT 1", (rid,))
        assert new_resume["state"] == "resumed"
        assert new_resume["id"] > recheck["id"]
        # The resume command was fenced to the new boot id.  The agent may
        # already have archived it to ``*.json.done`` after applying.
        cmd_matches = list(Path(
            h.supervisor.dir_of("staging", "i-1"), "commands").glob(
            f"*-{new_resume['token']}.json*"))
        assert cmd_matches, "fenced resume command file missing"
        cmd = json.loads(cmd_matches[0].read_text())
        assert cmd.get("boot_id") == new_boot

        # Batch 1's slow checks finish; the whole release completes.
        assert h.engine.settle(timeout=60)["settled"]
        assert h.engine.release(rid)["state"] == "succeeded"
        assert all(h.observed_version(i) == sha for i in h.instances)
        fresh.close()
        h.engine = fresh
    finally:
        h.close()


# ------------- a restart after the release finished still recovers via the
# steady-state reconciler: the restarted gate stays closed until recheck+resume
def test_steady_state_restart_recovers_without_active_release(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    stable = repo.tip()
    h = ReleaseHarness(
        tmp_path, repo=repo, instances=["i-1", "i-2"],
        stable_version=stable, default_check_delay=0.1,
        min_serving=1, poll_interval=0.03)
    try:
        assert h.wait_until(
            lambda: all(i["routable"] for i in h.traffic_view()["instances"]),
            timeout=10)
        old_boot = h.heartbeat_of("i-1")["boot_id"]
        h.kill_instance("i-1")
        assert h.wait_until(
            lambda: h.traffic_instance("i-1")["reachable"] is False, timeout=6)
        h.restart_instance("i-1")
        new_boot = h.heartbeat_of("i-1")["boot_id"]
        assert new_boot != old_boot
        # No active release: the steady-state reconciler still rechecks and
        # re-opens the gate on the unchanged baseline.
        assert h.wait_until(
            lambda: h.traffic_instance("i-1")["traffic_state"] == "serving"
            and h.traffic_instance("i-1")["gate_open"], timeout=30)
        tasks = h.engine.db.all(
            "SELECT kind,state FROM instance_tasks WHERE environment='staging'"
            " AND instance='i-1' AND release_id IS NULL ORDER BY id")
        kinds = [(t["kind"], t["state"]) for t in tasks]
        assert ("recheck", "healthy") in kinds
        assert ("resume", "resumed") in kinds
        r = httpx.get(h.biz_direct_url("i-1", "/__traffic"), timeout=5).json()
        assert r["gate"] == "open" and r["version"] == stable
    finally:
        h.close()


# --------------------------------------------- policy off: original behaviour
def test_disabled_policy_refuses_traffic_entry_and_keeps_legacy_release(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    stable = repo.tip()
    sha = merged_candidate(repo, tmp_path, label="legacy-off")
    h = ReleaseHarness(
        tmp_path, repo=repo, instances=["i-1", "i-2"],
        stable_version=stable, default_check_delay=0.1)  # min_serving=None
    h.start_api_server()
    try:
        r = h.invoke_biz(instance="i-1")
        assert r.status_code == 409
        assert r.json()["detail"]["code"] == "traffic_protection_disabled"

        rid = h.engine.start_release(
            environment="staging", commit=sha,
            batches=[["i-1"], ["i-2"]], request_key="legacy-with-new-stack")["release_id"]
        assert h.engine.settle(timeout=30)["settled"]
        assert h.engine.release(rid)["state"] == "succeeded"
        assert all(h.observed_version(i) == sha for i in h.instances)

        env = httpx.get(f"{h.gateway_base}/environments/staging", timeout=10).json()
        assert env["min_serving"] is None
        assert env["traffic_protected"] is False

        # Enabling the policy through the HTTP API switches the traffic entry on.
        pr = httpx.put(f"{h.gateway_base}/environments/staging/traffic-policy",
                      json={"min_serving": 1}, timeout=10)
        assert pr.status_code == 200, pr.text
        assert pr.json()["min_serving"] == 1
        tv = httpx.get(f"{h.gateway_base}/traffic/staging", timeout=10).json()
        assert tv["traffic_protected"] is True and tv["min_serving"] == 1
    finally:
        h.close()
