#!/usr/bin/env python3
"""End-to-end demo of traffic-protected rolling releases.

Run:  python3 examples/traffic_release_demo.py

Everything is real and local, reusing the existing stack:
  * a throwaway Git repository whose candidate commit goes through the merge
    queue (the release service only accepts queue-confirmed commits);
  * four independent long-lived instance processes (release/agent.py), each
    running its own threaded business HTTP server with a controllable delay and
    an atomic admit/drain gate;
  * the release FastAPI service over loopback HTTP, exposing one unified entry
    ``GET /release/traffic/{env}/biz`` that proxies business requests to the
    instance processes;
  * durable SQLite state, mailbox commands/reports and crash-safe recovery.

Scenarios
---------
1. Slow request crosses the drain boundary on the ORIGINAL version: a 1.2s
   business call pinned to i-1 is admitted on the baseline, then the release
   stops i-1 taking new traffic and waits for that call.  The response names
   i-1 and the baseline version; only afterwards does i-1 switch to the
   candidate and pass its health check.  The minimum-serving floor (3 of 4)
   parks the second instance of the same batch until capacity returns.
2. Cancellation after a candidate instance has already taken traffic: i-1 is
   on the candidate and serving through the unified entry.  A slow (2s) request
   on the candidate is in flight when cancel is requested.  Rollback first
   drains i-1 (the slow call completes on the candidate), then restores the
   pre-release baseline, runs the post-restore health check and only then
   reopens traffic.  Every instance ends on the baseline.
"""

from __future__ import annotations

import json
import sys
import tempfile
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from merge_queue.demo_repo import DemoRepo
from merge_queue.engine import Engine as QueueEngine
from release.harness import ReleaseHarness


def header(text: str) -> None:
    print("\n" + "=" * 82)
    print(text)
    print("=" * 82)


def short(sha: str | None, n: int = 12) -> str:
    return (sha or "?")[:n]


def queue_candidate(tmp: Path, repo: DemoRepo, label: str) -> tuple[str, str]:
    candidate = repo.branch_commit(
        f"{label}-branch",
        {"service.md": f"version: {label} candidate\n"},
        f"{label} candidate")
    baseline = repo.tip()
    qengine = QueueEngine(
        repo.path, str(tmp / "demo" / ".mq.sqlite3"),
        state_dir=str(tmp / "demo" / "mqstate"))
    rid = qengine.enqueue(candidate, title=label)
    req = next(r for r in qengine.settle()["requests"]
               if r["request_id"] == rid)
    assert req["status"] == "merged", req
    qengine.close()
    return req["merge_sha"], baseline


def wait_until(predicate, timeout: float = 30.0, step: float = 0.03) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(step)
    return predicate()


def traffic_line(h: ReleaseHarness) -> str:
    tv = h.traffic_view()
    parts = []
    for i in tv["instances"]:
        ver = short(i["observed_version"], 8)
        parts.append(f"{i['instance']}={i['traffic_state']}/"
                     f"gate={'open' if i['gate_open'] else 'closed'}/"
                     f"v={ver}")
    return (f"min_serving={tv['min_serving']} serving={tv['serving_count']} "
            f"| " + "  ".join(parts))


def show_waiting(h: ReleaseHarness) -> None:
    tv = h.traffic_view()
    for w in tv["waiting"]:
        if w.get("kind") == "capacity_headroom":
            print(f"    [capacity wait] {w['message']}")
        elif w.get("traffic_state") in ("draining", "rollback_draining",
                                        "restoring", "rechecking"):
            print(f"    [{w['instance']}] {w['traffic_state']}: {w['reason']}")


def scenario_boundary(h: ReleaseHarness, sha: str, baseline: str) -> None:
    header("Scenario 1: slow request crosses the drain boundary on the OLD version")
    print("policy:", traffic_line(h))
    print(f"baseline={short(baseline)}  candidate={short(sha)}  "
          f"min_serving=3 (4 instances)")

    # A slow business request pinned to i-1, started before the release.
    th, box = h.invoke_biz_thread(instance="i-1", delay=1.2,
                                  request_id="demo-cross-forward")
    assert h.wait_inflight("i-1", 1, timeout=5), "slow request was not admitted"
    print("\n  -> slow request demo-cross-forward admitted on i-1 "
          "(controllable 1.2s business work)")
    print("  -> live traffic before release:", traffic_line(h))

    rid = h.engine.start_release(
        environment="staging", commit=sha,
        batches=[["i-1", "i-2"], ["i-3", "i-4"]],
        request_key="demo-traffic-forward")["release_id"]
    print(f"  -> release #{rid} started; batches=[[i-1,i-2],[i-3,i-4]]")

    # Observe the capacity staging for the second instance of batch 0.
    seen_capacity = False
    deadline = time.time() + 6
    while time.time() < deadline:
        h.engine.pump()
        tv = h.traffic_view()
        if any(w.get("kind") == "capacity_headroom" for w in tv["waiting"]):
            seen_capacity = True
            print("\n  -> same batch, next instance has no floor headroom:")
            show_waiting(h)
            break
        if h.traffic_instance("i-1")["traffic_state"] in ("switching",
                                                          "resuming",
                                                          "serving"):
            # i-1 already past drain; the slow call should be done soon.
            pass
        time.sleep(0.02)
    print(f"  -> capacity-floor wait observed for staged batch member: "
          f"{seen_capacity}")

    th.join(timeout=15)
    resp = box["response"]
    body = resp.json()
    print("\n  -> unified entry response for the slow request:")
    print(f"     HTTP {resp.status_code}  handled_by={body['instance']}  "
          f"version={short(body['version'])}")
    print(f"     elapsed={body['elapsed']:.2f}s  request_id={body['request_id']}")
    assert resp.status_code == 200
    assert body["instance"] == "i-1" and body["version"] == baseline, body
    print("  => the slow request completed on the PRE-RELEASE version while"
          " i-1 was being drained; the switch happened only after it finished.")

    marker = json.loads(Path(
        h.supervisor.dir_of("staging", "i-1"), "requests",
        "demo-cross-forward.json").read_text())
    assert wait_until(lambda: h.db_one(
        "SELECT created_at FROM instance_tasks WHERE release_id=? AND"
        " instance='i-1' AND kind='switch'", (rid,)) is not None, timeout=10)
    sw = h.db_one(
        "SELECT created_at FROM instance_tasks WHERE release_id=? AND"
        " instance='i-1' AND kind='switch'", (rid,))
    print(f"     request finished_at={marker['finished_at']:.3f}  "
          f"switch task created_at={sw['created_at']:.3f}  "
          f"(finish before switch: {marker['finished_at'] <= sw['created_at'] + 0.5})")

    assert wait_until(
        lambda: h.engine.release(rid)["state"] == "succeeded", timeout=40)
    view = h.engine.release(rid)
    print(f"\n  -> release #{rid} {view['state']} / {view['phase']}")
    print("  -> final traffic:", traffic_line(h))
    for inst in h.instances:
        print(f"     {inst}: observed={short(h.observed_version(inst))} "
              f"candidate={short(sha)} match={h.observed_version(inst) == sha}")

    # A normal request through the unified entry now lands on the candidate.
    r = h.invoke_biz(delay=0.05, request_id="demo-after-forward")
    served = r.json()
    print(f"\n  -> post-release unified call: HTTP {r.status_code} "
          f"instance={served['instance']} version={short(served['version'])} "
          f"gateway={served['gateway']['selected_instance']}")
    assert served["version"] == sha


def scenario_cancel(h: ReleaseHarness, sha: str, baseline: str) -> None:
    header("Scenario 2: cancel after candidate traffic -> drain on candidate,"
           " then rollback")
    print("policy:", traffic_line(h), " (min_serving=2 for this run)")

    rid = h.engine.start_release(
        environment="staging", commit=sha,
        batches=[["i-1"], ["i-2"], ["i-3"], ["i-4"]],
        request_key="demo-traffic-cancel")["release_id"]
    print(f"  -> release #{rid} started; i-1 is its own first batch")

    # Wait until i-1 is serving the candidate through the unified entry.
    def i1_on_candidate() -> bool:
        r = h.invoke_biz(instance="i-1", timeout=10)
        return r.status_code == 200 and r.json().get("version") == sha

    assert wait_until(i1_on_candidate, timeout=30)
    probe = h.invoke_biz(instance="i-1")
    print(f"  -> i-1 now serves the candidate via the unified entry: "
          f"{probe.json()['instance']} v={short(probe.json()['version'])}")
    print("  -> traffic:", traffic_line(h))

    # Slow candidate request in flight when cancellation arrives.
    th, box = h.invoke_biz_thread(instance="i-1", delay=2.0,
                                  request_id="demo-cancel-cross")
    assert h.wait_inflight("i-1", 1, timeout=5)
    print("  -> slow (2.0s) request demo-cancel-cross admitted on i-1 on the"
          " CANDIDATE")

    t_cancel = time.time()
    out = h.engine.cancel_release(rid)
    print(f"  -> cancel requested for release #{rid} "
          f"(cancel_requested={out['cancel_requested']}); rollback begins with"
          " drains, no new candidate switches")

    # Print the rollback progression while the slow request is finishing.
    for _ in range(30):
        h.engine.pump()
        tv = h.traffic_view()
        states = {i["instance"]: i["traffic_state"] for i in tv["instances"]}
        if states.get("i-1") in ("rollback_draining", "restoring",
                                 "restore_resuming", "serving"):
            print(f"     t+{time.time() - t_cancel:4.1f}s i-1 traffic state="
                  f"{states.get('i-1')}")
        if states.get("i-1") == "serving" and time.time() - t_cancel > 2.2:
            break
        time.sleep(0.1)

    th.join(timeout=25)
    slow = box["response"].json()
    print("\n  -> slow request across the cancellation drain:")
    print(f"     HTTP {box['response'].status_code} handled_by={slow['instance']} "
          f"version={short(slow['version'])} (candidate={short(sha)}) "
          f"elapsed={slow['elapsed']:.2f}s")
    assert slow["version"] == sha, slow
    print("  => the in-flight request was allowed to finish on the candidate"
          " before i-1 was restored.")

    assert wait_until(
        lambda: h.engine.release(rid)["state"] == "cancelled", timeout=45)
    view = h.engine.release(rid)
    print(f"\n  -> release #{rid} ended {view['state']} / {view['phase']}")
    print("  -> final traffic:", traffic_line(h))
    for inst in h.instances:
        print(f"     {inst}: observed={short(h.observed_version(inst))} "
              f"baseline={short(baseline)} match={h.observed_version(inst) == baseline}")

    tasks = h.engine.db.all(
        "SELECT * FROM instance_tasks WHERE release_id=? AND instance='i-1'"
        " ORDER BY id", (rid,))
    drains = [t for t in tasks if t["kind"] == "drain"]
    restore = [t for t in tasks if t["kind"] == "restore"][-1]
    rb_resume = [t for t in tasks if t["kind"] == "resume"
                 and t["id"] > restore["id"]][-1]
    print("\n  -> i-1 durable rollback chain:")
    for t in tasks:
        print(f"     e{t['epoch']:>2} {t['kind']:<8} {t['state']}")
    assert drains[-1]["state"] == "drained"
    assert restore["state"] == "healthy"
    assert rb_resume["state"] == "resumed"

    marker = json.loads(Path(
        h.supervisor.dir_of("staging", "i-1"), "requests",
        "demo-cancel-cross.json").read_text())
    print(f"     slow request finished_at={marker['finished_at']:.3f} "
          f"restore task created_at={restore['created_at']:.3f} "
          f"(drain-before-restore ordering: "
          f"{marker['finished_at'] <= restore['created_at'] + 0.5})")

    r = h.invoke_biz(instance="i-1")
    final_body = r.json()
    print(f"\n  -> final unified call to i-1: HTTP {r.status_code} "
          f"version={short(final_body['version'])} (back on baseline:"
          f" {final_body['version'] == baseline})")
    assert final_body["version"] == baseline


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="traffic-release-demo-"))
    print("workdir:", tmp)
    repo = DemoRepo(str(tmp / "demo"))
    sha1, baseline = queue_candidate(tmp, repo, "traffic-forward")

    # Four independent instance processes; floor of 3 keeps at least three
    # instances serving while one is drained/switched in scenario 1.
    h = ReleaseHarness(
        tmp, repo=repo, instances=["i-1", "i-2", "i-3", "i-4"],
        stable_version=baseline, default_check_delay=0.15,
        min_serving=3, poll_interval=0.03)
    h.start_api_server()
    try:
        assert wait_until(
            lambda: all(i["routable"] for i in h.traffic_view()["instances"]),
            timeout=10)
        header("Unified traffic entry (real loopback HTTP)")
        print(f"  gateway base: {h.gateway_base}")
        print(f"  business entry: {h.gateway_base}/traffic/staging/biz"
              "?delay=<seconds>[&instance=<id>]")
        probe = h.invoke_biz(delay=0)
        pj = probe.json()
        print(f"  probe call: HTTP {probe.status_code} -> "
              f"instance={pj['instance']} version={short(pj['version'])}")

        scenario_boundary(h, sha1, baseline)

        # Scenario 2 needs a fresh candidate: after scenario 1 the candidate is
        # the environment's stable version, so merge a second commit and use
        # min_serving=2 by updating the policy (the new release snapshots it).
        sha2, pre_release = queue_candidate(tmp, repo, "traffic-cancel")
        assert pre_release == sha1  # queue tip moved to candidate 1
        h.engine.set_traffic_policy("staging", 2)
        # Give the policy update / pump a moment and re-verify all serving.
        assert wait_until(
            lambda: h.traffic_view()["serving_count"] == 4, timeout=10)
        scenario_cancel(h, sha2, sha1)
    finally:
        h.close()

    header("done")
    print("Both traffic-protected scenarios completed against the real unified")
    print("HTTP entry and independent instance processes.")
    print(json.dumps({"workdir": str(tmp)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
