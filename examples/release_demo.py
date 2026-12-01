#!/usr/bin/env python3
"""End-to-end walk-through of batched rolling releases.

Run:  python3 examples/release_demo.py

Everything is real and local:
  * a throwaway Git repository whose candidate commit goes through the merge
    queue (the release refuses anything the queue did not confirm);
  * four independent long-lived instance processes that switch their own
    version, run a health check and report back;
  * the release orchestrator with durable SQLite state and mailbox files.

Scenarios
---------
1. A healthy release: a batch opens only after the previous batch fully
   switches *and* passes its post-switch health check; later instances stay on
   the baseline until their turn.  The candidate becomes the stable version
   only after every batch passes.
2. Failure recovery: one instance loses contact right after switching while
   another reports unhealthy.  No new batch opens; every instance given a
   switch is restored to the fixed pre-release version — the lost one only
   after its host restarts — and the release ends only when all restores are
   confirmed.  A late copy of the old switch command is refused.
"""

from __future__ import annotations

import json
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from merge_queue.demo_repo import DemoRepo
from merge_queue.engine import Engine as QueueEngine
from release.engine import ReleaseEngine
from release.harness import ReleaseHarness


def header(text: str) -> None:
    print("\n" + "=" * 78)
    print(text)
    print("=" * 78)


def snapshot(h: ReleaseHarness, rid: int) -> dict:
    h.engine.pump()
    return h.engine.release(rid)


def show(view: dict) -> None:
    print(f"  release #{view['release_id']} {view['state']} / {view['phase']}"
          f"  batch={view['current_batch']}")
    for b in view["batch_status"]:
        states = ", ".join(f"{i['instance']}={i['state']}"
                           for i in b["instances"])
        print(f"    batch {b['batch']}: {states}")
    if view["awaiting_switch"]:
        print(f"    awaiting switch      : {view['awaiting_switch']}")
    if view["awaiting_health_check"]:
        print(f"    awaiting health check: {view['awaiting_health_check']}")
    if view["awaiting_restore"]:
        print(f"    awaiting restore     : {view['awaiting_restore']}")


def wait_until(h: ReleaseHarness, predicate, *, timeout: float = 20.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        h.engine.pump()
        if predicate():
            return True
        time.sleep(0.05)
    h.engine.pump()
    return bool(predicate())


def queue_a_merged_commit(tmp: Path, repo: DemoRepo) -> tuple[str, str]:
    candidate = repo.branch_commit(
        "release-a", {"service.md": "version: candidate\n", "a.md": "gamma\n"},
        "release candidate A")
    baseline = repo.tip()
    qengine = QueueEngine(
        repo.path, str(tmp / "demo" / ".mq.sqlite3"),
        state_dir=str(tmp / "demo" / "mqstate"))
    rid = qengine.enqueue(candidate, title="release A")
    req = next(r for r in qengine.settle()["requests"]
               if r["request_id"] == rid)
    assert req["status"] == "merged", req
    qengine.close()
    print(f"merge queue confirmed candidate {req['merge_sha'][:12]}"
          f" (baseline {baseline[:12]})")
    return req["merge_sha"], baseline


def scenario_healthy(h: ReleaseHarness, sha: str, baseline: str) -> None:
    header("1. healthy rollout: each batch gates the next one")
    rid = h.engine.start_release(
        environment="staging", commit=sha,
        batches=[["i-1", "i-2"], ["i-3"], ["i-4"]],
        request_key="demo-healthy")["release_id"]

    wait_until(h, lambda: snapshot(h, rid)["current_batch"] == 0)
    show(snapshot(h, rid))
    print("  -> later instances still on the baseline:")
    print(f"     i-3={h.observed_version('i-3')[:12]}"
          f" i-4={h.observed_version('i-4')[:12]} (baseline {baseline[:12]})")

    wait_until(h, lambda: snapshot(h, rid)["current_batch"] == 1)
    print("\n  batch 0 fully passed; batch 1 opens:")
    show(snapshot(h, rid))

    wait_until(h, lambda: snapshot(h, rid)["state"] == "succeeded")
    show(snapshot(h, rid))
    stable = h.engine.environment("staging")["stable_version"]
    print(f"\n  stable version promoted: {stable[:12]} (== candidate:"
          f" {stable == sha})")
    versions = h.engine.instance_versions("staging")
    for i in versions["instances"]:
        print(f"    {i['instance']}: confirmed={i['confirmed_version'][:12]}"
              f" reachable={i['reachable']}")


def scenario_failure(h: ReleaseHarness, sha: str, baseline: str) -> None:
    header("2. unhealthy + lost contact: rollback to the pre-release version")
    # After scenario 1 the candidate is this environment's stable version, so a
    # second release of the same commit fixes it as the pre-release baseline.
    pre_release = h.engine.environment("staging")["stable_version"]
    assert pre_release == sha
    # i-2 fails the health check and restores slowly so the rollback is visible.
    h.set_health("i-2", unhealthy_versions=[sha], restore_delay=0.8)
    rid = h.engine.start_release(
        environment="staging", commit=sha,
        batches=[["i-1", "i-2"], ["i-3", "i-4"]],
        request_key="demo-failure")["release_id"]

    # i-1 switches, then loses contact before reporting back.
    wait_until(h, lambda: h.observed_version("i-1") == sha)
    print(f"  i-1 switched to {sha[:12]}; simulating loss of contact...")
    h.kill_instance("i-1")

    wait_until(h, lambda: any(
        i["state"] == "unhealthy"
        for i in snapshot(h, rid)["batch_status"][0]["instances"]))
    print("  i-2 reported unhealthy; rollback begins, no new batch opens:")
    wait_until(h, lambda: snapshot(h, rid)["phase"] == "rolling-back")
    show(snapshot(h, rid))
    print(f"  i-3/i-4 never left the pre-release version: "
          f"{h.observed_version('i-3')[:12]} {h.observed_version('i-4')[:12]}")

    # i-2 confirms its restore; i-1 stays awaited while out of contact.
    wait_until(h, lambda: "i-2" not in snapshot(h, rid)["awaiting_restore"])
    time.sleep(0.3)
    view = snapshot(h, rid)
    print(f"\n  i-2 restored; release still open, awaiting {view['awaiting_restore']}")
    i1 = next(i for i in h.engine.instance_versions("staging")["instances"]
              if i["instance"] == "i-1")
    print(f"  i-1 reachable={i1['reachable']} (still shown as restoring)")

    # The lost instance host restarts; the agent reads its version back and
    # the higher-epoch restore command brings it to the pre-release version.
    print("  restarting the lost instance host...")
    h.restart_instance("i-1")
    wait_until(h, lambda: snapshot(h, rid)["state"] in ("failed", "cancelled"))
    show(snapshot(h, rid))
    print("  versions after recovery:")
    for inst in h.instances:
        print(f"    {inst}: {h.observed_version(inst)[:12]}"
              f" (== pre-release: {h.observed_version(inst) == pre_release})")
    stable = h.engine.environment("staging")["stable_version"]
    print(f"  stable version unchanged: {stable[:12]} (== pre-release:"
          f" {stable == pre_release})")

    # A late redelivery of the old switch command must be refused by epoch.
    inst_dir = h.supervisor.dir_of("staging", "i-1")
    old = h.db_one(
        "SELECT * FROM instance_tasks WHERE instance='i-1' AND kind='switch'")
    archived = next(Path(inst_dir, "commands").glob(f"*-{old['token']}.json.done"))
    stale = Path(inst_dir, "commands", "00000000-switch-late.json")
    stale.write_text(archived.read_text())
    wait_until(h, lambda: h.db_one(
        "SELECT 1 FROM reports WHERE phase='stale' AND instance='i-1' LIMIT 1"))
    print("  late old switch refused (stale epoch); i-1 stays on the pre-release"
          f" version: {h.observed_version('i-1')[:12]}")


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="release-demo-"))
    print("workdir:", tmp)
    repo = DemoRepo(str(tmp / "demo"))
    baseline = repo.tip()
    sha, baseline = queue_a_merged_commit(tmp, repo)

    h = ReleaseHarness(tmp, repo=repo,
                       instances=["i-1", "i-2", "i-3", "i-4"],
                       stable_version=baseline, default_check_delay=0.3)
    # Use one engine for the whole demo; the harness already created one.
    assert isinstance(h.engine, ReleaseEngine)
    try:
        scenario_healthy(h, sha, baseline)
        scenario_failure(h, sha, baseline)
    finally:
        h.close()
    header("done")
    print("both scenarios completed against real Git + real instance processes.")
    print(json.dumps({"workdir": str(tmp)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
