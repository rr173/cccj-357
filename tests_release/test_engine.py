"""End-to-end tests for batched rolling releases.

Real independent instance processes perform the actual version switches;
their state lives in per-instance files and is read back after restarts.
A real merge-queue run first confirms the candidate commit as merged.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from merge_queue.demo_repo import DemoRepo
from merge_queue.engine import Engine as QueueEngine

from release.engine import ReleaseError
from release.harness import ReleaseHarness


# --------------------------------------------------------------------- helpers
def merged_candidate(repo: DemoRepo, tmp_path: Path) -> tuple[str, str, QueueEngine]:
    """Run one request through the merge queue; return (candidate_sha, baseline)."""
    candidate = repo.branch_commit(
        "release-a", {"service.md": "version: candidate\n", "a.md": "gamma\n"},
        "release candidate A")
    baseline = repo.tip()
    qengine = QueueEngine(
        repo.path, str(tmp_path / "demo" / ".mq.sqlite3"),
        state_dir=str(tmp_path / "demo" / "mqstate"))
    rid = qengine.enqueue(candidate, title="release A")
    state = qengine.settle()
    req = next(r for r in state["requests"] if r["request_id"] == rid)
    assert req["status"] == "merged"
    sha = req["merge_sha"]
    assert repo.tip() == sha
    qengine.close()
    return sha, baseline, qengine


@pytest.fixture()
def harness(tmp_path):
    repo = DemoRepo(str(tmp_path / "demo"))
    stable = repo.tip()
    h = ReleaseHarness(tmp_path, repo=repo,
                       instances=["i-1", "i-2", "i-3", "i-4"],
                       stable_version=stable)
    yield h
    h.close()


def batches(*groups: list[str]) -> list[list[str]]:
    return [list(g) for g in groups]


def release_view(h: ReleaseHarness, rid: int) -> dict:
    return h.engine.release(rid)


def wait_phase(h: ReleaseHarness, rid: int, phase: str) -> dict:
    ok = h.wait_until(
        lambda: release_view(h, rid)["phase"] == phase
        or release_view(h, rid)["state"] in ("succeeded", "failed", "cancelled"))
    view = release_view(h, rid)
    assert view["phase"] == phase, (
        f"release reached {view['state']}/{view['phase']} before phase {phase}")
    return view


# --------------------------------------------------------------------- gating
def test_next_batch_starts_only_after_the_whole_batch_passes(harness):
    sha, baseline, _ = merged_candidate(harness.repo, harness.tmp)
    rid = harness.engine.start_release(
        environment="staging", commit=sha,
        batches=batches(["i-1", "i-2"], ["i-3"], ["i-4"]),
        request_key="key-1")["release_id"]

    # Only the first batch may be touched initially.
    view = wait_phase(harness, rid, "batch-0")
    assert view["current_batch"] == 0
    assert set(view["awaiting_switch"] + view["awaiting_health_check"]) == \
        {"i-1", "i-2"}
    assert harness.observed_version("i-3") == baseline
    assert harness.observed_version("i-4") == baseline

    # After batch 0 fully passes, batch 1 opens — and not before.
    assert harness.wait_until(lambda: release_view(harness, rid)["current_batch"] == 1)
    view = release_view(harness, rid)
    assert view["phase"] == "batch-1"
    assert set(view["awaiting_switch"] + view["awaiting_health_check"]) == {"i-3"}
    assert harness.observed_version("i-4") == baseline, \
        "later batches must stay on the baseline until their turn"
    assert harness.observed_version("i-1") == sha
    assert harness.observed_version("i-2") == sha

    # Batch 2 opens only after batch 1 passes.
    assert harness.wait_until(lambda: release_view(harness, rid)["current_batch"] == 2)
    view = release_view(harness, rid)
    assert set(view["awaiting_switch"] + view["awaiting_health_check"]) == {"i-4"}

    assert harness.engine.settle(timeout=20)["settled"]
    view = release_view(harness, rid)
    assert view["state"] == "succeeded"
    assert view["awaiting_switch"] == []
    assert view["awaiting_health_check"] == []
    # Promotion: the candidate becomes the environment's stable version.
    assert harness.engine.environment("staging")["stable_version"] == sha
    versions = harness.engine.instance_versions("staging")
    assert {i["instance"]: i["confirmed_version"] for i in versions["instances"]} == {
        "i-1": sha, "i-2": sha, "i-3": sha, "i-4": sha}


def test_a_batch_with_mixed_switch_and_health_waits_for_both(harness):
    sha, baseline, _ = merged_candidate(harness.repo, harness.tmp)
    # i-2's health check is slow: the batch must not advance until it reports.
    harness.set_health("i-2", check_delay=0.6)
    rid = harness.engine.start_release(
        environment="staging", commit=sha,
        batches=batches(["i-1", "i-2"], ["i-3", "i-4"]),
        request_key="key-slow")["release_id"]

    assert harness.wait_until(
        lambda: {i["instance"]: i["state"]
                 for i in release_view(harness, rid)["batch_status"][0]["instances"]}
        == {"i-1": "healthy", "i-2": "switched"})
    view = release_view(harness, rid)
    assert view["awaiting_health_check"] == ["i-2"]
    assert view["current_batch"] == 0, "batch must not pass on switch alone"
    assert harness.observed_version("i-3") == baseline

    assert harness.wait_until(lambda: release_view(harness, rid)["current_batch"] == 1)
    assert harness.engine.settle(timeout=20)["settled"]
    assert release_view(harness, rid)["state"] == "succeeded"


# ------------------------------------------------------------- unhealthy + lost
def test_unhealthy_instance_and_lost_contact_instance_both_restore(harness):
    """One instance loses contact after switching; another reports unhealthy.

    No further batch may open; every instance given a switch must be restored
    to the fixed baseline (the lost one after it comes back), and the release
    can only end once all restores are confirmed.
    """
    sha, baseline, _ = merged_candidate(harness.repo, harness.tmp)
    # i-2 fails the post-switch health check and takes a moment to restore, so
    # both rollback tasks are observable at the same time.
    harness.set_health("i-2", unhealthy_versions=[sha], restore_delay=0.8)
    rid = harness.engine.start_release(
        environment="staging", commit=sha,
        batches=batches(["i-1", "i-2"], ["i-3", "i-4"]),
        request_key="key-fail")["release_id"]

    # i-1 switches fine; kill its process right after the switch so its health
    # report is lost (out of contact during the failure).
    assert harness.wait_until(lambda: harness.observed_version("i-1") == sha)
    harness.kill_instance("i-1")
    # i-2 reaches the candidate and then fails its health check.  Assert on the
    # durable task fact (the view may already show the follow-up restore task).
    assert harness.wait_until(lambda: harness.db_one(
        "SELECT 1 FROM instance_tasks WHERE release_id=? AND instance='i-2'"
        " AND kind='switch' AND state='unhealthy' LIMIT 1", (rid,)))

    view = release_view(harness, rid)
    assert view["current_batch"] == 0, "an unhealthy batch must not open the next one"
    assert harness.observed_version("i-3") == baseline
    assert harness.observed_version("i-4") == baseline

    # Rollback is in progress.  i-1 is out of contact and stays awaited.
    assert harness.wait_until(lambda: release_view(harness, rid)["phase"] == "rolling-back")
    view = release_view(harness, rid)
    assert "i-1" in view["awaiting_restore"]
    assert "i-2" in view["awaiting_restore"]
    # i-2 reports back quickly and confirms the restore.
    assert harness.wait_until(
        lambda: "i-2" not in release_view(harness, rid)["awaiting_restore"])
    # While i-1 is lost, the release must not end.
    time.sleep(0.3)
    view = release_view(harness, rid)
    assert view["state"] == "running" and view["phase"] == "rolling-back"
    assert view["awaiting_restore"] == ["i-1"]
    i1 = next(i for i in harness.engine.instance_versions("staging")["instances"]
              if i["instance"] == "i-1")
    assert i1["reachable"] is False

    # The instance host restarts: the agent reads its version back and the
    # durable restore command (higher epoch) brings it to the baseline.
    harness.restart_instance("i-1")
    assert harness.engine.settle(timeout=20)["settled"]
    view = release_view(harness, rid)
    assert view["state"] == "failed"
    assert "unhealthy" in (view["detail"] or "")
    assert view["awaiting_restore"] == []
    assert harness.observed_version("i-1") == baseline
    assert harness.observed_version("i-2") == baseline
    assert harness.observed_version("i-3") == baseline
    assert harness.observed_version("i-4") == baseline
    # Stable version never moved.
    assert harness.engine.environment("staging")["stable_version"] == baseline


def test_late_switch_cannot_move_a_restored_instance_back(harness):
    sha, baseline, _ = merged_candidate(harness.repo, harness.tmp)
    harness.set_health("i-2", unhealthy_versions=[sha])
    rid = harness.engine.start_release(
        environment="staging", commit=sha,
        batches=batches(["i-1", "i-2"], ["i-3", "i-4"]),
        request_key="key-stale")["release_id"]
    assert harness.engine.settle(timeout=20)["settled"]
    view = release_view(harness, rid)
    assert view["state"] == "failed"

    # Simulate a delayed old switch being redelivered: reissue the original
    # switch command file.  Its epoch is older than the applied restore epoch,
    # so the agent must refuse it and keep the instance on the baseline.
    import json as _json
    inst_dir = harness.supervisor.dir_of("staging", "i-1")
    old_task = harness.db_one(
        "SELECT * FROM instance_tasks WHERE instance='i-1' AND kind='switch'")
    archived = list(Path(inst_dir, "commands").glob(f"*-{old_task['token']}.json.done"))
    assert archived, "the processed switch command must remain archived for audit"
    stale = _json.loads(archived[0].read_text())
    stale_path = Path(inst_dir, "commands", "00000000-switch-late-replay.json")
    stale_path.write_text(_json.dumps(stale, sort_keys=True))
    # Give the agent poll cycles to refuse it.
    assert harness.wait_until(
        lambda: harness.db_one(
            "SELECT 1 FROM reports WHERE phase='stale' AND instance='i-1' LIMIT 1"),
        timeout=10)
    assert harness.observed_version("i-1") == baseline, \
        "a late switch must never move a restored instance back to the candidate"
    # A new, healthy release can still proceed on the same instance.  Clear the
    # injected fault first so the retry passes.
    harness.set_health("i-2", unhealthy_versions=[])
    rid2 = harness.engine.start_release(
        environment="staging", commit=sha,
        batches=batches(["i-1"], ["i-2", "i-3", "i-4"]),
        request_key="key-retry")["release_id"]
    assert harness.engine.settle(timeout=20)["settled"]
    view2 = release_view(harness, rid2)
    assert view2["state"] == "succeeded"
    assert harness.observed_version("i-1") == sha


# ------------------------------------------------------------- idempotency
def test_request_key_idempotency_and_conflict(harness):
    sha, _, _ = merged_candidate(harness.repo, harness.tmp)
    body = dict(environment="staging", commit=sha,
                batches=batches(["i-1", "i-2"], ["i-3", "i-4"]),
                request_key="idem-1")
    first = harness.engine.start_release(**body)
    again = harness.engine.start_release(**body)
    assert again["release_id"] == first["release_id"]

    # Same key, different content -> rejected even though the first is running.
    with pytest.raises(ReleaseError) as exc:
        harness.engine.start_release(
            environment="staging", commit=sha,
            batches=batches(["i-1"], ["i-2"], ["i-3", "i-4"]),
            request_key="idem-1")
    assert exc.value.code == "request_key_conflict"

    # A second, different-key release on the same environment is refused while
    # the first one is still active.
    with pytest.raises(ReleaseError) as exc:
        harness.engine.start_release(
            environment="staging", commit=sha,
            batches=batches(["i-1", "i-2"], ["i-3", "i-4"]),
            request_key="idem-2")
    assert exc.value.code == "release_in_progress"

    assert harness.engine.settle(timeout=20)["settled"]
    # Retrying the original key after completion still returns the same release.
    retry = harness.engine.start_release(**body)
    assert retry["release_id"] == first["release_id"]
    assert retry["state"] == "succeeded"


# ------------------------------------------------------------- validation
def test_batches_must_cover_all_instances_disjointly(harness):
    sha, _, _ = merged_candidate(harness.repo, harness.tmp)
    with pytest.raises(ReleaseError) as exc:
        harness.engine.start_release(
            environment="staging", commit=sha,
            batches=batches(["i-1", "i-2"], ["i-2", "i-3"]),
            request_key="bad-overlap")
    assert exc.value.code == "overlapping_batches"

    with pytest.raises(ReleaseError) as exc:
        harness.engine.start_release(
            environment="staging", commit=sha,
            batches=batches(["i-1", "i-2", "i-3"]),
            request_key="bad-missing")
    assert exc.value.code == "batches_not_exhaustive"

    with pytest.raises(ReleaseError) as exc:
        harness.engine.start_release(
            environment="staging", commit=sha,
            batches=batches(["i-1", "i-2"], ["i-3"], ["i-4", "ghost"]),
            request_key="bad-unknown")
    assert exc.value.code == "unknown_instance"


def test_candidate_must_be_queue_merged_and_on_target(harness):
    sha, _, _ = merged_candidate(harness.repo, harness.tmp)
    # A commit that exists but never went through the queue.
    stray = harness.repo.branch_commit(
        "stray", {"stray.txt": "x\n"}, "never queued")
    with pytest.raises(ReleaseError) as exc:
        harness.engine.start_release(
            environment="staging", commit=stray,
            batches=batches(["i-1"], ["i-2"], ["i-3"], ["i-4"]),
            request_key="not-queued")
    assert exc.value.code == "not_queue_merged"

    # Force the target branch backwards: the merged commit is no longer in its
    # history even though the merge queue recorded it.
    base = harness.repo.git("rev-parse", f"{sha}^1")
    harness.repo.git("update-ref", "refs/heads/main", base)
    with pytest.raises(ReleaseError) as exc:
        harness.engine.start_release(
            environment="staging", commit=sha,
            batches=batches(["i-1"], ["i-2"], ["i-3"], ["i-4"]),
            request_key="rewound")
    assert exc.value.code == "no_longer_on_target"
    harness.repo.git("update-ref", "refs/heads/main", sha)


def test_unknown_environment_and_missing_commit_are_rejected(harness):
    sha, _, _ = merged_candidate(harness.repo, harness.tmp)
    with pytest.raises(ReleaseError) as exc:
        harness.engine.start_release(
            environment="nope", commit=sha,
            batches=batches(["i-1"]), request_key="no-env")
    assert exc.value.code == "environment_not_found"
    with pytest.raises(ReleaseError):
        harness.engine.start_release(
            environment="staging", commit="0" * 40,
            batches=batches(["i-1"], ["i-2"], ["i-3"], ["i-4"]),
            request_key="bad-commit")


# ------------------------------------------------------------- cancellation
def test_cancel_rolls_back_every_switched_instance(harness):
    sha, baseline, _ = merged_candidate(harness.repo, harness.tmp)
    rid = harness.engine.start_release(
        environment="staging", commit=sha,
        batches=batches(["i-1", "i-2"], ["i-3", "i-4"]),
        request_key="cancel-1")["release_id"]
    assert harness.wait_until(lambda: harness.observed_version("i-2") == sha)
    out = harness.engine.cancel_release(rid)
    assert out["cancel_requested"] is True
    assert harness.engine.settle(timeout=20)["settled"]
    view = release_view(harness, rid)
    assert view["state"] == "cancelled"
    assert view["awaiting_restore"] == []
    assert all(harness.observed_version(i) == baseline for i in harness.instances)
    assert harness.engine.environment("staging")["stable_version"] == baseline
    with pytest.raises(ReleaseError) as exc:
        harness.engine.cancel_release(rid)
    assert exc.value.code == "release_finished"


# ------------------------------------------------------------- crash recovery
def test_engine_restart_resumes_unfinished_release(harness):
    sha, baseline, _ = merged_candidate(harness.repo, harness.tmp)
    rid = harness.engine.start_release(
        environment="staging", commit=sha,
        batches=batches(["i-1", "i-2"], ["i-3", "i-4"]),
        request_key="crash-1")["release_id"]
    assert harness.wait_until(lambda: release_view(harness, rid)["current_batch"] == 0)
    # "Crash" the release service: drop the engine while agents keep running.
    harness.engine.close()
    from release.engine import ReleaseEngine as RE
    fresh = RE(
        harness.db_path, instances_root=harness.instances_root,
        repo_root=harness.repo.path, branch="main",
        merge_queue_db=str(harness.tmp / "demo" / ".mq.sqlite3"),
        state_dir=harness.state_dir, heartbeat_timeout=1.0)
    harness.engine = fresh
    assert fresh.settle(timeout=20)["settled"]
    view = fresh.release(rid)
    assert view["state"] == "succeeded"
    assert fresh.environment("staging")["stable_version"] == sha
    fresh.close()
    # Restore the harness-owned engine for teardown.
    harness.engine = fresh


def test_restore_covers_instance_that_never_applied_its_switch(harness):
    """A switch request was issued but the instance never reported back (it had
    not applied it yet).  Rollback still names it, and the higher-epoch restore
    command returns it straight to the pre-release version."""
    sha, baseline, _ = merged_candidate(harness.repo, harness.tmp)
    # Freeze i-2's agent so its switch command sits unapplied in the mailbox.
    harness.kill_instance("i-2")
    harness.set_health("i-1", unhealthy_versions=[sha])
    rid = harness.engine.start_release(
        environment="staging", commit=sha,
        batches=batches(["i-1", "i-2"], ["i-3", "i-4"]),
        request_key="never-applied")["release_id"]
    # i-1 fails; rollback issues a restore for i-2 even though its switch report
    # never arrived (its task is still pending).
    assert harness.wait_until(
        lambda: release_view(harness, rid)["phase"] == "rolling-back")
    restore_task = harness.db_one(
        "SELECT * FROM instance_tasks WHERE release_id=? AND instance='i-2'"
        " AND kind='restore'", (rid,))
    switch_task = harness.db_one(
        "SELECT * FROM instance_tasks WHERE release_id=? AND instance='i-2'"
        " AND kind='switch'", (rid,))
    assert restore_task is not None and switch_task["state"] == "pending"
    assert int(restore_task["epoch"]) > int(switch_task["epoch"])
    # i-2 never moved off the baseline while its agent was down.
    assert harness.observed_version("i-2") == baseline
    # Bring the agent back: it must apply only the higher-epoch restore and end
    # on the baseline, regardless of the unapplied switch command.
    harness.restart_instance("i-2")
    assert harness.engine.settle(timeout=20)["settled"]
    view = release_view(harness, rid)
    assert view["state"] == "failed"
    assert view["awaiting_restore"] == []
    assert harness.observed_version("i-2") == baseline


def test_rollback_survives_service_restart_and_lost_instance(harness):
    """The release service dies during rollback while an instance is out of
    contact.  After both restart, the unfinished rollback resumes and ends
    only once every restore is confirmed."""
    sha, baseline, _ = merged_candidate(harness.repo, harness.tmp)
    harness.set_health("i-2", unhealthy_versions=[sha], restore_delay=0.6)
    rid = harness.engine.start_release(
        environment="staging", commit=sha,
        batches=batches(["i-1", "i-2"], ["i-3", "i-4"]),
        request_key="rb-crash")["release_id"]
    assert harness.wait_until(lambda: harness.observed_version("i-1") == sha)
    harness.kill_instance("i-1")
    assert harness.wait_until(lambda: harness.db_one(
        "SELECT 1 FROM instance_tasks WHERE release_id=? AND instance='i-2'"
        " AND kind='switch' AND state='unhealthy' LIMIT 1", (rid,)))
    assert harness.wait_until(
        lambda: release_view(harness, rid)["phase"] == "rolling-back")
    # Both the release service and the i-1 host are now down mid-rollback.
    harness.engine.close()
    from release.engine import ReleaseEngine as RE
    fresh = RE(
        harness.db_path, instances_root=harness.instances_root,
        repo_root=harness.repo.path, branch="main",
        merge_queue_db=str(harness.tmp / "demo" / ".mq.sqlite3"),
        state_dir=harness.state_dir, heartbeat_timeout=1.0)
    harness.engine = fresh
    # i-1 is still lost; the restarted service keeps showing it as restoring
    # and must not end the release.
    fresh.pump()
    view = fresh.release(rid)
    assert view["state"] == "running" and view["phase"] == "rolling-back"
    assert "i-1" in view["awaiting_restore"]
    # Bring the instance host back; its durable restore command (higher epoch)
    # is still in the mailbox and the re-emitted confirmation closes the loop.
    harness.restart_instance("i-1")
    assert fresh.settle(timeout=20)["settled"]
    view = fresh.release(rid)
    assert view["state"] == "failed"
    assert view["awaiting_restore"] == []
    assert harness.observed_version("i-1") == baseline
    assert harness.observed_version("i-2") == baseline


def test_agent_restart_after_switch_reemits_lost_reports(harness):
    sha, baseline, _ = merged_candidate(harness.repo, harness.tmp)
    rid = harness.engine.start_release(
        environment="staging", commit=sha,
        batches=batches(["i-1"], ["i-2", "i-3", "i-4"]),
        request_key="agent-crash")["release_id"]
    # Kill i-1 immediately after the switch lands but before (or just as) the
    # health report is produced.
    assert harness.wait_until(lambda: harness.observed_version("i-1") == sha)
    harness.kill_instance("i-1")
    time.sleep(0.2)
    harness.restart_instance("i-1")
    assert harness.engine.settle(timeout=20)["settled"]
    view = release_view(harness, rid)
    assert view["state"] == "succeeded"
    # The durable current.json survived the process death.
    assert harness.observed_version("i-1") == sha


def test_old_batch_reports_cannot_pass_the_current_batch(harness):
    sha, baseline, _ = merged_candidate(harness.repo, harness.tmp)
    rid = harness.engine.start_release(
        environment="staging", commit=sha,
        batches=batches(["i-1"], ["i-2"], ["i-3"], ["i-4"]),
        request_key="old-reports")["release_id"]
    assert harness.engine.settle(timeout=20)["settled"]
    view = release_view(harness, rid)
    assert view["state"] == "succeeded"
    # Re-inject a duplicated, old health report for batch 0's token.  It must be
    # recorded but never alter any task or the finished release.
    old = harness.db_one(
        "SELECT * FROM instance_tasks WHERE instance='i-1' AND kind='switch'")
    import json as _json
    report_dir = Path(harness.supervisor.dir_of("staging", "i-1"), "reports")
    before = len(list(report_dir.glob("*.json")))
    payload = {
        "token": old["token"], "release_id": rid, "environment": "staging",
        "instance": "i-1", "epoch": old["epoch"], "kind": "switch",
        "target": sha, "phase": "health", "ok": True, "detail": "duplicate replay",
        "version": sha, "reported_at": time.time()}
    (report_dir / f"replay-{time.time_ns()}.json").write_text(
        _json.dumps(payload, sort_keys=True))
    harness.engine.pump()
    assert len(list(report_dir.glob("*.json"))) == before + 1
    assert release_view(harness, rid)["state"] == "succeeded"
    task = harness.db_one(
        "SELECT * FROM instance_tasks WHERE id=?", (old["id"],))
    assert task["state"] == "healthy"
