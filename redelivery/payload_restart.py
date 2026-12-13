"""Reopen the same durable payload store in independent child processes."""
import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from .payload import CHANGED, EVENT_ID, ORIGINAL, _submit_concurrently, initialize, stored_jobs, stored_payloads, submit

PAYLOADS = {"original": ORIGINAL, "changed": CHANGED}
UNACKED_VARIANT = "original-unacked"
UNACKED_EXIT = 17


def _run_worker(database, variant, event_id=EVENT_ID):
    try:
        result = subprocess.run(
            [sys.executable, "-m", "redelivery.payload_restart", "--worker", str(database), variant, event_id],
            capture_output=True, encoding="utf-8", timeout=10,
        )
    except subprocess.TimeoutExpired as error:
        raise ValueError("payload worker did not finish within 10 seconds") from error
    if variant == UNACKED_VARIANT:
        if result.returncode != UNACKED_EXIT or result.stdout:
            raise ValueError("payload worker did not exit at the injected post-commit point without a report")
        return "ack_unavailable"
    if result.returncode != 0:
        raise ValueError(f"payload worker exited with code {result.returncode}")
    data = json.loads(result.stdout)
    if not isinstance(data, dict) or data.get("decision") not in ("inserted", "replayed", "payload_mismatch"):
        raise ValueError("invalid payload worker report")
    return data["decision"]


def payload_restart_demo(*, confirm_original_replay=False, lose_first_ack=False):
    variants = [UNACKED_VARIANT if lose_first_ack else "original", "changed"]
    expected = ["ack_unavailable" if lose_first_ack else "inserted", "payload_mismatch"]
    if confirm_original_replay or lose_first_ack:
        variants.append("original")
        expected.append("replayed")
    decisions, persisted_counts, observations = [], [], []
    with TemporaryDirectory() as tmp:
        database = Path(tmp) / "payload.db"
        initialize(database)
        initial = len(stored_payloads(database, EVENT_ID))
        for variant in variants:
            decisions.append(_run_worker(database, variant))
            # The child has exited before the parent opens a fresh SQLite connection.
            rows = stored_payloads(database, EVENT_ID)
            persisted_counts.append(len(rows))
            observations.append(rows[0] if len(rows) == 1 else None)
    effects = [initial, *persisted_counts]
    passed = (initial == 0 and persisted_counts == [1] * len(variants) and decisions == expected
              and observations == [ORIGINAL] * len(variants))
    return {
        "mode": "payload_identity_restart", "event_id": EVENT_ID,
        "decisions": decisions, "effects": effects, "persisted_counts": persisted_counts,
        "stored_payloads": [value.decode("utf-8") if value is not None else None for value in observations],
        "verdict": "one_effect" if passed else "payload_contract_failed",
    }


def _post_race_replays(database, event_id, after):
    decisions, snapshots = {}, []
    for variant in PAYLOADS:
        decisions[variant] = _run_worker(database, variant, event_id)
        snapshots.append(stored_jobs(database))
    return {
        "decisions": decisions,
        "row_counts": [len(rows) for rows in snapshots],
        "rows_unchanged": all(rows == after for rows in snapshots),
    }


def payload_ack_loss_race(*, with_new_event=False, replay_new_event=False, conflict_new_event=False,
                          verify_post_race=False):
    if conflict_new_event and not replay_new_event:
        raise ValueError("conflicting new event requires two submissions")
    if replay_new_event and not with_new_event:
        raise ValueError("replaying the new event requires a new event")
    submissions = [(EVENT_ID, CHANGED), (EVENT_ID, ORIGINAL)]
    if with_new_event:
        new_submission = ("print-2", ORIGINAL)
        submissions.append(new_submission)
        if replay_new_event:
            submissions.append((new_submission[0], CHANGED) if conflict_new_event else new_submission)
    with TemporaryDirectory() as tmp:
        database = Path(tmp) / "payload.db"
        initialize(database)
        initial = stored_jobs(database)
        first_decision = _run_worker(database, UNACKED_VARIANT)
        committed = stored_jobs(database)
        decisions = _submit_concurrently(database, submissions)
        after = stored_jobs(database)
        followups = {}
        if verify_post_race:
            followups[EVENT_ID] = _post_race_replays(database, EVENT_ID, after)
            if with_new_event:
                followups[new_submission[0]] = _post_race_replays(database, new_submission[0], after)
    expected_first = [(EVENT_ID, ORIGINAL)]
    expected_after = expected_first + submissions[2:3]
    expected_new_decisions = ["inserted", "replayed"] if replay_new_event else ["inserted"] if with_new_event else []
    new_decisions = decisions[2:]
    if conflict_new_event:
        expected_new_decisions = ["inserted", "payload_mismatch"]
        expected_after = expected_first + [attempt for attempt, decision in zip(submissions[2:], new_decisions)
                                          if decision == "inserted"]
    passed = (not initial and first_decision == "ack_unavailable" and committed == expected_first
              and after == expected_after and decisions[:2] == ["payload_mismatch", "replayed"]
              and sorted(new_decisions) == expected_new_decisions)
    # The candidate that was inserted, not its submission order, determines the winner.
    for event_id, replay in followups.items():
        expected = {variant: "replayed" if (event_id, payload) in expected_after else "payload_mismatch"
                    for variant, payload in PAYLOADS.items()}
        if not replay["rows_unchanged"] or replay["decisions"] != expected:
            passed = False
    report = {
        "mode": "payload_ack_loss_race", "event_id": EVENT_ID,
        "first_decision": first_decision, "replay_decisions": dict(zip(("changed", "original"), decisions)),
        "effects": [len(initial), len(committed), len(after)],
        "stored_payloads": [next((data.decode("utf-8") for event, data in jobs if event == EVENT_ID), None)
                            for jobs in (committed, after)],
        "verdict": ("two_effects" if with_new_event else "one_effect") if passed else "payload_contract_failed",
    }
    if verify_post_race:
        report["post_race_replays"] = followups[EVENT_ID]
    if with_new_event:
        report["new_event"] = {"event_id": new_submission[0]}
        if verify_post_race:
            report["new_event"]["post_race_replays"] = followups[new_submission[0]]
        if replay_new_event:
            report["new_event"]["decisions"] = new_decisions
            if conflict_new_event:
                report["new_event"]["attempted_payloads"] = [payload.decode("utf-8") for _, payload in submissions[2:]]
        else:
            report["new_event"]["decision"] = new_decisions[0]
        report["persisted_jobs"] = [{"event_id": event, "payload": data.decode("utf-8")} for event, data in after]
    return report


if __name__ == "__main__":
    if (len(sys.argv) not in (4, 5) or sys.argv[1] != "--worker"
            or sys.argv[3] not in (*PAYLOADS, UNACKED_VARIANT)):
        raise SystemExit("This module is an internal payload-demo restart worker.")
    variant = sys.argv[3]
    event_id = sys.argv[4] if len(sys.argv) == 5 else EVENT_ID
    decision = submit(Path(sys.argv[2]), event_id, ORIGINAL if variant == UNACKED_VARIANT else PAYLOADS[variant])
    if variant == UNACKED_VARIANT and decision == "inserted":
        # submit() returns only after its SQLite transaction and connection have closed.
        os._exit(UNACKED_EXIT)
    print(json.dumps({"decision": decision}))
