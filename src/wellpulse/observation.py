"""Closed observations for the adviser. Never interpolate caller text into a prompt."""

import re

from wellmanifest_live.operations.check import canonical, digest

# These tokens identify factual cues in the first event, before asking for a label.
# The same menu is used for every cue, including a failure and its downstream block.
OPTIONS = ("operation_blocked", "verification_failed", "operation_failed")
TEXT = {
    "review_wait": "A review is waiting for required checks. They have not cleared the review to proceed.",
    "check_failed": "A verification service reported an unsuccessful check.",
    "task_wait": "An operation could not proceed. Its recorded outcome says it was blocked.",
    "task_canceled": "The requested operation was canceled.",
    "task_failed": "A worker reported that the requested operation failed.",
}
OUTCOMES = (None, "failed", "blocked", "canceled")
BASES = ("catalog", *TEXT)


def checksum(cid, evidence, basis, outcome):
    """Bind the cue to the first evidence and the exact fixed vocabulary in use."""
    return digest(
        ["wellpulse/observation/v1", cid, evidence, basis, outcome, TEXT.get(basis), OPTIONS]
    )


def evaluation_outcome(who, activity, route, status, metadata):
    """URTLog maps failed, blocked and canceled operation evaluations to failed."""
    if (
        who == "operation-evaluator"
        and activity == "log"
        and route == "proc://uritime/urtlog/evaluate-operation"
        and status == "failed"
        and metadata.get("schema") == "uritime.urtlog.operation-evaluation/v1"
        and metadata.get("outcome") in OUTCOMES
    ):
        return metadata.get("outcome")
    return None


def deferred_planfile_cycle(record, metadata):
    """Match the daemon's deferred queue read without guessing the exception."""
    uri = record.get("uri")
    deferred = {
        "daemon_status": "deferred_planfile_busy",
        "applied": "0",
        "evaluated": "0",
        "in_flight": "-1",
    }
    return (
        record.get("kind") == "log"
        and record.get("log_type") == "lifecycle"
        and record.get("stage") == "completed"
        and record.get("status") == "degraded"
        and isinstance(uri, dict)
        and uri.get("raw") == "proc://subactor/process-envelope/daemon-cycle"
        and "at_us" in record.get("urt", {})
        and record.get("inputs") == []
        and record.get("outputs") == []
        and metadata == deferred
    )


def _single_reference(items, role, urn):
    return (
        isinstance(items, list)
        and len(items) == 1
        and isinstance(items[0], dict)
        and items[0].get("role") == role
        and items[0].get("urn") == urn
        and items[0].get("planned", False) is False
    )


def foreign_lease_wait(record, metadata):
    """Validate a blocked repair evaluation whose broad failure label includes lease waits."""
    uri = record.get("uri")
    repo = record.get("repository")
    owner = record.get("owner_principal")
    subject = metadata.get("subject_event_id")
    reason = metadata.get("reason_code")
    if not (
        record.get("stage") == "completed"
        and "at_us" in record.get("urt", {})
        and record.get("log_type") == "audit"
        and record.get("status") == "failed"
        and record.get("actor") == "heyasa-orchestrator"
        and isinstance(uri, dict)
        and uri.get("raw") == "proc://uritime/urtlog/evaluate-operation"
        and isinstance(repo, str)
        and repo.strip()
        and isinstance(owner, str)
        and owner.strip()
        and isinstance(subject, str)
        and re.fullmatch(r"heyasa-repair-[0-9a-f]{16}", subject)
        and record.get("causation_id") == record.get("run_id") == subject
        and isinstance(reason, str)
        and re.fullmatch(r"pr-[1-9][0-9]*:BLOCKED_(?:POLICY_DISABLED_)?FOREIGN_LEASE", reason)
    ):
        return False

    # URTLog v1 normalizes timestamp-shaped numbers before computing the failure fingerprint.
    normalized = re.sub(r"\b[0-9]{9,13}\b", "<epoch>", reason.lower())
    target = "urn:heyasa:repair:" + subject.removeprefix("heyasa-repair-")
    fingerprint = digest([repo.strip().lower(), target, "state_corruption", normalized])[:24]
    identity = {
        "subject_event_id": subject,
        "target_urn": target,
        "repository": repo,
        "executor": "heyasa:self-repair",
        "outcome": "blocked",
        "failure_class": "state_corruption",
        "failure_fingerprint": fingerprint,
    }
    # Keep contradictory or extended reports on the ordinary classification path.
    expected = {
        **identity,
        "schema": "uritime.urtlog.operation-evaluation/v1",
        "reason_code": reason,
        "duration_ms": 0.0,
        "progress_delta": 0,
        "state_clean": True,
        "diagnosis_accurate": None,
        "score": 35,
        "next_action": "run_deterministic_repair",
    }
    # Canonical JSON distinguishes false from zero and true from one.
    if canonical(metadata) != canonical(expected):
        return False
    ref = digest(dict(identity, owner_principal=owner, actor=record["actor"]))[:32]
    return (
        record.get("event_id") == f"eval-{ref}"
        and _single_reference(record.get("inputs"), "target", target)
        and _single_reference(record.get("outputs"), "evaluation", f"urn:uritime:evaluation:{ref}")
    )


def reconciliation_blocked(record, route, metadata, at):
    """Match the Validator's completed URTLog report, including its bound output.

    The digest checks consistency. It cannot authenticate the writer.
    """
    if not (
        record.get("kind") == "log"
        and record.get("status") == "failed"
        and record.get("stage") == "completed"
        and route == "proc://subactor/validator-agent/local-reconcile-blocked"
        and metadata.get("reconcile_status") == "blocked"
        and isinstance(record.get("repository"), str)
        and record["repository"]
        and record["repository"] == metadata.get("repository")
        and isinstance(record.get("outputs"), list)
    ):
        return False
    results = [
        item
        for item in record["outputs"]
        if isinstance(item, dict) and item.get("role") == "reconcile_outcome"
    ]
    pin = digest(metadata)
    return (
        len(results) == 1
        and record.get("event_id") == f"val-rec-{pin[:12]}-{at}"
        and results[0].get("urn") == "urn:uritime:validator:reconcile:blocked"
        and results[0].get("digest") == "ni:///sha-256;" + pin
    )


def select(who, activity, status, failure, outcome, waiting, signal):
    """Only attempt a three-way classification when the observation supports one."""
    if signal not in OPTIONS or failure not in ("", "none", "unknown"):
        return "catalog"
    if waiting:
        return "review_wait"
    if status in ("canceled", "cancelled") or outcome == "canceled":
        return "task_canceled"
    if status == "blocked" or outcome == "blocked":
        return "task_wait"
    if status in ("failed", "error"):
        if who == "validator-agent":
            return "catalog"
        if who == "onedev-agent":
            return "check_failed"
        if activity == "log" and (who != "operation-evaluator" or outcome == "failed"):
            return "task_failed"
    return "catalog"
