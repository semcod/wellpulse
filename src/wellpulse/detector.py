"""Classify untrusted observations. Retain digests and a closed vocabulary only."""

from __future__ import annotations

import hashlib
import json
import re
import time
from dataclasses import dataclass

from wellmanifest_live.operations.check import canonical, digest

from .observation import (
    deferred_planfile_cycle,
    evaluation_outcome,
    foreign_lease_wait,
    reconciliation_blocked,
    select,
)

BUS = "uritime.uribus.record/v1"
URT = "uritime.urtlog.record/v2"
AUDIT = "uritime.uribus.continuous-audit/v1"
ENVELOPE = "uritime.uribus/v1"
MAX_EVENT_BYTES = 1_048_576
MAX_TIME = 9_007_199_254_740_991
OBSERVERS = {"uribus", "urtlog", "welllint", "monag", "reflex", "diagit"}
AUDIT_SIGNALS = {
    "ERROR_RATE_SPIKE": "error_spike",
    "TRAFFIC_STORM_SURGE": "traffic_surge",
    "ELEVATED_URI_CONCENTRATION": "traffic_surge",
    "PERSISTENT_URI_FAILURE_CLUSTER": "persistent_failure",
    "SCHEMA_DRIFT_CLUSTERING": "schema_drift",
    "PERSISTENT_LONG_TERM_DEGRADATION": "persistent_failure",
}
CLASSES = {
    "transient_infra": "dependency_unavailable",
    "policy_conflict": "policy_violation",
    "auth_or_quota": "permission_denied",
    "env_drift": "version_drift",
    "code_defect": "operation_failed",
    "state_corruption": "state_corruption",
}
QUIET = {"succeeded", "completed", "ok", "started", "planned", "accepted", "resolved", "skipped"}
BAD = {"failed", "error", "blocked", "canceled", "cancelled", "timeout", "unknown", "rejected"}


def now_us() -> int:
    return time.time_ns() // 1000


@dataclass(frozen=True)
class Event:
    """One idempotency key and one optional diagnosis. No raw fields or URLs."""

    identity: str
    evidence: str
    at_us: int
    source: str
    signature: str
    signal: str | None
    basis: str = "catalog"
    outcome: str | None = None


def _unique(items):
    output = {}
    for key, value in items:
        if key in output:
            raise ValueError("duplicate key")
        output[key] = value
    return output


def load(raw: bytes):
    if len(raw) > MAX_EVENT_BYTES:
        raise ValueError("oversized event")

    def invalid_number(_):
        raise ValueError("invalid number")

    return json.loads(raw.decode("utf-8"), object_pairs_hook=_unique, parse_constant=invalid_number)


def invalid(evidence, at_us):
    return Event(
        digest(["invalid", evidence]),
        evidence,
        at_us,
        "system",
        digest(["wellpulse", "event_invalid"]),
        "event_invalid",
    )


def _string(value):
    return value if isinstance(value, str) else ""


def _signal(source, status, code, failure):
    # A transport success and an evaluation failure are different observations.
    if status in QUIET:
        return None
    if status not in BAD or status == "unknown":
        return "event_invalid"
    if status in {"blocked", "canceled", "cancelled"}:
        return "operation_blocked"
    if status == "timeout" or re.search(r"TIMEOUT|DEADLINE|TIMED_OUT", code):
        return "execution_timeout"
    if code in {"DSL-DIGEST", "REG-STALE", "REG-EXTRA"} or "DIGEST_MISMATCH" in code:
        return "artifact_digest"
    if code in {"PKG-VERSION", "PKG-NPM", "PKG-UV", "PKG-CARGO"} or "VERSION_DRIFT" in code:
        return "version_drift"
    if source == "oqllm" and code == "PILOT_MISMATCH":
        return "diagnosis_conflict"
    if code.startswith(("GOV-", "CI-", "PKG-")):
        return "missing_governance"
    if code.startswith(("STD-", "POLICY-", "DSL-", "REG-")):
        return "policy_violation"
    if failure in CLASSES:
        return CLASSES[failure]
    if source in {"onedev-agent", "validator-agent"}:
        return "verification_failed"
    if code in {"UPSTREAM_ERROR", "DISCOVERY_UNREACHABLE", "SERVICE_UNAVAILABLE"}:
        return "dependency_unavailable"
    if code in {"PR_REFUSAL_STORM", "CI_BLOCKED_STALL"}:
        return "persistent_failure"
    return "operation_failed"


def detect(raw: dict | bytes | str, *, received_at_us: int | None = None) -> list[Event]:
    """Accept stream records, archive wrappers, URI Bus replies and continuous audits."""
    return _detect(raw, received_at_us, None)


def _detect(raw, received_at_us, tutorial):
    received = now_us() if received_at_us is None else received_at_us
    if type(received) is not int or not 1 <= received <= MAX_TIME:
        raise ValueError("invalid receipt time")
    if isinstance(raw, str):
        raw = raw.encode(errors="surrogatepass")
    fingerprint = hashlib.sha256(raw).hexdigest() if isinstance(raw, bytes) else digest("invalid")
    try:
        row = load(raw) if isinstance(raw, bytes) else raw
        if not isinstance(row, dict):
            raise TypeError
        if "record_json" in row and "schema" not in row:
            content = row["record_json"]
            row = load(content.encode()) if isinstance(content, str) else content
        if not isinstance(row, dict) or len(canonical(row)) > MAX_EVENT_BYTES:
            raise ValueError
        fingerprint = digest(row)
        kind = row.get("schema")
        if kind == AUDIT:
            return _audit(row, fingerprint, received)
        if kind not in {BUS, URT, ENVELOPE}:
            raise ValueError
        is_reply = kind == ENVELOPE
        who = _string(row.get("source")) or ("uribus" if is_reply else "urtlog")
        observer = who if who in OBSERVERS else "system"
        stamp = row.get("urt", {})
        meta = row.get("metadata", {})
        if not isinstance(stamp, dict) or not isinstance(meta, dict):
            raise TypeError
        at = stamp.get("at_us", row.get("at_us", received if is_reply else None))
        if type(at) is not int or not 1 <= at <= MAX_TIME:
            raise ValueError
        ident = (
            row.get("log_event_id") or row.get("command_id") if is_reply else row.get("event_id")
        )
        if not isinstance(ident, str) or not ident.strip() or len(ident) > 512:
            raise ValueError
        if is_reply:
            if type(row.get("ok")) is not bool:
                raise ValueError
            result = row.get("result")
            if isinstance(result, dict):
                meta = result
            status = "succeeded" if row["ok"] else "failed"
        else:
            status = _string(row.get("status")).lower()
        event_id = digest([kind, who, ident, None if is_reply else at])
        uri = row.get("uri")
        route = _string(uri.get("raw") if isinstance(uri, dict) else uri)
        route = route.split("?", 1)[0].split("#", 1)[0]
        activity = row.get("kind")
        if (
            (activity == "template" and status == "active")
            or (activity == "trigger" and status in {"armed", "fired"})
            or (
                activity == "contract"
                and status in {"proposed", "active", "superseded", "revoked", "expired"}
            )
            or (activity == "log" and status == "awaiting_human")
        ):
            status = "ok"
        if activity == "sensor" and status in {"alert", "critical"}:
            status = "failed"
        if (
            tutorial is not None
            and kind == URT
            and who == "cotutorial"
            and activity in ("sensor", "intent", "template")
            and tutorial.observe(row, at)
        ):
            status = "ok"
        if who == "wellpulse" or (route.startswith("proc://wellpulse/") and activity != "sensor"):
            return [Event(event_id, fingerprint, at, observer, "", None)]
        code = _string(
            meta.get("code")
            or meta.get("failure_code")
            or meta.get("reason_code")
            or meta.get("reason")
        ).upper()
        raw_failure = meta.get("failure_class", "")
        failure = _string(raw_failure)
        declared = evaluation_outcome(who, activity, route, status, meta)
        if kind == URT and who == "process-envelope" and deferred_planfile_cycle(row, meta):
            status = declared = "blocked"
        if (
            kind == URT
            and who == "validator-agent"
            and reconciliation_blocked(row, route, meta, at)
        ):
            declared = "blocked"
        outcome = _string(meta.get("outcome")).lower()
        if (
            outcome
            and status in QUIET
            and (who == "operation-evaluator" or route == "proc://uribus/eval/record")
        ):
            status = outcome
        if who == "welllint" and meta.get("state") == "absent":
            return [Event(event_id, fingerprint, at, observer, "", None)]
        # A failed reconciliation can report an upstream check blocking the review.
        # Keep the actual verifier's failure and any specific failure class intact.
        waiting = (
            who == "validator-agent"
            and status in {"failed", "error"}
            and code == "CI_BLOCKED"
            and _string(meta.get("reason")).lower() == "ci_blocked"
            and _string(meta.get("reconcile_status")).lower() == "blocked"
            and raw_failure == ""
        )
        if waiting:
            status = "blocked"
        signal = _signal(who, status, code, failure)
        if (
            declared in ("blocked", "canceled")
            and signal in ("operation_failed", "verification_failed")
            and raw_failure in ("", "none", "unknown")
        ):
            signal = "operation_blocked"
        if (
            kind == URT
            and declared == "blocked"
            and signal == "state_corruption"
            and foreign_lease_wait(row, meta)
        ):
            signal, basis = "operation_blocked", "task_wait"
        else:
            basis = select(who, activity, status, raw_failure, declared, waiting, signal)
        repo = _string(row.get("repository") or meta.get("repository"))
        # Ignore volatile attempts, run IDs and Git revisions when grouping an episode.
        detail = (
            meta.get("finding_id") or meta.get("failure_fingerprint") or meta.get("fingerprint")
        )
        stable = detail or meta.get("target_urn") or meta.get("pull_request") or route
        signature = digest([who, repo, signal, code, failure, stable])
        return [Event(event_id, fingerprint, at, observer, signature, signal, basis, declared)]
    except (ValueError, KeyError, TypeError, RecursionError, OverflowError):
        return [invalid(fingerprint, received)]


def _audit(row, evidence, received):
    anomalies = row["anomalies"]
    if not isinstance(anomalies, list) or len(anomalies) > 64:
        raise ValueError
    at = row.get("at_us", received)
    if type(at) is not int or not 1 <= at <= MAX_TIME:
        raise ValueError
    output = []
    for item in anomalies:
        if not isinstance(item, dict):
            raise TypeError
        code = item["code"]
        signal = AUDIT_SIGNALS.get(code, "event_invalid")
        location = _string(item.get("uri")).split("?")[0].split("#")[0]
        key = digest(["continuous-audit", row.get("scope_prefix"), code, location])
        output.append(Event(digest([key, evidence]), evidence, at, "uribus", key, signal))
    return output or [Event(evidence, evidence, at, "uribus", "", None)]
