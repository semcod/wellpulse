"""Bidirectional references between case histories, private cards and Planfile."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from importlib.metadata import version
from pathlib import Path

from planfile import Planfile
from planfile.proposals import admit
from wellmanifest_live.operations.check import REASONS, canonical, digest

from .observation import TEXT
from .store import PulseError, ensure

LIVE = "https://github.com/wellmanifest/live/blob/68909afe117c45e15ffe0fd77de28e3aeec58f5c"
DECISION_SCHEMA = "semcod.wellpulse/review/v1"


def write(path: Path, raw: bytes):
    """Render a derived projection atomically, without following a symlink."""
    ensure(not path.parent.is_symlink() and not path.is_symlink(), "unsafe_output")
    path.parent.mkdir(mode=0o700, exist_ok=True)
    ensure(
        path.parent.is_dir() and not path.parent.stat().st_mode & 0o077, "unsafe_output_directory"
    )
    stage = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
            stage = Path(out.name)
            out.write(raw)
            out.flush()
            os.fsync(out.fileno())
        os.replace(stage, path)
    finally:
        if stage:
            stage.unlink(missing_ok=True)


def _plan(pulse, *, create=False):
    root = pulse.root
    queue = root / ".planfile"
    ensure(not queue.is_symlink(), "unsafe_planfile")
    ensure(create or queue.exists(), "missing_planfile")
    if queue.exists():
        ensure(
            queue.is_dir() and not any(p.is_symlink() for p in queue.rglob("*")), "unsafe_planfile"
        )
    return Planfile(str(root))


def proposal(row, catalog):
    """A proposal carries no grant, tool instruction, queue or executor."""
    cid = row["case_id"]
    rule = catalog.rules[row["signal"]]
    key = "wellpulse:" + cid
    path = "cases/" + cid + ".md"
    return {
        "schema": "planfile.ticket-proposal.v1",
        "dedupe_key": key,
        "proposal_id": key,
        "name": f"[{row['code']}] {rule['summary']} ({cid[:10]})",
        "description": "\n\n".join(
            [
                rule["summary"],
                rule["action"],
                f"[Case]({row['card']}) · [Private card]({path}) · [Runbook]({LIVE}/{row['runbook']})",
                f"Review episode {row['episode']}. Evidence SHA-256 {row['evidence_sha256']}.",
                "Acknowledge, correct or reject this diagnosis with separate evidence.",
            ]
        ),
        "priority": {"WARNING": "normal", "ERROR": "high", "CRITICAL": "critical"}[row["severity"]],
        "labels": ["wellpulse", "needs-human", row["category"], row["signal"]],
        "source": {
            "tool": "wellpulse",
            "tool_version": version("wellpulse"),
            "finding_id": cid,
            "artifact_digest": "sha256:" + row["evidence_sha256"],
        },
        "evidence_refs": [row["card"], "artifact:sha256:" + row["evidence_sha256"]],
        "acceptance_criteria": [
            rule["action"],
            "Record an evidence-backed verdict in the linked case.",
        ],
    }


def _binding(row, ticket):
    cid = row["case_id"]
    ensure(ticket is not None, "ticket_missing")
    source = ticket.source
    ensure(
        source
        and source.tool == "wellpulse"
        and source.context.get("finding_id") == cid
        and source.context.get("artifact_digest") == "sha256:" + row["evidence_sha256"]
        and row["card"] in source.context.get("evidence_refs", [])
        and "dedupe:wellpulse:" + cid in ticket.labels
        and row["card"] in ticket.description
        and ("cases/" + cid + ".md") in ticket.description
        and f"{LIVE}/{row['runbook']}" in ticket.description,
        "ticket_link_drift",
    )
    status = ticket.status.value
    state = status if status in {"done", "canceled", "failed", "blocked"} else "active"
    return {"id": ticket.id, "link": "planfile://ticket/" + ticket.id, "state": state}


def _link(pulse, db, row, by_label):
    cid = row["case_id"]
    if row["ticket"]:
        ensure(len(by_label.get("dedupe:wellpulse:" + cid, [])) == 1, "missing_or_duplicate_ticket")
        ticket = db.get_ticket(row["ticket"]["id"], repair_index=False)
    else:
        # Planfile reuses live keys only. Recover a completed ticket as well after a crash.
        candidates = by_label.get("dedupe:wellpulse:" + cid, [])
        ensure(len(candidates) <= 1, "ambiguous_ticket")
        if candidates:
            ticket = candidates[0]
        else:
            receipt = admit(db, [proposal(row, pulse.catalog)], ready=False, limit=1)
            ensure(receipt["review_required"] and len(receipt["receipts"]) == 1, "missing_receipt")
            ticket = db.get_ticket(receipt["receipts"][0]["ticket_id"], repair_index=False)
            ensure(ticket and "needs-human" in ticket.labels, "unreviewed_ticket")
    current = _binding(row, ticket)
    if row["ticket"] != current:
        row = pulse._revise(cid, ticket=current)
        at = (
            int(ticket.updated_at.timestamp() * 1e6)
            if current["state"] in {"done", "canceled"}
            else None
        )
        pulse.db.execute("UPDATE cases SET terminal_us=? WHERE cid=?", (at, cid))
    next_binding = _projection(pulse, row, ticket)
    key = "binding:" + cid
    if next_binding != pulse.cursor(key):
        pulse.db.execute(
            "INSERT OR REPLACE INTO cursors VALUES(?,?)", (key, canonical(next_binding))
        )
        pulse.db.execute("UPDATE cases SET dirty=1 WHERE cid=?", (cid,))
    return ticket, row


def _projection(pulse, row, ticket):
    """Treat the completion result as an unsigned draft, allowing only decision fields."""
    sprint = ticket.sprint
    ensure(
        isinstance(sprint, str) and re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9._-]{0,99}", sprint),
        "invalid_sprint",
    )
    value = {"sprint": sprint, "suggested": None}
    result = ticket.outputs.result if ticket.outputs else None
    if row["review"] or row["ticket"]["state"] != "done" or not isinstance(result, dict):
        return value
    if result.get("schema") != DECISION_SCHEMA:
        return value
    previous = pulse.records(row["case_id"])[-2]
    base = template(previous)
    if (
        set(result) != set(base)
        or any(result[k] != base[k] for k in ("case", "ticket", "previous_sha256", "reviewer"))
        or not isinstance(result["verdict"], str)
        or result["verdict"] not in REASONS
        or not isinstance(result["evidence_sha256"], str)
        or not re.fullmatch("[0-9a-f]{64}", result["evidence_sha256"])
        or result["evidence_sha256"] == row["evidence_sha256"]
    ):
        value["suggested"] = "invalid"
        return value
    corrected = result["corrected_signal"]
    if result["verdict"] == "corrected":
        if (
            not isinstance(corrected, str)
            or corrected not in pulse.catalog.rules
            or corrected == row["signal"]
        ):
            value["suggested"] = "invalid"
            return value
    elif corrected is not None:
        value["suggested"] = "invalid"
        return value
    value["suggested"] = {k: result[k] for k in ("verdict", "corrected_signal", "evidence_sha256")}
    return value


def template(row):
    return {
        "schema": DECISION_SCHEMA,
        "case": row["card"],
        "ticket": (row["ticket"] or {}).get("link"),
        "previous_sha256": digest(row),
        "verdict": None,
        "corrected_signal": None,
        "evidence_sha256": None,
        "reviewer": None,
    }


def _draft(pulse, row):
    draft = template(row)
    binding = pulse.cursor("binding:" + row["case_id"])
    if binding and isinstance(binding["suggested"], dict) and not row["review"]:
        draft.update(binding["suggested"])
    return (json.dumps(draft, indent=2) + "\n").encode()


def _note(row):
    verdict = row["review"]
    return (
        f"Wellpulse review {row['revision']} · {verdict['verdict']} · "
        f"{verdict['corrected_signal'] or row['signal']} · "
        f"[Case]({row['card']}) · evidence {verdict['evidence_sha256']} · revision {digest(row)}"
    )


def _send_notes(pulse, db, ticket, row):
    cid = row["case_id"]
    todo = pulse.db.execute(
        "SELECT revision FROM notes WHERE cid=? ORDER BY revision", (cid,)
    ).fetchall()
    for entry in todo:
        note = _note(pulse.records(cid)[entry[0] - 1])
        if not ticket.outputs or note not in ticket.outputs.notes:
            ticket = db.add_ticket_note(ticket.id, note, actor="service:wellpulse")
        _binding(row, ticket)
        ensure(ticket.outputs and note in ticket.outputs.notes, "ticket_note_missing")
        pulse.db.execute("DELETE FROM notes WHERE cid=? AND revision=?", (cid, entry[0]))
    return len(todo)


def _card(pulse, row, hits):
    cid = row["case_id"]
    spec = pulse.catalog.rules[row["signal"]]
    review = row["review"]
    case = [
        f"# {row['code']} — {spec['summary']}",
        "",
        f"[Case]({row['card']}) · [Runbook]({LIVE}/{row['runbook']})",
    ]
    if row["ticket"]:
        item = row["ticket"]
        case.append(f"[{item['id']}]({item['link']}) · {item['state']}")
        binding = pulse.cursor("binding:" + cid)
        ensure(binding, "missing_binding")
        case.append(f"[Local sprint](../.planfile/sprints/{binding['sprint']}.yaml)")
        if not review and binding["suggested"]:
            if binding["suggested"] == "invalid":
                case.append("Ticket result rejected. Check the revision and the evidence.")
            else:
                case.append(
                    f"Unverified ticket suggestion · {binding['suggested']['verdict']}. Review the draft."
                )
    observed = pulse.observation(cid)
    details = []
    if observed["outcome"]:
        details.append(f"- Reported outcome `{observed['outcome']}` in the first record")
    if observed["basis"] in TEXT:
        details.append("- Adviser input from the first observation · " + TEXT[observed["basis"]])
    elif observed["basis"] == "catalog":
        details.append("- Adviser input from the catalog description of the proposed signal")
    case += [
        "",
        "## Observation",
        "",
        f"- {row['source']} · {row['category']} · {row['severity']}",
        f"- Original signal {row['signal']} · episode {row['episode']} · observations {hits}",
        f"- First observation in UTC microseconds {row['observed_at_us']}",
        f"- Evidence SHA-256 {row['evidence_sha256']}",
        *details,
        "",
        "## Proposed explanation",
        "",
        f"Possible cause `{spec['cause']}`. {spec['action']}",
        "",
        "## Model opinions",
        "",
    ]
    if not row["opinions"]:
        case.append("No model opinion recorded.")
    for vote in row["opinions"]:
        suggestion = vote["suggestion"]
        body = pulse.catalog.rules[suggestion]["summary"] if suggestion else "No usable response."
        case.append(f"- {vote['model']} · {vote['status']} · {body}")
    case += ["", "## Review", ""]
    if review:
        case += [
            f"{review['verdict']} · {review['reviewer']} · {review['reason']}",
            "",
            f"Verification SHA-256 {review['evidence_sha256']}",
        ]
        if review["corrected_signal"]:
            rule = pulse.catalog.rules[review["corrected_signal"]]
            case += [
                "",
                f"Corrected to `{review['corrected_signal']}`. {rule['summary']} {rule['action']}",
            ]
        if review["verdict"] in ("corrected", "false_positive"):
            case += ["", "Add a synthetic regression pair before changing the detector."]
    else:
        case.append("Unverified. Ticket completion alone cannot confirm the diagnosis.")
    case += [
        "",
        f"Revision {row['revision']} · SHA-256 {digest(row)}",
        "",
        f"[Review template](../reviews/{cid}.{row['revision']}.json) · [History](../history/{cid}.json)",
        "",
        "Copy the template before editing it. Apply with independent evidence through Wellpulse.",
        "This card is generated. Preserve manual conclusions in a reviewed revision.",
        "",
    ]
    return "\n".join(case).encode()


def _render(pulse, row):
    cid = row["case_id"]
    case = pulse._row(cid)
    records = pulse.records(cid)
    pulse.catalog.verify(records)
    write(pulse.root / "history" / (cid + ".json"), canonical(records) + b"\n")
    draft = pulse.root / "reviews" / f"{cid}.{row['revision']}.json"
    ensure(not draft.is_symlink(), "unsafe_template")
    write(draft, _draft(pulse, row))
    write(pulse.root / "cases" / (cid + ".md"), _card(pulse, row, case["hits"]))
    pulse.db.execute("UPDATE cases SET dirty=0 WHERE cid=?", (cid,))


def sync(pulse, *, tickets, limit, linked_only=False):
    """An explicitly selected local queue. A partial failure leaves work pending."""
    ensure(type(limit) is int and 1 <= limit <= 10000, "invalid_sync_limit")
    stats = {"linked": 0, "rendered": 0, "notes": 0, "checked": 0, "failures": []}
    db = _plan(pulse, create=True) if tickets else None
    by_label = {}
    if db:
        for ticket in db.list_tickets(sprint="all"):
            for label in ticket.labels:
                if label.startswith("dedupe:wellpulse:"):
                    by_label.setdefault(label, []).append(ticket)
    # Rotate through clean links too. Closing a ticket does not require another event.
    with pulse.transaction():
        key = "refresh" if linked_only else "sync"
        last = pulse.cursor(key) or ""
        candidates = pulse.db.execute(
            """SELECT cid FROM cases WHERE (dirty=1 OR ?) AND (ticket IS NOT NULL OR ?) ORDER BY
               CASE WHEN cid>? THEN 0 ELSE 1 END, cid LIMIT ?""",
            (int(tickets), int(not linked_only), last, limit),
        ).fetchall()
    for (cid,) in candidates:
        try:
            with pulse.transaction():
                row = pulse.record(cid)
                ticket = None
                wanted = row["ticket"] is None
                if db:
                    ticket, row = _link(pulse, db, row, by_label)
                    count = _send_notes(pulse, db, ticket, row)
                else:
                    count = 0
                dirty = bool(pulse._row(cid)["dirty"])
                if dirty:
                    _render(pulse, row)
            stats["linked"] += int(bool(db) and wanted)
            stats["notes"] += count
            stats["rendered"] += int(dirty)
            stats["checked"] += 1
        except Exception as exc:  # noqa: BLE001 - prevent raw tool output from crossing this boundary
            code = str(exc) if isinstance(exc, PulseError) else "sync_failed"
            stats["failures"].append({"case": cid, "code": code})
        with pulse.transaction():
            pulse.db.execute("INSERT OR REPLACE INTO cursors VALUES(?,?)", (key, canonical(cid)))
    return stats


def verify_link(pulse, row):
    ensure(row["ticket"], "ticket_missing")
    cid = row["case_id"]
    db = _plan(pulse)
    ticket = db.get_ticket(row["ticket"]["id"], repair_index=False)
    ensure(_binding(row, ticket) == row["ticket"], "ticket_state_drift")
    case = pulse._row(cid)
    card = pulse.root / "cases" / (cid + ".md")
    history = pulse.root / "history" / (cid + ".json")
    ensure(
        not card.is_symlink() and not history.is_symlink() and card.is_file() and history.is_file(),
        "card_missing",
    )
    ensure(_projection(pulse, row, ticket) == pulse.cursor("binding:" + cid), "ticket_result_drift")
    ensure(not case["dirty"] and card.read_bytes() == _card(pulse, row, case["hits"]), "card_drift")
    draft = pulse.root / "reviews" / f"{cid}.{row['revision']}.json"
    ensure(
        draft.is_file() and not draft.is_symlink() and draft.read_bytes() == _draft(pulse, row),
        "template_drift",
    )
    records = pulse.records(cid)
    ensure(history.read_bytes() == canonical(records) + b"\n", "history_drift")
    for item in records:
        if item["review"] and (
            item["revision"] == 1 or item["review"] != records[item["revision"] - 2]["review"]
        ):
            ensure(ticket.outputs and _note(item) in ticket.outputs.notes, "review_note_missing")


def review(pulse, request, evidence):
    """An operator explicitly imports a version-bound edit. Models cannot call this path."""
    ensure(
        isinstance(request, dict) and type(evidence) is bytes and evidence.strip(),
        "review_evidence_required",
    )
    ensure(len(evidence) <= 8_388_608, "review_evidence_too_large")
    ensure(isinstance(request.get("case"), str), "invalid_review")
    cid = pulse.resolve(request["case"])
    with pulse.transaction():
        row = pulse.record(cid)
        expected = template(row)
        ensure(row["ticket"] and set(request) == set(expected), "invalid_review")
        for key in ("schema", "case", "ticket", "previous_sha256"):
            ensure(request[key] == expected[key], "stale_or_wrong_review")
        ticket = _plan(pulse).get_ticket(row["ticket"]["id"], repair_index=False)
        ensure(_binding(row, ticket) == row["ticket"], "sync_before_review")
        receipt = hashlib.sha256(evidence).hexdigest()
        ensure(request["evidence_sha256"] == receipt, "review_evidence_mismatch")
        verdict = request["verdict"]
        ensure(isinstance(verdict, str) and verdict in REASONS, "invalid_verdict")
        feedback = {
            "verdict": verdict,
            "reason": REASONS[verdict],
            "corrected_signal": request["corrected_signal"],
            "evidence_sha256": receipt,
            "reviewer": request["reviewer"],
        }
        ensure(
            all((v["review"] or {}).get("evidence_sha256") != receipt for v in pulse.records(cid)),
            "reused_review_evidence",
        )
        return pulse._revise(cid, review=feedback)
