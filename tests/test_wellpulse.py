"""Synthetic cases only. Provider boundaries never require credentials or network."""

import hashlib
import json
import sqlite3

import pytest
from planfile import Planfile
from wellmanifest_live.operations.check import Invalid, digest

from wellpulse import Pulse, PulseError, bridge, detect, provider
from wellpulse.__main__ import main
from wellpulse.detector import AUDIT, BUS, ENVELOPE, URT
from wellpulse.stream import read_jsonl, read_sqlite


def event(i=1, status="failed", kind="log", code="", source="welllint"):
    return {
        "schema": BUS,
        "urt": {"at_us": i},
        "uri": {"raw": "proc://test/task?do=private"},
        "source": source,
        "kind": kind,
        "event_id": f"id-{i}",
        "status": status,
        "metadata": {"code": code, "message": "never-copy-this-message"},
    }


@pytest.fixture
def pulse(tmp_path):
    with Pulse(tmp_path / "store") as p:
        yield p


@pytest.mark.parametrize(
    "kind,status,signal",
    [
        ("trigger", "armed", None),
        ("sensor", "alert", "operation_failed"),
        ("log", "failed", "operation_failed"),
        ("trigger", "fired", None),
        ("template", "active", None),
        ("log", "awaiting_human", None),
        ("log", "armed", "event_invalid"),
        ("log", "unknown", "event_invalid"),
        ("log", "canceled", "operation_blocked"),
        ("log", "timeout", "execution_timeout"),
        ("contract", "proposed", None),
        ("log", "started", None),
        ("log", "planned", None),
        ("log", "succeeded", None),
        ("sensor", "critical", "operation_failed"),
        ("log", "blocked", "operation_blocked"),
    ],
)
def test_reviewed_pairs_and_lifecycle(kind, status, signal):
    assert detect(event(status=status, kind=kind))[0].signal == signal


@pytest.mark.parametrize(
    "code,signal",
    [
        ("DSL-DIGEST", "artifact_digest"),
        ("PKG-VERSION", "version_drift"),
        ("STD-CI", "policy_violation"),
        ("DEADLINE_EXCEEDED", "execution_timeout"),
        ("PKG-WELLMAN", "missing_governance"),
        ("CI_BLOCKED_STALL", "persistent_failure"),
        ("SERVICE_UNAVAILABLE", "dependency_unavailable"),
    ],
)
def test_signals(code, signal):
    assert detect(event(code=code))[0].signal == signal


@pytest.mark.parametrize(
    "value",
    [
        b"",
        b'{"status":1,"status":2}',
        b"\xff",
        b"[" * 5000,
        b"x" * 1048577,
        {},
        None,
        [],
        {"schema": BUS, "event_id": "id", "urt": {"at_us": True}},
        dict(event(), metadata=[]),
        dict(event(), schema="wrong"),
        dict(event(), event_id=""),
    ],
)
def test_invalid_observations(value):
    assert detect(value)[0].signal == "event_invalid"


def test_compatible_formats():
    assert detect({"record_json": json.dumps(dict(event(), schema=URT))}) == detect(
        dict(event(), schema=URT)
    )
    reply = {
        "schema": ENVELOPE,
        "command_id": "synthetic",
        "ok": False,
        "result": {"code": "TIMEOUT"},
    }
    assert detect(reply)[0].signal == "execution_timeout"
    assert detect(dict(reply, ok=True))[0].signal is None
    evaluator = event(status="succeeded", source="operation-evaluator")
    evaluator["metadata"].update(outcome="failed", failure_class="auth_or_quota")
    assert detect(evaluator)[0].signal == "permission_denied"
    assert detect(event(source="wellpulse"))[0].signal is None
    assert detect(dict(event(), metadata={"state": "absent"}))[0].signal is None
    report = {
        "schema": AUDIT,
        "anomalies": [
            {"code": code}
            for code in (
                "ERROR_RATE_SPIKE",
                "TRAFFIC_STORM_SURGE",
                "SCHEMA_DRIFT_CLUSTERING",
                "UNFAMILIAR",
            )
        ],
    }
    assert [r.signal for r in detect(report)] == [
        "error_spike",
        "traffic_surge",
        "schema_drift",
        "event_invalid",
    ]


def test_replay_conflict_grouping_and_cursor(pulse):
    stats = pulse.feed(
        [event(), event(), event(2), dict(event(), status="started"), event(3, "succeeded")]
    )
    assert (
        stats["created"],
        stats["grouped"],
        stats["conflicts"],
        stats["replayed"],
        stats["quiet"],
    ) == (2, 1, 1, 1, 1)
    assert pulse.summary()["observations"] == 4
    with pytest.raises(PulseError, match="cursor_changed"):
        pulse.feed([event(4)], cursor=("unique", "stale", {}))
    assert pulse.summary()["observations"] == 4
    assert pulse.verify()["cases"] == 2
    assert pulse.sync()["rendered"] == 2
    assert not (pulse.root / ".planfile").exists()
    for path in pulse.root.rglob("*"):
        if path.is_file():
            assert b"never-copy-this-message" not in path.read_bytes()


def test_jsonl_follow_restart_rotation_and_partial(pulse, tmp_path):
    path = tmp_path / "events"

    def raw(i):
        return json.dumps(event(i)).encode() + b"\n"

    path.write_bytes(raw(1) + raw(2)[:10])
    assert read_jsonl(pulse, path)["inputs"] == 1
    with Pulse(pulse.root) as other:
        assert read_jsonl(other, path)["inputs"] == 0
        with path.open("ab") as out:
            out.write(raw(2)[10:])
        assert read_jsonl(other, path)["grouped"] == 1
    path.write_bytes(raw(3) + raw(4))
    assert read_jsonl(pulse, path, limit=1)["grouped"] == 1
    assert read_jsonl(pulse, path)["grouped"] == 1
    path.rename(path.with_suffix(".old"))
    path.write_bytes(raw(4) + b"x" * 1048600 + b"\n" + raw(5))
    result = read_jsonl(pulse, path)
    assert (result["replayed"], result["created"], result["grouped"]) == (1, 1, 1)
    assert pulse.verify()["cases"] == 2


def test_sqlite_readonly_and_rotation(pulse, tmp_path):
    path = tmp_path / "events.db"
    db = sqlite3.connect(path)
    db.execute("create table events(seq integer primary key,at_us integer,record_json text)")
    db.executemany(
        "insert into events values (?,?,?)", [(i, i, json.dumps(event(i))) for i in range(1, 4)]
    )
    db.commit()
    assert read_sqlite(pulse, path, limit=1, start_us=2)["created"] == 1
    assert read_sqlite(pulse, path, start_us=2)["grouped"] == 1
    assert read_sqlite(pulse, path, start_us=2)["inputs"] == 0
    assert db.execute("select count(*) from events").fetchone()[0] == 3
    db.execute("delete from events")
    db.execute("insert into events values(1,7,?)", (json.dumps(event(7)),))
    db.commit()
    db.close()
    assert read_sqlite(pulse, path, start_us=2)["grouped"] == 1


def open_case(pulse):
    pulse.feed([event()])
    assert pulse.sync(tickets=True)["linked"] == 1
    assert pulse.verify(links=True)["tickets"] == 1
    return pulse.record("PLF-001")


def decision(row, proof, verdict="confirmed", corrected=None):
    return dict(
        bridge.template(row),
        verdict=verdict,
        evidence_sha256=hashlib.sha256(proof).hexdigest(),
        corrected_signal=corrected,
    )


def test_closed_ticket_draft_review_note_replay_and_new_episode(pulse):
    row = open_case(pulse)
    queue = Planfile(str(pulse.root))
    tid = "PLF-001"
    assert queue.get_ticket(tid).status.value == "open"
    assert "needs-human" in queue.get_ticket(tid).labels
    proof = b"synthetic timeout evidence"
    answer = decision(row, proof, "corrected", "execution_timeout")
    queue.complete_ticket(tid, actor="agent:codex", result=answer)
    with pytest.raises(PulseError):
        pulse.verify(links=True)
    assert not pulse.sync(tickets=True)["failures"]
    closed = pulse.record(row["card"])
    assert closed["ticket"]["state"] == "done" and not closed["review"]
    cid = row["case_id"]
    draft = json.loads((pulse.root / "reviews" / f"{cid}.{closed['revision']}.json").read_bytes())
    assert draft["verdict"] == "corrected" and draft["reviewer"] is None
    draft["reviewer"] = "pilot"
    with pytest.raises(PulseError, match="review_evidence_mismatch"):
        pulse.review(draft, b"wrong")
    pulse.review(draft, proof)
    with pytest.raises(PulseError, match="stale"):
        pulse.review(draft, proof)
    assert pulse.summary()["pending_notes"] == 1
    pulse.sync()
    assert pulse.sync(tickets=True)["notes"] == 1
    assert pulse.sync(tickets=True)["notes"] == 0
    assert pulse.verify(links=True)["verdicts"] == {"corrected": 1}
    assert pulse.record("planfile://ticket/PLF-001") == pulse.record(row["card"])
    assert not pulse.assess(tid, event())["matched"]
    with pytest.raises(PulseError, match="wrong_or_ambiguous"):
        pulse.assess(tid, event(100))
    card = (pulse.root / "cases" / f"{cid}.md").read_text()
    stored = Planfile(str(pulse.root)).get_ticket(tid, repair_index=False)
    assert "execution_timeout" in card and stored.sprint + ".yaml" in card
    assert (pulse.root / ".planfile" / "sprints" / (stored.sprint + ".yaml")).is_file()
    late = pulse.feed([event(), event(2)])
    assert late["late"] == late["replayed"] == 1
    assert pulse.feed([event(int(stored.updated_at.timestamp() * 1e6) + 1000000)])["created"] == 1
    assert pulse.feed([event(3)])["late"] == 1
    assert pulse.sync(tickets=True)["linked"] == 1
    assert pulse.record("PLF-002")["episode"] == 2
    assert pulse.verify(links=True)["tickets"] == 2


def test_false_positive_and_review_revision(pulse):
    row = open_case(pulse)
    request = dict(decision(row, b"normal", "false_positive"), reviewer="pilot")
    with pytest.raises(PulseError):
        pulse.review(dict(request, ticket="planfile://ticket/PLF-002"), b"normal")
    reviewed = pulse.review(request, b"normal")
    assert next(iter(pulse.regression_cases()))["expect"] is None
    with pytest.raises(PulseError, match="reused"):
        pulse.review(dict(decision(reviewed, b"normal"), reviewer="pilot"), b"normal")
    newer = pulse.review(
        dict(decision(reviewed, b"further test", "inconclusive"), reviewer="operator"),
        b"further test",
    )
    assert newer["previous_sha256"] == digest(reviewed)
    assert not list(pulse.regression_cases())
    assert pulse.sync(tickets=True)["notes"] == 2
    assert pulse.verify(links=True)["verdicts"] == {"inconclusive": 1}


def test_outbox_recovers_after_planfile_success(pulse, monkeypatch):
    pulse.feed([event()])

    def crash(*args):
        raise OSError("private diagnostic detail")

    with monkeypatch.context() as patch:
        patch.setattr(bridge, "_render", crash)
        result = pulse.sync(tickets=True)
        assert result["failures"][0]["code"] == "sync_failed"
        assert "private" not in str(result)
    db = Planfile(str(pulse.root))
    db.complete_ticket("PLF-001", actor="agent:codex")
    assert pulse.sync(tickets=True)["linked"] == 1
    assert len(db.list_tickets(sprint="all")) == 1
    assert pulse.verify(links=True)["tickets"] == 1


def test_tampering_detected(pulse):
    row = open_case(pulse)
    path = pulse.root / "cases" / (row["case_id"] + ".md")
    path.write_text("changed")
    with pytest.raises(PulseError, match="card_drift"):
        pulse.verify(links=True)
    pulse.rebuild(row["case_id"])
    assert pulse.sync()["rendered"] == 1
    assert pulse.verify(links=True)["tickets"] == 1
    pulse.db.execute("UPDATE revisions SET checksum='damaged' WHERE revision=1")
    with pytest.raises(PulseError, match="revision_corrupted"):
        pulse.verify()


def test_refuse_unsafe_directory(tmp_path):
    path = tmp_path / "old"
    path.mkdir(mode=0o700)
    (path / "input").touch()
    with pytest.raises(PulseError):
        Pulse(path)
    link = tmp_path / "link"
    link.symlink_to(path)
    with pytest.raises(PulseError):
        Pulse(link)


def test_provider_is_bounded_and_retry_only_missing(pulse, monkeypatch):
    row = open_case(pulse)
    calls = []

    def invoke(args, timeout):
        calls.append(args)
        if "exec" in args:
            return "ok", b"operation_failed"
        if len(calls) == 2:
            return "timeout", b""
        return "ok", b"C"

    monkeypatch.setattr(provider.shutil, "which", lambda _: "oqllm")
    monkeypatch.setattr(provider, "_execute", invoke)
    result = pulse.advise(row["card"])
    assert [v["status"] for v in result["opinions"]] == ["accepted", "timeout"]
    assert pulse.pending() == [row["case_id"]]
    result = pulse.advise("PLF-001")
    assert not pulse.pending()
    assert len(calls) == 3 and row["case_id"] not in str(calls) and "never-copy" not in str(calls)
    assert pulse.sync()["rendered"] == 1
    assert pulse.verify(links=True)["tickets"] == 1
    with pytest.raises(Invalid):
        pulse.catalog.revise(result, opinions=[])
    pulse.review(dict(decision(result, b"ok"), reviewer="pilot"), b"ok")
    assert all(v["matched"] == 1 for v in pulse.summary()["models"].values())


@pytest.mark.parametrize("payload", [b"AB", b"action=run", b"override", b"C extra", b""])
def test_invalid_model_output(pulse, monkeypatch, payload):
    monkeypatch.setattr(provider.shutil, "which", lambda _: "oqllm")
    monkeypatch.setattr(provider, "_execute", lambda *_: ("ok", payload))
    for model in provider.MODELS:
        assert (
            provider.advise("operation_failed", model, pulse.catalog, timeout=10)["status"]
            == "invalid"
        )


def test_cli(tmp_path, capsys):
    path = tmp_path / "events.jsonl"
    path.write_text(json.dumps(event()) + "\n")
    args = ["--store", str(tmp_path / "private")]
    assert main(args + ["watch", "--source", str(path), "--cycles", "2", "--interval", "0.05"]) == 0
    assert main(args + ["summary"]) == 0
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert lines[0]["feed"]["created"] == 1 and not lines[1]["feed"]["inputs"]
    assert lines[2]["cases"] == 1 and not lines[2]["tickets"]
    assert main(args + ["show", "PLF-123"]) == 2
    assert main(args + ["verify"]) == 0
    assert main(args + ["verify", "--links"]) == 2
    assert main(args + ["ingest", "--source", str(path), "--limit", "0"]) == 2
    assert "never-copy" not in capsys.readouterr().out


def test_foreground_refresh_before_recurrence(pulse, tmp_path):
    open_case(pulse)
    queue = Planfile(str(pulse.root))
    queue.complete_ticket("PLF-001", actor="agent:codex")
    ticket = queue.get_ticket("PLF-001", repair_index=False)
    path = tmp_path / "incoming"
    path.write_text(json.dumps(event(int(ticket.updated_at.timestamp() * 1e6) + 1_000_000)) + "\n")
    assert main(["--store", str(pulse.root), "ingest", "--source", str(path), "--tickets"]) == 0
    assert pulse.verify(links=True)["tickets"] == 2
    assert pulse.record("PLF-002")["episode"] == 2


def test_pending_worker_never_contacts_unconfigured_service(pulse, monkeypatch):
    pulse.feed([event()])
    monkeypatch.setattr(provider.shutil, "which", lambda _: None)
    assert main(["--store", str(pulse.root), "pending", "--count", "1"]) == 1
    assert pulse.summary()["models"]["d1:2b"]["missing"] == 1
    assert not (pulse.root / ".planfile").exists()


def test_invalid_completion_does_not_override_feedback(pulse):
    row = open_case(pulse)
    queue = Planfile(str(pulse.root))
    bad = dict(decision(row, b"independent"), previous_sha256="0" * 64)
    queue.complete_ticket("PLF-001", actor="agent:codex", result=bad)
    assert not pulse.sync(tickets=True)["failures"]
    assert not pulse.record("PLF-001")["review"]
    assert "result rejected" in (pulse.root / "cases" / (row["case_id"] + ".md")).read_text()
    assert pulse.verify(links=True)["tickets"] == 1
