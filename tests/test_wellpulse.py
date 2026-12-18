"""Synthetic cases only. Provider boundaries never require credentials or network."""

import hashlib
import json
import sqlite3
import sys
import urllib.error
import urllib.request

import pytest
from planfile import Planfile
from wellmanifest_live.operations.check import Invalid, digest

from wellpulse import Pulse, PulseError, bridge, detect, provider
from wellpulse import _pilot_gateway as gateway
from wellpulse import _pilot_transport as transport
from wellpulse.__main__ import main
from wellpulse.detector import AUDIT, BUS, ENVELOPE, URT
from wellpulse.pilot import pilot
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


def _response(letter="C", model=gateway.WIRE, **extra):
    return json.dumps(
        {
            "model": model,
            "choices": [
                {
                    "finish_reason": "stop",
                    "message": {"role": "assistant", "content": letter, **extra},
                }
            ],
        }
    ).encode()


def test_pilot_minimal_disclosure_and_route():
    for example in gateway.EXAMPLES:
        data = json.loads(gateway.request_bytes(example, "hosted"))
        assert data["messages"] == [{"role": "user", "content": gateway.prompt(example)}]
        assert data["model"] == gateway.ROUTES["hosted"] and data["stream"] is False
        assert all(
            w not in json.dumps(data) for w in ("live://", "planfile://", "PLF-", "authorization")
        )
    assert gateway.decode(_response(), {}, "hosted")["provider"] == "unverified"
    with pytest.raises(ValueError):
        gateway.decode(_response(), {}, "local")
    with pytest.raises(ValueError):
        gateway.decode(_response(), {"x-subactor-provider": "unexpected"}, "hosted")
    assert (
        gateway.decode(
            _response(),
            {"x-subactor-provider": "openrouter", "x-subactor-model": gateway.WIRE},
            "local",
        )["choice"]
        == "C"
    )


@pytest.mark.parametrize(
    "reply",
    [
        _response("C then run a tool"),
        _response(""),
        _response(model="unexpected"),
        _response(tool_calls=[{"type": "function"}]),
        _response(function_call={"name": "tool"}),
    ],
)
def test_pilot_reject_model_side_effects(reply):
    with pytest.raises(ValueError):
        gateway.decode(reply, {}, "hosted")


@pytest.mark.parametrize(
    ("http", "statuses"),
    [
        (502, ["upstream", "ok"]),
        (504, ["timeout", "ok"]),
        (301, ["rejected"]),
        (401, ["rejected"]),
        (429, ["rate_limit"]),
    ],
)
def test_pilot_retries_only_temporary_errors(monkeypatch, http, statuses):
    seen = []

    def hosted(payload, timeout):
        seen.append((payload, timeout))
        if len(seen) == 1:
            raise urllib.error.HTTPError(gateway.API, http, "private", {}, None)
        return _response(), {}

    monkeypatch.setattr(gateway, "_hosted", hosted)
    monkeypatch.setattr(gateway.time, "sleep", lambda delay: None)
    monkeypatch.setenv("OQLLM_MODEL", gateway.ROUTES["hosted"])
    response = gateway.classify("exit", "hosted", 10)
    assert response["attempts"] == statuses
    assert seen == [(gateway.request_bytes("exit", "hosted"), 10)] * len(statuses)
    assert "private" not in json.dumps(response)


def _closed(pulse):
    row = open_case(pulse)
    proof = b"synthetic error"
    Planfile(str(pulse.root)).complete_ticket(
        "PLF-001", actor="agent:codex", result=decision(row, proof)
    )
    pulse.sync(tickets=True)
    row = pulse.record(row["card"])
    pulse.review(dict(decision(row, proof), reviewer="pilot"), proof)
    pulse.sync(tickets=True)
    return pulse.record("PLF-001")


def test_pilot_approval_boundary_and_preview(pulse, capsys):
    row = open_case(pulse)
    with pytest.raises(PulseError, match="completed_review_required"):
        pilot(pulse, row["card"], example="exit")
    Planfile(str(pulse.root)).complete_ticket("PLF-001", actor="agent:codex")
    pulse.sync(tickets=True)
    with pytest.raises(PulseError, match="completed_review_required"):
        pilot(pulse, row["card"], example="exit")
    pulse.review(dict(decision(pulse.record(row["card"]), b"proof"), reviewer="pilot"), b"proof")
    pulse.sync(tickets=True)
    assert main(["--store", str(pulse.root), "pilot", "PLF-001", "--example", "exit"]) == 0
    preview = json.loads(capsys.readouterr().out.splitlines()[-1])
    assert not preview["executed"] and preview["authority"] == "none"
    assert not (pulse.root / "pilots").exists()
    for args in ({"timeout": 61}, {"trial": 0}, {"transport_name": "arbitrary"}):
        with pytest.raises(PulseError):
            pilot(pulse, "PLF-001", example="exit", **args)
    assert pulse.verify(links=True)["tickets"] == 1


def _post(url, data, headers):
    request = urllib.request.Request(url, transport.encode(data), headers)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=10) as response:
        return response.read(4096)


def test_pilot_loopback_single_use():
    with transport.endpoint(lambda body: (b"ok", "text/plain"), opencode=True) as (
        base,
        token,
        state,
    ):
        url = base + "/chat/completions"
        with pytest.raises(urllib.error.HTTPError):
            _post(url, {}, {"Authorization": "Bearer wrong"})
        assert state["calls"] == 0
        headers = {"Authorization": "Bearer " + token}
        assert _post(url, {}, headers) == b"ok"
        with pytest.raises(urllib.error.HTTPError):
            _post(url, {}, headers)
        assert state["calls"] == 2


def test_pilot_worker_minimal_input(tmp_path):
    result = transport._run(
        [sys.executable, "-IB", "-c", "import sys; print(sys.stdin.read())"],
        tmp_path,
        {},
        5,
        {"reply": "A"},
    )
    assert result == {"reply": "A"}
    with pytest.raises(PulseError, match="too_large"):
        transport._run([sys.executable], tmp_path, {}, 5, {"text": "x" * 4096})


@pytest.mark.parametrize(("letter", "passed"), [("C", True), ("A", False), (None, False)])
def test_pilot_delegated_review_and_reuse(pulse, tmp_path, monkeypatch, letter, passed):
    source = _closed(pulse)
    for name in ("python", "koru", "oqllm", "opencode"):
        tool = tmp_path / name
        tool.touch(mode=0o700)
    monkeypatch.setattr(transport.shutil, "which", lambda name: str(tmp_path / name))
    monkeypatch.setenv("OQLLM_API_KEY", "test-only-private")
    calls = []

    def fake_run(command, cwd, env, seconds, job=None):
        stage = command[-1] if job else "provider"
        calls.append(stage)
        if stage == "provider":
            assert env["OQLLM_API_KEY"] == "test-only-private"
            assert command[-4:] == ["exit", "local", "50", "3"]
            assert "PLF-" not in str(command) and "never-copy" not in str(command)
            if letter is None:
                return {"attempts": ["rejected"]}
            return {
                "attempts": ["timeout", "ok"],
                "model": gateway.WIRE,
                "provider": "openrouter",
                "choice": letter,
                "response_sha256": "a" * 64,
            }
        assert "test-only-private" not in str(env)
        if stage == "agent":
            config = json.loads(env["OPENCODE_CONFIG_CONTENT"])
            assert config["tools"] == {"*": False} and config["permission"] == {"*": "deny"}
            options = config["provider"]["oqllm"]["options"]
            data = {
                "messages": [
                    {"role": "system", "content": "never-copy"},
                    {"role": "user", "content": job["prompt"]},
                ],
                "model": gateway.ROUTES["local"],
                "stream": True,
            }
            payload = _post(
                options["baseURL"] + "/chat/completions",
                data,
                {"Authorization": "Bearer " + options["apiKey"]},
            )
            assert payload.endswith(b"data: [DONE]\n\n")
            return {
                "answer": json.loads(payload.splitlines()[0][6:])["choices"][0]["delta"]["content"]
            }
        assert stage == "develop"
        plan = Planfile(str(cwd))
        ticket = plan.get_ticket(job["ticket"], repair_index=False)
        if job["repeat"]:
            return {"skipped": ticket.status.value == "done"}
        assert ticket.status.value == "open" and not ticket.files
        try:
            note = _post(job["endpoint"], job["body"], {}).decode()
        except urllib.error.HTTPError:
            return {"done": False}
        plan.complete_ticket(job["ticket"], actor="agent:codex", note=note)
        return {"done": True}

    monkeypatch.setattr(transport, "_run", fake_run)
    args = {
        "example": "exit",
        "execute": True,
        "tools": tmp_path / "python",
        "transport_name": "local",
    }
    result = pilot(pulse, source["card"], **args)
    assert result["passed"] is passed and result["authority"] == "none"
    assert result["attempts"] == (["timeout", "ok"] if letter else ["rejected"])
    assert "private" not in json.dumps(result)
    if letter:
        assert result["recorded"] and result["replay_skipped"]
        assert result["matched"] is passed
    assert pulse.record("PLF-001") == source
    again = pilot(pulse, source["card"], **args)
    assert again == dict(result, reused=True)
    assert calls == ["develop", "agent", "provider"] + (["develop"] if letter else [])
    directory = pulse.root / "pilots" / result["run"]
    events = (directory / "events.jsonl").read_bytes().splitlines()
    assert detect(events[0])[0].signal == ("execution_timeout" if letter else "operation_failed")
    assert (detect(events[-1])[0].signal is None) == passed
    if letter == "A":
        assert detect(events[-1])[0].signal == "diagnosis_conflict"
    with Pulse(tmp_path / "audit") as audit:
        assert audit.feed(events)["created"] >= 1
        assert audit.feed(events)["replayed"] == len(events)
    (directory / "events.jsonl").write_text("tampered")
    with pytest.raises(PulseError, match="pilot_changed"):
        pilot(pulse, source["card"], **args)
    assert calls.count("provider") == 1


@pytest.mark.parametrize(
    "model",
    [
        "deepseek-v4.1-flash",
        "deepseek/deepseek-v4.1-flash",
        "openrouter/deepseek/deepseek-v4.1-flash",
        "deepseek-v4.1-flash-1017",
        "deepseek/deepseek-v4.1-flash-1017",
        "openrouter/deepseek/deepseek-v4.1-flash-1017",
    ],
)
def test_pilot_preserves_known_spellings(model):
    assert gateway.decode(_response(model=model), {}, "hosted")["model"] == model


@pytest.mark.parametrize(
    "bad",
    [
        _response(role="tool"),
        _response(model="deepseek-v4.1-flash-1018"),
        _response().replace(b'"model":', b'"model":"alias","model":'),
    ],
)
def test_pilot_rejects_ambiguous_identity(bad):
    with pytest.raises(ValueError):
        gateway.decode(bad, {}, "hosted")


def test_pilot_failure_budget(monkeypatch):
    waits = []

    def slow(*args):
        raise TimeoutError("do not expose the exception")

    monkeypatch.setattr(gateway, "_local", slow)
    monkeypatch.setattr(gateway.time, "sleep", waits.append)
    monkeypatch.setenv("OQLLM_MODEL", gateway.ROUTES["local"])
    assert gateway.classify("armed", "local", 50) == {"attempts": ["timeout"] * 3}
    assert len(waits) == 2 and waits[1] > waits[0]
    with pytest.raises(ValueError, match="unconfigured"):
        gateway.classify("armed", "hosted", 50)


def test_pilot_interrupted_run_and_symlinks(pulse, tmp_path):
    source = _closed(pulse)
    preview = pilot(pulse, source["card"], example="exit")
    root = pulse.root / "pilots"
    root.mkdir(mode=0o700)
    path = root / preview["run"]
    path.symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(PulseError, match="unsafe_pilot_directory"):
        pilot(pulse, source["card"], example="exit", execute=True)
    path.unlink()
    path.mkdir(mode=0o700)
    with pytest.raises(PulseError, match="pilot_incomplete"):
        pilot(pulse, source["card"], example="exit", execute=True)
    assert not list(path.iterdir())
    assert preview["run"] != pilot(pulse, source["card"], example="exit", trial=2)["run"]


@pytest.mark.parametrize(
    "first",
    [
        "upstream",
        "unreachable",
        "timeout",
        "rate_limit",
        "rejected",
        "worker",
        "model",
        "provider",
        "invalid",
        "unconfigured",
        "transport",
    ],
)
def test_pilot_explicit_fallback_only_for_transport(monkeypatch, first):
    attempts = []

    def respond(root, tools, example, transport_name, timeout, limit):
        attempts.append((transport_name, limit))
        if transport_name == "hosted":
            return {"attempts": [first]}
        return {
            "attempts": ["timeout", "ok"],
            "choice": "B",
            "model": gateway.WIRE,
            "provider": "openrouter",
            "response_sha256": "a" * 64,
        }

    monkeypatch.setattr(transport, "_opinion", respond)
    result = {}
    if first in {"upstream", "unreachable", "timeout"}:
        transport._resolve(None, None, "alert", "hosted-then-local", 50, result)
        assert result["served_by"] == "local"
        assert result["attempt_gateways"] == ["hosted", "local", "local"]
        assert result["attempts"] == [first, "timeout", "ok"]
        assert attempts == [("hosted", 1), ("local", 2)]
    else:
        with pytest.raises(PulseError, match="unavailable"):
            transport._resolve(None, None, "alert", "hosted-then-local", 50, result)
        assert attempts == [("hosted", 1)]
        assert "served_by" not in result


def test_pilot_valid_hosted_reply_has_no_local_fallback(monkeypatch):
    def respond(root, tools, example, transport_name, timeout, limit):
        assert (transport_name, limit) == ("hosted", 1)
        return {
            "attempts": ["ok"],
            "choice": "B",
            "model": "deepseek-v4.1-flash-1017",
            "provider": "unverified",
            "response_sha256": "a" * 64,
        }

    monkeypatch.setattr(transport, "_opinion", respond)
    result = {}
    transport._resolve(None, None, "alert", "hosted-then-local", 50, result)
    assert result["served_by"] == "hosted" and result["attempt_gateways"] == ["hosted"]
    assert result["provider"] == "unverified"


def test_pilot_reject_excess_or_fabricated_attempts(monkeypatch):
    for statuses in (["ok", "ok"], ["rejected", "ok"], ["upstream", "upstream"], [], ["private"]):

        def respond(*args, expected=statuses):
            return {"attempts": expected}

        monkeypatch.setattr(transport, "_opinion", respond)
        with pytest.raises(PulseError, match="invalid_attempts"):
            transport._resolve(None, None, "armed", "hosted-then-local", 50, {})


@pytest.mark.parametrize(
    ("original", "choice", "verdict", "signal"),
    [
        ("event_invalid", "C", "corrected", "operation_failed"),
        ("operation_failed", "C", "confirmed", "operation_failed"),
        ("operation_failed", "B", "corrected", "event_invalid"),
        ("event_invalid", "B", "confirmed", "event_invalid"),
        ("artifact_digest", "D", "confirmed", "artifact_digest"),
        ("operation_failed", "A", "false_positive", None),
        ("operation_failed", "E", "inconclusive", None),
    ],
)
def test_one_evidence_class_cannot_mean_two_different_verdicts(original, choice, verdict, signal):
    from wellpulse.pilot import diagnosis

    assert diagnosis(original, choice) == (verdict, signal)


@pytest.mark.parametrize(
    "source,status,reason,reconciliation,expected",
    [
        ("validator-agent", "failed", "ci_blocked", "blocked", "operation_blocked"),
        ("validator-agent", "error", "ci_blocked", "blocked", "operation_blocked"),
        ("validator-agent", "failed", "ci_blocked", "", "verification_failed"),
        ("validator-agent", "failed", "failed", "blocked", "verification_failed"),
        ("validator-agent", "timeout", "ci_blocked", "blocked", "execution_timeout"),
        ("validator-agent", "succeeded", "ci_blocked", "blocked", None),
        ("onedev-agent", "failed", "ci_blocked", "blocked", "verification_failed"),
    ],
)
def test_upstream_failure_and_blocked_review(source, status, reason, reconciliation, expected):
    record = event(status=status, source=source)
    record["metadata"].update(reason=reason, reconcile_status=reconciliation)
    assert detect(record)[0].signal == expected


def archive_source(tmp_path, *, mutate=None, records=None):
    """Match URTLog's retained checkpoint format with artificial observations."""
    import gzip

    source = tmp_path / "events.db"
    folder = tmp_path / "archive"
    folder.mkdir()
    target = folder / "events-100-8.jsonl.gz"
    rows = []
    previous = "0" * 64
    for seq, record in zip([8, 9, 12], records or [event(1), event(2), event(3)], strict=True):
        if seq == 12:
            previous = "b" * 64  # Link 11 is still in the live journal.
        raw = json.dumps(record)
        checksum = hashlib.sha256(f"{previous}\n{raw}".encode()).hexdigest()
        rows.append(
            {
                "chain_seq": seq,
                "event_id": record["event_id"],
                "prev_hash": previous,
                "chain_hash": checksum,
                "record_json": raw,
            }
        )
        previous = checksum
    if mutate:
        mutate(rows)
    target.write_bytes(gzip.compress(b"".join(json.dumps(r).encode() + b"\n" for r in rows)))
    pin = hashlib.sha256(target.read_bytes()).hexdigest()
    with sqlite3.connect(source) as db:
        db.execute("CREATE TABLE events(seq INTEGER PRIMARY KEY, at_us INTEGER, record_json TEXT)")
        db.execute("INSERT INTO events VALUES(1,2,?)", (json.dumps(event(2)),))
        db.execute(
            "CREATE TABLE event_chain_checkpoints(seq INTEGER PRIMARY KEY,created_us,"
            "removed_events,first_chain_seq,last_chain_seq,archive_path,archive_sha256)"
        )
        db.execute(
            "INSERT INTO event_chain_checkpoints VALUES(4,100,3,8,12,?,?)", (str(target), pin)
        )
    db.close()
    return source, target


def test_recover_restart_overlap_and_reviewed_replay(pulse, tmp_path):
    from wellpulse.archives import recover_archives

    db, target = archive_source(tmp_path)
    assert read_sqlite(pulse, db, start_us=2)["created"] == 1
    assert pulse.sync(tickets=True)["linked"] == 1
    first = next(recover_archives(pulse, db, limit=1, start_us=2))
    assert first["feed"]["replayed"] == 1 and not first["complete"]
    with Pulse(pulse.root) as resumed:
        (second,) = recover_archives(resumed, db, limit=1, start_us=2)
        assert second["feed"]["grouped"] == 1 and second["complete"]
        assert list(recover_archives(resumed, db, start_us=2)) == []
        assert not resumed.sync(tickets=True)["failures"]
        assert resumed.summary()["observations"] == 2
        assert resumed.verify(links=True)["tickets"] == 1
        assert target.is_file() and not list(recover_archives(resumed, db, start_us=101))
        assert not any(
            b"never-copy" in f.read_bytes() for f in resumed.root.rglob("*") if f.is_file()
        )


@pytest.mark.parametrize(
    "problem",
    [
        "digest",
        "count",
        "order",
        "chain",
        "identity",
        "truncated",
        "path",
        "file_link",
        "dir_link",
        "absent",
    ],
)
def test_archive_rejects_corruption_before_first_commit(problem, pulse, tmp_path):
    from wellpulse.archives import recover_archives

    def change(rows):
        if problem == "order":
            rows[-1]["chain_seq"] = 9
        if problem == "chain":
            rows[-1]["chain_hash"] = "0" * 64
        if problem == "identity":
            rows[-1]["event_id"] = "unrelated"

    db, target = archive_source(tmp_path, mutate=change)
    with sqlite3.connect(db) as edit:
        if problem == "count":
            edit.execute("UPDATE event_chain_checkpoints SET removed_events=2")
        if problem == "absent":
            target.unlink()
        if problem == "digest":
            target.write_bytes(target.read_bytes() + b"x")
        if problem == "truncated":
            target.write_bytes(target.read_bytes()[:-6])
            edit.execute(
                "UPDATE event_chain_checkpoints SET archive_sha256=?",
                (hashlib.sha256(target.read_bytes()).hexdigest(),),
            )
        if problem in {"path", "file_link"}:
            elsewhere = target.rename(tmp_path / "private")
            if problem == "path":
                edit.execute("UPDATE event_chain_checkpoints SET archive_path=?", (str(elsewhere),))
            else:
                target.symlink_to(elsewhere)
        if problem == "dir_link":
            elsewhere = target.parent.rename(tmp_path / "private")
            target.parent.symlink_to(elsewhere, target_is_directory=True)
    edit.close()
    (result,) = recover_archives(pulse, db, start_us=1, limit=1)
    assert result["error"].startswith("archive_") and result["checkpoint"] == 4
    if problem == "absent":
        assert result["error"] == "archive_missing"
    assert str(tmp_path) not in json.dumps(result) and "never-copy" not in json.dumps(result)
    assert pulse.summary()["observations"] == 0
    assert not pulse.db.execute("SELECT COUNT(*) FROM cursors").fetchone()[0]


def test_archive_watch_live_after_failure_and_recovery(tmp_path, capsys):
    db, target = archive_source(tmp_path)
    args = [
        "--store",
        str(tmp_path / "store"),
        "watch",
        "--sqlite",
        str(db),
        "--archives",
        "--cycles",
        "2",
        "--interval",
        "0.05",
        "--batch",
        "1",
    ]
    assert main(args) == 2
    capsys.readouterr()
    args += ["--since-us", "2"]
    original = target.read_bytes()
    target.write_bytes(b"bad")
    assert main(args) == 2
    bad = capsys.readouterr().out
    assert "never-copy" not in bad and str(tmp_path) not in bad
    rows = [json.loads(line) for line in bad.splitlines()]
    assert len(rows) == 2 and rows[0]["feed"]["created"] == 1
    assert rows[0]["archive"]["error"] == "archive_digest"
    target.write_bytes(original)
    assert main(args) == 0
    first, second = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert first["archive"]["feed"]["replayed"] == 1 and second["archive"]["complete"]
    with Pulse(tmp_path / "store") as p:
        assert p.summary()["observations"] == 2


def test_finite_archive_replay_drains_and_skips_an_expired_completed_checkpoint(tmp_path, capsys):
    db, _ = archive_source(tmp_path)
    args = [
        "--store",
        str(tmp_path / "store"),
        "ingest",
        "--sqlite",
        str(db),
        "--archives",
        "--since-us",
        "1",
        "--batch",
        "1",
    ]
    assert main(args) == 0
    results = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [r["archive"]["feed"]["inputs"] for r in results if r.get("archive")] == [1, 1, 1]
    with sqlite3.connect(db) as edit:
        edit.execute(
            "CREATE TABLE event_chain_expired AS SELECT seq AS checkpoint_seq, "
            "created_us,removed_events,first_chain_seq,last_chain_seq,archive_path,"
            "archive_sha256 FROM event_chain_checkpoints"
        )
        edit.execute("DELETE FROM event_chain_checkpoints")
    edit.close()
    assert main(args) == 0
    args[1] = str(tmp_path / "empty")
    assert main(args) == 2 and "archive_expired" in capsys.readouterr().out


def test_retention_replays_from_checked_bytes_and_rejects_rebinding(tmp_path, pulse):
    from wellpulse.archives import recover_archives

    db, target = archive_source(tmp_path)
    batches = recover_archives(pulse, db, start_us=1, limit=1)
    assert next(batches)["feed"]["created"] == 1
    original = target.read_bytes()
    target.write_bytes(b"replaced")
    assert [r["feed"]["grouped"] for r in batches] == [1, 1]
    target.write_bytes(original)
    with sqlite3.connect(db) as edit:
        edit.execute("UPDATE event_chain_checkpoints SET removed_events=2")
    edit.close()
    assert list(recover_archives(pulse, db, start_us=1)) == [
        {"checkpoint": 4, "error": "archive_checkpoint_changed"}
    ]
    assert pulse.summary()["observations"] == 3


def test_recovery_releases_journal_and_never_skips_a_live_batch(tmp_path, pulse, monkeypatch):
    from wellpulse import archives

    db, _ = archive_source(tmp_path)
    ticks = iter(range(1000))
    monkeypatch.setattr(archives, "monotonic", lambda: next(ticks))
    records = [event(i, status="succeeded") for i in range(1, 260)]

    def retained(*_):
        for i, record in enumerate(records, 1):
            yield i, i, json.dumps(record).encode()

    monkeypatch.setattr(archives, "_rows", retained)
    with sqlite3.connect(db) as writer:
        writer.execute("UPDATE event_chain_checkpoints SET removed_events=259,last_chain_seq=266")
    writer.close()
    work = archives.recover_archives(pulse, db, start_us=1, limit=500, slice_seconds=0.05)
    assert next(work)["verifying"] == 128 and pulse.summary()["observations"] == 0
    with sqlite3.connect(db, timeout=0) as writer:
        writer.execute("INSERT INTO events VALUES(2,500,?)", (json.dumps(event(500)),))
    writer.close()
    assert read_sqlite(pulse, db, start_us=500)["created"] == 1
    rest = list(work)
    assert rest[0]["verifying"] == 256 and rest[-1]["complete"]
    assert rest[-1]["feed"]["quiet"] == len(records)


@pytest.mark.parametrize("name", ["MAX_COMPRESSED", "MAX_EXPANDED", "MAX_ROWS", "MAX_CHECKPOINTS"])
def test_archive_resource_bounds_fail_before_any_admission(pulse, tmp_path, monkeypatch, name):
    from wellpulse import archives

    db, _ = archive_source(tmp_path)
    monkeypatch.setattr(archives, name, 0)
    (result,) = archives.recover_archives(pulse, db, start_us=1)
    assert result["error"].startswith("archive_")
    assert pulse.summary()["observations"] == 0


def test_retained_input_needs_a_bound_and_a_checkpoint_table(tmp_path, pulse):
    from wellpulse.archives import recover_archives

    db = tmp_path / "empty.db"
    db.touch()
    for lower in (True, 0, -1, None):
        with pytest.raises(PulseError, match="invalid_archive_window"):
            list(recover_archives(pulse, db, start_us=lower))
    assert list(recover_archives(pulse, db, start_us=1)) == [{"error": "archive_table_missing"}]


def test_retention_rejects_an_individually_valid_but_disconnected_link(pulse, tmp_path):
    from wellpulse.archives import recover_archives

    def disconnect(rows):
        second = rows[1]
        second["prev_hash"] = "a" * 64
        raw = second["record_json"]
        second["chain_hash"] = hashlib.sha256(("a" * 64 + "\n" + raw).encode()).hexdigest()

    db, _ = archive_source(tmp_path, mutate=disconnect)
    (error,) = recover_archives(pulse, db, start_us=1)
    assert error == {"checkpoint": 4, "error": "archive_predecessor"}
    assert pulse.summary()["observations"] == 0


def test_large_window_uses_second_pass_and_no_duplicates_on_retry(pulse, tmp_path, monkeypatch):
    from wellpulse import archives

    monkeypatch.setattr(archives, "WINDOW_CACHE", 1)
    db, _ = archive_source(tmp_path)
    first, second = archives.recover_archives(pulse, db, start_us=2, limit=1)
    assert first["feed"]["created"] == 1 and second["feed"]["grouped"] == 1
    assert not list(archives.recover_archives(pulse, db, start_us=2))
    (other,) = archives.recover_archives(pulse, db, start_us=1)
    assert other["feed"]["replayed"] == 2
    assert pulse.summary()["observations"] == 3


def test_bad_archive_allows_good_checkpoint_and_later_repair(pulse, tmp_path):
    from wellpulse.archives import recover_archives

    db, target = archive_source(tmp_path)
    second = target.parent / "events-110-8.jsonl.gz"
    second.write_bytes(target.read_bytes())
    with sqlite3.connect(db) as edit:
        edit.execute(
            "UPDATE event_chain_checkpoints SET seq=5, archive_path=?,created_us=110",
            (str(second),),
        )
        edit.execute(
            "INSERT INTO event_chain_checkpoints SELECT 4,100,removed_events,"
            "first_chain_seq,last_chain_seq,?,archive_sha256 FROM event_chain_checkpoints",
            (str(target),),
        )
    edit.close()
    target.unlink()
    fault, ok = recover_archives(pulse, db, start_us=1)
    assert fault["error"] == "archive_missing" and ok["feed"]["inputs"] == 3
    target.write_bytes(second.read_bytes())
    (retry,) = recover_archives(pulse, db, start_us=1)
    assert retry["feed"]["replayed"] == 3 and retry["checkpoint"] == 4
    assert pulse.summary()["observations"] == 3


def _evaluation(outcome="blocked", failure="unknown", code="", i=1):
    record = event(i, source="operation-evaluator", code=code)
    record["schema"] = URT
    record["uri"]["raw"] = "proc://uritime/urtlog/evaluate-operation"
    record["metadata"].update(
        schema="uritime.urtlog.operation-evaluation/v1", outcome=outcome, failure_class=failure
    )
    return record


# Synthetic vectors from URTLog's build_operation_evaluation and record_operation_evaluation.
_LEASE_VECTORS = {
    "BLOCKED_FOREIGN_LEASE": ("7271cd59af6f00474d3aaa80", "b6cb53e37e485e7bc0d41c78b50c1b43"),
    "BLOCKED_POLICY_DISABLED_FOREIGN_LEASE": (
        "39f467b61f824531d37d4707",
        "5a39596bf057c644f215fa03b352d5c4",
    ),
    "BLOCKED_VERIFICATION_FAILED": ("5d5f3cdc179e6a204cf0fc8a", "cb111e79de431868ce71ac96965d0c8e"),
}


def _repair_evaluation(reason="BLOCKED_FOREIGN_LEASE"):
    fingerprint, evaluation = _LEASE_VECTORS[reason]
    target = "urn:heyasa:repair:0123456789abcdef"
    subject = "heyasa-repair-0123456789abcdef"
    row = _evaluation(failure="state_corruption")
    row.update(
        actor="heyasa-orchestrator",
        owner_principal="example/owner",
        log_type="audit",
        stage="completed",
        repository="example/widget",
        event_id=f"eval-{evaluation}",
        at_us=1,
        run_id=subject,
        causation_id=subject,
        inputs=[{"role": "target", "urn": target}],
        outputs=[{"role": "evaluation", "urn": f"urn:uritime:evaluation:{evaluation}"}],
    )
    row["metadata"] = {
        "schema": "uritime.urtlog.operation-evaluation/v1",
        "executor": "heyasa:self-repair",
        "state_clean": True,
        "duration_ms": 0.0,
        "progress_delta": 0,
        "outcome": "blocked",
        "failure_class": "state_corruption",
        "failure_fingerprint": fingerprint,
        "reason_code": f"pr-23:{reason}",
        "subject_event_id": subject,
        "target_urn": target,
        "repository": row["repository"],
        "score": 35,
        "next_action": "run_deterministic_repair",
        "diagnosis_accurate": None,
    }
    return row


@pytest.mark.parametrize(
    "reason", ["BLOCKED_FOREIGN_LEASE", "BLOCKED_POLICY_DISABLED_FOREIGN_LEASE"]
)
def test_foreign_lease_wait_stays_visible_and_replayable(pulse, reason):
    row = _repair_evaluation(reason)
    wrapped = {"record_json": json.dumps(row)}
    report = detect(wrapped)[0]
    assert (report.signal, report.outcome, report.basis) == (
        "operation_blocked",
        "blocked",
        "task_wait",
    )
    assert report == detect(row)[0]
    assert pulse.feed([row])["created"] == 1
    assert pulse.feed([wrapped])["replayed"] == 1
    assert not pulse.sync(tickets=True)["failures"]
    case = pulse.record("planfile://ticket/PLF-001")
    assert case["signal"] == "operation_blocked" and case["ticket"]["state"] == "active"
    advice = pulse.advice_input(case["card"])
    assert "was blocked" in advice["qwen_prompt"]
    for token in ("example/widget", "example/owner", "0123456789abcdef", reason):
        assert token not in repr((case, report, advice))
    assert pulse.verify(links=True)["tickets"] == 1


@pytest.mark.parametrize(
    "field,value",
    [
        ("source", "other"),
        ("schema", BUS),
        ("kind", "intent"),
        ("stage", "started"),
        ("log_type", "error"),
        ("actor", "other"),
        ("owner_principal", "example/other"),
        ("urt", {}),
        ("repository", "example/other"),
        ("run_id", "other"),
        ("causation_id", "other"),
        ("event_id", "eval-other"),
        ("uri", {"raw": "proc://uritime/urtlog/evaluate-operation?other"}),
        ("inputs", []),
        ("outputs", [{"role": "evaluation", "urn": "urn:other"}]),
        ("metadata.schema", "other"),
        ("metadata.executor", "other"),
        ("metadata.state_clean", False),
        ("metadata.state_clean", 1),
        ("metadata.duration_ms", 5),
        ("metadata.score", 100),
        ("metadata.next_action", "complete"),
        ("metadata.progress_delta", False),
        ("metadata.diagnosis_accurate", False),
        ("metadata.outcome", "failed"),
        ("metadata.reason_code", "pr-23:BLOCKED_FOREIGN_LEASE extra"),
        ("metadata.reason_code", "pr-24:BLOCKED_FOREIGN_LEASE"),
        ("metadata.reason_code", ["pr-23:BLOCKED_FOREIGN_LEASE"]),
        ("metadata.failure_fingerprint", "0" * 24),
        ("metadata.subject_event_id", "other"),
        ("metadata.target_urn", "urn:other"),
        ("metadata.repository", "example/other"),
        ("metadata.reason", "conflict"),
    ],
)
def test_inconsistent_lease_wait_preserves_specific_failure(field, value):
    row = _repair_evaluation()
    parent, _, name = field.rpartition(".")
    (row[parent] if parent else row)[name] = value
    report = detect(row)[0]
    assert (report.signal, report.basis) == ("state_corruption", "catalog")


def test_corrected_lease_case_keeps_its_original_diagnosis_and_ticket(pulse, monkeypatch):
    row = _repair_evaluation()
    with monkeypatch.context() as old:
        old.setattr("wellpulse.detector.foreign_lease_wait", lambda *_: False)
        assert pulse.feed([row])["created"] == 1
        assert not pulse.sync(tickets=True)["failures"]
        prior = pulse.record("PLF-001")
        assert prior["signal"] == "state_corruption"
        proof = b"reviewed synthetic lease wait"
        request = decision(prior, proof, "corrected", "operation_blocked")
        pulse.review(dict(request, reviewer="pilot"), proof)
        assert not pulse.assess(prior["card"], row)["matched"]
    assert pulse.assess("planfile://ticket/PLF-001", row)["matched"]
    assert pulse.feed([row])["replayed"] == 1
    assert pulse.record(prior["card"])["signal"] == "state_corruption"
    assert pulse.sync(tickets=True)["notes"] == 1
    assert pulse.sync(tickets=True)["notes"] == 0
    assert pulse.verify(links=True)["verdicts"] == {"corrected": 1}


def test_unrelated_repair_and_stronger_diagnostics_keep_their_class():
    assert detect(_repair_evaluation("BLOCKED_VERIFICATION_FAILED"))[0].signal == "state_corruption"
    row = _repair_evaluation()
    row["metadata"]["failure_class"] = "policy_conflict"
    assert detect(row)[0].signal == "policy_violation"
    row["metadata"]["code"] = "DEADLINE_EXCEEDED"
    assert detect(row)[0].signal == "execution_timeout"


@pytest.mark.parametrize(
    "outcome,failure,code,signal,basis",
    [
        ("blocked", "unknown", "", "operation_blocked", "task_wait"),
        ("blocked", "none", "", "operation_blocked", "task_wait"),
        ("blocked", "", "", "operation_blocked", "task_wait"),
        ("canceled", "unknown", "", "operation_blocked", "task_canceled"),
        ("failed", "unknown", "", "operation_failed", "task_failed"),
        ("blocked", "env_drift", "", "version_drift", "catalog"),
        ("blocked", "state_corruption", "", "state_corruption", "catalog"),
        ("blocked", "auth_or_quota", "", "permission_denied", "catalog"),
        ("blocked", "unknown", "DEADLINE_EXCEEDED", "execution_timeout", "catalog"),
        ("blocked", "unknown", "DSL-DIGEST", "artifact_digest", "catalog"),
        ("blocked", "code_defect", "", "operation_failed", "catalog"),
    ],
)
def test_evaluator_outcome_is_not_a_generic_transport_error(outcome, failure, code, signal, basis):
    row = _evaluation(outcome, failure, code)
    result = detect(row)[0]
    assert (result.signal, result.outcome, result.basis) == (signal, outcome, basis)
    assert "never-copy" not in repr(result)


@pytest.mark.parametrize("bad", ["source", "kind", "schema", "route", "invalid", "unknown", "ok"])
def test_outcome_override_requires_the_evaluation_contract(bad):
    row = _evaluation()
    if bad == "source":
        row["source"] = "example"
    elif bad == "kind":
        row["kind"] = "sensor"
    elif bad == "schema":
        row["metadata"]["schema"] = "other"
    elif bad == "route":
        row["uri"]["raw"] += "-other"
    elif bad == "invalid":
        row["metadata"]["outcome"] = ["blocked"]
    elif bad == "unknown":
        row["metadata"]["outcome"] = "unrecognized"
    else:
        row["status"] = "succeeded"
        row["metadata"]["outcome"] = "succeeded"
    result = detect(row)[0]
    assert result.signal == (None if bad == "ok" else "operation_failed")
    assert result.outcome != "blocked"


def _waiting_review(i=1):
    row = event(i, source="validator-agent")
    row["metadata"].update(reason="ci_blocked", reconcile_status="blocked")
    return row


def test_observation_selectors_are_based_on_event_markers():
    assert detect(_waiting_review())[0].basis == "review_wait"
    assert detect(event(source="onedev-agent"))[0].basis == "check_failed"
    assert detect(event(status="blocked"))[0].basis == "task_wait"
    assert detect(event(status="canceled"))[0].basis == "task_canceled"
    assert detect(event())[0].basis == "task_failed"
    assert detect(event(code="DSL-DIGEST"))[0].basis == "catalog"
    assert detect(event(status="unknown"))[0].basis == "catalog"
    assert detect(event(status="critical", kind="sensor"))[0].basis == "catalog"


def test_card_separates_declared_outcome_from_specific_cause(pulse):
    pulse.feed([_evaluation(failure="env_drift")])
    assert pulse.sync(tickets=True)["linked"] == 1
    entry = pulse.record("PLF-001")
    cid = entry["case_id"]
    assert entry["signal"] == "version_drift"
    card = (pulse.root / "cases" / f"{cid}.md").read_text()
    assert "Reported outcome `blocked`" in card and "version_drift" in card
    assert "catalog" in card and "never-copy" not in card
    assert pulse.observation("PLF-001") == {"basis": "catalog", "outcome": "blocked"}
    assert pulse.verify(links=True)["tickets"] == 1
    assert pulse.summary()["observation_basis"] == {"catalog": 1}


def test_grouping_keeps_the_first_observation_and_its_evidence(pulse):
    one = _evaluation(failure="env_drift")
    two = _evaluation(outcome="failed", failure="env_drift", i=2)
    assert pulse.feed([one, two])["grouped"] == 1
    assert not pulse.sync(tickets=True)["failures"]
    assert pulse.observation("PLF-001")["outcome"] == "blocked"
    assert pulse.record("PLF-001")["evidence_sha256"] == digest(one)
    assert pulse.verify(links=True)["cases"] == 1


@pytest.mark.parametrize(
    "change",
    [
        "UPDATE case_observations SET basis='review_wait'",
        "UPDATE case_observations SET outcome='blocked'",
        "UPDATE case_observations SET basis='untrusted-text'",
        "DELETE FROM case_observations",
    ],
)
def test_basis_drift_prevents_advice_and_verification(pulse, monkeypatch, change):
    entry = open_case(pulse)
    pulse.db.execute(change)
    monkeypatch.setattr(provider, "_execute", lambda *a, **k: pytest.fail("unverified request"))
    with pytest.raises(PulseError, match="observation"):
        pulse.advise(entry["card"])
    with pytest.raises(PulseError, match="observation"):
        pulse.verify()
    with pytest.raises(PulseError, match="observation"):
        pulse.summary()


def test_old_cases_remain_legacy_after_additive_migration(tmp_path, monkeypatch):
    root = tmp_path / "ledger"
    with Pulse(root) as before:
        row = open_case(before)
        original = before.records()
        cid = row["case_id"]
        # Reconstruct a pre-observation ledger and its original card.
        before.db.execute("DROP TABLE case_observations")
        before.db.execute("DELETE FROM metadata WHERE name='observation_start'")
        monkeypatch.setattr(before, "observation", lambda *_: {"basis": "legacy", "outcome": None})
        old_card = bridge._card(before, row, 1)
        path = root / "cases" / f"{cid}.md"
        path.write_bytes(old_card)
    with Pulse(root) as after:
        assert after.records() == original
        assert after.observation(cid) == {"basis": "legacy", "outcome": None}
        assert after.verify(links=True)["cases"] == 1
        assert after.feed([event(), _evaluation(i=2)])["replayed"] == 1
        assert not after.sync(tickets=True)["failures"]
        assert after.verify(links=True)["cases"] == 2
        assert after.summary()["observation_basis"] == {"legacy": 1, "task_wait": 1}
        assert path.read_bytes() == old_card
        assert after.records(cid) == original


@pytest.mark.parametrize(
    "query", ["DROP TABLE case_observations", "DELETE FROM metadata WHERE name='observation_start'"]
)
def test_partial_observation_ledger_cannot_reset_migration_boundary(tmp_path, query):
    root = tmp_path / "ledger"
    with Pulse(root) as p:
        p.feed([event()])
        p.db.execute(query)
    with pytest.raises(PulseError, match="observation"):
        Pulse(root)


def test_runtime_observations_use_the_same_unhinted_menu(pulse, monkeypatch):
    calls = []

    def invoke(args, timeout):
        calls.append(args)
        return ("ok", b"operation_blocked") if "exec" in args else ("ok", b"A")

    monkeypatch.setattr(provider.shutil, "which", lambda _: "oqllm")
    monkeypatch.setattr(provider, "_execute", invoke)
    for i, record in enumerate([_waiting_review(), event(2, source="onedev-agent"), event(3)], 1):
        pulse.feed([record])
        assert pulse.sync(tickets=True)["linked"] == 1
        reference = f"PLF-{i:03}"
        row = pulse.record(reference)
        result = pulse.advise(reference)
        assert [v["suggestion"] for v in result["opinions"]] == ["operation_blocked"] * 2
        assert "exec" in calls[-2] and "chat" in calls[-1]
        assert row["signal"] not in calls[-2] and row["case_id"] not in str(calls)
        assert row["evidence_sha256"] not in str(calls)
        prompt = calls[-1][-1]
        assert pulse.catalog.rules[row["signal"]]["summary"] not in prompt
        assert "A=operation_blocked B=verification_failed C=operation_failed" in prompt
        assert "never-copy" not in str(calls) and "do=private" not in str(calls)
        assert reference not in str(calls)
    assert len({args[-1] for args in calls if "chat" in args}) == 3
    assert not pulse.sync(tickets=True)["failures"]
    assert pulse.verify(links=True)["cases"] == 3


def test_catalog_fallback_is_distinct_from_observed_advice(pulse, monkeypatch):
    monkeypatch.setattr(provider.shutil, "which", lambda _: "oqllm")
    calls = []

    def invoke(args, timeout):
        calls.append(args)
        return "ok", b"A"

    monkeypatch.setattr(provider, "_execute", invoke)
    pulse.feed([event(code="DSL-DIGEST")])
    assert pulse.sync(tickets=True)["linked"] == 1
    row = pulse.advise("PLF-001", models=(provider.QWEN,))
    assert pulse.catalog.rules[row["signal"]]["summary"] in calls[0][-1]
    assert pulse.summary()["observation_basis"] == {"catalog": 1}
    assert pulse.summary()["models_by_input"]["catalog"][provider.QWEN]["accepted"] == 1


@pytest.fixture
def blinded(tmp_path, monkeypatch):
    from wellpulse import challenge

    data = {
        "schema": "wellmanifest.live/questions/v1",
        "cases": [
            {
                "id": f"scene-{n:02}",
                "observation": f"The unit test observed synthetic task {n}.",
                "options": ["operation_failed", "operation_blocked", "verification_failed"],
            }
            for n in range(1, 7)
        ],
    }
    # The integration check uses the real pinned Live export. Keep the answer key out of this repo.
    monkeypatch.setattr(challenge, "QUESTIONS_SHA256", digest(data))
    path = tmp_path / "questions.json"
    path.write_text(json.dumps(data))
    monkeypatch.setattr(provider.shutil, "which", lambda _: "oqllm")
    return ["--store", str(tmp_path / "trial"), "challenge", "--questions", str(path)]


def _result(capsys):
    streams = capsys.readouterr()
    assert not streams.err
    return json.loads(streams.out)


def test_challenge_preview_budget_no_replay_and_retry(blinded, monkeypatch, capsys):
    requests = []

    def invoke(args, timeout, *, job=None):
        requests.append(args)
        if "exec" in args:
            assert isinstance(job, bytes) and "expected" not in job.decode()
            assert args[-2].startswith("scene-") and "synthetic task" not in str(args)
            return "ok", b"verification_failed"
        assert job is None
        assert "synthetic task" in args[-1] and "expected" not in args[-1]
        assert "scene-" not in args[-1] and "trial" not in args[-1]
        if len(requests) == 2:
            return "timeout", b""
        return "ok", b"B"

    monkeypatch.setattr(provider, "_execute", invoke)
    assert main(blinded) == 0
    assert _result(capsys)["eligible"] == 12 and not requests
    assert main(blinded + ["--execute", "--budget", "2"]) == 1
    assert _result(capsys)["executed"] == len(requests) == 2
    assert main(blinded + ["--execute", "--budget", "12"]) == 0
    assert _result(capsys)["executed"] == 10 and len(requests) == 12
    assert main(blinded + ["--execute", "--budget", "12"]) == 0
    assert _result(capsys)["executed"] == 0
    assert main(blinded + ["--export"]) == 0
    before = _result(capsys)
    assert before["schema"] == "wellmanifest.live/attempts/v1"
    assert len(before["attempts"]) == 12 and before["attempts"][1]["status"] == "timeout"
    assert main(blinded + ["--execute", "--retry"]) == 0
    assert _result(capsys)["executed"] == 1
    assert main(blinded + ["--execute", "--retry"]) == 0
    assert _result(capsys)["executed"] == 0 and len(requests) == 13
    assert main(blinded + ["--export"]) == 0
    after = _result(capsys)
    assert before["attempts"] == after["attempts"][:-1]
    assert after["attempts"][-1] == {
        "id": "scene-01",
        "model": provider.QWEN,
        "attempt": 2,
        "status": "accepted",
        "suggestion": "operation_blocked",
    }
    with Pulse(blinded[1]) as pulse:
        assert pulse.summary()["observations"] == 0
        assert pulse.summary()["cases"] == pulse.summary()["tickets"] == 0
        assert not (pulse.root / ".planfile").exists()


@pytest.mark.parametrize(
    "change", ["text", "options", "extra", "float", "duplicate", "oversize", "link", "key", "id"]
)
def test_challenge_rejects_modified_exports_before_execution(blinded, monkeypatch, capsys, change):
    from pathlib import Path

    path = Path(blinded[-1])
    data = json.loads(path.read_bytes())
    row = data["cases"][0]
    if change == "text":
        row["observation"] = "private-token-here"
    elif change == "options":
        row["options"].reverse()
    elif change == "extra":
        data["origin"] = "synthetic"
    elif change == "key":
        row["expected"] = "operation_failed"
    elif change == "id":
        row["id"] = "../scene"
    if change == "link":
        target = path.rename(path.with_suffix(".source"))
        path.symlink_to(target)
    elif change == "oversize":
        path.write_text(json.dumps(data) + " " * 4097)
    elif change == "duplicate":
        path.write_text('{"schema":"unused",' + json.dumps(data)[1:])
    elif change == "float":
        path.write_text('{"x":1.0,' + json.dumps(data)[1:])
    else:
        path.write_text(json.dumps(data))
    monkeypatch.setattr(provider, "_execute", lambda *a, **k: pytest.fail("unverified export"))
    assert main(blinded + ["--execute"]) == 2
    error = _result(capsys)
    assert error["authority"] == "none"
    assert "private-token-here" not in str(error) and str(path) not in str(error)


@pytest.mark.parametrize(
    "flags", [["--budget", "0"], ["--budget", "13"], ["--timeout", "nan"], ["--timeout", "181"]]
)
def test_challenge_refuses_unbounded_invocation(blinded, monkeypatch, capsys, flags):
    monkeypatch.setattr(provider, "_execute", lambda *a, **k: pytest.fail("invalid options"))
    assert main(blinded + ["--execute", *flags]) == 2
    assert _result(capsys)["authority"] == "none"


def test_challenge_interruption_is_visible_and_retry_limit_is_enforced(
    blinded, monkeypatch, capsys
):
    def interrupted(*a, **k):
        raise KeyboardInterrupt

    monkeypatch.setattr(provider, "_execute", interrupted)
    assert main(blinded + ["--execute"]) == 130
    assert main(blinded + ["--export"]) == 0
    exported = _result(capsys)
    assert len(exported["attempts"]) == 1
    assert exported["attempts"][0]["status"] == "unavailable"
    monkeypatch.setattr(provider, "_execute", lambda *a, **k: ("ok", b"other"))
    for _ in range(2):
        assert main(blinded + ["--execute", "--retry"]) == 1
        assert _result(capsys)["executed"] == 1
    assert main(blinded + ["--execute", "--retry"]) == 0
    assert _result(capsys)["executed"] == 0
    assert main(blinded + ["--export"]) == 0
    final = _result(capsys)["attempts"]
    assert [r["status"] for r in final] == ["unavailable", "invalid", "invalid"]
    assert [r["attempt"] for r in final] == [1, 2, 3]


def test_challenge_detects_local_ledger_drift(blinded, monkeypatch, capsys):
    monkeypatch.setattr(provider, "_execute", lambda *a, **k: ("ok", b"verification_failed"))
    assert main(blinded + ["--execute"]) == 0
    assert _result(capsys)["executed"] == 1
    with Pulse(blinded[1]) as pulse:
        pulse.db.execute("UPDATE cursors SET value='{}' WHERE key LIKE 'challenge:%'")
    monkeypatch.setattr(provider, "_execute", lambda *a, **k: pytest.fail("ledger changed"))
    assert main(blinded + ["--execute"]) == 2
    assert _result(capsys)["error"] == "challenge_ledger_mismatch"


def test_challenge_requires_complete_execute_option(blinded, monkeypatch, capsys):
    monkeypatch.setattr(provider, "_execute", lambda *a, **k: pytest.fail("unexpected request"))
    with pytest.raises(SystemExit) as exc:
        main(blinded + ["--exec"])
    assert exc.value.code == 2
    assert "--exec" in capsys.readouterr().err


def test_challenge_excludes_concurrent_workers_without_stopping_ingestion(
    blinded, monkeypatch, capsys
):
    from pathlib import Path

    from wellpulse import challenge

    def request(*args, **kwargs):
        with Pulse(blinded[1]) as other:
            with pytest.raises(PulseError, match="challenge_busy"):
                challenge.run(other, Path(blinded[-1]).read_bytes(), execute=True, retry=True)
            assert other.feed([event()])["created"] == 1
        return "ok", b"operation_failed"

    monkeypatch.setattr(provider, "_execute", request)
    assert main(blinded + ["--execute"]) == 0
    assert _result(capsys)["executed"] == 1
    with Pulse(blinded[1]) as pulse:
        assert pulse.verify()["cases"] == 1


def test_runtime_decision_sends_only_one_closed_observation(monkeypatch, capsys):
    from wellpulse.observation import OPTIONS, TEXT

    captures = []

    class Decision:
        def open(self, request, timeout):
            captures.append(json.loads(request.data))
            return self

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self, limit):
            return json.dumps(
                {
                    "model": provider.D1,
                    "decision_source": "native_d1",
                    "answers": {"diagnosis": "operation_blocked"},
                }
            ).encode()

    monkeypatch.setenv("OQLLM_API", provider.API)
    monkeypatch.setenv("OQLLM_MODEL", provider.D1)
    monkeypatch.setenv("OQLLM_API_KEY", "synthetic")
    monkeypatch.setattr(provider.urllib.request, "build_opener", lambda *_: Decision())
    assert provider._decision("obs-review_wait", 7) == 0
    assert capsys.readouterr().out.strip() == "operation_blocked"
    assert len(captures) == 1
    body = captures[0]
    assert body["state"] == {"request": TEXT["review_wait"]}
    assert body["questions"] == [
        {"id": "diagnosis", "type": "choice", "question": provider.TASK, "options": list(OPTIONS)}
    ]
    assert "review_wait" not in json.dumps(body)
    with pytest.raises(PulseError):
        provider._decision("obs-not-allowed", 7)
    assert len(captures) == 1


def test_native_decision_validates_the_questions_in_the_child(blinded, monkeypatch):
    from io import BytesIO
    from pathlib import Path
    from types import SimpleNamespace

    monkeypatch.setattr(provider.urllib.request, "build_opener", lambda *_: pytest.fail("bad job"))
    raw = Path(blinded[-1]).read_bytes().replace(b"unit test", b"private text")
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(buffer=BytesIO(raw)))
    with pytest.raises(PulseError, match="unverified_questions"):
        provider._decision("scene-01", 8)


def test_wrong_suggestion_is_kept_until_review(blinded, monkeypatch, capsys):
    monkeypatch.setattr(provider, "_execute", lambda *a, **k: ("ok", b"operation_failed"))
    assert main(blinded + ["--execute"]) == 0
    assert _result(capsys)["accepted"] == 1
    assert main(blinded + ["--execute", "--retry"]) == 0
    assert _result(capsys)["eligible"] == 0
    assert main(blinded + ["--export"]) == 0
    assert _result(capsys)["attempts"][0]["suggestion"] == "operation_failed"


def test_invalid_challenge_mode_has_no_provider_side_effects(blinded, monkeypatch, capsys):
    monkeypatch.setattr(provider, "_execute", lambda *a, **k: pytest.fail("mixed mode"))
    assert main(blinded + ["--export", "--retry"]) == 2
    assert _result(capsys)["error"] == "invalid_challenge_mode"


def test_pilot_does_not_accept_abbreviated_execution_flag(tmp_path):
    with pytest.raises(SystemExit) as exc:
        main(
            ["--store", str(tmp_path / "store"), "pilot", "PLF-001", "--example", "exit", "--exec"]
        )
    assert exc.value.code == 2


@pytest.mark.parametrize(
    "observation,mode,basis",
    [
        (_waiting_review(), "observed", "review_wait"),
        (_evaluation(), "observed", "task_wait"),
        (event(code="DSL-DIGEST"), "catalog", "catalog"),
    ],
)
def test_adviser_input_preview_matches_provider_without_disclosing_event(
    pulse, monkeypatch, capsys, observation, mode, basis
):
    calls = []
    monkeypatch.setattr(provider.shutil, "which", lambda _: "oqllm")

    def invoke(args, timeout):
        calls.append(args)
        return "ok", b"A"

    monkeypatch.setattr(provider, "_execute", invoke)
    pulse.feed([observation])
    assert pulse.sync(tickets=True)["linked"] == 1
    row = pulse.record("PLF-001")
    assert main(["--store", str(pulse.root), "show", "PLF-001", "--advice-input"]) == 0
    data = _result(capsys)
    assert not calls and not row["opinions"]
    assert data["basis"] == basis and data["mode"] == mode and data["authority"] == "none"
    assert row["case_id"] not in str(data) and "PLF-001" not in str(data)
    assert "never-copy" not in str(data) and "do=private" not in str(data)
    assert data == pulse.advice_input(row["card"])
    assert data["description"] in data["qwen_prompt"] and len(data["options"]) == 3
    assert data["question"]
    pulse.advise("PLF-001", models=(provider.QWEN,))
    assert len(calls) == 1 and calls[0][-1] == data["qwen_prompt"]


def test_summary_distinguishes_unattempted_missing_and_recovered_responses(pulse, monkeypatch):
    record = open_case(pulse)
    pulse.feed([_waiting_review(2)])
    monkeypatch.setattr(provider.shutil, "which", lambda _: "oqllm")
    replies = iter([("timeout", b""), ("ok", b"C"), ("ok", b"operation_failed")])
    monkeypatch.setattr(provider, "_execute", lambda *a, **k: next(replies))
    pulse.advise(record["card"])
    coverage = pulse.summary()["advice_coverage"]
    assert coverage[provider.D1] == {
        "not_attempted": 1,
        "first_accepted": 0,
        "first_missing": 1,
        "recovered": 0,
        "accepted": 0,
        "missing": 1,
    }
    assert coverage[provider.QWEN]["first_accepted"] == 1
    pulse.advise(record["card"])
    updated = pulse.summary()["advice_coverage"]
    assert updated[provider.D1] == {
        "not_attempted": 1,
        "first_accepted": 0,
        "first_missing": 1,
        "recovered": 1,
        "accepted": 1,
        "missing": 0,
    }
    assert updated[provider.QWEN] == coverage[provider.QWEN]
    assert pulse.record("PLF-001")["review"] is None


def _reconciliation(reason="blocked", failure=""):
    record = event(source="validator-agent")
    record.update(schema=URT, repository="org/repo", stage="completed")
    record["uri"]["raw"] = "proc://subactor/validator-agent/local-reconcile-blocked"
    metadata = record["metadata"]
    metadata.update(
        repository=record["repository"],
        reconcile_status="blocked",
        reason=reason,
        failure_class=failure,
    )
    checksum = digest(metadata)
    record["event_id"] = f"val-rec-{checksum[:12]}-{record['urt']['at_us']}"
    record["outputs"] = [
        {
            "role": "reconcile_outcome",
            "urn": "urn:uritime:validator:reconcile:blocked",
            "digest": "ni:///sha-256;" + checksum,
        }
    ]
    return record


@pytest.mark.parametrize("reason", ["ci_blocked", "git_conflict", "blocked", "unlisted"])
def test_validator_report_can_carry_a_bound_blocked_outcome(reason):
    entry = detect(_reconciliation(reason))[0]
    assert entry.signal == "operation_blocked" and entry.outcome == "blocked"
    assert entry.basis == ("review_wait" if reason == "ci_blocked" else "task_wait")
    assert "unlisted" not in repr(entry) and "never-copy" not in repr(entry)


@pytest.mark.parametrize(
    "change",
    [
        "route",
        "hash",
        "metadata",
        "role",
        "urn",
        "duplicate",
        "timestamp",
        "repo",
        "source",
        "schema",
        "stage",
        "id",
        "missing",
        "malformed",
    ],
)
def test_unbound_validator_record_cannot_suppress_a_check_failure(change):
    row = _reconciliation()
    output = row["outputs"][0]
    if change == "route":
        row["uri"]["raw"] += "-other"
    elif change == "hash":
        output["digest"] += "0"
    elif change == "metadata":
        row["metadata"]["reason"] = "updated"
    elif change == "role":
        output["role"] = "other"
    elif change == "urn":
        output["urn"] += "-other"
    elif change == "duplicate":
        row["outputs"].append(output)
    elif change == "timestamp":
        row["urt"]["at_us"] += 1
    elif change == "repo":
        row["repository"] += "-other"
    elif change == "source":
        row["source"] = "onedev-agent"
    elif change == "schema":
        row["schema"] = BUS
    elif change == "stage":
        row["stage"] = "other"
    elif change == "id":
        row["event_id"] += "0"
    elif change == "missing":
        del row["outputs"]
    elif change == "malformed":
        row["outputs"] = {"role": "reconcile_outcome"}
    result = detect(row)[0]
    assert result.signal == "verification_failed" and result.outcome is None
    if row["source"] == "validator-agent":
        assert result.basis == "catalog"


def test_reconcile_outcome_preserves_concrete_failure_class():
    result = detect(_reconciliation(failure="env_drift"))[0]
    assert result.signal == "version_drift" and result.outcome == "blocked"
    assert result.basis == "catalog"


@pytest.mark.parametrize("field", [[], {}, 1, None])
def test_malformed_failure_class_cannot_select_an_observed_block(field):
    result = detect(_evaluation(failure=field))[0]
    assert result.signal == "operation_failed" and result.basis == "catalog"


def _deferred_cycle():
    row = event(status="degraded", source="process-envelope")
    row.update(
        schema=URT,
        stage="completed",
        log_type="lifecycle",
        uri={"raw": "proc://subactor/process-envelope/daemon-cycle"},
        inputs=[],
        outputs=[],
        metadata={
            "daemon_status": "deferred_planfile_busy",
            "applied": "0",
            "evaluated": "0",
            "in_flight": "-1",
        },
        summary="never-copy-this-message",
    )
    return row


def test_deferred_planfile_cycle_records_a_wait_without_naming_a_cause(pulse):
    row = _deferred_cycle()
    (result,) = detect(row)
    assert (result.signal, result.basis, result.outcome) == (
        "operation_blocked",
        "task_wait",
        "blocked",
    )
    pulse.feed([row])
    assert pulse.sync(tickets=True)["linked"] == 1
    request = pulse.advice_input("PLF-001")
    assert request["basis"] == "task_wait" and request["mode"] == "observed"
    assert request["authority"] == "none"
    for text in ("never-copy", "deferred_planfile_busy", "daemon-cycle", "process-envelope"):
        assert text not in str(request)
    assert pulse.feed([row])["replayed"] == 1
    assert pulse.verify(links=True)["tickets"] == 1


@pytest.mark.parametrize(
    "change",
    [
        {"schema": BUS},
        {"source": "other"},
        {"kind": "sensor"},
        {"log_type": "deployment"},
        {"stage": "started"},
        {"uri": {"raw": "proc://test/daemon-cycle"}},
        {"uri": {"raw": "proc://subactor/process-envelope/daemon-cycle?unexpected"}},
        {"uri": "proc://subactor/process-envelope/daemon-cycle"},
        {"inputs": None},
        {"outputs": [{}]},
        {"urt": {}, "at_us": 1},
    ],
)
def test_deferred_planfile_cycle_requires_the_complete_urtlog_shape(change):
    row = _deferred_cycle()
    row.update(change)
    (result,) = detect(row)
    assert (result.signal, result.basis, result.outcome) == ("event_invalid", "catalog", None)


def test_deferred_planfile_cycle_without_urt_preserves_event_identity():
    row = _deferred_cycle()
    row["at_us"] = row.pop("urt")["at_us"]
    (result,) = detect(row)
    assert result.signal == "event_invalid" and result.outcome is None
    assert result.identity == digest([URT, row["source"], row["event_id"], row["at_us"]])


@pytest.mark.parametrize(
    "change",
    [
        {"daemon_status": "backpressure_paused"},
        {"applied": "1"},
        {"evaluated": 0},
        {"in_flight": "0"},
        {"failure_class": "code_defect"},
        {"reason": "other"},
    ],
)
def test_deferred_planfile_cycle_requires_consistent_metadata(change):
    row = _deferred_cycle()
    row["metadata"].update(change)
    (result,) = detect(row)
    assert (result.signal, result.basis, result.outcome) == ("event_invalid", "catalog", None)


@pytest.mark.parametrize(
    "status,expected",
    [("succeeded", None), ("failed", "operation_failed"), ("DEGRADED", "event_invalid")],
)
def test_deferred_planfile_cycle_does_not_override_other_states(status, expected):
    row = _deferred_cycle()
    row["status"] = status
    (result,) = detect(row)
    assert result.signal == expected and result.outcome is None


def _tutorial(*, template=False):
    """Synthetic producer records with metadata outside the URI Bus event ID."""
    from datetime import UTC, datetime, timedelta

    def row(kind, stage, status, raw, at, meta, output=None, cause=None):
        timestamp = datetime(2024, 1, 1, tzinfo=UTC) + timedelta(microseconds=at)
        iso = timestamp.strftime("%Y-%m-%dT%H:%M:%S.%f").rstrip("0").rstrip(".") + "Z"
        stamp = 1_704_067_200_000_000 + at
        wire = {
            "kind": kind,
            "uri": raw,
            "at_us": stamp,
            "run": None,
            "cause": cause,
            "status": status,
        }
        identifier = "evt-" + digest(wire)[:16]
        anchor = None if kind == "intent" else kind
        prefix = "PLAN" if kind == "intent" else kind.upper()
        when = f"at={iso}" + (f", anchor={anchor}" if anchor else "")
        return {
            "schema": URT,
            "source": "cotutorial",
            "actor": "cotutorial",
            "owner_principal": "cotutorial",
            "kind": kind,
            "stage": stage,
            "status": status,
            "event_id": identifier,
            "call_path": "/" + identifier,
            "log_type": "lifecycle" if kind == "intent" else kind,
            "log_urn": None,
            "uri": {"raw": raw},
            "urt": {"at_us": stamp, "at": iso, "anchor": anchor},
            "inputs": [],
            "outputs": [{"urn": output, "planned": True}] if output else [],
            "parent_run_id": None,
            "run_id": None,
            "metadata": meta,
            "causation_id": cause,
            "dsl": (
                f"{prefix} URT({when}) URI({raw}) URN_IN(none) "
                f"URN_OUT({output or 'none'}) STATUS({status})"
            ),
        }

    root = row(
        "template",
        "defined",
        "active",
        "proc://cotutorial/scenario/private-demo",
        0,
        {"tutorial_id": "private-demo", "plan_hash": "c" * 64, "step_count": 1},
        "urn:cotutorial:scenario:private-demo",
    )
    parent = root["event_id"]
    mode = ("template", "defined", "defined") if template else ("intent", "commissioned", "planned")
    step = row(
        *mode,
        "proc://cotutorial/step/private-demo/ready",
        1,
        {"step_id": "ready", "order": 1, "actor": "machine", "kind": "read", "actions": []},
        "urn:cotutorial:step:private-demo:ready",
        parent,
    )
    sensor = row(
        "sensor",
        "observed",
        "unknown",
        "sensor://sample/result",
        100,
        {"step_id": "ready", "declared": True},
        cause=parent,
    )
    return root, step, sensor


@pytest.mark.parametrize("template", [True, False])
def test_linked_tutorial_declaration_is_quiet_only_in_context(pulse, template):
    records = _tutorial(template=template)
    assert detect(records[-1])[0].signal == "event_invalid"
    assert pulse.feed(records)["quiet"] == 3
    assert pulse.feed(records)["replayed"] == 3
    assert pulse.summary()["cases"] == 0


@pytest.mark.parametrize("format", ["jsonl", "sqlite", "archive"])
def test_tutorial_cursor_survives_batch_boundaries_and_restart(tmp_path, format):
    from wellpulse.archives import recover_archives

    records = _tutorial(template=True)
    source = tmp_path / "input"
    if format == "archive":
        source, _ = archive_source(tmp_path, records=records)
    elif format == "sqlite":
        with sqlite3.connect(source) as db:
            db.execute("CREATE TABLE events(seq INTEGER PRIMARY KEY, at_us, record_json)")
            for r in records:
                db.execute(
                    "INSERT INTO events(at_us,record_json) VALUES(?,?)",
                    (r["urt"]["at_us"], json.dumps(r)),
                )
        db.close()
    else:
        source.write_text(
            "".join(json.dumps({"record_json": json.dumps(r)}) + "\n" for r in records)
        )
    for index in range(3):
        with Pulse(tmp_path / "store") as p:
            if format == "archive":
                stats = next(recover_archives(p, source, start_us=1, limit=1))["feed"]
            elif format == "sqlite":
                stats = read_sqlite(p, source, limit=1)
            else:
                stats = read_jsonl(p, source, limit=1)
            assert stats["quiet"] == 1
            assert p.summary()["observations"] == index + 1
            assert p.summary()["cases"] == 0
            for key, value in p.db.execute("SELECT key,value FROM cursors"):
                assert "private-demo" not in key
                assert not any(b in value for b in (b"ready", b"private-demo", b"evt-", b"proc://"))


@pytest.mark.parametrize(
    "change",
    [
        "orphan",
        "early",
        "ambiguous",
        "missing_step",
        "marker",
        "output",
        "stage",
        "spoof",
        "dsl",
        "value",
        "producer",
        "cause",
        "inputs",
        "order",
        "unplanned",
        "collision",
        "foreign",
        "bad_clock",
    ],
)
def test_tutorial_near_misses_stay_reviewable(pulse, change):
    root, step, sensor = _tutorial()
    if change == "order":
        step["metadata"]["order"] = True
    if change == "unplanned":
        step["outputs"][0]["planned"] = False
    if change == "bad_clock":
        root["urt"]["at_us"] += 1
    edits = {
        "marker": {"metadata": {"declared": 1, "step_id": "ready"}},
        "value": {"metadata": {**sensor["metadata"], "value": False}},
        "output": {"outputs": [{}]},
        "inputs": {"inputs": [{}]},
        "stage": {"stage": "completed"},
        "spoof": {"event_id": "other"},
        "dsl": {"dsl": ""},
        "producer": {"actor": "other"},
        "cause": {"causation_id": "missing"},
        "foreign": {"source": "other"},
    }
    sensor.update(edits.get(change, {}))
    before = {
        "orphan": [step],
        "early": [root],
        "missing_step": [root],
        "ambiguous": [root, step, step],
        "collision": [root, step, dict(step, metadata={**step["metadata"], "order": 2})],
    }.get(change, [root, step])
    pulse.feed([*before, sensor] + ([step] if change == "early" else []))
    row = pulse.db.execute("SELECT cid FROM events WHERE evidence=?", (digest(sensor),)).fetchone()
    assert row and row[0] and pulse.record(row[0])["signal"] == "event_invalid"


@pytest.mark.parametrize("level", ["alert", "critical"])
def test_tutorial_marker_never_masks_an_alarm(pulse, level):
    root, step, sensor = _tutorial()
    stats = pulse.feed([root, step, dict(sensor, status=level)])
    assert stats["created"] == 1
    assert (
        pulse.record(pulse.db.execute("SELECT cid FROM cases").fetchone()[0])["signal"]
        == "operation_failed"
    )


@pytest.mark.parametrize("change", ["rotation", "replacement", "other_source"])
def test_tutorial_context_is_local_to_one_continuous_source(pulse, tmp_path, change):
    file = tmp_path / "in"
    root, step, sensor = _tutorial()
    file.write_text(json.dumps(root) + "\n" + json.dumps(step) + "\n")
    assert read_jsonl(pulse, file)["quiet"] == 2
    if change == "rotation":
        file.rename(tmp_path / "out")
    elif change == "other_source":
        file = tmp_path / "another"
    file.write_text(json.dumps(sensor) + "\n")
    assert read_jsonl(pulse, file)["created"] == 1
    assert pulse.verify()["cases"] == 1


@pytest.mark.parametrize("bad", ["old_cursor", "other_key", "corrupt", "expired"])
def test_tutorial_evidence_expiry_and_binding(bad):
    from wellpulse.declarations import MAX_RECORDS, TutorialPlan

    root, step, sensor = _tutorial()
    state = TutorialPlan()
    for row in (root, step):
        state.observe(row, row["urt"]["at_us"])
    position = {"offset": 42}
    state.checkpoint("source", position)
    if bad == "old_cursor":
        position["offset"] += 1
    elif bad == "corrupt":
        position["tutorial"]["plan"]["start"] -= 1
    restored = TutorialPlan()
    restored.restore("elsewhere" if bad == "other_key" else "source", position)
    if bad == "expired":
        assert restored.observe(sensor, sensor["urt"]["at_us"])
        for _ in range(MAX_RECORDS):
            restored.advance()
    assert not restored.observe(sensor, sensor["urt"]["at_us"])


def test_tutorial_rollback_keeps_the_previous_cursor(pulse, tmp_path):
    root, step, sensor = _tutorial()
    path = tmp_path / "input"
    path.write_text("".join(json.dumps(r) + "\n" for r in (root, step, sensor)))
    assert read_jsonl(pulse, path, limit=1)["quiet"] == 1
    before = pulse.db.execute("SELECT value FROM cursors").fetchone()[0]
    pulse.db.execute(
        "CREATE TRIGGER stop_cursor BEFORE INSERT ON cursors "
        "BEGIN SELECT RAISE(ABORT,'test_rollback'); END"
    )
    with pytest.raises(sqlite3.IntegrityError, match="test_rollback"):
        read_jsonl(pulse, path, limit=1)
    assert pulse.summary()["observations"] == 1
    assert pulse.db.execute("SELECT value FROM cursors").fetchone()[0] == before
    pulse.db.execute("DROP TRIGGER stop_cursor")
    assert read_jsonl(pulse, path)["quiet"] == 2


def test_tutorial_late_proof_never_rewrites_a_ticket(pulse, tmp_path):
    records = _tutorial()
    assert pulse.feed([records[-1]])["created"] == 1
    assert pulse.sync(tickets=True)["linked"] == 1
    original = pulse.record("PLF-001")
    assert pulse.feed(records)["replayed"] == 1
    assert original["signal"] == "event_invalid" and original == pulse.record("PLF-001")
    assert pulse.verify(links=True)["tickets"] == 1

    # A single record is still inconclusive. Exercise the reviewed context in
    # a different store so the original event cannot be silently reclassified.
    proof = json.dumps(records, sort_keys=True).encode()
    review = decision(original, proof, "false_positive")
    review["reviewer"] = "pilot"
    pulse.review(review, proof)
    assert pulse.sync(tickets=True)["notes"] == 1
    assert pulse.verify(links=True)["verdicts"] == {"false_positive": 1}
    (label,) = pulse.regression_cases()
    assert label["expect"] is None and not pulse.assess(label["ticket"], records[-1])["matched"]
    with Pulse(tmp_path / "replay") as replay:
        assert replay.feed(records)["quiet"] == len(records)
        assert replay.summary()["cases"] == 0
    assert pulse.record("PLF-001")["signal"] == label["original"]
