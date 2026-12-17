"""Replay a synthetic example against a reviewed case, without reopening its ticket."""

from __future__ import annotations

import hashlib
import os
import time
from datetime import UTC, datetime
from pathlib import Path

from planfile import Planfile
from wellmanifest_live.operations.check import digest

from . import _pilot_gateway as gateway
from . import _pilot_transport as transport
from .bridge import write
from .detector import BUS, load
from .store import PulseError, ensure

SCHEMA = "semcod.wellpulse/pilot/v1"


def _signals(result):
    errors = {
        "upstream": "UPSTREAM_ERROR",
        "unreachable": "DISCOVERY_UNREACHABLE",
        "timeout": "TIMEOUT",
        "unconfigured": "SERVICE_UNAVAILABLE",
        "worker": "SERVICE_UNAVAILABLE",
        "transport": "UPSTREAM_ERROR",
        "model": "POLICY-MODEL",
        "provider": "POLICY-PROVIDER",
    }
    attempts = result["attempts"]
    codes = [errors.get(status, "PILOT_PROVIDER") for status in attempts if status != "ok"]
    if result["passed"]:
        codes.append("COMPLETE")
    elif not codes or attempts[-1] == "ok":
        if result.get("recorded") and result.get("matched") is False:
            codes.append("PILOT_MISMATCH")
        else:
            codes.append("PILOT_EXECUTION")
    routes = result.get("attempt_gateways") or [result["gateway"]] * len(codes)
    for pos, code in enumerate(codes):
        route = routes[pos]
        when = result["finished_us"] + pos
        meta = {"code": code, "gateway": route, "run_digest": result["run"]}
        if code == "PILOT_MISMATCH":
            meta["failure_fingerprint"] = digest(
                [route, result["example"], result["original"], result["choice"]]
            )
        yield {
            "schema": BUS,
            "event_id": "evt-" + result["run"][:32] + "-" + str(pos),
            "kind": "log",
            "stage": "completed",
            "source": "oqllm",
            "urt": {
                "at_us": when,
                "at": datetime.fromtimestamp(when / 1e6, UTC).isoformat().replace("+00:00", "Z"),
            },
            "uri": {"raw": "proc://oqllm/diagnostic-review/" + route},
            "status": "succeeded" if code == "COMPLETE" else "failed",
            "metadata": meta,
        }


def diagnosis(original, choice):
    """Derive the verdict from one independent class and the original detector signal."""
    signal, _ = gateway.CHOICES[choice]
    if choice == "A":
        return "false_positive", None
    if choice == "E":
        return "inconclusive", None
    return ("confirmed" if original == signal else "corrected"), signal


def _note(result):
    verdict, signal = diagnosis(result["original"], result["choice"])
    return {
        "schema": "semcod.wellpulse/opinion/v1",
        "case": result["case"],
        "version": result["version"],
        "model": result["model"],
        "verdict": verdict,
        "signal": signal,
        "receipt": result["response_sha256"],
        "authority": "none",
    }


def _recorded(root, result):
    queue = root / "queue"
    ensure(
        queue.is_dir()
        and not queue.is_symlink()
        and (queue / ".planfile").is_dir()
        and not (queue / ".planfile").is_symlink()
        and not any(p.is_symlink() for p in (queue / ".planfile").rglob("*")),
        "pilot_queue",
    )
    ticket = Planfile(str(queue)).get_ticket(result["ticket"], repair_index=False)
    if not ticket or ticket.status.value != "done" or not ticket.outputs:
        return False
    expected = transport.encode(_note(result)).decode()
    return sum(note.splitlines().count(expected) for note in ticket.outputs.notes) == 1


def _evaluate(root, tools, row, result, timeout):
    queue = root / "queue"
    queue.mkdir(mode=0o700)
    body = {
        "schema": SCHEMA,
        "case": result["case"],
        "version": result["version"],
        "example": result["example"],
    }

    def handle(request):
        ensure(request == body, "pilot_request")
        transport.consult(root, tools, result["example"], result["gateway"], timeout, result)
        return transport.encode(_note(result)), "application/json"

    with transport.endpoint(handle) as (endpoint, _, requests):
        budget = 3 * timeout + 140
        item = Planfile(str(queue)).create_ticket(
            "Classify one isolated diagnostic example " + result["example"],
            description="Return a bounded opinion for review. " + row["card"],
            source={
                "tool": "wellpulse-pilot",
                "context": {"parent": row["card"], "digest": result["version"]},
            },
            labels=["wellpulse-advisory", "advisory"],
            executor={"kind": "api", "mode": "automatic"},
            inputs={
                "api_endpoint": endpoint,
                "api_method": "POST",
                "api_body": body,
                "api_timeout_seconds": budget,
                "expect_files_changed": False,
                "patch_mode": False,
            },
            execution={"queue": "pulse-review", "state": "ready", "max_attempts": 1},
            files=[],
            integration=[],
            acceptance_criteria=["Persist a linked suggestion in this isolated queue."],
        )
        ensure(item.id == "PLF-001", "unexpected_pilot_ticket")
        result["ticket"] = item.id
        job = {
            "ticket": item.id,
            "endpoint": endpoint,
            "body": body,
            "timeout": budget,
            "repeat": False,
        }
        outcome = transport.develop(root, tools, job)
        ticket = Planfile(str(queue)).get_ticket(item.id, repair_index=False)
        result["state"] = ticket.status.value
        if outcome.get("done") is not True or requests["calls"] != 1 or "choice" not in result:
            return
        verdict, signal = diagnosis(row["signal"], result["choice"])
        result.update(verdict=verdict, signal=signal)
        review = row["review"]
        expected = (
            None
            if review["verdict"] in {"false_positive", "inconclusive"}
            else (review["corrected_signal"] or row["signal"])
        )
        result["matched"] = verdict == review["verdict"] and signal == expected
        repeat = transport.develop(root, tools, dict(job, repeat=True))
        result["replay_skipped"] = repeat.get("skipped") is True and requests["calls"] == 1
        result["recorded"] = _recorded(root, result)
        result["passed"] = result["matched"] and result["recorded"] and result["replay_skipped"]


def _previous(root, binding):
    path = root / "result.json"
    events = root / "events.jsonl"
    ensure(
        path.is_file()
        and not path.is_symlink()
        and path.stat().st_size <= 16384
        and events.is_file()
        and not events.is_symlink()
        and events.stat().st_size <= 16384,
        "pilot_incomplete",
    )
    data = load(path.read_bytes())
    result = data["result"]
    ensure(
        data["checksum"] == digest(result)
        and all(result.get(k) == v for k, v in binding.items())
        and events.read_bytes() == b"".join(transport.encode(r) + b"\n" for r in _signals(result)),
        "pilot_changed",
    )
    if result.get("recorded"):
        ensure(_recorded(root, result), "pilot_note_changed")
    return dict(result, reused=True)


def pilot(
    pulse,
    reference,
    *,
    example,
    tools=None,
    execute=False,
    transport_name="hosted",
    trial=1,
    timeout=50,
):
    """Use one separate Planfile per challenge. Repeating an ID only checks its receipt."""
    ensure(
        example in gateway.EXAMPLES
        and transport_name in gateway.PLANS
        and type(trial) is int
        and 1 <= trial <= 1000
        and type(timeout) is int
        and 5 <= timeout <= 60,
        "invalid_pilot",
    )
    pulse.verify(links=True)
    row = pulse.record(reference)
    ensure(
        row["review"] and (row["ticket"] or {}).get("state") == "done", "completed_review_required"
    )
    primary = gateway.PLANS[transport_name][0][0]
    binding = {
        "schema": SCHEMA,
        "case": row["card"],
        "original": row["signal"],
        "version": digest(row),
        "example": example,
        "gateway": transport_name,
        "trial": trial,
        "authority": "none",
        "route": gateway.ROUTES[primary],
        "request_sha256": hashlib.sha256(gateway.request_bytes(example, primary)).hexdigest(),
    }
    if len(gateway.PLANS[transport_name]) > 1:
        binding["fallback_route"] = gateway.ROUTES["local"]
        binding["fallback_request_sha256"] = hashlib.sha256(
            gateway.request_bytes(example, "local")
        ).hexdigest()
    binding["run"] = digest(binding)
    if not execute:
        return dict(binding, executed=False, prompt=gateway.prompt(example))
    pilots = pulse.root / "pilots"
    ensure(not pilots.is_symlink(), "unsafe_pilot_directory")
    pilots.mkdir(mode=0o700, exist_ok=True)
    ensure(not pilots.stat().st_mode & 0o077, "unsafe_pilot_directory")
    root = pilots / binding["run"]
    ensure(not root.is_symlink(), "unsafe_pilot_directory")
    if root.exists():
        return _previous(root, binding)
    ensure(tools is not None, "tools_python_required")
    tools = Path(tools)
    ensure(
        tools.is_absolute()
        and all(
            path.is_file() and os.access(path, os.X_OK)
            for path in (tools, tools.parent / "koru", tools.parent / "oqllm")
        ),
        "invalid_tools",
    )
    # Exclusive claim before the first effect. An interrupted run requires a fresh trial.
    root.mkdir(mode=0o700)
    result = dict(binding, executed=True, passed=False, attempts=[], state="unknown")
    try:
        _evaluate(root, tools, row, result, timeout)
        pulse.verify(links=True)
        ensure(digest(pulse.record(reference)) == binding["version"], "review_changed")
    except (OSError, ValueError, TypeError, KeyError, PulseError):
        result.update(passed=False, error="incomplete_or_changed")
    result["finished_us"] = time.time_ns() // 1000
    write(root / "events.jsonl", b"".join(transport.encode(r) + b"\n" for r in _signals(result)))
    write(
        root / "result.json",
        transport.encode({"result": result, "checksum": digest(result)}) + b"\n",
    )
    return dict(result, reused=False)
