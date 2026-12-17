"""External tools live in a separately installed interpreter. No account credentials."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path


def _develop(request):
    from willman.koru_preflight import inspect_native_ticket_admission
    from willman_ops.koru import develop_ticket
    from willman_ops.planfile import get_ticket

    root = Path.cwd()
    ticket_id = request["ticket"]
    if root.name != "queue" or ticket_id != "PLF-001":
        raise ValueError
    before = get_ticket(ticket_id, str(root))
    inputs = before["inputs"]
    execution = before["execution"]
    if not (
        before["id"] == ticket_id
        and before["status"] == ("done" if request["repeat"] else "open")
        and before["labels"] == ["wellpulse-advisory", "advisory"]
        and not before.get("files")
        and not before.get("integration")
        and before["executor"] == {"kind": "api", "mode": "automatic"}
        and execution["queue"] == "pulse-review"
        and execution["max_attempts"] == 1
        and re.fullmatch(r"http://127\.0\.0\.1:\d+/diagnose/[a-f0-9]{64}", request["endpoint"])
        and inputs["api_endpoint"] == request["endpoint"]
        and inputs["api_method"] == "POST"
        and inputs["api_body"] == request["body"]
        and inputs["api_timeout_seconds"] == request["timeout"]
        and inputs["expect_files_changed"] is False
        and inputs["patch_mode"] is False
        and not inputs.get("api_headers")
        and not inputs.get("env_keys")
        and not inputs.get("uri_processes")
    ):
        raise ValueError
    admission = inspect_native_ticket_admission(root, ticket_id=ticket_id, ticket=before)
    if admission.get("admitted") is not True:
        raise ValueError
    outcome = develop_ticket(
        ticket_id=ticket_id,
        project=str(root),
        queue="pulse-review",
        dry_run=False,
        timeout_seconds=request["timeout"] + 60,
        auto_provision_worktree=False,
        auto_decompose=False,
    )
    return {
        "done": outcome.get("state") == "done" and outcome.get("queue_status") == "completed",
        "skipped": outcome.get("skipped") is True
        and outcome.get("queue_status") == "already_completed",
    }


def _agent(request):
    from tillm.controller import drive_shell_llm
    from tillm.controller_types import ShellDriveRequest

    work = Path.cwd()
    result = drive_shell_llm(
        ShellDriveRequest(
            client_id="opencode",
            prompt=request["prompt"],
            project=work,
            execute=True,
            dry_run=False,
            extra_args=("--format", "json"),
            timeout_seconds=request["timeout"],
            prompt_dir=work / "prompts",
            model=request["model"],
            provider="subscription",
            backend="binary",
        )
    )
    if not (
        result.ok and result.executed and result.exit_code == 0 and result.client_id == "opencode"
    ):
        return {}
    texts = []
    for line in result.stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if not isinstance(event, dict):
            continue
        if event.get("type") in {"tool_use", "error"}:
            return {}
        if event.get("type") == "text":
            texts.append(event["part"]["text"])
    text = "".join(texts).strip()
    return {"answer": text} if re.fullmatch("[A-E]", text) else {}


if __name__ == "__main__":
    try:
        job = json.loads(sys.stdin.buffer.read(8193))
        output = {"agent": _agent, "develop": _develop}[sys.argv[1]](job)
    except Exception:  # noqa: BLE001 - prevent provider or tool details from crossing the process boundary
        output = {}
    print(json.dumps(output))
