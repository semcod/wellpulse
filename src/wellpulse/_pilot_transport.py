"""Temporary loopback endpoints. Neither client can supply the provider request."""

from __future__ import annotations

import hmac
import http.server
import json
import os
import re
import secrets
import shutil
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from . import _pilot_gateway as gateway
from .detector import load
from .provider import _execute
from .store import ensure


def encode(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":")).encode()


@contextmanager
def endpoint(handler, *, opencode=False):
    """Serve one authenticated JSON request and count attempts including replays."""
    token = secrets.token_hex(32)
    path = "/v1/chat/completions" if opencode else "/diagnose/" + token
    lock = threading.Lock()
    state = {"calls": 0}

    class OneShot(http.server.BaseHTTPRequestHandler):
        timeout = 5

        def log_message(self, *args):
            pass

        def do_POST(self):
            try:
                ensure(hmac.compare_digest(self.path, path), "endpoint")
                if opencode:
                    ensure(
                        hmac.compare_digest(
                            self.headers.get("Authorization", ""), "Bearer " + token
                        ),
                        "auth",
                    )
                length = int(self.headers.get("Content-Length", "-1"))
                ensure(
                    not self.headers.get("Transfer-Encoding")
                    and 0 < length <= (196608 if opencode else 2048),
                    "size",
                )
                content = load(self.rfile.read(length))
                with lock:
                    state["calls"] += 1
                    ensure(state["calls"] == 1, "replay")
                body, mime = handler(content)
            except Exception:  # noqa: BLE001 - prevent provider or tool details from crossing the process boundary
                self.send_error(400, "diagnostic unavailable")
                return
            self.send_response(200)
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), OneShot) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_port}"
            yield (url + "/v1" if opencode else url + path), token, state
        finally:
            server.shutdown()
            thread.join(timeout=3)


def _environment(base, tools):
    base.mkdir(mode=0o700)
    env = {
        "PATH": os.pathsep.join([str(tools.parent), os.defpath]),
        "NO_PROXY": "127.0.0.1,localhost",
        "LANG": "C.UTF-8",
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    for key in (
        "HOME",
        "TMPDIR",
        "XDG_CONFIG_HOME",
        "XDG_DATA_HOME",
        "XDG_STATE_HOME",
        "XDG_CACHE_HOME",
    ):
        directory = base / key.lower()
        directory.mkdir(mode=0o700)
        env[key] = str(directory)
    return env


def _run(command, cwd, env, seconds, job=None):
    status, raw = _execute(
        command, seconds, cwd=cwd, environment=env, job=encode(job) if job else None
    )
    if status != "ok":
        return {"attempts": ["timeout" if status == "timeout" else "worker"]}
    try:
        data = load(raw.splitlines()[-1])
    except (ValueError, IndexError):
        return {}
    return data if isinstance(data, dict) else {}


def develop(root, tools, request):
    home = "replay" if request["repeat"] else "executor"
    env = _environment(root / home, tools)
    queue = root / "queue"
    env.update(
        KORU_BIN=str(tools.parent / "koru"),
        KORU_PLANFILE_SYNC="0",
        KORU_PROJECT_ROOT=str(queue),
        KORU_LLM_SHELL_FALLBACK="0",
        KORU_FLEET_LESSONS_PATH=str(root / "lessons.jsonl"),
        KORU_QUEUE_VERIFY_RETRIES="1",
    )
    return _run(
        [tools, "-IB", Path(__file__).with_name("_pilot_worker.py"), "develop"],
        queue,
        env,
        request["timeout"] + 90,
        request,
    )


def _opinion(root, tools, example, transport, timeout, limit):
    # Only the CLI and its single provider child receive the operator's OQLLM environment.
    target = root / ("provider-" + transport)
    target.mkdir(mode=0o700)
    env = {
        key: os.environ[key]
        for key in (
            "HOME",
            "LANG",
            "XDG_CONFIG_HOME",
            "OQLLM_CONFIG_DIR",
            "OQLLM_API_KEY",
            "SSL_CERT_DIR",
            "SSL_CERT_FILE",
        )
        if key in os.environ
    }
    env.update(
        OQLLM_API=gateway.API,
        TMPDIR=str(target),
        PYTHONDONTWRITEBYTECODE="1",
        PATH=os.pathsep.join([str(tools.parent), os.defpath]),
    )
    args = [
        tools.parent / "oqllm",
        "run",
        "exec",
        "-m",
        gateway.ROUTES[transport],
        "--",
        tools,
        "-IB",
        Path(gateway.__file__),
        example,
        transport,
        str(timeout),
        str(limit),
    ]
    return _run(args, target, env, limit * (timeout + 20))


def _valid_attempts(values):
    allowed = gateway.TRANSIENT | {
        "ok",
        "transport",
        "rate_limit",
        "rejected",
        "worker",
        "model",
        "provider",
        "unconfigured",
        "invalid",
    }
    return (
        isinstance(values, list)
        and 1 <= len(values) <= 3
        and all(isinstance(v, str) and v in gateway.TRANSIENT for v in values[:-1])
        and isinstance(values[-1], str)
        and values[-1] in allowed
    )


def _resolve(root, tools, example, plan, timeout, receipt):
    receipt.update(attempts=[], attempt_gateways=[])
    for selected, limit in gateway.PLANS[plan]:
        answer = _opinion(root, tools, example, selected, timeout, limit)
        statuses = answer.get("attempts")
        ensure(_valid_attempts(statuses) and len(statuses) <= limit, "invalid_attempts")
        receipt["attempts"].extend(statuses)
        receipt["attempt_gateways"].extend([selected] * len(statuses))
        if statuses[-1] == "ok":
            ensure(
                answer.get("choice") in gateway.CHOICES
                and answer.get("model") in gateway.MODELS
                and answer.get("provider")
                in ({"openrouter"} if selected == "local" else {"openrouter", "unverified"})
                and re.fullmatch(r"[a-f0-9]{64}", answer.get("response_sha256", "")),
                "provider_response",
            )
            receipt.update(
                {k: answer[k] for k in ("choice", "model", "provider", "response_sha256")}
            )
            receipt["served_by"] = selected
            return
        if statuses[-1] not in gateway.TRANSIENT:
            break
    ensure(False, "provider_unavailable")


def _reply(data, value, sha):
    meta = {"id": "chatcmpl-" + sha[:20], "created": int(time.time()), "model": data["model"]}
    msg = {"role": "assistant", "content": value}
    if not data.get("stream"):
        return encode(
            dict(
                **meta,
                object="chat.completion",
                choices=[{"index": 0, "message": msg, "finish_reason": "stop"}],
            )
        ), "application/json"
    chunks = []
    for delta, reason in ((msg, None), ({}, "stop")):
        part = {"index": 0, "delta": delta, "finish_reason": reason}
        chunks.append(
            b"data: "
            + encode(dict(**meta, object="chat.completion.chunk", choices=[part]))
            + b"\n\n"
        )
    return b"".join(chunks) + b"data: [DONE]\n\n", "text/event-stream"


def _agent_env(root, tools, url, token, model):
    home = root / "client"
    env = _environment(home, tools)
    executable = shutil.which("opencode")
    ensure(executable and os.path.isabs(executable), "missing_opencode")
    config = {
        "provider": {
            "oqllm": {
                "npm": "@ai-sdk/openai-compatible",
                "name": "OQLLM",
                "options": {"baseURL": url, "apiKey": token},
                "models": {model.removeprefix("oqllm/"): {"name": model}},
            }
        },
        "enabled_providers": ["oqllm"],
        "model": model,
        "small_model": model,
        "permission": {"*": "deny"},
        "tools": {"*": False},
        "mcp": {},
        "plugin": [],
        "share": "disabled",
        "autoupdate": False,
        "agent": {k: {"disable": True} for k in ("title", "summary", "compaction")},
    }
    env.update(
        PATH=os.pathsep.join([str(Path(executable).parent), env["PATH"]]),
        OPENCODE_CONFIG_CONTENT=json.dumps(config),
        OPENCODE_DISABLE_AUTOUPDATE="1",
        OPENCODE_DISABLE_MODELS_FETCH="1",
        OPENCODE_DISABLE_PROJECT_CONFIG="1",
        OPENCODE_DISABLE_CLAUDE_CODE="1",
        OPENCODE_DISABLE_DEFAULT_PLUGINS="1",
        OPENCODE_DISABLE_EXTERNAL_SKILLS="1",
        OPENCODE_DISABLE_SHARE="1",
        OPENCODE_DISABLE_FILETIME="1",
        TILLM_AUTO_UPDATE="0",
        TILLM_PROVIDER_ORDER="subscription",
        DO_NOT_TRACK="1",
        npm_config_offline="true",
    )
    return env


def consult(root, tools, example, transport, timeout, receipt):
    """Rebuild the prompt from an enum and expose one letter to the isolated client."""
    question = gateway.prompt(example)
    route = gateway.ROUTES[gateway.PLANS[transport][0][0]]
    model = "oqllm/" + route

    def relay(data):
        ensure(data.get("model") == route, "wire_model")
        users = [m for m in data["messages"] if m.get("role") == "user"]
        content = users[-1]["content"]
        if isinstance(content, list):
            content = "\n".join(p.get("text", "") for p in content if p.get("type") == "text")
        ensure(isinstance(content, str) and question in content, "wire_prompt")
        _resolve(root, tools, example, transport, timeout, receipt)
        return _reply(data, receipt["choice"], receipt["response_sha256"])

    with endpoint(relay, opencode=True) as (url, token, requests):
        env = _agent_env(root, tools, url, token, model)
        cwd = root / "agent"
        cwd.mkdir(mode=0o700)
        job = {"prompt": question, "model": model, "timeout": 3 * timeout + 85}
        answer = _run(
            [tools, "-IB", Path(__file__).with_name("_pilot_worker.py"), "agent"],
            cwd,
            env,
            job["timeout"] + 15,
            job,
        )
    ensure(
        requests["calls"] == 1
        and receipt.get("choice")
        and answer.get("answer") == receipt["choice"],
        "agent_response",
    )
    return receipt["choice"]
