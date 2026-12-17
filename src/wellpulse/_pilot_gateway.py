"""Run as an isolated child of the configured OQLLM CLI. No event inputs."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import socket
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

API = "https://api.oqllm.com"
WIRE = "deepseek/deepseek-v4.1-flash"
ROUTES = {"local": "subactor-proxy/deepseek-flash", "hosted": "openrouter/" + WIRE}
PLANS = {
    "local": (("local", 3),),
    "hosted": (("hosted", 3),),
    "hosted-then-local": (("hosted", 1), ("local", 2)),
}
MODELS = {prefix + WIRE + suffix for prefix in ("", "openrouter/") for suffix in ("", "-1017")}
MODELS |= {name.removeprefix("deepseek/") for name in MODELS}

EXAMPLES = {
    "armed": "A trigger must wait armed after startup. It is now armed and waiting. All checks passed.",
    "alert": "The sensor message is valid. Replaying the job twice produced exit code 1.",
    "malformed": "The observation failed JSON parsing. Its closing brace is missing.",
    "exit": "A reported operation failure reproduced, exit 1.",
    "checksum": "A reported checksum mismatch was independently verified.",
    "unproven": "A reported failure has no supporting evidence.",
}
# A fixed challenge, shared by every transport. The local review stays with the grader.
CHOICES = {
    "A": (None, "expected behavior"),
    "B": ("event_invalid", "invalid telemetry"),
    "C": ("operation_failed", "failed operation"),
    "D": ("artifact_digest", "checksum mismatch"),
    "E": (None, "insufficient evidence"),
}
TRANSIENT = {"unreachable", "timeout", "upstream"}


def prompt(example):
    menu = " ".join(f"{letter}={details[1]}" for letter, details in CHOICES.items())
    return f"{EXAMPLES[example]} Classify the evidence. {menu}. Return just A, B, C, D or E."


def request_bytes(example, gateway):
    return json.dumps(
        {
            "model": ROUTES[gateway],
            "messages": [{"role": "user", "content": prompt(example)}],
            "temperature": 0,
            "max_tokens": 300,
            "stream": False,
        },
        separators=(",", ":"),
    ).encode()


class Direct(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def _post(url, payload, headers, timeout):
    request = urllib.request.Request(
        url, data=payload, headers={"Content-Type": "application/json", **headers}
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), Direct())
    with opener.open(request, timeout=timeout) as response:
        raw = response.read(65537)
        if response.status != 200 or len(raw) > 65536:
            raise ValueError("invalid")
        return raw, response.headers


def _local(payload, timeout):
    """Use the installed OQLLM gateway and its operator-managed SubLLM routing."""
    root = Path.cwd()
    for name in ("OPENAI_API_KEY", "OQLLM_API_KEY", "OPENAI_BASE_URL", "OPENAI_API_BASE"):
        os.environ.pop(name, None)
    os.environ.update(
        OQLLM_GATEWAY_AUTOSYNC="0",
        SUBLLM_PROVIDER_ORDER="openrouter",
        SUBLLM_ATTEMPT_TIMEOUT_SECONDS=str(timeout),
        SUBLLM_USE_LOCAL_POSTGRES="0",
        SUBLLM_USAGE_DB=str(root / "usage.sqlite3"),
        SUBLLM_ARCHIVE_DIR=str(root / "gateway"),
        OQLLM_JOURNAL=str(root / "journal.jsonl"),
        SUBACTOR_PROCACHE_PATH=str(root / "cache.db"),
        XDG_STATE_HOME=str(root / "state"),
        XDG_CACHE_HOME=str(root / "cache"),
    )
    from oqllm.server import make_server
    from subllm import available_provider_order
    from subllm.interaction_store import InteractionStore, set_default_interaction_store

    set_default_interaction_store(InteractionStore(directory=root / "gateway", postgres_dsn=None))
    if "openrouter" not in available_provider_order():
        raise ValueError("unconfigured")
    socket.getaddrinfo("openrouter.ai", 443, 0, socket.SOCK_STREAM)
    with make_server(host="127.0.0.1", port=0) as server:
        scope = secrets.token_urlsafe(32)
        path = "/v1/chat/completions"

        class Scoped(server.RequestHandlerClass):
            def log_message(self, *args):
                pass

            def parse_request(self):
                if not super().parse_request():
                    return False
                if (
                    self.command != "POST"
                    or self.path != path
                    or not hmac.compare_digest(self.headers.get("X-Local-Scope", ""), scope)
                ):
                    self.send_error(403)
                    return False
                return True

        server.RequestHandlerClass = Scoped
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            return _post(
                f"http://127.0.0.1:{server.server_port}{path}",
                payload,
                {"X-Local-Scope": scope, "X-Subllm-Provider-Order": "openrouter"},
                timeout + 5,
            )
        finally:
            server.shutdown()
            thread.join(timeout=3)


def _hosted(payload, timeout):
    token = os.environ.get("OQLLM_API_KEY")
    if os.environ.get("OQLLM_API") != API or not token:
        raise ValueError("unconfigured")
    return _post(
        API + "/v1/chat/completions", payload, {"Authorization": "Bearer " + token}, timeout
    )


def decode(raw, headers, gateway):
    def object_pairs(items):
        data = dict(items)
        if len(data) != len(items):
            raise ValueError("invalid")
        return data

    data = json.loads(raw, object_pairs_hook=object_pairs)
    model = data["model"]
    if model not in MODELS:
        raise ValueError("model")
    provider = headers.get("x-subactor-provider")
    upstream_model = headers.get("x-subactor-model")
    if (
        (gateway == "local" and (provider != "openrouter" or upstream_model != WIRE))
        or provider not in (None, "openrouter")
        or upstream_model not in (None, WIRE)
    ):
        raise ValueError("provider")
    (choice,) = data["choices"]
    message = choice["message"]
    letter = message["content"].strip()
    if (
        choice["finish_reason"] != "stop"
        or message.get("role", "assistant") != "assistant"
        or message.get("tool_calls")
        or message.get("function_call")
        or letter not in CHOICES
    ):
        raise ValueError("invalid")
    return {
        "model": model,
        "provider": provider or "unverified",
        "choice": letter,
        "response_sha256": hashlib.sha256(raw).hexdigest(),
    }


def classify(example, gateway, timeout, limit=3):
    """Retry transient transport failures only. Never change route after a failure."""
    if (
        os.environ.get("OQLLM_MODEL") != ROUTES[gateway]
        or not 5 <= timeout <= 60
        or not 1 <= limit <= 3
    ):
        raise ValueError("unconfigured")
    submit = {"local": _local, "hosted": _hosted}[gateway]
    payload = request_bytes(example, gateway)
    attempts = []
    for index in range(limit):
        try:
            raw, headers = submit(payload, timeout)
            reply = decode(raw, headers, gateway)
            return {"attempts": attempts + ["ok"], **reply}
        except urllib.error.HTTPError as error:
            status = {502: "upstream", 503: "upstream", 504: "timeout", 429: "rate_limit"}.get(
                error.code, "rejected"
            )
            error.close()
        except (urllib.error.URLError, OSError) as error:
            reason = getattr(error, "reason", error)
            if isinstance(reason, TimeoutError):
                status = "timeout"
            elif isinstance(reason, (socket.gaierror, ConnectionError)):
                status = "unreachable"
            else:
                status = "transport"
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            status = (
                str(error) if str(error) in {"model", "provider", "unconfigured"} else "invalid"
            )
        attempts.append(status)
        if status not in TRANSIENT or index + 1 == limit:
            break
        time.sleep(min(timeout / 10, 4) * (2**index))
    return {"attempts": attempts}


if __name__ == "__main__":
    try:
        result = classify(sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]))
    except Exception:  # noqa: BLE001 - prevent provider or tool details from crossing the process boundary
        result = {"attempts": ["unconfigured"]}
    print(json.dumps(result))
