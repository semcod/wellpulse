"""OQLLM advisers. Accept closed observations, verified fixtures and the Live vocabulary."""

from __future__ import annotations

import json
import math
import os
import selectors
import shutil
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request

from wellmanifest_live.operations.check import Catalog

from .detector import load
from .observation import OPTIONS, TEXT
from .store import ensure

API = "https://api.oqllm.com"
D1 = "d1:2b"
QWEN = "qwen3.5:4b"
MODELS = (D1, QWEN)


def choices(name, catalog):
    ensure(name in catalog.rules, "unknown_signal")
    alternatives = {
        "contract": ["version_drift", "artifact_digest", "policy_violation"],
        "runtime": ["operation_failed", "execution_timeout", "dependency_unavailable"],
        "telemetry": ["traffic_surge", "schema_drift", "event_invalid"],
        "diagnosis": ["ticket_link_drift", "diagnosis_conflict", "event_invalid"],
    }
    group = catalog.rules[name]["category"]
    return sorted(list(dict.fromkeys([name, *alternatives[group]]))[:3])


TASK = "Which signal best describes the observed task?"


def _question(selector, catalog, questions=None):
    if selector.startswith("scene-") or questions is not None:
        from .challenge import question

        text, options = question(questions, selector)
        return text, options, TASK
    if selector.startswith("obs-"):
        basis = selector[4:]
        ensure(basis in TEXT, "unknown_observation")
        return TEXT[basis], OPTIONS, TASK
    options = choices(selector, catalog)
    return catalog.rules[selector]["summary"], options, "What signal best matches the observation?"


def _prompt(text, options, question):
    menu = " ".join(f"{letter}={item}" for letter, item in zip("ABC", options, strict=True))
    instruction = TASK if question == TASK else "Choose the most likely issue."
    return f"{text} {instruction} {menu}. Reply with just A, B or C. /no_think"


def selector_for(row, observation):
    basis = observation["basis"]
    return "obs-" + basis if basis in TEXT else row["signal"]


def preview(row, observation, catalog):
    """Show the current fixed adviser inputs without sending a request."""
    text, options, question = _question(selector_for(row, observation), catalog)
    basis = observation["basis"]
    return {
        **observation,
        "mode": "observed" if basis in TEXT else basis,
        "description": text,
        "question": question,
        "options": list(options),
        "qwen_prompt": _prompt(text, options, question),
        "authority": "none",
    }


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def _decision(name, timeout):
    """Private child of oqllm run exec. Only the chosen class crosses stdout."""
    questions = sys.stdin.buffer.read(4097) if name.startswith("scene-") else None
    text, options, question = _question(name, Catalog(), questions)
    if os.environ.get("OQLLM_API") != API or os.environ.get("OQLLM_MODEL") != D1:
        return 2
    credential = os.environ.get("OQLLM_API_KEY")
    if not credential:
        return 2
    payload = {
        "model": D1,
        "offline": True,
        "timeout": max(1, min(100, int(timeout) - 2)),
        "state": {"request": text},
        "questions": [
            {
                "id": "diagnosis",
                "type": "choice",
                "question": question,
                "options": options,
            }
        ],
    }
    request = urllib.request.Request(
        API + "/v1/decide",
        data=json.dumps(payload).encode(),
        headers={
            "Authorization": "Bearer " + credential,
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.build_opener(NoRedirect()).open(request, timeout=timeout) as response:
            raw = response.read(65537)
            if len(raw) > 65536:
                return 3
            result = load(raw)
    except (OSError, ValueError, RecursionError):
        return 2
    if (
        not isinstance(result, dict)
        or result.get("model") != D1
        or result.get("requested_model", D1) != D1
        or result.get("decision_source") != "native_d1"
        or not isinstance(result.get("answers"), dict)
        or set(result["answers"]) != {"diagnosis"}
        or result["answers"]["diagnosis"] not in options
    ):
        return 3
    print(result["answers"]["diagnosis"])
    return 0


def _execute(args, timeout, *, cwd=None, environment=None, job=None):
    # The CLI resolves credentials itself. No key is placed on the command line.
    names = (
        "PATH",
        "HOME",
        "OQLLM_API_KEY",
        "OQLLM_CONFIG_DIR",
        "XDG_CONFIG_HOME",
        "LANG",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "SYSTEMROOT",
        "TMPDIR",
    )
    env = {k: os.environ[k] for k in names if k in os.environ}
    env.update(OQLLM_API=API, PYTHONDONTWRITEBYTECODE="1")
    if environment is not None:
        env = environment
    if job is not None:
        ensure(len(job) <= 4096, "worker_input_too_large")
    deadline = time.monotonic() + timeout
    with subprocess.Popen(
        args,
        stdin=subprocess.DEVNULL if job is None else subprocess.PIPE,
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        env=env,
        start_new_session=True,
    ) as process:
        try:
            if job is not None:
                process.stdin.write(job)
                process.stdin.close()
            raw = bytearray()
            with selectors.DefaultSelector() as selector:
                selector.register(process.stdout, selectors.EVENT_READ)
                while len(raw) <= 4096:
                    seconds = deadline - time.monotonic()
                    if seconds <= 0 or not selector.select(seconds):
                        return "timeout", b""
                    chunk = os.read(process.stdout.fileno(), 4097 - len(raw))
                    if not chunk:
                        rc = process.wait(timeout=max(0.01, deadline - time.monotonic()))
                        if rc == 3:
                            return "invalid", b""
                        return ("ok", bytes(raw).strip()) if rc == 0 else ("unavailable", b"")
                    raw.extend(chunk)
                return "invalid", b""
        except BrokenPipeError:
            return "unavailable", b""
        except subprocess.TimeoutExpired:
            return "timeout", b""
        finally:
            if process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except (ProcessLookupError, AttributeError):
                    process.kill()


def advise(name, model, catalog, *, timeout, questions=None):
    ensure(model in MODELS and math.isfinite(timeout) and 1 <= timeout <= 180, "model_or_timeout")
    text, options, question = _question(name, catalog, questions)
    tool = shutil.which("oqllm")
    status, choice = "unavailable", None
    if tool:
        if model == D1:
            args = [
                tool,
                "run",
                "exec",
                "-m",
                D1,
                "--",
                sys.executable,
                "-I",
                "-m",
                "wellpulse.provider",
                name,
                str(timeout),
            ]
        else:
            args = [tool, "chat", "-m", QWEN, _prompt(text, options, question)]
        try:
            if model == D1 and questions is not None:
                status, raw = _execute(args, timeout, job=questions)
            else:
                status, raw = _execute(args, timeout)
            if status == "ok":
                if model == D1:
                    candidate = raw.decode("ascii")
                    choice = candidate if candidate in options else None
                elif raw in {b"A", b"B", b"C"}:
                    choice = options[b"ABC".index(raw)]
                status = "accepted" if choice is not None else "invalid"
        except (OSError, UnicodeError, ValueError):
            status = "unavailable"
    return {"model": model, "status": status, "suggestion": choice}


if __name__ == "__main__":
    try:
        sys.exit(_decision(sys.argv[1], float(sys.argv[2])))
    except (OSError, ValueError, RuntimeError, IndexError, TypeError):
        sys.exit(2)
