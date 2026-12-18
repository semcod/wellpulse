"""Run a pinned, blinded Live challenge. Only the separate Live grader knows the key."""

from __future__ import annotations

import math
import os
from contextlib import contextmanager

from wellmanifest_live.operations.check import canonical, decode, digest

from . import provider
from .store import ensure

QUESTIONS_SHA256 = "fe8a6b9e5cfb2394f211c5e43668625bf8438602d303b0ac45e2d11ac859f128"
MAX_BYTES = 4096
MAX_ATTEMPTS = 3


def _questions(raw):
    ensure(type(raw) is bytes and len(raw) <= MAX_BYTES, "invalid_questions")
    data = decode(raw)
    # A structural schema alone would allow unreviewed content or a reordered menu.
    ensure(digest(data) == QUESTIONS_SHA256, "unverified_questions")
    return data


def question(raw, selector):
    """Check the pin independently in the adviser and the isolated D1 child."""
    for scene in _questions(raw)["cases"]:
        if selector == scene["id"]:
            return scene["observation"], scene["options"]
    ensure(False, "unknown_question")


@contextmanager
def _exclusive(root):
    # A provider call can take minutes. Serialize challenge workers only, without
    # holding a write transaction or blocking the sensor during a network call.
    import fcntl

    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            ensure(False, "challenge_busy")
        yield
    finally:
        os.close(fd)


def _load(pulse, key):
    row = pulse.db.execute("SELECT value FROM cursors WHERE key=?", (key,)).fetchone()
    pin = pulse.db.execute("SELECT value FROM metadata WHERE name=?", (key,)).fetchone()
    if row is None and pin is None:
        return []
    ensure(row and pin and type(row[0]) is bytes, "challenge_ledger_mismatch")
    attempts = decode(row[0])
    ensure(
        isinstance(attempts, list)
        and len(attempts) <= 12 * MAX_ATTEMPTS
        and digest([key, attempts]) == pin[0],
        "challenge_ledger_mismatch",
    )
    return attempts


def _save(pulse, key, before, after):
    with pulse.transaction():
        ensure(_load(pulse, key) == before, "challenge_changed")
        pulse.db.execute("INSERT OR REPLACE INTO cursors VALUES(?,?)", (key, canonical(after)))
        pulse.db.execute("INSERT OR REPLACE INTO metadata VALUES(?,?)", (key, digest([key, after])))


def _history(scenes, attempts):
    options = {scene["id"]: scene["options"] for scene in scenes}
    histories = {(scene, model): [] for scene in options for model in provider.MODELS}
    for item in attempts:
        ensure(
            isinstance(item, dict)
            and set(item) == {"id", "model", "attempt", "status", "suggestion"}
            and isinstance(item["id"], str)
            and item["id"] in options
            and item["model"] in provider.MODELS
            and type(item["attempt"]) is int,
            "challenge_attempt_mismatch",
        )
        history = histories[item["id"], item["model"]]
        ensure(
            item["attempt"] == len(history) + 1 <= MAX_ATTEMPTS
            and (not history or history[-1]["status"] != "accepted"),
            "challenge_attempt_order",
        )
        status, choice = item["status"], item["suggestion"]
        ensure(
            (status == "accepted" and choice in options[item["id"]])
            or (status in ("timeout", "unavailable", "invalid") and choice is None),
            "challenge_attempt_result",
        )
        history.append(item)
    return histories


def _eligible(history, retry):
    if not retry:
        return not history
    return 0 < len(history) < MAX_ATTEMPTS and history[-1]["status"] != "accepted"


def run(pulse, raw, *, execute=False, retry=False, export=False, budget=1, timeout=85.0):
    """One bounded round. Reserve attempts durably before crossing the provider boundary."""
    ensure(not (export and (execute or retry)), "invalid_challenge_mode")
    ensure(type(budget) is int and 1 <= budget <= 12, "invalid_budget")
    ensure(math.isfinite(timeout) and 1 <= timeout <= 180, "invalid_timeout")
    data = _questions(raw)
    key = "challenge:" + QUESTIONS_SHA256
    with _exclusive(pulse.root):
        with pulse.transaction():
            attempts = _load(pulse, key)
        histories = _history(data["cases"], attempts)
        if export:
            return {
                "schema": "wellmanifest.live/attempts/v1",
                "questions_sha256": QUESTIONS_SHA256,
                "attempts": attempts,
            }
        eligible = [pair for pair, history in histories.items() if _eligible(history, retry)]
        selected = eligible[:budget] if execute else []
        missing = 0
        for scene, model in selected:
            # A crash leaves a visible unavailable attempt, requiring an explicit retry.
            reserved = {
                "id": scene,
                "model": model,
                "attempt": len(histories[scene, model]) + 1,
                "status": "unavailable",
                "suggestion": None,
            }
            pending = attempts + [reserved]
            _save(pulse, key, attempts, pending)
            vote = provider.advise(
                scene, model, pulse.catalog, timeout=timeout, questions=canonical(data)
            )
            ensure(
                set(vote) == {"model", "status", "suggestion"} and vote["model"] == model,
                "challenge_model_mismatch",
            )
            updated = attempts + [dict(reserved, **vote)]
            histories = _history(data["cases"], updated)
            _save(pulse, key, pending, updated)
            attempts = updated
            missing += int(vote["status"] != "accepted")
        return {
            "schema": "semcod.wellpulse/challenge/v1",
            "questions_sha256": QUESTIONS_SHA256,
            "authority": "none",
            "eligible": len(eligible),
            "planned": min(len(eligible), budget),
            "executed": len(selected),
            "missing_this_run": missing,
            "attempts": len(attempts),
            "accepted": sum(bool(h) and h[-1]["status"] == "accepted" for h in histories.values()),
            "retryable": sum(_eligible(h, True) for h in histories.values()),
            "not_attempted": sum(not h for h in histories.values()),
        }
