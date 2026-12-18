"""Recognize ordered Cotutorial plans. Wire consistency cannot authenticate a sender."""

from __future__ import annotations

import re
from datetime import UTC, datetime

from wellmanifest_live.operations.check import digest

# Only one recent plan is eligible in each continuous source. Beyond these
# limits prefer review to suppressing an unknown reading with stale context.
MAX_STEPS = 256
MAX_RECORDS = 2048
KINDS = {
    "template": ("TEMPLATE", "defined", "template", "template"),
    "intent": ("PLAN", "commissioned", "lifecycle", None),
    "sensor": ("SENSOR", "observed", "sensor", "sensor"),
}


def _segment(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError
    return (
        "".join(c if c.isalnum() or c in "._-" else "-" for c in value.strip().lower()).strip("-")
        or "_"
    )


def _consistent(row, at):
    """Match both the URI Bus builder and URTLog's optional STAGE suffix."""
    kind = row["kind"]
    prefix, stage, log_type, anchor = KINDS[kind]
    uri = row["uri"]["raw"]
    run = row["run_id"]
    status = row["status"]
    if (
        row["actor"] != "cotutorial"
        or row["owner_principal"] != "cotutorial"
        or row["parent_run_id"] is not None
        or row["log_urn"] is not None
        or row["stage"] != stage
        or row["log_type"] != log_type
        or row["urt"]["anchor"] != anchor
        or not isinstance(uri, str)
        or not uri.strip()
        or not isinstance(row["inputs"], list)
        or not isinstance(row["outputs"], list)
        or not row.keys().isdisjoint({"reading", "measurement", "value", "error", "failure_class"})
        or (run is not None and (kind != "intent" or not isinstance(run, str) or not run.strip()))
    ):
        return False
    identity = {
        "kind": kind,
        "uri": uri,
        "at_us": at,
        "run": run,
        "cause": row["causation_id"],
        "status": status,
    }
    if row["event_id"] != "evt-" + digest(identity)[:16]:
        return False
    path = f"/{run}/{stage}" if run else "/" + row["event_id"]
    stamp = datetime.fromtimestamp(at / 1_000_000, tz=UTC)
    iso = stamp.strftime("%Y-%m-%dT%H:%M:%S.%f").rstrip("0").rstrip(".") + "Z"
    if row["call_path"] != path or row["urt"]["at"] != iso:
        return False
    when = f"at={iso}" + (f", anchor={anchor}" if anchor else "")
    inputs = ", ".join(item["urn"] for item in row["inputs"]) or "none"
    outputs = ", ".join(item["urn"] for item in row["outputs"]) or "none"
    dsl = f"{prefix} URT({when}) URI({uri}) URN_IN({inputs}) URN_OUT({outputs}) STATUS({status})"
    stage_text = f" STAGE(stage={stage}, log_type={log_type})"
    return row["dsl"] == dsl or (anchor is not None and row["dsl"] == dsl + stage_text)


def _output(row):
    (output,) = row["outputs"]
    if output["planned"] is not True:
        raise ValueError
    return output["urn"]


class TutorialPlan:
    """Track only digests and bounded integers. Discard ambiguous evidence."""

    def __init__(self):
        self.plan = None

    @staticmethod
    def _checksum(key, cursor, plan):
        position = {k: v for k, v in cursor.items() if k != "tutorial"}
        return digest(["wellpulse/tutorial/v1", key, position, plan])

    def restore(self, key, cursor):
        saved = cursor.get("tutorial")
        if isinstance(saved, dict) and isinstance(saved.get("plan"), dict):
            plan = saved["plan"]
            if saved.get("checksum") == self._checksum(key, cursor, plan):
                self.plan = {**plan, "steps": plan["steps"].copy()}

    def checkpoint(self, key, cursor):
        if self.plan:
            cursor["tutorial"] = {
                "plan": self.plan,
                "checksum": self._checksum(key, cursor, self.plan),
            }

    def advance(self):
        if self.plan:
            self.plan["remaining"] -= 1
            if self.plan["remaining"] <= 0:
                self.plan = None

    def observe(self, row, at):
        kind, status = row["kind"], row["status"]
        if (kind, status) not in (
            ("template", "active"),
            ("template", "defined"),
            ("intent", "planned"),
            ("sensor", "unknown"),
        ):
            return False
        try:
            if not _consistent(row, at):
                raise ValueError
            meta = row["metadata"]
            if status == "active":
                self._start(row, meta, at)
                return False
            if not self.plan or digest(row["causation_id"]) != self.plan["root"]:
                return False
            step = meta["step_id"]
            if not isinstance(step, str) or not step.strip():
                raise ValueError
            if kind == "sensor":
                order = self.plan["steps"].get(digest(step))
                # Producer times: step at start + order, sensor at step + 99 + index.
                return (
                    order is not None
                    and 99 <= at - self.plan["start"] - order < 99 + MAX_RECORDS
                    and row["inputs"] == []
                    and row["outputs"] == []
                    and meta.keys() == {"step_id", "declared"}
                    and meta["declared"] is True
                )
            self._step(row, meta, at, step)
            return kind == "template"
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError, OSError):
            if kind != "sensor":
                self.plan = None
            return False

    def _start(self, row, meta, at):
        scenario = _segment(meta["tutorial_id"])
        count = meta["step_count"]
        if (
            meta.keys() != {"tutorial_id", "step_count", "plan_hash"}
            or type(count) is not int
            or not 1 <= count <= MAX_STEPS
            or not re.fullmatch(r"[a-f0-9]{64}", meta["plan_hash"])
            or row["causation_id"] is not None
            or row["uri"]["raw"] != f"proc://cotutorial/scenario/{scenario}"
            or _output(row) != f"urn:cotutorial:scenario:{scenario}"
            or (self.plan and self.plan["root"] == digest(row["event_id"]))
        ):
            raise ValueError
        self.plan = {
            "root": digest(row["event_id"]),
            "scenario": digest(scenario),
            "count": count,
            "start": at,
            "steps": {},
            "remaining": MAX_RECORDS,
        }

    def _step(self, row, meta, at, step):
        order = meta["order"]
        prefix, scenario, tail = _output(row).rsplit(":", 2)
        key = digest(step)
        steps = self.plan["steps"]
        if (
            meta.keys() != {"step_id", "order", "actor", "kind", "actions"}
            or not isinstance(meta["actions"], list)
            or not isinstance(meta["actor"], str)
            or not meta["actor"].strip()
            or not isinstance(meta["kind"], str)
            or not meta["kind"].strip()
            or type(order) is not int
            or not 1 <= order <= self.plan["count"]
            or at != self.plan["start"] + order
            or key in steps
            or order in steps.values()
            or prefix != "urn:cotutorial:step"
            or digest(scenario) != self.plan["scenario"]
            or tail != _segment(step)
        ):
            raise ValueError
        steps[key] = order
