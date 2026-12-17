"""Transactional case ledger and durable work queue. No raw event storage."""

from __future__ import annotations

import json
import os
import re
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from wellmanifest_live.operations.check import Catalog, canonical, decode, digest

from .detector import Event, detect, invalid

DDL = """
CREATE TABLE IF NOT EXISTS metadata (name TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events (
  identity TEXT PRIMARY KEY, evidence TEXT NOT NULL, observed INTEGER NOT NULL,
  cid TEXT, UNIQUE(identity,evidence)
);
CREATE TABLE IF NOT EXISTS cases (
  cid TEXT PRIMARY KEY, signature TEXT NOT NULL, episode INTEGER NOT NULL,
  hits INTEGER NOT NULL, last_us INTEGER NOT NULL, terminal_us INTEGER,
  ticket TEXT UNIQUE, current BLOB NOT NULL, dirty INTEGER NOT NULL,
  UNIQUE(signature,episode)
);
CREATE TABLE IF NOT EXISTS revisions (
  seq INTEGER PRIMARY KEY, cid TEXT NOT NULL REFERENCES cases(cid),
  revision INTEGER NOT NULL, payload BLOB NOT NULL, checksum TEXT NOT NULL,
  UNIQUE(cid,revision)
);
CREATE TABLE IF NOT EXISTS notes (
  cid TEXT NOT NULL REFERENCES cases(cid), revision INTEGER NOT NULL,
  PRIMARY KEY(cid,revision)
);
CREATE TABLE IF NOT EXISTS cursors (key TEXT PRIMARY KEY, value BLOB NOT NULL);
CREATE INDEX IF NOT EXISTS pending ON cases(dirty);
CREATE INDEX IF NOT EXISTS by_case ON events(cid);
"""


class PulseError(RuntimeError):
    """Bounded diagnostic. Callers must never log raw source or model exceptions."""


def ensure(ok, code):
    if not ok:
        raise PulseError(code)


class Pulse:
    """One trusted private directory per Planfile store. Use as a context manager."""

    def __init__(self, root: Path | str):
        root = Path(root).absolute()
        ensure(not root.is_symlink() and root.resolve() == root, "unsafe_store_path")
        root.mkdir(parents=True, mode=0o700, exist_ok=True)
        ensure(root.is_dir() and not root.stat().st_mode & 0o077, "private_directory_required")
        if hasattr(os, "getuid"):
            ensure(root.stat().st_uid == os.getuid(), "wrong_store_owner")
        self.root = root
        self.catalog = Catalog()
        path = root / "wellpulse.sqlite3"
        if not path.exists():
            ensure(not any(root.iterdir()), "use_empty_private_store")
        for suffix in ("", "-wal", "-shm", "-journal"):
            entry = Path(str(path) + suffix)
            ensure(
                not entry.is_symlink() and (not entry.exists() or entry.is_file()), "unsafe_ledger"
            )
        self.db = sqlite3.connect(path, timeout=15, isolation_level=None)
        try:
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA trusted_schema=OFF")
            self.db.execute("PRAGMA foreign_keys=ON")
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=FULL")
            self.db.executescript(DDL)
            with self.transaction():
                for key, value in (
                    ("schema", "wellpulse/store/v1"),
                    ("catalog", self.catalog.fingerprint),
                ):
                    self.db.execute("INSERT OR IGNORE INTO metadata VALUES (?,?)", (key, value))
                    stored = self.db.execute(
                        "SELECT value FROM metadata WHERE name=?", (key,)
                    ).fetchone()
                    ensure(stored[0] == value, "ledger_or_catalog_version_mismatch")
        except Exception:
            self.db.close()
            raise

    def close(self):
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    @contextmanager
    def transaction(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def resolve(self, reference: str):
        tid = reference.removeprefix("planfile://ticket/")
        if re.fullmatch(r"PLF-[0-9]{3,12}", tid):
            rec = self.db.execute("SELECT cid FROM cases WHERE ticket=?", (tid,)).fetchone()
            ensure(rec, "unknown_ticket")
            return rec[0]
        cid = reference.removeprefix("live://case/")
        ensure(re.fullmatch("[a-f0-9]{64}", cid), "invalid_reference")
        ensure(
            self.db.execute("SELECT 1 FROM cases WHERE cid=?", (cid,)).fetchone(), "unknown_case"
        )
        return cid

    def _row(self, cid):
        entry = self.db.execute("SELECT * FROM cases WHERE cid=?", (cid,)).fetchone()
        ensure(entry, "unknown_case")
        return entry

    def record(self, reference):
        """Check the latest revision and read its link without trusting a draft file."""
        cid = self.resolve(reference)
        current = self._row(cid)
        latest = self.db.execute(
            "SELECT payload,checksum FROM revisions WHERE cid=? ORDER BY revision DESC LIMIT 1",
            (cid,),
        ).fetchone()
        ensure(latest and current["current"] == latest[0], "projection_mismatch")
        row = self.catalog.validate(decode(latest[0]))
        ensure(
            latest[1] == digest(row)
            and row["case_id"] == cid
            and current["signature"] == row["signature"]
            and current["episode"] == row["episode"]
            and current["ticket"] == (row["ticket"] or {}).get("id"),
            "ledger_mismatch",
        )
        return row

    def records(self, reference=None):
        if reference is None:
            data = self.db.execute("SELECT payload,checksum FROM revisions ORDER BY seq")
        else:
            data = self.db.execute(
                "SELECT payload,checksum FROM revisions WHERE cid=? ORDER BY revision",
                (self.resolve(reference),),
            )
        output = []
        for raw, checksum in data:
            value = decode(raw)
            ensure(digest(value) == checksum, "revision_corrupted")
            output.append(value)
        return output

    def verify(self, *, links=False):
        rows = self.records()
        ensure(rows, "empty_ledger")
        result = self.catalog.verify(rows)
        ids = {x["case_id"] for x in rows}
        ensure(
            len(ids) == self.db.execute("SELECT COUNT(*) FROM cases").fetchone()[0],
            "case_count_mismatch",
        )
        for cid in ids:
            row = self.record(cid)
            count, last = self.db.execute(
                "SELECT COUNT(*),MAX(observed) FROM events WHERE cid=?", (cid,)
            ).fetchone()
            snapshot = self._row(cid)
            ensure((count, last) == (snapshot["hits"], snapshot["last_us"]), "event_count_mismatch")
            if links:
                from .bridge import verify_link

                verify_link(self, row)
        if links:
            ensure(not self.db.execute("SELECT 1 FROM notes LIMIT 1").fetchone(), "pending_notes")
        result["links_verified"] = links
        return result

    def _save(self, row):
        raw = canonical(row)
        self.db.execute(
            "INSERT INTO revisions(cid,revision,payload,checksum) VALUES(?,?,?,?)",
            (row["case_id"], row["revision"], raw, digest(row)),
        )
        self.db.execute(
            "UPDATE cases SET current=?,dirty=1,ticket=? WHERE cid=?",
            (raw, (row["ticket"] or {}).get("id"), row["case_id"]),
        )

    def _revise(self, cid, **changes):
        previous = self.record(cid)
        if all(previous[k] == value for k, value in changes.items()):
            return previous
        row = self.catalog.revise(previous, **changes)
        self._save(row)
        if "review" in changes:
            self.db.execute("INSERT INTO notes VALUES(?,?)", (cid, row["revision"]))
        return row

    def _add(self, item: Event, stats):
        old = self.db.execute(
            "SELECT evidence FROM events WHERE identity=?", (item.identity,)
        ).fetchone()
        if old is not None:
            if old[0] != item.evidence:
                # A reused ID and timestamp with different bytes needs investigation.
                stats["conflicts"] += 1
                return self._add(invalid(digest([item.identity, item.evidence]), item.at_us), stats)
            stats["replayed"] += 1
            return
        cid = None
        if item.signal:
            latest = self.db.execute(
                "SELECT * FROM cases WHERE signature=? ORDER BY episode DESC LIMIT 1",
                (item.signature,),
            ).fetchone()
            last_end = self.db.execute(
                "SELECT MAX(terminal_us) FROM cases WHERE signature=?", (item.signature,)
            ).fetchone()[0]
            if last_end is not None and item.at_us <= last_end:
                stats["late"] += 1
            elif latest and latest["terminal_us"] is None:
                cid = latest["cid"]
                self.db.execute(
                    "UPDATE cases SET hits=hits+1,last_us=max(last_us,?),dirty=1 WHERE cid=?",
                    (item.at_us, cid),
                )
                stats["grouped"] += 1
            else:
                episode = latest["episode"] + 1 if latest else 1
                row = self.catalog.initial(
                    origin="private",
                    source=item.source,
                    signal=item.signal,
                    observed_at_us=item.at_us,
                    evidence_sha256=item.evidence,
                    signature=item.signature,
                    episode=episode,
                )
                cid = row["case_id"]
                self.db.execute(
                    "INSERT INTO cases VALUES(?,?,?,1,?,NULL,NULL,?,1)",
                    (cid, item.signature, episode, item.at_us, canonical(row)),
                )
                self._save(row)
                stats["created"] += 1
        else:
            stats["quiet"] += 1
        self.db.execute(
            "INSERT INTO events VALUES(?,?,?,?)", (item.identity, item.evidence, item.at_us, cid)
        )

    def feed(self, records, *, cursor=None, received_at_us=None):
        """Persist a bounded batch and its cursor atomically, before any external work."""
        stats = {
            "inputs": 0,
            "created": 0,
            "grouped": 0,
            "replayed": 0,
            "quiet": 0,
            "late": 0,
            "conflicts": 0,
        }
        with self.transaction():
            for record in records:
                stats["inputs"] += 1
                ensure(stats["inputs"] <= 10000, "batch_too_large")
                for event in detect(record, received_at_us=received_at_us):
                    self._add(event, stats)
            if cursor:
                key, old, value = cursor
                ensure(self.cursor(key) == old, "cursor_changed")
                self.db.execute(
                    "INSERT OR REPLACE INTO cursors VALUES(?,?)", (key, canonical(value))
                )
        return stats

    def cursor(self, key):
        row = self.db.execute("SELECT value FROM cursors WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else None

    def rebuild(self, reference):
        """Schedule a lost derived card for replacement from checked history."""
        with self.transaction():
            cid = self.resolve(reference)
            self.record(cid)
            self.catalog.verify(self.records(cid))
            self.db.execute("UPDATE cases SET dirty=1 WHERE cid=?", (cid,))

    def sync(self, *, tickets=False, limit=100):
        """Retry pending delivery, observe Planfile transitions and refresh linked cards."""
        from .bridge import sync

        return sync(self, tickets=tickets, limit=limit)

    def advise(self, reference, *, timeout=85.0, models=("d1:2b", "qwen3.5:4b")):
        """Run optional model calls outside the transaction. Preserve accepted answers."""
        from .provider import advise

        cid = self.resolve(reference)
        for model in models:
            row = self.record(cid)
            if row["review"] or any(
                v["model"] == model and v["status"] == "accepted" for v in row["opinions"]
            ):
                continue
            opinion = advise(row["signal"], model, self.catalog, timeout=timeout)
            with self.transaction():
                row = self.record(cid)
                votes = {v["model"]: v for v in row["opinions"]}
                if not row["review"] and votes.get(model, {}).get("status") != "accepted":
                    votes[model] = opinion
                    self._revise(cid, opinions=[votes[k] for k in sorted(votes)])
        return self.record(cid)

    def pending(self, count=1):
        """Rotate bounded model work so a failing endpoint cannot starve the next case."""
        ensure(type(count) is int and 1 <= count <= 50, "invalid_advisory_count")
        with self.transaction():
            last = self.cursor("adviser") or ""
            refs = []
            for (cid,) in self.db.execute(
                "SELECT cid FROM cases ORDER BY CASE WHEN cid>? THEN 0 ELSE 1 END,cid", (last,)
            ):
                row = self.record(cid)
                if (
                    not row["review"]
                    and sum(v["status"] == "accepted" for v in row["opinions"]) < 2
                ):
                    refs.append(cid)
                    if len(refs) >= count:
                        break
            if refs:
                self.db.execute(
                    "INSERT OR REPLACE INTO cursors VALUES('adviser',?)", (canonical(refs[-1]),)
                )
            return refs

    def review(self, request, evidence: bytes):
        from .bridge import review

        return review(self, request, evidence)

    def regression_cases(self):
        """Export private, reviewed expectations. Unresolved cases are never training labels."""
        for (cid,) in self.db.execute("SELECT cid FROM cases ORDER BY cid"):
            row = self.record(cid)
            review = row["review"]
            if not review or review["verdict"] == "inconclusive":
                continue
            expected = review["corrected_signal"] or row["signal"]
            if review["verdict"] == "false_positive":
                expected = None
            yield {
                "schema": "semcod.wellpulse/regression/v1",
                "case": row["card"],
                "ticket": row["ticket"]["link"],
                "original": row["signal"],
                "expect": expected,
                "verdict": review["verdict"],
                "revision": digest(row),
                "evidence_sha256": review["evidence_sha256"],
                "authority": "none",
            }

    def assess(self, reference, record):
        """Re-evaluate an exact local example against the latest reviewed outcome."""
        cid = self.resolve(reference)
        current = self.record(cid)
        target = next((x for x in self.regression_cases() if x["case"] == current["card"]), None)
        ensure(target, "no_verified_label")
        events = detect(record, received_at_us=current["observed_at_us"])
        matches = [
            e
            for e in events
            if self.db.execute(
                "SELECT 1 FROM events WHERE identity=? AND evidence=? AND cid=?",
                (e.identity, e.evidence, cid),
            ).fetchone()
        ]
        ensure(len(matches) == 1, "wrong_or_ambiguous_example")
        actual = matches[0].signal
        return dict(target, actual=actual, matched=actual == target["expect"])

    def summary(self):
        latest = [decode(s[0]) for s in self.db.execute("SELECT current FROM cases")]
        verdicts = {}
        signals = {}
        models = {}
        for case in latest:
            verdict = (case["review"] or {}).get("verdict", "unverified")
            verdicts[verdict] = verdicts.get(verdict, 0) + 1
            sig = case["signal"]
            signals[sig] = signals.get(sig, 0) + 1
            for vote in case["opinions"]:
                scores = models.setdefault(
                    vote["model"], {"accepted": 0, "missing": 0, "scored": 0, "matched": 0}
                )
                if vote["status"] != "accepted":
                    scores["missing"] += 1
                else:
                    scores["accepted"] += 1
                    if verdict in ("confirmed", "corrected"):
                        scores["scored"] += 1
                        scores["matched"] += int(
                            vote["suggestion"] == (case["review"]["corrected_signal"] or sig)
                        )
        return {
            "cases": len(latest),
            "tickets": sum(bool(r["ticket"]) for r in latest),
            "observations": self.db.execute("SELECT COUNT(*) FROM events").fetchone()[0],
            "pending_notes": self.db.execute("SELECT COUNT(*) FROM notes").fetchone()[0],
            "pending_cards": self.db.execute("SELECT COUNT(*) FROM cases WHERE dirty=1").fetchone()[
                0
            ],
            "verdicts": verdicts,
            "signals": signals,
            "models": models,
            "authority": "none",
        }
