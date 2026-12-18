"""Read finite batches from an explicit JSONL path or a read-only URTLog database."""

from __future__ import annotations

import hashlib
import os
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

from wellmanifest_live.operations.check import digest

from .detector import MAX_EVENT_BYTES
from .store import ensure


def _source(path, kind):
    source = Path(path).absolute()
    ensure(not source.is_symlink() and source.is_file(), "regular_source_required")
    return source, digest([kind, str(source)])


def _identity(stat):
    return [stat.st_dev, stat.st_ino]


def _marker(stream, offset):
    stream.seek(max(0, offset - 512))
    return hashlib.sha256(stream.read(min(offset, 512))).hexdigest()


def lines(stream, limit, *, follow=False):
    """Hold an unfinished tail. Hash oversize rows in small chunks."""
    for _ in range(limit):
        position = stream.tell() if follow else None
        chunk = stream.readline(MAX_EVENT_BYTES + 1)
        if not chunk:
            return
        large = len(chunk) > MAX_EVENT_BYTES
        value = chunk
        if large:
            fingerprint = hashlib.sha256(chunk)
            while chunk and not chunk.endswith(b"\n"):
                chunk = stream.readline(65536)
                fingerprint.update(chunk)
            value = b"oversize:" + fingerprint.hexdigest().encode()
        if follow and not chunk.endswith(b"\n"):
            stream.seek(position)
            return
        yield value


def read_jsonl(pulse, path, *, limit=500, follow=True):
    """Commit only complete records during watch, including across restart or rotation."""
    ensure(type(limit) is int and 1 <= limit <= 10000, "invalid_batch")
    source, key = _source(path, "jsonl")
    previous = pulse.cursor(key)
    offset = 0
    with source.open("rb") as stream:
        info = os.fstat(stream.fileno())
        inode = _identity(info)
        if (
            previous
            and previous["file"] == inode
            and previous["offset"] <= info.st_size
            and _marker(stream, previous["offset"]) == previous["marker"]
        ):
            offset = previous["offset"]
        resume = offset > 0
        stream.seek(offset)
        batch = []
        size = 0
        for line in lines(stream, limit, follow=follow):
            batch.append(line)
            size += len(line)
            if size >= 16 * MAX_EVENT_BYTES:
                break
        end = stream.tell()
        cursor = {"file": inode, "offset": end, "marker": _marker(stream, end)}
    return pulse._feed(batch, cursor=(key, previous, cursor), resume=resume)


@contextmanager
def _journal(source):
    with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        yield db


def read_sqlite(pulse, path, *, limit=500, start_us=0):
    """Checkpoint seq and the last row digest. Replays after replacement are idempotent."""
    ensure(
        type(limit) is int and 1 <= limit <= 10000 and type(start_us) is int and start_us >= 0,
        "invalid_batch_or_start",
    )
    source, key = _source(path, ["urtlog", start_us])
    previous = pulse.cursor(key)
    inode = _identity(source.stat())
    offset = 0
    marker = None
    with _journal(source) as db:
        ensure(
            db.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='events'"
            ).fetchone(),
            "missing_events",
        )
        if previous and previous["file"] == inode and previous["seq"]:
            last = db.execute(
                "SELECT CAST(record_json AS BLOB) FROM events WHERE seq=?", (previous["seq"],)
            ).fetchone()
            if last and hashlib.sha256(last[0] or b"").hexdigest() == previous["marker"]:
                offset, marker = previous["seq"], previous["marker"]
        batch = []
        size = 0
        resume = offset > 0
        for seq, raw in db.execute(
            "SELECT seq,CAST(record_json AS BLOB) FROM events WHERE seq>? AND at_us>=? ORDER BY seq LIMIT ?",
            (offset, start_us, limit),
        ):
            ensure(type(seq) is int and seq > offset, "invalid_sequence")
            raw = raw or b""
            marker = hashlib.sha256(raw).hexdigest()
            offset = seq
            batch.append(raw)
            size += len(raw)
            if size >= 16 * MAX_EVENT_BYTES:
                break
    ensure(inode == _identity(source.stat()), "rotated_during_read")
    cursor = {"file": inode, "seq": offset, "marker": marker}
    return pulse._feed(batch, cursor=(key, previous, cursor), resume=resume)
