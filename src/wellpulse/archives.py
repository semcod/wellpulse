"""Read the retained part of an explicit URTLog journal without modifying it."""

from __future__ import annotations

import gzip
import hashlib
import io
import os
import re
import sqlite3
import stat
import zlib
from dataclasses import dataclass
from time import monotonic

from wellmanifest_live.operations.check import digest

from .detector import BUS, MAX_EVENT_BYTES, MAX_TIME, URT, load
from .store import PulseError, ensure
from .stream import _identity, _journal, _source

MAX_COMPRESSED = 64 * 1024 * 1024
MAX_EXPANDED = 512 * 1024 * 1024
WINDOW_CACHE = 16 * MAX_EVENT_BYTES
MAX_ROWS = 250_000
MAX_CHECKPOINTS = 256
HASH = re.compile("[0-9a-f]{64}")


@dataclass(frozen=True)
class _Checkpoint:
    seq: int
    created: int
    count: int
    first: int
    last: int
    path: str
    sha: str
    expired: bool

    def validate(self):
        numbers = (self.seq, self.created, self.count, self.first, self.last)
        ensure(
            all(type(n) is int and n > 0 for n in numbers)
            and self.first <= self.last
            and self.count <= MAX_ROWS
            and isinstance(self.sha, str)
            and HASH.fullmatch(self.sha),
            "archive_checkpoint",
        )

    @property
    def pin(self):
        return digest([self.created, self.count, self.first, self.last, self.sha])


def _checkpoints(source, start):
    # Read a bounded snapshot. Never hold the journal transaction while decompressing
    # a file, waiting for another watch cycle or updating a ticket.
    with _journal(source) as db:
        db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, 64 * 1024)
        tables = {
            r[0]
            for r in db.execute(
                "SELECT name FROM sqlite_schema WHERE type='table' AND name IN "
                "('event_chain_checkpoints','event_chain_expired')"
            )
        }
        ensure("event_chain_checkpoints" in tables, "archive_table_missing")
        query = (
            "SELECT seq,created_us,removed_events,first_chain_seq,last_chain_seq,"
            "archive_path,archive_sha256,0 FROM event_chain_checkpoints WHERE created_us>=?1"
        )
        if "event_chain_expired" in tables:
            query += (
                " UNION ALL SELECT checkpoint_seq,created_us,removed_events,first_chain_seq,"
                "last_chain_seq,archive_path,archive_sha256,1 FROM event_chain_expired "
                "WHERE created_us>=?1"
            )
        items = [
            _Checkpoint(*r)
            for r in db.execute(query + " ORDER BY 1 LIMIT ?2", (start, MAX_CHECKPOINTS + 1))
        ]
        ensure(len(items) <= MAX_CHECKPOINTS, "archive_window_too_large")
        ensure(len({item.seq for item in items}) == len(items), "archive_duplicate_checkpoint")
        return items


def _snapshot(source, item):
    """Use only the journal's canonical sibling and consume exactly the hashed bytes."""
    directory = source.parent / "archive"
    name = f"events-{item.created}-{item.first}.jsonl.gz"
    ensure(item.path == str(directory / name), "archive_path")
    ensure(
        hasattr(os, "O_NOFOLLOW") and hasattr(os, "O_DIRECTORY") and os.open in os.supports_dir_fd,
        "archive_platform",
    )
    parent = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    finally:
        os.close(parent)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        ensure(stat.S_ISREG(info.st_mode), "archive_file")
        ensure(info.st_size <= MAX_COMPRESSED, "archive_too_large")
        data = stream.read(MAX_COMPRESSED + 1)
    ensure(len(data) <= MAX_COMPRESSED, "archive_too_large")
    ensure(hashlib.sha256(data).hexdigest() == item.sha, "archive_digest")
    return data


def _rows(data, item):
    """Check links in chain order. The journal may retain intervening links elsewhere."""
    seq = size = count = 0
    last = None
    with gzip.GzipFile(fileobj=io.BytesIO(data), mode="rb") as stream:
        while line := stream.readline(MAX_EVENT_BYTES + 1):
            size += len(line)
            count += 1
            ensure(size <= MAX_EXPANDED and count <= item.count, "archive_limit")
            ensure(line.endswith(b"\n") and len(line) <= MAX_EVENT_BYTES, "archive_line")
            row = load(line)
            index, prev, raw = row["chain_seq"], row["prev_hash"], row["record_json"]
            ensure(
                type(index) is int
                and seq < index <= item.last
                and (count > 1 or index == item.first)
                and isinstance(prev, str)
                and HASH.fullmatch(prev)
                and isinstance(raw, str),
                "archive_sequence",
            )
            if last is not None and index == seq + 1:
                ensure(prev == last, "archive_predecessor")
            seq, last = index, hashlib.sha256(f"{prev}\n{raw}".encode()).hexdigest()
            ensure(row["chain_hash"] == last, "archive_link")
            record = raw.encode()
            event = load(record)
            stamp = event.get("urt", {}).get("at_us", event.get("at_us"))
            ensure(
                event.get("schema") in (URT, BUS)
                and event["event_id"] == row["event_id"]
                and isinstance(event["event_id"], str)
                and event["event_id"].strip()
                and type(stamp) is int
                and 1 <= stamp <= MAX_TIME,
                "archive_record",
            )
            yield count, stamp, record
    ensure(count == item.count and seq == item.last, "archive_incomplete")


def _replay(pulse, source, inode, item, start, limit, slice_seconds):
    item.validate()
    key = digest(["urtlog/retained/v1", str(source), inode, start, item.seq])
    saved = pulse.cursor(key)
    offset = 0
    if saved is not None:
        ensure(saved["pin"] == item.pin, "archive_checkpoint_changed")
        offset = saved["offset"]
        ensure(type(offset) is int and 0 <= offset <= item.count, "archive_cursor")
        if offset == item.count:
            return
    ensure(not item.expired, "archive_expired")
    data = _snapshot(source, item)
    # Validate the trailer, count and final link before the first transaction.
    # Cache small recent windows. For a large window replay the immutable compressed
    # bytes in a second pass instead of retaining the entire expanded journal.
    recent = []
    cached_bytes = 0
    began = monotonic()
    for ordinal, stamp, record in _rows(data, item):
        if recent is not None and ordinal > offset and (stamp >= start or ordinal == item.count):
            cached_bytes += len(record)
            if cached_bytes <= WINDOW_CACHE:
                recent.append((ordinal, stamp, record))
            else:
                recent = None
        if slice_seconds and ordinal % 128 == 0 and monotonic() - began >= slice_seconds:
            yield {"checkpoint": item.seq, "complete": False, "verifying": ordinal}
            began = monotonic()
    batch = []
    size = 0
    selected = recent if recent is not None else _rows(data, item)
    for ordinal, stamp, record in selected:
        if slice_seconds and ordinal % 128 == 0 and monotonic() - began >= slice_seconds:
            yield {"checkpoint": item.seq, "complete": False, "scanning": ordinal}
            began = monotonic()
        if ordinal <= offset:
            continue
        if stamp >= start:
            batch.append(record)
            size += len(record)
        complete = ordinal == item.count
        if not complete and len(batch) < limit and size < 16 * MAX_EVENT_BYTES:
            continue
        ensure(_identity(source.stat()) == inode, "archive_source_replaced")
        cursor = {"pin": item.pin, "offset": ordinal}
        feed = pulse._feed(batch, cursor=(key, saved, cursor), resume=saved is not None)
        saved = cursor
        yield {"checkpoint": item.seq, "complete": complete, "feed": feed}
        began = monotonic()
        batch, size = [], 0


def recover_archives(pulse, path, *, start_us, limit=500, slice_seconds=None):
    """Yield per-batch receipts for one retention snapshot. Gaps remain retryable."""
    ensure(
        type(start_us) is int
        and 0 < start_us <= MAX_TIME
        and type(limit) is int
        and 1 <= limit <= 10000
        and (
            slice_seconds is None
            or (type(slice_seconds) in {int, float} and 0 < slice_seconds <= 2)
        ),
        "invalid_archive_window",
    )
    try:
        source, _ = _source(path, "urtlog")
        ensure(source.resolve() == source, "archive_source_path")
        inode = _identity(source.stat())
        checkpoints = _checkpoints(source, start_us)
    except PulseError as exc:
        yield {"error": str(exc)}
        return
    except (sqlite3.Error, OSError, ValueError):
        yield {"error": "archive_index"}
        return
    for item in checkpoints:
        checkpoint = item.seq if type(item.seq) is int and item.seq > 0 else None
        try:
            yield from _replay(pulse, source, inode, item, start_us, limit, slice_seconds)
        except PulseError as exc:
            if not str(exc).startswith("archive_"):
                raise
            yield {"checkpoint": checkpoint, "error": str(exc)}
        except FileNotFoundError:
            yield {"checkpoint": checkpoint, "error": "archive_missing"}
        except (
            OSError,
            EOFError,
            zlib.error,
            KeyError,
            TypeError,
            ValueError,
            AttributeError,
            RecursionError,
            OverflowError,
        ):
            yield {"checkpoint": checkpoint, "error": "archive_invalid"}
