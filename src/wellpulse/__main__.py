"""Foreground sensor and review commands. Emit bounded machine-readable responses."""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from pathlib import Path

from . import Pulse, PulseError, __version__
from .detector import load
from .store import ensure
from .stream import lines, read_jsonl, read_sqlite


def parser():
    root = argparse.ArgumentParser(prog="wellpulse")
    root.add_argument("--version", action="version", version=__version__)
    root.add_argument("--store", type=Path, required=True, help="private ledger directory")
    commands = root.add_subparsers(dest="command", required=True)
    for name in (
        "watch",
        "ingest",
        "sync",
        "advise",
        "review",
        "show",
        "verify",
        "summary",
        "regressions",
        "assess",
        "pending",
        "pilot",
    ):
        cmd = commands.add_parser(name)
        if name in {"watch", "ingest", "sync", "advise", "review", "pending"}:
            cmd.add_argument(
                "--tickets", action="store_true", help="sync the store's local Planfile"
            )
            cmd.add_argument(
                "--limit", type=int, default=10, help="maximum cases to sync per cycle"
            )
        if name in {"ingest", "watch"}:
            src = cmd.add_mutually_exclusive_group(required=True)
            src.add_argument("--source", help="JSONL file, or - for finite standard input")
            src.add_argument("--sqlite", type=Path, help="explicit read-only URTLog database")
            cmd.add_argument("--batch", type=int, default=500)
            cmd.add_argument("--since-us", type=int, default=0, help="SQLite lower time bound")
        if name == "watch":
            cmd.add_argument(
                "--cycles", type=int, default=0, help="0 runs in foreground until interrupted"
            )
            cmd.add_argument("--interval", type=float, default=2)
        if name == "pilot":
            from ._pilot_gateway import EXAMPLES, PLANS

            cmd.add_argument("--example", choices=sorted(EXAMPLES), required=True)
            cmd.add_argument("--gateway", choices=sorted(PLANS), default="hosted")
            cmd.add_argument("--tools-python", type=Path)
            cmd.add_argument("--timeout", type=int, default=50)
            cmd.add_argument("--trial", type=int, default=1)
            cmd.add_argument(
                "--execute", action="store_true", help="run a separate advisory ticket"
            )
        if name in {"advise", "assess", "show", "pilot"}:
            cmd.add_argument("reference")
        if name in {"advise", "pending"}:
            cmd.add_argument("--timeout", type=float, default=85)
        if name == "pending":
            cmd.add_argument(
                "--cycles", type=int, default=1, help="finite passes through open cases"
            )
            cmd.add_argument("--interval", type=float, default=10)
            cmd.add_argument(
                "--count", type=int, default=1, help="bound the number of cases sent to OQLLM"
            )
        if name in {"review", "assess"}:
            cmd.add_argument("input", type=Path)
        if name == "review":
            cmd.add_argument("--evidence", required=True, type=Path)
        if name == "sync":
            cmd.add_argument("--rebuild", metavar="REFERENCE")
        if name == "verify":
            cmd.add_argument("--links", action="store_true")
    return root


def read(path, maximum):
    ensure(path.is_file() and not path.is_symlink(), "regular_file_required")
    with path.open("rb") as stream:
        raw = stream.read(maximum + 1)
    ensure(len(raw) <= maximum, "input_too_large")
    return raw


def _emit(value):
    print(json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True), flush=True)


def _observe(pulse, args):
    watch = args.command == "watch"
    cycles = args.cycles if watch else 1
    if watch:
        ensure(
            args.source != "-" and cycles >= 0 and 0.05 <= args.interval <= 3600, "invalid_watch"
        )
    ensure(
        1 <= args.batch <= 10000 and (args.sqlite or not args.since_us), "invalid_batch_or_start"
    )
    index = 0
    failed = False
    while cycles == 0 or index < cycles:
        index += 1
        refreshed = None
        if args.tickets:
            from .bridge import sync

            refreshed = sync(pulse, tickets=True, limit=args.limit, linked_only=True)
            failed = failed or bool(refreshed["failures"])
        if args.sqlite:
            feed = read_sqlite(pulse, args.sqlite, limit=args.batch, start_us=args.since_us)
        elif args.source == "-":
            feed = pulse.feed(lines(sys.stdin.buffer, args.batch))
        else:
            feed = read_jsonl(pulse, args.source, limit=args.batch, follow=watch)
        synced = pulse.sync(tickets=args.tickets, limit=args.limit)
        _emit(
            {
                "cycle": index,
                "feed": feed,
                "sync": synced,
                "refresh": refreshed,
                "authority": "none",
            }
        )
        failed = failed or bool(synced["failures"])
        if not watch and args.source == "-" and feed["inputs"] == args.batch:
            cycles += 1
        if watch and (not cycles or index < cycles):
            time.sleep(args.interval)
    return int(failed)


def _dispatch(pulse, args):
    command = args.command
    if hasattr(args, "limit"):
        ensure(1 <= args.limit <= 10000, "invalid_sync_limit")
    if command in {"watch", "ingest"}:
        return _observe(pulse, args)
    if command == "pilot":
        from .pilot import pilot

        result = pilot(
            pulse,
            args.reference,
            example=args.example,
            tools=args.tools_python,
            transport_name=args.gateway,
            timeout=args.timeout,
            trial=args.trial,
            execute=args.execute,
        )
        _emit(result)
        return int(args.execute and not result["passed"])
    if command == "summary":
        result = pulse.summary()
    elif command == "show":
        result = pulse.record(args.reference)
    elif command == "verify":
        result = pulse.verify(links=args.links)
    elif command == "regressions":
        result = list(pulse.regression_cases())
    elif command == "assess":
        result = pulse.assess(args.reference, read(args.input, 1048576))
        _emit(result)
        return int(not result["matched"])
    else:
        if command == "sync" and args.rebuild:
            pulse.rebuild(args.rebuild)
        results = []
        if command in {"advise", "pending"}:
            ensure(math.isfinite(args.timeout) and 1 <= args.timeout <= 180, "invalid_timeout")
            if command == "pending":
                ensure(1 <= args.count <= 50, "invalid_advisory_count")
                refs = pulse.pending(args.count)
            else:
                refs = [args.reference]
            results = [pulse.advise(ref, timeout=args.timeout) for ref in refs]
        elif command == "review":
            results = [pulse.review(load(read(args.input, 16384)), read(args.evidence, 8388608))]
        synced = pulse.sync(tickets=args.tickets or command == "review", limit=args.limit)
        result = {"records": results, "sync": synced, "authority": "none"}
        _emit(result)
        return int(
            bool(synced["failures"])
            or (
                command in {"advise", "pending"}
                and any(o["status"] != "accepted" for r in results for o in r["opinions"])
            )
        )
    _emit(result)
    return 0


def main(argv=None):
    args = parser().parse_args(argv)
    try:
        with Pulse(args.store) as pulse:
            if args.command == "pending":
                ensure(1 <= args.cycles <= 1000 and 1 <= args.interval <= 3600, "invalid_worker")
                rc = 0
                for index in range(args.cycles):
                    if index:
                        time.sleep(args.interval)
                    rc = max(rc, _dispatch(pulse, args))
                return rc
            return _dispatch(pulse, args)
    except KeyboardInterrupt:
        return 130
    except Exception as exc:  # noqa: BLE001 - prevent raw tool output from crossing this boundary
        _emit(
            {
                "error": str(exc) if isinstance(exc, PulseError) else "operation_failed",
                "authority": "none",
            }
        )
        return 2


if __name__ == "__main__":
    sys.exit(main())
