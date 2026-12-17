---
{
  "schema": "wellmanifest.docs/document/v1",
  "id": "wellpulse",
  "kind": "information",
  "version": 3,
  "title": "Operating the sensor and reviewing diagnoses",
  "status": "draft",
  "owner": "semcod/wellpulse",
  "scope": "repository",
  "created": "2026-12-17",
  "updated": "2026-12-17",
  "review_after": "2027-03-17",
  "source_revision": "ea91433db8e5560b422d928df1de505cf6f3d8a9",
  "affected_repositories": ["semcod/wellpulse"],
  "evidence": [
    "repo://semcod/wellpulse/tests/test_wellpulse.py",
    "repo://semcod/wellpulse/src/wellpulse/archives.py",
    "repo://semcod/wellpulse/src/wellpulse/stream.py",
    "repo://semcod/wellpulse/src/wellpulse/detector.py",
    "repo://semcod/wellpulse/src/wellpulse/pilot.py",
    "repo://semcod/wellpulse/src/wellpulse/_pilot_gateway.py",
    "repo://semcod/wellpulse/src/wellpulse/_pilot_worker.py",
    "repo://semcod/wellpulse/src/wellpulse/_pilot_transport.py",
    "repo://semcod/wellpulse/.github/workflows/wellpulse.yml",
    "https://github.com/wellmanifest/live/blob/68909afe117c45e15ffe0fd77de28e3aeec58f5c/models/live.schema.json",
    "https://github.com/semcod/welllint/blob/87642b11df1aee8f7081eb7debf3c9d3fc930c8b/docs/information/welllint.md"
  ]
}
---

# Operating the sensor and reviewing diagnoses

<!-- docs:section purpose -->
## Purpose

Observe work as it happens, produce a linked case for each episode, and use
reviewed corrections to test future detector changes. The first alert is a
hypothesis. A ticket in `done` records progress. A verdict needs separate
evidence. The sensor grants no execution, approval or merge rights.

<!-- docs:section scope -->
## Scope

One trusted POSIX directory contains the private ledger, derived Markdown
cards and a dedicated local Planfile. Use a fresh directory owned by the
operator with mode 0700. Only its trusted operator may change it. Keep raw
evidence in separate private storage. The library stores digests, timestamps,
counts and a closed vocabulary. It accepts URI Bus records v1, replies v1,
continuous audits v1, URTLog v2 and archive rows carrying `record_json`.
Welllint findings arrive on the same JSONL interface. Monitor failures,
sensor alarms and aggregate changes separately.

<!-- docs:section evidence -->
## Evidence

[Regression tests](../../tests/test_wellpulse.py) exercise the
[workflow](../../.github/workflows/wellpulse.yml). They use disposable
local queues, no API credentials and synthetic observations. The tests
include three feedback cases from a local pilot. A trigger entering `armed`
is normal. A sensor alarm requires investigation. A failed operation
remains visible. The first detector mislabeled the first two as unreadable
observations. After importing the reviewed outcomes, all three cases matched.

The [Live catalog](https://github.com/wellmanifest/live/blob/68909afe117c45e15ffe0fd77de28e3aeec58f5c/docs/information/live.md)
provides the signal, severity, provisional cause, check, action and linked
Logs runbook. The dependency pins its archive digest. Review catalog changes
and migrate private evidence explicitly before changing the pin.

<!-- docs:section content -->
## Content

### Observe and reproduce

Use Python 3.11 or newer and a project-local environment. For development
use the workspace's admitted execution context. For an installed operator
CLI, provide a regular local JSONL file written by the URI Bus producer or
by `welllint watch --events`. Pick a separate store per queue.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install '.[test]'
store="$PWD/.subactor/recovery/pulse"
wellpulse --store "$store" watch --source "$EVENTS" --cycles 2 --tickets
wellpulse --store "$store" summary
wellpulse --store "$store" show PLF-001
wellpulse --store "$store" verify --links
```

Omit `--cycles` for a foreground watch. The default interval is two seconds.
A cycle checks up to ten existing tickets before ingestion, reads up to 500 observations and syncs up to ten cases afterwards. Set
`--batch` and `--limit` to bound each pass. `ingest --source -` consumes a
finite stream. `ingest --source FILE` reads one batch and accepts an
unterminated final row. Watch waits for its newline. Use `--sqlite PATH
--since-us START` instead of `--source` to read an existing URTLog events
table by increasing sequence. Choose the starting time before enabling
tickets on large archives. No host database is selected implicitly.

For Python, use `with Pulse(private_directory) as pulse` after
`from wellpulse import Pulse`. Call `pulse.feed(records)` in bounded
batches, then `pulse.sync(tickets=True)` and inspect `failures`. In a
Codex, Claude or agy task, send structured observations to the foreground
sensor and call `sync --tickets` on completion. Require the same protected
checks in CI irrespective of the harness.

### Restore observations after URTLog retention

The live SQLite table can lose rows to retention between two polls. Set
`START_US` to a positive UTC Unix timestamp in microseconds at or before
the gap. Choose the trusted journal and its existing sibling `archive/`
directory. Start with a private test store and no ticket delivery.

```sh
wellpulse --store "$store" ingest --sqlite "$JOURNAL" --since-us "$START_US" \
  --archives --batch 500
wellpulse --store "$store" summary
wellpulse --store "$store" verify
```

With `--archives`, a finite ingestion reads one live batch and drains the
selected retention snapshot in batches. The same option on `watch` polls
the live table first on each cycle, then handles at most one retained
batch. It yields progress during long archive checks so that live intake
can continue. Only enable `--tickets` once the scope and case rate are
understood. Keep one Planfile delivery worker per store.

```sh
wellpulse --store "$store" watch --sqlite "$JOURNAL" --since-us "$START_US" \
  --archives --batch 500 --tickets --limit 10
```

Both the checkpoint creation time and the record time must meet the lower
bound. Use the same path and bound on restart. The input checkpoint binds
the file name and compressed SHA-256. Before committing a batch the reader
checks the immutable snapshot, gzip trailer, counts, sequence, identities,
each link hash and consecutive predecessors. Retention can split a chain.
Use URTLog separately for whole-chain verification. The local database and
its operator are the trust boundary.

Read `archive.verifying` and `archive.scanning` as progress.
`archive.complete` applies to one checkpoint. A committed cursor and the
event identities allow restarts even if the same observation also appeared
in the live stream. Repeated reads preserve old opinions and review results.
A missing, corrupt or unprocessed expired checkpoint produces an
`archive.error` and exit 2 on completion. The live watch continues.
Check the original journal, retention metadata and backups before retrying.
A clean read cannot establish coverage for data lost before indexing.

Use a POSIX host. Each pass covers at most 256 checkpoints. Files are
bounded to 64 MiB compressed, 512 MiB expanded, 250,000 records and
1 MiB per wrapper line. Oversized files require separate trusted handling.
For an offline Python replay, iterate `recover_archives(pulse, journal,
start_us=start, limit=500)` from `wellpulse.archives`. Inspect every
receipt for errors and run the usual synchronization step.

### Separate a failed check from a blocked review

A verifier reporting failure and an independent reviewer waiting on that
failure are different observations. For a failed Validator reconciliation,
`reason=ci_blocked` together with `reconcile_status=blocked` identifies
`operation_blocked` unless a specific failure class takes precedence.
Confirm the upstream `verification_failed` against its own evidence.
Link both to the same revision when investigating. Re-run `assess`
against the exact original bytes after a correction. A successful detector
replay never clears the CI failure or authorizes a merge.

### Review a case

1. Open `cases/<case_id>.md`. Follow the ticket and runbook links. Resolve
   either `live://case/<case_id>` or `planfile://ticket/PLF-001` with
   `show` in the same store. Inspect the linked sprint and history.
2. Reproduce the problem separately. For feedback from Planfile, copy the
   current linked JSON review template into the completion result
   `outputs.result`. Set `verdict`, the SHA-256 of the evidence bytes in
   `evidence_sha256` and, for `corrected`, a different `corrected_signal`.
   Keep `reviewer` null. The result is optional. Ordinary completion also
   refreshes the state and local sprint link on `sync --tickets`.
3. For feedback from the documentation, copy the latest generated template
   after synchronization. Check any suggested verdict, enter `operator`,
   `pilot` or `independent` as reviewer and supply the evidence. Reviewer
   names are declarations. Verify identities separately in protected work.
4. Choose `confirmed`, `corrected`, `false_positive` or `inconclusive`.
   Keep `corrected_signal` null unless correcting the class. Use a new
   evidence digest for every correction. A stale revision must be re-read.

```sh
wellpulse --store "$store" sync --tickets
wellpulse --store "$store" review "$DECISION" --evidence "$PROOF"
wellpulse --store "$store" verify --links
wellpulse --store "$store" regressions
wellpulse --store "$store" assess PLF-001 "$ORIGINAL_RECORD"
```

A reviewed edit adds a revision, updates the card and posts a deduplicated
note to the same ticket. Retry `sync --tickets` after a delivery failure. Restore a missing card with `sync --rebuild PLF-001`.
Never edit the generated card in place. `assess` checks an exact local
observation against the reviewed expectation. An inconclusive review
provides no training label. The regression export is private. Translate each
mismatch into a synthetic failing test, repair the detector and replay both
the positive and negative controls. Promote durable changes to the Live
taxonomy, synthetic histories and Logs runbooks through a separate reviewed
change. Index repository documentation under Docs. For a Report assessment
cite immutable revisions, aggregate outcomes and evidence digests, including
missing or conflicting model suggestions. Never copy a private queue or its
records into the public catalog.

### Optional classification

Install the trusted `oqllm` CLI separately and configure its account.
Run `pending --count 1 --cycles 3 --interval 10` as a separate bounded worker, or
`advise PLF-001 --tickets` for a specific case. The watch can keep
ingesting during model calls. The worker uses one pass by default. Keep Planfile synchronization in the foreground sensor when both run together. The default timeout is 85 seconds per call.
D1 uses `oqllm run exec` and the native decision endpoint for `d1:2b`.
Qwen uses `oqllm chat` with `qwen3.5:4b`. Input consists exclusively of
an installed description and three choices. This tests a proposed class
against a short description. It cannot independently establish root cause.
The models receive no event fields, paths, ticket IDs or evidence. The
operator still discloses a generic problem type to the configured provider.

An invalid, unavailable or timed-out response stays visible. Resume pending
work to retry missing opinions. Accepted opinions are immutable. Summary
scores compare votes only with confirmed or corrected labels. No model
can close a ticket or change a rule. The CLI returns 0 for successful work,
1 for an unmet expectation, incomplete opinion or sync failure, and 2 for
invalid inputs or operational errors.

### Replay a reviewed case through Willman

`pilot` checks how a separate advisory worker handles a previously reviewed
case. It requires a verified ticket in `done` and an evidence-backed local
review. Pick a built-in example that describes the same question. The worker selects an observed class. Code compares it with the original
detector signal to derive a verdict. The grader then checks the verdict
and class against the separate review. It does
not train a model, open a repository for editing or grant repair authority.

| Example | What the worker is asked to interpret |
| --- | --- |
| `armed` | A trigger entered its documented initial state. |
| `alert` | A valid sensor event accompanied a failed job. |
| `malformed` | A record failed JSON parsing. |
| `exit` | A reported failure reproduced with exit code 1. |
| `checksum` | Independent verification reproduced a checksum mismatch. |
| `unproven` | A report lacks supporting evidence. |

The default preview makes no network call. Inspect the exact public example,
route and request digest first. A real run may incur provider charges. Set
`TOOLS_PYTHON` to the absolute path of a separately trusted Python interpreter
with Willman, its `willman_ops` adapter, Koru, Planfile, TiLLM and OQLLM.
The sibling `koru` and `oqllm` executables and a trusted `opencode` on PATH
are required. The local gateway also needs SubLLM with configured OpenRouter
access. The pilot used Willman 0.3.5, Koru 0.1.461, Planfile 0.1.129,
TiLLM 0.1.44 and OpenCode 1.19.6. Test replacement versions in isolation.

```sh
wellpulse --store "$store" pilot "$REFERENCE" --example exit --gateway hosted-then-local
wellpulse --store "$store" pilot "$REFERENCE" --example exit --gateway hosted-then-local \
  --tools-python "$TOOLS_PYTHON" --execute
```

| Selected gateway | Attempt budget and identity |
| --- | --- |
| `hosted` (default) | Up to three requests to `https://api.oqllm.com` with `openrouter/deepseek/deepseek-v4.1-flash`. If the relay omits the provider header, the receipt says `unverified`. |
| `local` | Up to three requests via the official local OQLLM server and `subactor-proxy/deepseek-flash`. Require OpenRouter and `deepseek/deepseek-v4.1-flash` in its routing headers. |
| `hosted-then-local` | One hosted attempt. Only a timeout, connection or DNS failure, or HTTP 502, 503 or 504 permits up to two local attempts. |

The gateway runs under `oqllm run exec`. Only known spellings of DeepSeek
V4.1 Flash, including the `-1017` revision, are accepted. Each receipt keeps
the returned model, provider evidence and actual gateway for each attempt.
Authentication errors, rate limits, ambiguous replies and unexpected models
stop the run. The default per-attempt limit is 50 seconds. Set `--timeout`
between 5 and 60 seconds. Retries can incur additional usage if a timed-out
request reached the provider.

Each run has its own private Planfile. Willman dispatches a single API
ticket through Koru. A temporary authenticated loopback endpoint invokes
TiLLM and OpenCode with separate home and cache directories, tools denied
and project configuration disabled. The adapter reconstructs one fixed
question. Only that question and its choices reach the provider. The worker
cannot submit event text, raw logs, ticket contents or a custom endpoint.
The local toolchain is trusted. Its isolation settings provide no OS sandbox.

Success requires agreement with the review, exactly one recorded opinion,
a completed child ticket and a second submission skipped by Willman. Check
`passed` even if the child task reached `done`. A mismatched example can
produce `diagnosis_conflict` even when the model read its own example
correctly. Always check the example selection first. A blocked request
supplies no diagnosis.

The private `pilots/<run>/` directory holds `result.json`, `events.jsonl`,
the child queue and tool state. Keep it outside published artifacts. The
run identifier binds the example, request, review revision, gateway and
trial. Repeating the same invocation verifies its saved outcome without an
additional model call. An interrupted or damaged run fails closed. Inspect
it before deliberately requesting another trial with `--trial 2`. Deliver
its URI Bus records to a separate private sensor, using the returned `run`
value and an empty or existing audit store.

```sh
wellpulse --store "$AUDIT" ingest --source "$store/pilots/$RUN/events.jsonl" --tickets
wellpulse --store "$AUDIT" summary
```

A clean run produces a success observation and no incident. Run `verify --links`
when the audit contains cases. For a conflict, verify the original version,
repeat the matching example and attach both evidence digests to the new
review. Apply the same review process as for any other ticket. Replaying a
known observation must leave the number of cases unchanged.

### Pilot controls

The first delegated checks exposed two mistakes. A worker could recognize
a failed operation yet confirm an earlier label for invalid input. It could
also mistake a normal trigger state for malformed telemetry. The fixed
examples describe the observation without a suggested verdict. The worker
selects a class and the comparison uses the original signal.

On 2026-12-17 two consecutive trials of `alert`, `armed`, `exit` and
`checksum` matched all eight reviewed expectations. Each child stored one
answer and skipped its repeat. Six requests returned
`deepseek-v4.1-flash-1017` on the hosted route. Two used the local OQLLM
gateway after HTTP 502 and reported `deepseek/deepseek-v4.1-flash` on
OpenRouter. Both earlier conflicts passed a separate review with matching
repeat evidence. Transport failures remain separate incidents. This small
control set establishes replay behavior for these examples only.

### Adoption policy

```dsl
DOCUMENT WELLPULSE_ADOPTION
VERSION 3
MODE STRICT
PURPOSE "Check detector adoption and declared verification"
POLICY "semcod.welllint/standard/v1"
OWNER = "semcod/wellpulse"
INPUTS IN ["GOVERNED", "VERSIONS_MATCH", "REQUIREMENTS_MET", "CI_DECLARED", "WELLMAN_DEPENDENCY"]

RULE WP-CHECK-001 TYPE REQUIRED
WHEN TRUE
ASSERT GOVERNED AND REQUIREMENTS_MET AND CI_DECLARED
DO VALIDATE "tests/test_wellpulse.py"

RULE WP-METADATA-001 TYPE REQUIRED
WHEN TRUE
ASSERT VERSIONS_MATCH AND WELLMAN_DEPENDENCY
DO VALIDATE "tests/test_wellpulse.py"
```

<!-- docs:section limitations -->
## Limitations

The watch assumes append-only streams with ordinary rotation. Retain prior
segments for explicit replay after gaps. The ledger commits a cursor with
its batch and groups repeated signals by source and stable details.
Distinct causes can share a signature. Only a new observation after observed
terminal completion starts a new episode. Review late arrivals and unknown
statuses before remediation. The store assumes a trusted local filesystem,
a single delivery worker and an append-only history. Digests detect drift
without authenticating the operator. Cap incoming records at 1 MiB and
review evidence at 8 MiB. Plan storage and retention separately.

<!-- docs:section next_actions -->
## Next actions

Test an isolated failure, an expected event, a corrected diagnosis and a
closed ticket before enabling intake for a new producer. Verify the runbook,
ticket state, evidence and links. Review any proposed rule or catalog
changes independently. Keep the protected verifier outside candidate control.
