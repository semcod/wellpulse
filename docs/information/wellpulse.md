---
{
  "schema": "wellmanifest.docs/document/v1",
  "id": "wellpulse",
  "kind": "information",
  "version": 1,
  "title": "Operating the sensor and reviewing diagnoses",
  "status": "draft",
  "owner": "semcod/wellpulse",
  "scope": "repository",
  "created": "2026-12-17",
  "updated": "2026-12-17",
  "review_after": "2027-03-17",
  "source_revision": "45b06c830dc97123c0ebdb251c78f93889d7b241",
  "affected_repositories": ["semcod/wellpulse"],
  "evidence": [
    "repo://semcod/wellpulse/tests/test_wellpulse.py",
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

### Adoption policy

```dsl
DOCUMENT WELLPULSE_ADOPTION
VERSION 1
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
