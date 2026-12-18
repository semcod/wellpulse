---
{
  "schema": "wellmanifest.docs/document/v1",
  "id": "wellpulse",
  "kind": "information",
  "version": 7,
  "title": "Operating the sensor and reviewing diagnoses",
  "status": "draft",
  "owner": "semcod/wellpulse",
  "scope": "repository",
  "created": "2026-12-17",
  "updated": "2026-12-18",
  "review_after": "2027-03-18",
  "source_revision": "af2b4f37b65244a70946f52177cc7a7001f55e4c",
  "affected_repositories": ["semcod/wellpulse"],
  "evidence": [
    "repo://semcod/wellpulse/src/wellpulse/declarations.py",
    "https://github.com/wellmanifest/live/blob/dda0be613a9dfa3b5322d8f752cbfcdcd703546d/tests/fixtures/uribus-sensors.v1.json",
    "https://github.com/cotutorial/cotutorial/blob/159d57b6a532ca9a5ab5c4bdbca6afa607096bfe/src/cotutorial/uribus_runtime.py",
    "https://github.com/uritime/uribus/blob/2ca4de13c3a6f82bcda0316a7935f45397aeaab5/src/uribus/record_builder.py",
    "https://github.com/uritime/urtlog/blob/b19d32d3cae38252f669ddc6340b53df128f7952/src/urtlog/dsl.py",
    "repo://semcod/wellpulse/src/wellpulse/observation.py",
    "repo://semcod/wellpulse/src/wellpulse/store.py",
    "repo://semcod/wellpulse/src/wellpulse/bridge.py",
    "repo://semcod/wellpulse/src/wellpulse/challenge.py",
    "repo://semcod/wellpulse/src/wellpulse/provider.py",
    "https://github.com/wellmanifest/live/blob/0c8a4ea19cd9ce423bf2ccf608047b9e20411ba4/operations/challenge.py",
    "https://github.com/uritime/urtlog/blob/b19d32d3cae38252f669ddc6340b53df128f7952/src/urtlog/evaluation.py",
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

The Validator can also publish a completed URTLog reconciliation.
The detector checks the source, route, repository, status, event ID
and exactly one matching `reconcile_outcome` output. That output must
carry the full digest of the metadata and the blocked outcome URN.
This allows detection of a blocked review even when no CI reason is
available. Consistent digests do not prove the identity of the writer.

### Separate operation state from cause

The [URTLog evaluator](https://github.com/uritime/urtlog/blob/b19d32d3cae38252f669ddc6340b53df128f7952/src/urtlog/evaluation.py#L406-L453)
writes an outer `failed` status for failed, blocked and canceled evaluations.
For a matching operation evaluation log, the private card shows the first
reported outcome separately. A blocked or canceled evaluation with no
known cause becomes `operation_blocked`. A specific cause such as
`version_drift` or `execution_timeout` remains visible alongside the outcome.
When upstream evidence is missing, use `inconclusive` and keep the case
out of the regression set, even if both models agree on the reported state.

Stop older writers and preserve a private backup before opening a store
with version 0.4. The additive table binds each new case to a fixed cue,
the vocabulary and its first evidence digest. Legacy cases retain their
original votes, links and generated cards. A missing binding on a new case
blocks advice and verification. Grouped repeats never replace the first cue.
Keep one compatible writer version per store.

### Review a reported wait for another writer

Version 0.4.3 recognizes two explicit reasons on a completed repair
evaluation. Both `pr-23:BLOCKED_FOREIGN_LEASE` and
`pr-23:BLOCKED_POLICY_DISABLED_FOREIGN_LEASE` describe a wait. The
number identifies a pull request. Some producers also attach the broad
`state_corruption` class to those reports.

Wellpulse records `operation_blocked` only when the
[operation evaluation](https://github.com/uritime/urtlog/blob/b19d32d3cae38252f669ddc6340b53df128f7952/src/urtlog/evaluation.py#L406-L453)
reports a blocked outcome with a clean state, zero progress and zero
duration. It checks the exact producer profile, reason, failure fingerprint,
subject, target and evaluation references. The
[synthetic tests](../../tests/test_wellpulse.py) cover both reasons,
contradictory inputs and an unrelated repair. Incomplete evidence leaves
the ordinary classification in place.

Review the reported wait against independent evidence. Matching digests
establish consistency only. The sensor cannot verify current ownership,
change a lease or authorize a takeover. Advisers see the same fixed
`task_wait` cue as for other blocked operations.

For an earlier misclassification, record a `corrected` review with
`corrected_signal=operation_blocked` and the evidence digest. Run
`assess` against the original observation to check the reviewed expectation.
The original card keeps its diagnosis and ticket link. Feeding the same
observation again leaves the case count unchanged.

### Recognize a deferred Planfile cycle

From 0.4.1, the detector recognizes a completed Process Envelope lifecycle
log that reports `degraded` with `daemon_status=deferred_planfile_busy`.
It checks the URTLog version, source, exact route and timestamp. Inputs and
outputs must be empty. The metadata must contain just the daemon status,
zero applied, zero evaluated and an unknown in-flight count (`-1`).
The [synthetic regression](../../tests/test_wellpulse.py) also exercises
unexpected producers, counters, fields and statuses.

The case records `operation_blocked`. The two advisers see the fixed
`task_wait` cue. A timeout, lost connection or service response can
produce the same observation. Check separate evidence before attributing
a cause. If a previous case recorded `event_invalid`, review the corrected
label with evidence and use `assess` on the original input. Replaying the
event preserves the original verdict and ticket links.

### Distinguish a declared sensor from a reading

Cotutorial can describe a sensor while planning a workflow. Its `unknown`
status then means that the plan has no reading yet. When an active template,
its ordered step and the declaration agree, Wellpulse records the events
without creating a case. The step can be a planned intent or a defined
template. Both the URI Bus record and the URTLog form with a stage suffix
are supported.

A declaration needs the matching cause, step, producer timing and a literal
`declared: true` with no reading, inputs or outputs. A marker alone cannot
suppress a review. Unlinked or out-of-order unknowns still produce
`event_invalid`. Both `alert` and `critical` produce `operation_failed`
even with a declaration marker. The [Live examples](https://github.com/wellmanifest/live/blob/dda0be613a9dfa3b5322d8f752cbfcdcd703546d/tests/fixtures/uribus-sensors.v1.json)
show both paths.

For streaming input, use one continuous JSONL, SQLite or retained archive
source. Each cursor carries the most recent plan using only digests, counts
and timestamps. A source change, a failed consistency check or conflicting
event evidence discards context. Correlation is limited to 256 steps and
2,048 records after the root, with sensor indices below 2,048. A new archive
checkpoint starts its own history. Split, late or larger plans can therefore
need manual review. These checks establish consistency only. An event ID
does not authenticate its sender.

`Pulse.feed` correlates records within one batch. Standalone `detect` has no
prior plan. If a late record explains an existing alert, review the original
ticket with the supporting evidence. Replaying a plan preserves that ticket
and its history.

To retest a reviewed false positive, keep its ticket and evidence digest
from `regressions`. Check the digest of the evidence, then replay the
original ordered group into a fresh private store without `--tickets`.
Check that the declaration is quiet and that a real alarm still creates a
case. The single-record `assess` command cannot verify a relationship with
earlier records. A mismatch on the isolated declaration is expected.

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
Qwen uses `oqllm chat` with `qwen3.5:4b`. Preview the current input
offline with `wellpulse --store "$store" show PLF-001 --advice-input`.
A prompt contains a fixed description and three choices. It discloses a
generic observation to the provider. Event text, ticket IDs, evidence,
paths, reviewer input and the proposed verdict stay in the local store.

| Input mode | What the answer can tell you |
| --- | --- |
| `observed` | A fixed sentence represents a recorded task state or check. The same menu covers blocked work, a failed verification and a failed operation. The model does not see the detector's choice. |
| `catalog` | The description comes from the proposed signal in Live. This measures agreement with that description and gives no independent evidence of the cause. |
| `legacy` | The original case predates the cue table. Preview shows the current catalog fallback. Old prompt provenance is unknown. |

Use `summary` to check `observation_basis` and `models_by_input` before
comparing scores. Only confirmed and corrected cases with usable votes
contribute to accuracy. `advice_coverage` separates unattempted cases,
first recorded results, later recoveries and responses still missing.
Repeated identical timeouts can share a revision. These counts describe
cases, not billable requests. Resume pending work to retry missing
opinions. Accepted opinions are immutable. A model cannot close a ticket
or change a rule. The CLI returns 0 for successful work,
1 for an unmet expectation, incomplete opinion or sync failure, and 2 for
invalid inputs or operational errors.

### Compare first attempts against a separate answer key

Keep the installed case dependency and the scorer in separate environments.
The [Live scorer](https://github.com/wellmanifest/live/blob/0c8a4ea19cd9ce423bf2ccf608047b9e20411ba4/docs/information/live.md)
exports six synthetic questions without their expected answers. Wellpulse
verifies the fingerprint of the complete set before each call. Each adviser
receives only one observation and its choices. Use a new private directory
per experiment. These commands create the scorer and preview the request
count without contacting a model.

```sh
umask 077
trial="$PWD/.subactor/recovery/live-challenge"
mkdir -p "$trial"
python3 -m venv "$trial/grader"
grade="$trial/grader/bin/python"
"$grade" -m pip install 'wellmanifest-live @ https://codeload.github.com/wellmanifest/live/zip/0c8a4ea19cd9ce423bf2ccf608047b9e20411ba4#sha256=f9cbc745b555c3befe1f85ec53060878bed12e0d30362075aeec2145756efcb2'
"$grade" -I -m wellmanifest_live.operations.challenge --questions > "$trial/questions.json"
wellpulse --store "$trial/store" challenge --questions "$trial/questions.json" --budget 12
```

Only `--execute` permits provider calls in this command. They may incur
charges. The default budget is one call and the maximum is twelve per
invocation. Run the first pass, save the export and grade it offline.

```sh
wellpulse --store "$trial/store" challenge --questions "$trial/questions.json" --execute --budget 12
wellpulse --store "$trial/store" challenge --questions "$trial/questions.json" --export > "$trial/first.json"
"$grade" -I -m wellmanifest_live.operations.challenge --grade "$trial/first.json"
```

If the first command returns 1, continue to export and inspect missing
answers. Use `--retry` to preview a retry and add `--execute` only when
intended. Each round permits one more attempt per missing answer, up to
three attempts per model and question. A crash leaves a reserved attempt
marked unavailable. The POSIX directory lock excludes concurrent challenge
workers without stopping ingestion. The ledger keeps each accepted answer,
including an incorrect one. Export again to a different file for comparison.

A successful collection only reports receipt of a valid choice. The
independent grader requires twelve correct final answers for exit 0.
It returns 1 for an incomplete or wrong result and 2 for invalid input.
Review `first_correct`, `first_missing`, `not_attempted` and `retries`
alongside the final counts. Keep the attempt files private. No tickets,
training labels or provider permissions result from this exercise.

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

On 2026-12-18 both advisers answered all six public Live questions
correctly on their first attempt in an installed CLI trial. A previous run
needed a Qwen retry. Answers are compared offline and the key is public.
This small fixture measures these distinctions only. It cannot establish
production accuracy or rule out prior exposure to the examples.

Two more delegated rounds exercised `unproven` and `malformed`.
All four isolated tickets matched the reviewed outcomes, saved one note
each and skipped replays. The hosted gateway reported
`deepseek-v4.1-flash-1017`. Its responses did not identify the upstream
provider. The separate assessment of a case with insufficient evidence
left it out of the verified regression set.

### Adoption policy

```dsl
DOCUMENT WELLPULSE_ADOPTION
VERSION 7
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
