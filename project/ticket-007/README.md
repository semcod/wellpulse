# Ticket 007: Classify verified foreign lease reports as blocked operations

- **ID**: ticket-007
- **Owner**: unresolved:human
- **Status**: IN_PROGRESS
- **Workflow state**: PUBLICATION
- **Created**: 2026-12-18

## Goal and scope

Distinguish a reported wait for another writer from corruption when the evaluation producer maps lease terminology to a broad failure class. Keep the case actionable and let reviewers verify corrected labels through Planfile. SESSION_EXECUTION_AUTHORIZATION covers the requested diagnostic correction, local checks and a public PR for independent review. No raw observations, owner records, public Planfile effects, lease handling, policy changes, release, deployment or new dependencies.

## Acceptance criteria

- [x] AC-01: Classify a verified producer-shaped lease wait as operation_blocked. Retain ordinary failure classes and do not silence events or trust free text.
- [x] AC-02: Reject incomplete and contradictory examples. Verify replay, reviewer corrections, historical links, idempotent Planfile synchronization and the closed model vocabulary.
- [x] AC-03: Check the existing Live examples and stack gates. Document the evidence and limits and align the local patch version.

## Tracking boundary

This directory contains the minimal reviewed intent. Optional participant prose
and raw command logs are not required delivery output.

<!-- ticket-radar:start -->
## Ticket Radar

Initial planned-scope estimate; advisory only, not execution or merge approval.

| Measure | Initial assessment |
| --- | --- |
| Impact score | 64/100 |
| Complexity | L |
| Estimated effort | 67 min |
| Planning budget | 30 min |
| Split recommended | yes |

Diagnostics: RADAR-ACCEPTANCE-MISSING, RADAR-BUDGET-EXCEEDED.
<!-- ticket-radar:end -->
