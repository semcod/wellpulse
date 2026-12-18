# Ticket 004: Separate observed outcomes from detector labels and test blinded model classifications

- **ID**: ticket-004
- **Owner**: unresolved:human
- **Status**: IN_PROGRESS
- **Workflow state**: PUBLICATION
- **Created**: 2026-12-18

## Goal and scope

Keep the evaluated outcome separate from the failure cause, supply independent closed observations to the two model advisers and measure first-pass and retry behavior on the public Live challenge. See the [operator guide](../../docs/information/wellpulse.md).

SESSION_EXECUTION_AUTHORIZATION covers the requested feedback loop, isolated validation and public submission for independent review. Publish only safe examples and contracts. No service changes, production tickets or release.

## Acceptance criteria

- [x] AC-01: Recover blocked outcomes in the URTLog evaluation envelope without discarding a specific failure or changing prior ledgers.
- [x] AC-02: Bind model requests to closed observations where supported. Preserve previous opinions and links, distinguish the catalog fallback and reject tampering without exposing private data.
- [x] AC-03: Accept only the pinned synthetic challenge, require explicit opt-in for provider calls, retain failed first attempts and verify results in the independent offline scorer.
- [x] AC-04: Check the installed library, guide, local and offline executor behavior with controlled replay and negative tests.

## Tracking boundary

This directory contains the minimal reviewed intent. Optional participant prose
and raw command logs are not required delivery output.

<!-- ticket-radar:start -->
## Ticket Radar

Initial planned-scope estimate; advisory only, not execution or merge approval.

| Measure | Initial assessment |
| --- | --- |
| Impact score | 68/100 |
| Complexity | L |
| Estimated effort | 82 min |
| Planning budget | 30 min |
| Split recommended | yes |

Diagnostics: RADAR-ACCEPTANCE-MISSING, RADAR-BUDGET-EXCEEDED.
<!-- ticket-radar:end -->
