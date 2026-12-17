# Ticket 003: Recover verified URTLog archives and distinguish a blocked Validator

- **ID**: ticket-003
- **Owner**: unresolved:human
- **Status**: IN_PROGRESS
- **Workflow state**: PUBLICATION
- **Created**: 2026-12-17

## Goal and scope

Recover retained events after the active journal rotates and apply reviewed corrections to the sensor. See the [operator guide](../../docs/information/wellpulse.md).

SESSION_EXECUTION_AUTHORIZATION covers an isolated feedback pilot, local replay and a public change for independent verification. Use synthetic fixtures in Git. No service changes, production tickets or release.

## Acceptance criteria

- [x] AC-01: Recover matching retained rows in bounded batches from verified URTLog checkpoints, resume across restart and deduplicate against live observations.
- [x] AC-02: Reject unavailable, corrupt and unsafe archive inputs without accepting partial evidence or blocking subsequent live checks. Keep raw payloads out of output and the store.
- [x] AC-03: Use reviewed observations to separate a blocked downstream validator from a failed upstream check, verify links and document opt-in recovery.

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
| Estimated effort | 73 min |
| Planning budget | 30 min |
| Split recommended | yes |

Diagnostics: RADAR-ACCEPTANCE-MISSING, RADAR-BUDGET-EXCEEDED.
<!-- ticket-radar:end -->
