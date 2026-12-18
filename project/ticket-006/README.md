# Ticket 006: Separate linked tutorial sensor declarations from observed failures

- **ID**: ticket-006
- **Owner**: unresolved:human
- **Status**: IN_PROGRESS
- **Workflow state**: PUBLICATION
- **Created**: 2026-12-18

## Goal and scope

Recognize a Cotutorial planning record only when the current URI Bus source provides a matching template, step and exact declaration. Keep actual alarms and ambiguous observations reviewable. SESSION_EXECUTION_AUTHORIZATION covers the requested pilot, local checks and a public PR for independent review. No raw observations, deployment, release, shared Planfile writes, automatic ticket closure or suppression by status alone.

## Acceptance criteria

- [x] AC-01: Distinguish linked plan and template declarations from unknown observations. Keep both alarm severities even with a declaration marker and reject contradictory evidence.
- [x] AC-02: Test boundaries between batches, independent sources, rollback, replay, rotation and restart. Keep source fields out of cursor state and preserve existing tickets.
- [x] AC-03: Verify the public Live sensor vectors, check regression evidence in isolation and document the limits of the inference.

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
| Estimated effort | 76 min |
| Planning budget | 30 min |
| Split recommended | yes |

Diagnostics: RADAR-ACCEPTANCE-MISSING, RADAR-BUDGET-EXCEEDED.
<!-- ticket-radar:end -->
