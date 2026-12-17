# Ticket 001: Connect URI Bus observations to reviewed Planfile diagnostics

- **ID**: ticket-001
- **Owner**: unresolved:human
- **Status**: IN_PROGRESS
- **Workflow state**: PUBLICATION
- **Created**: 2026-12-17

## Goal and scope

Implement the [operator contract](../../docs/information/wellpulse.md). SESSION_EXECUTION_AUTHORIZATION covers the requested public project, local tests and a separate pull request for independent verification.

## Acceptance criteria

- [x] AC-01: Consume URI Bus observations incrementally, deduplicate episodes, document detected failures and recover on replay.
- [x] AC-02: Use bounded OQLLM model opinions and review-only Planfile intake with bidirectional ticket links, verified feedback and regression cases.
- [x] AC-03: Exercise the Python API and CLI, document adoption, local pilots and delivery boundaries, and verify in CI.

## Tracking boundary

The managed baseline was allocated locally before any product work. Raw observations and operational logs stay in private recovery storage.
