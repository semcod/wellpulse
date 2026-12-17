# Ticket 002: Replay reviewed diagnoses through Willman and OpenCode

- **ID**: ticket-002
- **Owner**: unresolved:human
- **Status**: IN_PROGRESS
- **Workflow state**: PUBLICATION
- **Created**: 2026-12-17

## Goal and scope

Make the delegated [diagnosis pilot](../../docs/information/wellpulse.md) reproducible in an isolated advisory queue. SESSION_EXECUTION_AUTHORIZATION covers the requested implementation, diagnostic tickets, OQLLM model checks and a public pull request for independent verification.

## Acceptance criteria

- [x] AC-01: Bind isolated advisory tickets to a completed local review and verify persisted results and replay.
- [x] AC-02: Use fixed synthetic inputs with a bounded Willman, Koru, TiLLM, OpenCode and OQLLM route that fails closed on transport or model errors.
- [x] AC-03: Document reproduction and feedback, check controls in CI and keep version declarations aligned.

## Tracking boundary

No private observations or queue transcripts are published. Executor output has no review or merge authority.
