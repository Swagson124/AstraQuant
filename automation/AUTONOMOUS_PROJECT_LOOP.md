# Autonomous Project Loop

This is the durable operating contract for the local, deterministic TradingBot
supervisor. The supervisor owns state, scope, verification, Git actions,
budgets, retries, and automatic progression. Model workers propose or edit;
they do not control the loop.

## State machine

The normal path is:

`PREFLIGHT -> PLANNING -> IMPLEMENTING -> VERIFYING -> REVIEWING -> COMMITTING`

An approved risk-sensitive slice continues to `AWAITING_COWORK`, then
`APPROVED`, only when its manifest marks a milestone audit as required.
Intermediate slices terminate after commit and exact-candidate review while
their evidence accumulates for the next required milestone audit. Review
findings take `REVIEWING -> REMEDIATING -> VERIFYING`.
Provider exhaustion takes the active model state to `WAITING_FOR_QUOTA`; the
supervisor records the UTC reset time and resumes the exact prior state without
human involvement. `NEEDS_HUMAN` and `BLOCKED` are fail-closed terminal
handoffs. Every transition is append-only, hash-bound, and idempotent.

## Model routing and budgets

The local supervisor uses no model tokens. It builds compact packets with a
64 KiB absolute ceiling and runs local tests, lint, formatting, diff, Git, and
hash checks.

- Claude Sonnet High is the default writer: one coherent packet at a time. No
  per-call turn ceiling applies during the remaining Phase 7 continuation.
  Manifests record `max_turns: null`, while the supervisor still records the
  exact turn count used. Cost and context-byte ceilings remain mandatory.
- At most 2 remediation calls are allowed, and the same finding may recur only
  twice before Codex High adjudication, escalation, or `NEEDS_HUMAN`.
- Codex Medium handles routine coordination, scoped planning, documentation,
  and verification.
- Codex High handles independent review of risk, execution, broker,
  reconciliation, and other capital-sensitive changes.
- Codex Extra High is an escalation only when High cannot resolve a
  consequential issue. Codex Ultra is reserved for unresolved capital-safety
  or architecture disputes, Gate A, and Gate B.
- A manifest may raise a Claude ceiling only when a prior bounded attempt shows
  the objective cannot be split safely; the reason is recorded in evidence.
- Cowork Opus audits only the boundaries listed below.

Raw model streams and bounded usage are stored locally with SHA-256 evidence.
Workers use customization-free, empty-MCP, no-session invocations and never
receive Alpaca credentials.

## Deterministic gates and Git ownership

The supervisor runs every manifest gate itself with broker credentials scrubbed.
Claude-reported commands are informational. A candidate can be committed only
when allowed paths, preserved/adopted hashes, immutable preflight tests, focused
tests, the required full suite, lint, formatting, and diff checks are green and
an independent Codex review says `APPROVE`.

Only the supervisor stages exact approved blobs, commits, and pushes. A changed
HEAD, staged path, staged blob, candidate digest, or authoritative packet source
invalidates approval.

## Automatic phase transition policy

Mark's standing delegation covers ordinary architecture, implementation,
testing, remediation, sequencing, and quality decisions. Therefore an
automatic phase transition occurs without a routine confirmation when:

1. all slice acceptance gates pass;
2. independent Codex review approves the exact candidate;
3. every required Cowork audit approves;
4. PROJECT.md and the project record agree on the next roadmap position; and
5. no Gate A, Gate B, live authorization, or human-only action is pending.

Phase 7 uses one consolidated milestone audit. Every intermediate Phase 7
slice -- across 7B, 7C, and 7D -- proceeds after deterministic gates and
exact-candidate Codex approval, even when it touches risk, execution,
brokers, reconciliation, or live controls, and every intermediate slice's
manifest marks `cowork_required=false`. Cowork Opus Max is required exactly
once, at the completed head of all of Phase 7 (7B + 7C + 7D together). No
audit stop at 7B, 7C, or 7D. The single bundle covers the full accumulated
commit range since the prior Cowork-approved boundary and includes every
constituent slice's manifest, gate report, exact-candidate review, and
carry-forward decision. A rejection reopens every affected slice for bounded
remediation. Cowork remains required for Gate A, Gate B, and unresolved
consequential safety disputes. Other routine slices do not consume Cowork
calls.

Gate A still controls validation-to-paper progression after Phase 9. Gate B
still controls paper-to-live progression in Phase 13. Live trading always
requires explicit live-trading authorization from Mark in that same session;
standing delegation never supplies it.

## Human boundary and mobile notification

Routine progress, technical choices, successful commits, quota waits, and
automatic phase changes do not notify Mark. One `NEEDS_HUMAN` request is emitted
only for:

- a Cowork audit Mark must submit or return;
- VPS, Alpaca/account, credentials, billing, or permissions;
- Gate A, Gate B, or explicit live-trading authorization;
- a destructive or irreversible external action outside existing scope;
- an unresolved consequential safety dispute; or
- a genuinely subjective design choice not resolvable from authoritative
  project sources.

The phone notification is a single concise request containing: blocker, recommendation, alternative,
recommendation risk, alternative risk, exact target, and the exact
approve/disapprove responses accepted. The same request is
written to `.agent-loop/<slice-id>/human-request.json`.

## Structured artifacts

- `.agent-loop/<slice-id>/context/`: immutable compact context.
- `.agent-loop/<slice-id>/usage.jsonl`: bounded participant usage.
- `.agent-loop/<slice-id>/human-request.json`: the sole human request.
- `reports/agent-loop/<slice-id>/cowork-audit.json`: Cowork audit bundle.
- `reports/agent-loop/<slice-id>/final-result.json`: terminal result.

Artifacts contain summaries and hashes, never raw reasoning, credentials,
secrets, `.env` content, or unbounded command output.
