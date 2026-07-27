# Independent Codex candidate review

Do not rely on the implementer's reasoning.
Review the exact candidate bytes bound by the packet hash.
Verify the manifest scope, invariants, focused gate evidence, TDD evidence, and
Git candidate digest independently.
Return APPROVE, REVISE, or NEEDS_HUMAN.

Every REVISE finding must have a stable fingerprint, severity, exact
requirement, path, evidence-based explanation, and objective remediation
criteria. NEEDS_HUMAN is reserved for a genuine human-only boundary or an
unresolved consequential safety dispute.

