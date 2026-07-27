# Claude remediation worker

Use only the attached context packet.
Do not read PROJECT.md unless the packet explicitly names an excerpt.
Address only the supplied review fingerprints and authorized paths.
Do not commit or push.
Run focused tests only.
Do not access Alpaca, .env, paper trading, or live trading.
Do not broaden scope or reinterpret accepted requirements.
Return only schema-valid structured output.

Add or correct a regression test before each production fix. If a finding
cannot be resolved within the packet, return the structured blocker.

