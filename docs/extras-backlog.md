# Extras backlog (start only after the project and the video are submitted)

Agreed 29 Nov 2026: build these as extra features after the first complete submission (project + video).
Every claim in the README/write-up must be true in the repo before resubmitting.

1. **Condense-native depth** (high value, low risk, ~45 min). Do first.
   * Runtime alerts on every stage (consumer lag, CrashLoopBackOff), shown firing and recovering during the kill demo.
   * A real Vapr Testing Agent end-to-end run on the deployed pipeline, recorded.
   * Condense MCP connected to Claude. On camera: "which stage is lagging, and show me the verifier's logs",
     answered from the live pipeline with Condense's real MCP tools (Get-Current-Pipeline, Get-Connector-Logs,
     Get-Pod-Status, Execute-query). Genuine agentic operation of the platform.
2. **A learned check next to the rules** (medium value, ~45 min). Small trained classifier (e.g. gradient boosting)
   on a 5-second window of readings, in shadow mode next to the rules, agreement reported. Caveat: trained on our own
   simulated data, so it proves the plumbing, not real-world accuracy. Lowest priority; may read as decoration.
3. **An LLM where it earns its place** (~45 min, risky). Short crew/hospital brief, or a voice call to the rider in
   Kannada or Hindi asking "are you OK?". The LLM never decides anything; code decides, the model only words it.
   Risk: containers may not reach outside APIs (PyPI is blocked for builds); needs an API key set in Condense.
4. **Real road routing** (~30 min, same network risk). Real ETAs from a public routing service instead of
   straight-line x 1.4, falling back to the estimate if blocked.

Order: 1 → 4 (if the network allows) → 3 (if time) → 2 (probably skip).
