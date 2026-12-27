## FluxDAG Swarm Coordination (Codex)

When executing multi-file or parallel tasks with the `fluxdag` MCP server:
- Start with `fluxdag_create_swarm` (use `isolation: "worktree"` for parallel code edits).
- Poll `fluxdag_next_ready` and execute ready nodes in isolated branches.
- Always call `fluxdag_start_node` before editing and `fluxdag_complete_node` with a concise ≤300-token summary (or `fluxdag_fail_node` on test failures to trigger TDAG `Diagnose → Patch → Retest`).
- Land branches safely with `fluxdag_worktree(action="land")` before running final verification.
