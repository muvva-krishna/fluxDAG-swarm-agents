---
name: fluxdag-swarm
description: Coordinate Antigravity-swarm-grade multi-agent DAG workflows with git worktree isolation, shared @mention message board, TTL file leases, CIB handoffs, and TDAG failure recovery.
---

# FluxDAG v2.0 Swarm Orchestrator Skill

Use `fluxdag` MCP tools to coordinate parallel multi-agent engineering in **Antigravity**, **Claude Code**, **OpenAI Codex CLI**, or **Cursor**.

## Core Workflow

1. **Create Swarm (`fluxdag_create_swarm`)** — Submit either a high-level `goal` (auto-routed to `FAST_PATH` / `PIPELINE` / `PARALLEL_DAG` / `HYBRID_DAG`) or explicit custom `nodes` and `edges`.
2. **Dynamic Sharding (`fluxdag_shard_task`)** — Fan out homogeneous tasks (`<base>-1..k`) with `workspace_mode="worktree"` so parallel authors never overwrite each other.
3. **Dispatch Frontier (`fluxdag_next_ready`)** — Pull ready nodes with compact CIB predecessor contracts (≤300 tokens each) and `@mention` messages.
4. **Worker Lifecycle (`fluxdag_start_node` → `fluxdag_complete_node` / `fluxdag_fail_node`)** — Start acquires TTL artifact/file leases and creates the git worktree; complete commits the artifact, emits CIB handoffs, and optionally lands the branch; fail triggers TDAG `Diagnose → Patch → Retest` recovery.
5. **Coordinate (`fluxdag_board_post` / `fluxdag_board_read`)** — Share briefs, decisions, questions, and blockers with `@mentions`.
6. **Worktrees & Controls (`fluxdag_worktree`, `fluxdag_worker_control`, `fluxdag_lease`, `fluxdag_blackboard`)** — Diff/land/clean isolated branches (fail-closed on merge conflicts), switch models on waiting workers, or kill stuck workers.
7. **Live Mission Control** — Run `fluxdag serve --port 8765` for the real-time SSE dashboard + Streamable HTTP `/mcp` endpoint.
