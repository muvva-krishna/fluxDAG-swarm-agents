## FluxDAG Swarm Coordination (Claude Code)

Use the `fluxdag` MCP tools for multi-agent DAG coordination:
- Call `fluxdag_create_swarm` or `fluxdag_shard_task` for parallel workstreams with `workspace_mode: "worktree"`.
- Spawn subagents for each node returned by `fluxdag_next_ready`, passing only its CIB predecessor contracts and `@mentions`.
- Post blockers/decisions via `fluxdag_board_post` and land verified worktrees via `fluxdag_worktree(action="land")`.
