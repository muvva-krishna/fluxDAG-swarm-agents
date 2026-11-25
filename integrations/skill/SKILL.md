---
name: fluxdag-swarm
description: Orchestrate multi-agent tasks with FluxDAG's complexity-routed Dynamic DAG, CIB HandoffContracts, TDAG failure recovery, and lease-locked Versioned Blackboard.
---

# FluxDAG Swarm Orchestrator Skill

Use `fluxdag` MCP tools when a task requires multi-step coordination, parallel fan-out, verification with automatic failure recovery, or shared artifact management across agents.

## Available MCP Tools

1. **`fluxdag_decompose`**: Score goal difficulty ($d \in [0, 1]$) and inspect the initial `DynamicDAG` topology (`FAST_PATH`, `PIPELINE`, `PARALLEL_DAG`, or `HYBRID_DAG`) and model tiering (`argon` vs `hydrogen`) without executing it.
2. **`fluxdag_plan_and_run`**: Plan and execute a goal end-to-end on the `FluxScheduler`. Supports `simulate_failure=true` to test TDAG `split_node` (`Diagnose -> Patch -> Retest`) recovery. Returns execution status, DAG summary, token savings vs flat group-chat, and final synthesis.
3. **`fluxdag_acquire_lease`**: Acquire or release a write lease on a `VersionedBlackboard` artifact key (`action="acquire" | "release"`) to prevent parallel write races.
4. **`fluxdag_blackboard_commit`**: Commit a new versioned artifact to the `VersionedBlackboard` (enforces lease ownership).
5. **`fluxdag_blackboard_read`**: Read the latest or specific version of an artifact from the `VersionedBlackboard`, or list all artifacts.
6. **`fluxdag_board_status`**: Inspect the live state of the DAG nodes, edges, `HandoffContract`s, blackboard artifacts, active leases, and recent events.

## Recommended Workflow

1. Call `fluxdag_decompose` on complex goals to preview the routed topology and difficulty score.
2. For parallel or multi-stage work, call `fluxdag_plan_and_run` to execute the DAG with CIB-compressed `HandoffContract` edges ($\le 300$ tokens).
3. When coordinating external edits alongside the swarm, use `fluxdag_acquire_lease` before writing shared artifacts with `fluxdag_blackboard_commit`.
4. Launch the Live Swarm Board UI anytime via `fluxdag serve --port 8765` to visually inspect nodes, edges, contracts, leases, and token savings.
