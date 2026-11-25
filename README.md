# FluxDAG — Dynamic DAG Multi-Agent Swarm Orchestrator & Control Plane

**`FluxDAG`** is a zero-dependency Python 3.10+ **Dynamic DAG Multi-Agent Orchestration Control Plane**, **MCP Server** (for **Antigravity**, **OpenAI Codex CLI**, **Claude Code**, and **Cursor**), and **Interactive SVG Mission Control Dashboard**.

Instead of running multi-agent swarms inside $O(N^2)$ group-chat broadcast loops that suffer from quadratic token bloat and static-plan collapse, `FluxDAG` coordinates agents over a **self-rewriting Directed Acyclic Graph (DAG)** with **Difficulty-Aware Topology Routing (`DAAO` / `AdaptOrch`)**, **Conditional Information Bottleneck (`CIB`) Handoff Contracts**, **Runtime Failure Recovery (`TDAG`)**, **Consensus Early-Stopping (`DyLAN`)**, and a **Lease-Locked `VersionedBlackboard` (`Terrarium`)** bridged to **`MemLoom`** virtual context paging.

![FluxDAG Live Mission Control Dashboard](docs/assets/fluxdag_mission_control.png)

---

## Key Capabilities & Why It Matters

1. **Difficulty-Aware Topology & Model Routing (`DAAO` + `AdaptOrch`, $O(|V|+|E|)$):**
   - Scores incoming query complexity $d \in [0, 1]$ before spawning agents:
     - **$d < 0.30$ (`FAST_PATH`):** Routes directly to a single fast worker node (`Hydrogen`), eliminating multi-agent overhead (**96.8% token reduction**).
     - **$0.30 \le d < 0.70$ (`PIPELINE`):** Builds a 3-stage `Plan -> Execute -> Verify` pipeline.
     - **$d \ge 0.70$ (`HYBRID_DAG`):** Extracts distinct clauses into parallel worker branches (`exec_core`, `exec_edge`, `exec_spec`) coordinated by a reasoning planner/synthesizer (`Argon`) and gated by verification (`Hydrogen`).
2. **Conditional Information Bottleneck (`CIB`) Handoff Contracts (`GoAgent` / `MacNet`):**
   - Agents never pass raw chat transcripts across DAG edges. Every directed edge $(u \rightarrow v)$ enforces a typed `HandoffContract` auto-capped at **$\le 300$ tokens ($1,200$ chars)** carrying only `summary`, `status`, `artifact_ids`, and `confidence`.
3. **Lease-Locked `VersionedBlackboard` with Cross-Process Sync (`Terrarium`):**
   - Parallel workers acquire exclusive **write leases** (`acquire_lease(key, node_id)`) before modifying shared artifacts, committing SHA-256 checksummed versions (`v1`, `v2`, ...) with nanosecond (`st_mtime_ns`) cross-process state hydration and a live `READ / LOCK / COMMIT / UNLOCK` audit stream.
4. **Runtime DAG Rewriting (`TDAG`) & Consensus Early-Stopping (`DyLAN`):**
   - **`split_node` Recovery:** When a `VERIFY` node fails, `FluxDAG` dynamically splices a `Diagnose -> Patch -> Retest` recovery subgraph into the live DAG and rewires downstream dependents automatically.
   - **`short_circuit` Pruning:** Tracks per-node `AgentContributionTracker` importance scores and prunes redundant sibling branches as soon as consensus thresholds are met.
5. **Native Host-Agent Integration (Antigravity & OpenAI Codex CLI via MCP):**
   - Works without separate external API keys by acting as the **MCP Control Plane & Shared Blackboard** for host IDE/CLI agents (`fluxdag_decompose`, `fluxdag_start_node`, `fluxdag_complete_node`, `fluxdag_fail_node`, `fluxdag_blackboard_read`, `fluxdag_blackboard_commit`, `fluxdag_acquire_lease`, `fluxdag_board_status`).

![FluxDAG TDAG Runtime Failure Recovery](docs/assets/fluxdag_tdag_recovery.png)

---

## System Architecture

```text
Incoming Goal / Host Agent Prompt (Antigravity / Codex / CLI)
       │
       ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Stage 0: ComplexityRouter (DAAO + AdaptOrch, O(|V|+|E|))                │
│  - Scores structural difficulty d ∈ [0, 1] & extracts distinct subtasks │
│  - d < 0.30        → 1-Node Fast Path (Hydrogen)                        │
│  - 0.30 ≤ d < 0.70 → 3-Node Pipeline (Plan → Execute → Verify)          │
│  - d ≥ 0.70        → Hybrid Parallel Fan-Out + Verify + Synthesize DAG  │
└──────────────────────────────────┬──────────────────────────────────────┘
                                   │
                                   ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Stage 1: FluxScheduler & TDAG Rewriter (Async Topological Frontier)     │
│  - Async frontier execution (MacNet) + Argon/Hydrogen model tiering     │
│  - Typed Operators (AFlow): PLAN, EXECUTE, VERIFY, DIAGNOSE, PATCH,     │
│    SYNTHESIZE                                                           │
│  - Runtime Graph Mutations:                                             │
│      * split_node (on VERIFY fail → Diagnose → Patch → Retest)          │
│      * prune_branch (cancel unreachable downstream nodes)               │
│      * short_circuit (early-stop when DyLAN consensus gate is met)      │
└──────────┬───────────────────────────────────────────┬──────────────────┘
           │ CIB HandoffContract (≤300 tokens)         │ Read/Write Leases
           ▼                                           ▼
┌─────────────────────────────────┐     ┌─────────────────────────────────┐
│ Stage 2: Scoped Swarm Workers   │────▶│ Stage 3: VersionedBlackboard    │
│  - Sees ONLY: Subtask Goal +    │     │  (Terrarium) + MemLoomBridge    │
│    Predecessor HandoffContracts │     │  - Lease-locked artifact store  │
│    + Active MemLoom ContextPage │     │  - Live READ/LOCK/COMMIT stream │
└─────────────────────────────────┘     └─────────────────────────────────┘
```

---

## Benchmark Results (`python3 -m fluxdag.cli benchmark`)

| Scenario | Architecture | Tokens Used | Token Savings | Recovered from Failure | Nodes Executed | Runtime Splits | Latency (ms) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Simple Query (`d = 0.22`)** | Flat Group-Chat | 3,420 | 0.0% | YES | 5 | 0 | 11.52 |
| **Simple Query (`d = 0.22`)** | Static DAG | 1,300 | 62.0% | YES | 5 | 0 | 8.14 |
| **Simple Query (`d = 0.22`)** | **`FluxDAG` (`FAST_PATH`)** | **110** | **96.8%** | **YES** | **1** | **0** | **5.95** |
| **Complex Goal + Injected Failure (`d = 0.72`)** | Flat Group-Chat | 15,820 | 0.0% | NO | 6 | 0 | 54.69 |
| **Complex Goal + Injected Failure (`d = 0.72`)** | Static DAG | 1,860 | 88.2% | NO | 6 | 0 | 40.52 |
| **Complex Goal + Injected Failure (`d = 0.72`)** | **`FluxDAG` (`TDAG` Split)** | **645** | **95.9%** | **YES** | **6** | **1** | **32.93** |

---

## Research Foundations

| Mechanism | Source Paper | Implementation in `FluxDAG` |
| :--- | :--- | :--- |
| **Dynamic Task Decomposition & Recovery** | `TDAG` (`arXiv:2402.10178`) | `DynamicDAG.split_node()` rewrites failed `VERIFY` nodes into `Diagnose → Patch → Retest` subgraphs at runtime |
| **Computational DAGs & Branch Pruning** | `GPTSwarm` (`arXiv:2402.16823`) | `DynamicDAG`, `DAGNode`, `DAGEdge`, `prune_branch()` |
| **Typed Agentic Operators** | `AFlow` (`arXiv:2410.10762`) | `OperatorType` (`PLAN`, `EXECUTE`, `VERIFY`, `DIAGNOSE`, `PATCH`, `SYNTHESIZE`) |
| **Contribution Scoring & Early Stopping** | `DyLAN` (`arXiv:2310.02170`) | `AgentContributionTracker` + `DynamicDAG.short_circuit()` |
| **Topological Frontier Execution** | `MacNet` (`arXiv:2406.07155`) | `FluxScheduler` async frontier execution avoiding $O(N^2)$ broadcast explosion |
| **Difficulty Estimation & Model Tiering** | `DAAO` (`arXiv 2025`) | `ComplexityRouter.score_difficulty()` dispatching `argon` (planner/synthesizer) vs `hydrogen` (worker) tiers |
| **Linear-Time Topology Routing** | `AdaptOrch` (`arXiv 2026`) | `ComplexityRouter.route()` (`FAST_PATH`, `PIPELINE`, `PARALLEL_DAG`, `HYBRID_DAG`) |
| **Conditional Information Bottleneck Edges** | `GoAgent` (`arXiv 2026`) | `HandoffContract` auto-capped at $\le 300$ tokens ($1,200$ chars) |
| **Lease-Locked Shared Blackboard** | `Terrarium` (`arXiv 2025`) | `VersionedBlackboard` with `acquire_lease()`, `release_lease()`, `commit_artifact()`, and access telemetry |

*(Full paper syntheses and architecture mappings are in [`docs/RESEARCH_AND_ARCHITECTURE_MAPPING.md`](docs/RESEARCH_AND_ARCHITECTURE_MAPPING.md) and [`docs/papers/`](docs/papers/).)*

---

## Quick Start

```bash
git clone git@github.com:muvva-krishna/fluxDAG-swarm-agents.git
cd fluxDAG-swarm-agents
pip install -e .
```

### CLI Usage

```bash
# 1. Run 3-scenario interactive demo (Fast-Path, Hybrid DAG + TDAG failure split, DyLAN early-stop)
PYTHONPATH=. python3 -m fluxdag.cli demo

# 2. Run the architecture comparison benchmark
PYTHONPATH=. python3 -m fluxdag.cli benchmark

# 3. Launch the Live Swarm Board Mission Control UI (http://127.0.0.1:8765)
PYTHONPATH=. python3 -m fluxdag.cli serve --host 127.0.0.1 --port 8765

# 4. Run the stdio JSON-RPC 2.0 MCP Server (for Antigravity / Codex / Claude Code)
PYTHONPATH=. python3 -m fluxdag.cli mcp

# 5. Print ready-to-paste MCP configs
PYTHONPATH=. python3 -m fluxdag.cli print-config antigravity
PYTHONPATH=. python3 -m fluxdag.cli print-config codex
```

---

## MCP Tools for Antigravity & OpenAI Codex CLI

`python3 -m fluxdag.mcp_server` exposes **9 stdio JSON-RPC 2.0 tools** backed by shared nanosecond-synced persistence (`~/.fluxdag/state.json`) so every host-agent action streams live to `http://127.0.0.1:8765`:

- `fluxdag_decompose(goal)` — Scores complexity, splits the goal into distinct subtasks, assigns `argon`/`hydrogen` agent roles + lease keys, and publishes the initial DAG to the Live Board.
- `fluxdag_start_node(node_id, agent_name, acquire_lease=True)` — Marks a node `RUNNING` and acquires its exclusive `VersionedBlackboard` write lease.
- `fluxdag_complete_node(node_id, summary, artifact_content, confidence)` — Commits a versioned artifact, releases the write lease, emits `HandoffContract`s on outgoing edges, and returns newly unblocked `ready_nodes`.
- `fluxdag_fail_node(node_id, error)` — Marks a node `FAILED` and triggers `TDAG` `split_node` (`Diagnose -> Patch -> Retest`) recovery.
- `fluxdag_blackboard_read(key, version, node_id)` — Reads versioned artifacts and logs live `READ` access telemetry.
- `fluxdag_blackboard_commit(key, node_id, content)` — Commits a new artifact version (enforcing active write leases).
- `fluxdag_acquire_lease(key, node_id, action="acquire"|"release")` — Acquires or releases a Blackboard write lease.
- `fluxdag_board_status()` — Returns the complete live DAG, routing, Blackboard, leases, and metrics snapshot.
- `fluxdag_plan_and_run(goal, simulate_failure=False)` — Runs an end-to-end orchestration pass.

---

## Testing

```bash
pytest -v
```
*(18/18 unit, persistence, MCP JSON-RPC, and complex E2E tests passing.)*
