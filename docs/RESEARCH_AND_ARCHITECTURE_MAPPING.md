---
source_url: "local://FluxDAG/docs/RESEARCH_AND_ARCHITECTURE_MAPPING.md"
captured_at: "2026-11-25"
author: "System Architect"
---

# Master Research Synthesis & Architecture Mapping (`FluxDAG`)

> **Goal:** Consolidate all mechanisms, code patterns, and theoretical insights from **9 core multi-agent orchestration papers** (`TDAG`, `GPTSwarm`, `AFlow`, `DyLAN`, `MacNet`, `DAAO`, `AdaptOrch`, `GoAgent`, `Terrarium`) and **4 cloned GitHub repositories** (`reference_repos/TDAG`, `GPTSwarm`, `DyLAN`, `AFlow`), plus lessons from the `MemLoom` Swarm Coordinator (`0c573241`), into one unified, non-generic **Dynamic DAG Swarm Coordinator** architecture.

---

## 1. Concept & Codebase Inventory

| Source | Primary Mechanism | Inspected Repo / Core Modules | What It Solves | What It Misses (Alone) |
| :--- | :--- | :--- | :--- | :--- |
| **`TDAG`** (`arXiv:2402.10178`) | Frontier-only dynamic task decomposition & runtime sub-agent generation | `reference_repos/TDAG/` (`agents/base_agent.py`, `task/`, `utils/retrieve.py`) | Recalibrates downstream subtasks when an earlier step fails or reveals new constraints | Sequential/tree bias; no parallel CIB DAG or complexity routing |
| **`GPTSwarm`** (`arXiv:2402.16823`) | Computational DAGs $G=(V,E)$ + REINFORCE edge pruning & composite swarms | `reference_repos/GPTSwarm/swarm/graph/` (`graph.py`, `node.py`, `swarm.py`, `composite_graph.py`) | Clean `Node`/`Graph`/`CompositeGraph` abstraction; prunes noisy edges | Offline RL optimization loop is expensive; no runtime failure rewriting |
| **`AFlow`** (`arXiv:2410.10762`) | Typed Agentic Operators + MCTS workflow code search | `reference_repos/AFlow/scripts/` (`operators.py`, `workflow.py`, `optimizer.py`, `evaluator.py`) | Reusable typed operators (`Generate`, `Review`, `Revise`, `Test`) | Searches static workflows offline rather than mutating DAGs mid-flight |
| **`DyLAN`** (`arXiv:2310.02170`) | Feed-forward agent layers, LLM Ranker, Importance Score $I_i$, early stopping | `reference_repos/DyLAN/code/demo/` (`LLMLP.py`, `LLM_Neuron.py`) | Prunes low-value agents at inference time and halts on consensus | Layered MLP topology is less flexible than arbitrary async DAGs |
| **`MacNet`** (`arXiv:2406.07155`) | Topological-order DAG execution with localized predecessor context | `OpenBMB/ChatDev` (`macnet` branch) | Scales to $>1000$ agents without $O(N^2)$ chat broadcast explosion | Static DAG topology; no difficulty-aware fast path |
| **`DAAO`** (`arXiv 2025`) | Continuous query difficulty estimation $d \in [0,1]$ $\rightarrow$ custom workflow & model tiering | Paper synthesis (`04_DAAO_and_AdaptOrch`) | Prevents 10x token waste on trivial queries | Lacks runtime DAG mutation & blackboard isolation |
| **`AdaptOrch`** (`arXiv Feb 2026`) | $O(\|V\|+\|E\|)$ topology routing (Parallel / Pipeline / Hierarchical / Hybrid) | Paper synthesis (`04_DAAO_and_AdaptOrch`) | Matches coordination pattern to task dependency structure | Needs typed edge contracts and lease-locked state |
| **`GoAgent`** (`arXiv 2026`) | Group-of-Agents + Conditional Information Bottleneck (CIB) edges | Paper synthesis (`05_GoAgent_CIB_and_Terrarium`) | Strips raw upstream transcripts; passes minimal sufficient edge signals | Needs runtime failure recovery & memory paging |
| **`Terrarium`** (`arXiv Oct 2025`) | Versioned Shared Blackboard with lease locks & audit trail | Paper synthesis (`05_GoAgent_CIB_and_Terrarium`) | Eliminates peer-to-peer state duplication and parallel write races | Needs dynamic DAG scheduler on top of the blackboard |

---

## 2. Lessons from Our `MemLoom` Swarm Coordinator (`0c573241`)

In our `MemLoom` build, the **Argon Coordinator + Hydrogen Workers** pattern succeeded because of three practices we should formalize directly into `FluxDAG`:
1. **Strict Non-Colliding Ownership:** Each worker owned disjoint files (`engine.py` vs `proxy_server.py` vs `tests/`). `FluxDAG` formalizes this as **Blackboard Write Leases** (`acquire_lease(artifact_key, node_id)`).
2. **Contract-First Integration:** `MemLoomEngine` acted as the typed boundary between `engine-mcp` and `proxy-cli`. `FluxDAG` formalizes this as **CIB `HandoffContract` Edges**.
3. **Model Tiering:** Using a reasoning model (`Argon`/`Pro`) only for planning, replanning, and synthesis while dispatching bounded leaf execution to fast models (`Hydrogen`/`Flash`)—which `FluxDAG` automates via **`DAAO` Complexity Routing**.

---

## 3. Target Unified Architecture: `FluxDAG`

```text
Incoming Goal / User Prompt
       │
       ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Stage 0: ComplexityRouter (DAAO + AdaptOrch, O(|V|+|E|))                │
│  - Estimates difficulty d ∈ [0,1] & dependency coupling                 │
│  - d < 0.3  → 1-Node Fast Path (Hydrogen/Flash)                         │
│  - d ≥ 0.3  → Selects Topology (Parallel | Pipeline | Hybrid Dynamic DAG│
└──────────────────────────────────┬──────────────────────────────────────┘
                                   │
                                   ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Stage 1: Dynamic DAG Scheduler & TDAG Rewriter (Argon/Pro Coordinator)  │
│  - Async topological frontier execution (MacNet)                        │
│  - Typed Operators (AFlow): Plan, Execute, Verify, Diagnose, Synthesize │
│  - Runtime Graph Mutations:                                             │
│      * SPLIT_NODE (on Verify fail → Diagnose -> Patch -> Retest)        │
│      * PRUNE_BRANCH (cancel obsolete downstream nodes)                  │
│      * SHORT_CIRCUIT (early-stop when DyLAN consensus gate is met)      │
└──────────┬───────────────────────────────────────────┬──────────────────┘
           │ CIB HandoffContract (≤300 tokens)         │ Read/Write Leases
           ▼                                           ▼
┌─────────────────────────────────┐     ┌─────────────────────────────────┐
│ Stage 2: Scoped Worker Nodes    │────▶│ Stage 3: Versioned Blackboard   │
│  - Dynamic Agent Spec (TDAG)    │     │  (Terrarium) + MemLoom Bridge   │
│  - Sees ONLY: Task Goal +       │     │  - Lease-locked artifact store  │
│    Predecessor HandoffContracts │     │  - Deterministic event log      │
│    + Active MemLoom ContextPage │     │  - Paged out via TopicShiftPager│
└─────────────────────────────────┘     └─────────────────────────────────┘
```

---

## 4. Core Engineered Modules to Build Next

1. `fluxdag/graph.py` — `DAGNode`, `DAGEdge`, `HandoffContract` (CIB-enforced JSON payload + token cap), `DynamicDAG` with cycle check, topological frontier, and mutation primitives (`split_node`, `prune_branch`, `inject_verifier`, `short_circuit`).
2. `fluxdag/blackboard.py` — `VersionedBlackboard` with `acquire_lease()`, `release_lease()`, `commit_artifact()`, version history, and deterministic replay log.
3. `fluxdag/router.py` — `ComplexityRouter` (`DAAO` difficulty scoring + `AdaptOrch` $O(|V|+|E|)$ topology & model-tier assignment).
4. `fluxdag/scheduler.py` — Async `FluxScheduler` combining `MacNet` topological execution, `TDAG` failure-driven graph rewriting, and `DyLAN` `AgentContributionScorer` + early-stopping gate.
5. `fluxdag/memloom_bridge.py` — Optional bridge to `MemLoomEngine` (`TopicShiftPager` + `A-MEM`) so multi-turn swarm sessions page out unrelated topics automatically.
6. `fluxdag/benchmark.py` — Deterministic offline benchmark comparing **Flat Group-Chat Swarm** vs. **Static DAG** vs. **`FluxDAG` (Dynamic DAG + CIB + Blackboard)** on token cost, latency, and recovery from injected node failures.
