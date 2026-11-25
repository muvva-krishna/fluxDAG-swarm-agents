---
title: "GoAgent (2026) & Terrarium (2025): Conditional Information Bottleneck & Blackboard State Ledger"
arxiv: "2025/2026"
topic: "Information-Bottlenecked Handoffs & Lease-Locked Shared Blackboard"
---

# GoAgent (2026) & Terrarium (Oct 2025)

## 1. GoAgent: Group-of-Agents + Conditional Information Bottleneck (CIB)
* **Problem:** Even in DAGs, passing raw intermediate transcripts across edges $(u \rightarrow v)$ leaks irrelevant reasoning noise and causes quadratic token growth.
* **Key Mechanisms:**
  1. **Group-of-Agents Abstraction:** Treats cohesive collaborative subgraphs as higher-order atomic units.
  2. **Conditional Information Bottleneck (CIB) Objective:**
     - Maximizes mutual information $I(Z_{u \rightarrow v}; Y_v \mid C_v)$ between the compressed edge message $Z_{u \rightarrow v}$ and downstream target $Y_v$, while minimizing $I(Z_{u \rightarrow v}; X_u)$ (raw upstream transcript).
     - **Engineering Translation:** Every DAG edge $(u \rightarrow v)$ enforces a **typed `HandoffContract`** (structured JSON summary, artifact pointers, constraints, confidence score, and token cap $B_{\text{edge}}$)—never raw chat logs.

## 2. Terrarium: Revisiting the Blackboard Architecture
* **Problem:** Peer-to-peer messaging in multi-agent swarms duplicates shared state across every agent's context window and creates race conditions when parallel workers modify shared artifacts.
* **Key Mechanisms:**
  1. **Shared Versioned Blackboard:** A central, typed state ledger where workers read scoped slices and write versioned artifacts (`artifact_id`, `version`, `author_node`, `checksum`).
  2. **Lease Locks & Ownership:** Parallel workers acquire non-overlapping **write leases** on specific keys/files/artifacts (mirroring the non-colliding file ownership pattern used in `0c573241`), preventing clobbering and enabling deterministic replay.

## 3. Key Takeaways for `FluxDAG`
* Implement **`HandoffContract` (CIB Edge)** as the only legal data structure crossing DAG edges $(u \rightarrow v)$, capped at e.g. 200–400 tokens + Blackboard artifact IDs.
* Implement **`VersionedBlackboard`** with **lease locks** (`acquire_lease(key, node_id)`, `commit_artifact(key, version, payload)`) + full event log for **deterministic replay** and cost accounting.
* Connect directly to **`MemLoom`**: each `ContextPage` in `MemLoomEngine` can store/page-out the Blackboard's historical topic state, so multi-topic swarm sessions never pollute active worker windows.
