---
title: "DAAO (2025) & AdaptOrch (2026): Difficulty-Aware Routing & Task-Adaptive Topology Selection"
arxiv: "2025/2026"
topic: "Query Complexity Estimation & O(|V|+|E|) Topology Routing"
---

# DAAO (2025) & AdaptOrch (Feb 2026)

## 1. DAAO: Difficulty-Aware Agentic Orchestration
* **Problem:** Running a full multi-agent DAG on a simple query wastes 5x–10x tokens and latency, while running a single-agent pass on a hard multi-constraint task fails.
* **Key Mechanisms:**
  1. **Difficulty Estimator:** Predicts continuous query difficulty $d \in [0, 1]$ before orchestration (e.g., via lightweight classifier/VAE or heuristic structural features: constraint count, cross-domain entities, multi-step dependencies).
  2. **Query-Specific Workflow & Model Routing:**
     - **Low $d$ ($d < 0.3$):** **1-Node Fast Path** on a fast/cheap model (e.g., Hydrogen / Flash).
     - **Medium $d$ ($0.3 \le d < 0.7$):** **Compact 2–3 Node Pipeline** (Plan $\rightarrow$ Execute $\rightarrow$ Verify).
     - **High $d$ ($d \ge 0.7$):** **Full Parallel Dynamic DAG** with frontier planning on a reasoning model (Argon / Pro) and execution on worker models.

## 2. AdaptOrch: Task-Adaptive Multi-Agent Orchestration
* **Core Thesis:** As frontier LLM capabilities converge, **orchestration topology** dominates system accuracy and cost more than raw model swaps.
* **Topology Routing Algorithm ($O(|V| + |E|)$):**
  - Analyzes the initial task dependency DAG structure (parallelism width, critical path depth, coupling density) and maps it in linear time to one of four canonical coordination patterns:
    1. **Parallel Fan-Out / Fan-In** (independent subtasks, low coupling)
    2. **Sequential Pipeline** (strict linear dependencies)
    3. **Hierarchical Coordinator-Worker** (high ambiguity, needs frontier replanning)
    4. **Hybrid Dynamic DAG** (mixed parallel branches + convergence gates)

## 3. Key Takeaways for `FluxDAG`
* Add a **`ComplexityRouter` (Stage 0)** before spawning any swarm: never pay multi-agent coordination tax on trivial queries.
* Compute graph metrics (`width`, `depth`, `coupling_ratio`) in $O(|V| + |E|)$ to select the minimal sufficient topology and assign **tier-appropriate models** (e.g., Coordinator = Argon/Pro, Leaf Workers = Hydrogen/Flash).
