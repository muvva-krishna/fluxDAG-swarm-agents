---
title: "GPTSwarm (ICML 2024) & AFlow (2024): Language Agents as Optimizable Graphs and MCTS Workflow Search"
arxiv: "2402.16823, 2410.10762"
repos:
  - "https://github.com/metauto-ai/GPTSwarm"
  - "https://github.com/FoundationAgents/AFlow"
topic: "Graph-Based Agent Representation & Automated Workflow Optimization"
---

# GPTSwarm (`arXiv:2402.16823`) & AFlow (`arXiv:2410.10762`)

## 1. GPTSwarm: Agents as Computational Graphs
* **Core Idea:** Unifies single-agent prompting and multi-agent collaboration as a **computational Directed Acyclic Graph (DAG)** $G = (V, E)$.
  * **Nodes ($v \in V$):** Atomic operations (LLM call, tool execution, Python function, reflection step) with local prompt parameters $\theta_v$.
  * **Edges ($e \in E$):** Directed dataflow channels passing outputs from $u \rightarrow v$.
* **Two-Level Optimization:**
  1. **Node-level:** Optimizes each node's prompt/instructions.
  2. **Edge-level (Topology Optimization):** Parameterizes potential edges with learnable probabilities $P(e)$ and uses **REINFORCE** (policy gradient) over validation rewards to prune useless edges and discover sparse, high-signal topologies.
* **Swarm Composition:** Multiple independent agent graphs can be **composed into a higher-order Swarm DAG** by adding inter-agent edges.

## 2. AFlow: Automating Agentic Workflow Generation via MCTS
* **Core Idea:** Models agentic workflows as **executable Python code graphs** composed of reusable **Agentic Operators** (e.g., `Generate`, `Review`, `Revise`, `Ensemble`, `Test`).
* **Optimization Loop:**
  * Uses **Monte Carlo Tree Search (MCTS)** over the space of workflow code graphs.
  * Each MCTS expansion uses an LLM optimizer to apply **structural mutations** (add operator, swap edge, add conditional loop/branch, ensemble) guided by past execution experience and validation scores.
  * **Soft Mixed-Probability Selection:** Balances exploration of novel topologies vs. exploitation of high-scoring workflows.

## 3. Key Takeaways for `FluxDAG`
* Represent every swarm execution as an explicit **Typed Computational DAG** (`Node`, `Edge`, `Operator`) rather than ad-hoc chat loops.
* Adopt **AFlow's Operator abstraction** (`Plan`, `Execute`, `Verify`, `Synthesize`, `Diagnose`) so `TDAG`-style runtime mutations compose clean, typed primitives.
* Use **GPTSwarm's sparse edge discipline**: only connect $(u \rightarrow v)$ when $v$ strictly depends on $u$'s output contract.
