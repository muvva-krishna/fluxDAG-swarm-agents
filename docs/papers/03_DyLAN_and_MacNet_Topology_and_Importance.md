---
title: "DyLAN (COLM 2024) & MacNet (ICLR 2025): Dynamic Agent Networks & Scalable DAG Collaboration"
arxiv: "2310.02170, 2406.07155"
repos:
  - "https://github.com/SALT-NLP/DyLAN"
  - "https://github.com/OpenBMB/ChatDev/tree/macnet"
topic: "Inference-Time Agent Selection, Contribution Scoring & Topological DAG Scaling"
---

# DyLAN (`arXiv:2310.02170`) & MacNet (`arXiv:2406.07155`)

## 1. DyLAN: Dynamic LLM-Agent Network
* **Problem:** Fixed multi-agent debates waste tokens on low-performing or redundant agents and run for a fixed number of rounds even after consensus is reached.
* **Key Mechanisms:**
  1. **Multi-Layer Feed-Forward Agent Graph:** Organizes agents into layers (rounds), where an LLM **Ranker** at the end of each layer scores and selects only the top-$k$ outputs to pass forward.
  2. **Unsupervised Agent Importance Score ($I_i$):** Computes each agent's marginal contribution to downstream selected responses across layers. Low-importance agents are **pruned dynamically** at inference time.
  3. **Byzantine / Early-Stopping Consensus Gate:** Terminates execution immediately once $\ge \tau$ agents agree or verification passes, avoiding wasted rounds.

## 2. MacNet: Scaling Multi-Agent Collaboration via DAGs
* **Problem:** All-to-all chat topologies suffer $O(N^2)$ message explosion and context overflow as agent count grows.
* **Key Mechanisms:**
  1. **Topological Ordering Execution:** Executes agents along a **Directed Acyclic Graph** in topological order, allowing MacNet to scale to $>1,000$ cooperating agents without context collapse.
  2. **Localized Edge Context:** Each agent $v$ only observes outputs from its direct predecessors $N_{in}(v)$ rather than the global chat history.
  3. **Empirical Scaling Law:** Demonstrates a **logistic scaling curve**—collaboration quality rises smoothly with graph density/depth up to a saturation point when DAG topology prevents noisy broadcast chatter.

## 3. Key Takeaways for `FluxDAG`
* Implement **`AgentContributionTracker` (from DyLAN):** Track per-node verification pass rate, downstream citation/usage, and token efficiency; prune low-scoring branches and trigger **early-stop consensus gates**.
* Implement **Topological Async Scheduler (from MacNet):** Execute independent DAG frontier nodes concurrently (`asyncio`) while strictly scoping each node's input to its direct predecessor contracts $N_{in}(v)$.
