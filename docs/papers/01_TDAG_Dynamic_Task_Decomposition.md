---
title: "TDAG: A Multi-Agent Framework based on Dynamic Task Decomposition and Agent Generation"
arxiv: "2402.10178"
repo: "https://github.com/yxwang8775/TDAG"
topic: "Dynamic Task Decomposition & Runtime Agent Synthesis"
---

# TDAG (`arXiv:2402.10178`)

## 1. Core Problem Solved
Static upfront task decomposition (e.g., Plan-and-Solve, HuggingGPT) fails on multi-stage real-world tasks because:
1. **Error Propagation:** An error or unexpected observation in Step $k$ invalidates the assumptions of Steps $k+1 \dots n$ planned at $t=0$.
2. **Rigid Role Assignment:** Fixed agent personas ("Coder", "Reviewer") cannot adapt when a subtask requires a specialized toolset or constraint profile discovered mid-execution.

## 2. Architecture & Mechanisms
1. **Dynamic Task Decomposition (Frontier-Only Rewriting):**
   - Decomposes the goal into a sequence/DAG of subtasks, but **recalibrates the remaining unexecuted frontier** after each subtask completes or fails.
   - Supports runtime **Node Split** (inserting `Diagnose -> Patch -> Retest` when verification fails) and **Subgraph Pruning** (canceling obsolete downstream subtasks when an earlier step discovers a shortcut or state change).
2. **Dynamic Agent Generation:**
   - Instead of fixed static agents, TDAG synthesizes a **subtask-specific agent** on the fly by binding:
     - Tailored system instructions derived from the subtask specification
     - Only the subset of tool documents relevant to that subtask
     - Retrieved examples from an **incremental skill library** (storing successful past subtask-agent-tool trajectories).

## 3. Data Structures & Primitives for `FluxDAG`
- `SubtaskNode`: `(node_id, goal, status, dependencies, assigned_agent_spec, retry_budget, result_contract)`
- `GraphMutation`: `SPLIT_NODE`, `PRUNE_BRANCH`, `INJECT_VERIFIER`, `SHORT_CIRCUIT`
- `SkillLibrary`: Stores `(task_pattern, tool_subset, prompt_template, success_score)` for zero-shot/few-shot agent instantiation.

## 4. Limitations (What `FluxDAG` Must Improve)
- TDAG's decomposition is largely sequential/tree-based rather than a full parallel DAG with **Information-Bottlenecked edges** (`GoAgent`/`MacNet`).
- Lacks **Difficulty-Aware Routing (`DAAO`)**—it runs the full decomposition overhead even on trivial 1-step queries.
- Lacks **Virtual Context Paging (`MemLoom`)**—sub-agents can accumulate bloated prompt histories across retries.
