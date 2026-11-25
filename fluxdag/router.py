"""DAAO-inspired complexity scoring and AdaptOrch O(|V|+|E|) DAG topology routing."""

from __future__ import annotations

import re
from dataclasses import dataclass
from enum import Enum
from typing import Any

from .graph import DAGNode, DynamicDAG, OperatorType


class TopologyType(str, Enum):
    """Supported execution topologies selected by ComplexityRouter."""

    FAST_PATH = "fast_path"
    PIPELINE = "pipeline"
    PARALLEL_DAG = "parallel_dag"
    HYBRID_DAG = "hybrid_dag"


@dataclass
class RoutingDecision:
    """Result of complexity estimation and topology/model-tier assignment."""

    difficulty: float
    topology: TopologyType
    planner_model: str
    worker_model: str
    rationale: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize the routing decision to a JSON-compatible dictionary."""
        return {
            "difficulty": round(self.difficulty, 4),
            "topology": self.topology.value,
            "planner_model": self.planner_model,
            "worker_model": self.worker_model,
            "rationale": self.rationale,
        }


_CONSTRAINT_CUES = frozenset(
    {
        "must",
        "ensure",
        "without",
        "only",
        "strict",
        "constraint",
        "before",
        "after",
        "unless",
        "except",
        "require",
        "requires",
        "required",
        "guarantee",
        "under",
        "within",
    }
)

_CONJUNCTION_CUES = frozenset(
    {
        "and",
        "also",
        "plus",
        "additionally",
        "both",
        "while",
        "meanwhile",
        "parallel",
        "concurrent",
        "multiple",
        "then",
    }
)

_STEP_TOOL_VERIFY_CUES = frozenset(
    {
        "plan",
        "design",
        "implement",
        "build",
        "refactor",
        "test",
        "verify",
        "benchmark",
        "audit",
        "debug",
        "fix",
        "deploy",
        "integrate",
        "migrate",
        "analyze",
        "compare",
        "synthesize",
        "validate",
        "recovery",
        "recover",
        "distributed",
        "async",
        "pipeline",
        "architecture",
        "security",
        "performance",
        "database",
        "api",
        "dag",
        "swarm",
        "blackboard",
        "lease",
    }
)


class ComplexityRouter:
    """Estimates query difficulty d in [0, 1] and constructs an initial DynamicDAG."""

    def score_difficulty(self, goal: str) -> float:
        """Compute heuristic structural complexity in [0.0, 1.0]."""
        text = goal.strip().lower()
        if not text:
            return 0.0

        tokens = re.findall(r"[a-z0-9_+-]+", text)
        word_count = len(tokens)
        token_set = set(tokens)

        # Length contribution: saturates around 35+ words
        length_score = min(word_count / 35.0, 1.0) * 0.25

        # Punctuation / clause separators
        clause_seps = text.count(",") + text.count(";") + text.count("->") + text.count("\n")
        clause_score = min(clause_seps / 4.0, 1.0) * 0.15

        # Constraint cues
        constraint_hits = sum(1 for tok in tokens if tok in _CONSTRAINT_CUES)
        constraint_score = min(constraint_hits / 3.0, 1.0) * 0.20

        # Conjunction / fan-out cues
        conjunction_hits = sum(1 for tok in tokens if tok in _CONJUNCTION_CUES)
        conjunction_score = min(conjunction_hits / 3.0, 1.0) * 0.15

        # Multi-step / tool / verification cues
        cue_hits = len(token_set & _STEP_TOOL_VERIFY_CUES)
        cue_score = min(cue_hits / 5.0, 1.0) * 0.25

        raw = length_score + clause_score + constraint_score + conjunction_score + cue_score
        return round(max(0.0, min(1.0, raw)), 4)

    def route(self, goal: str) -> RoutingDecision:
        """Assign topology and model tiers based on difficulty score."""
        difficulty = self.score_difficulty(goal)

        if difficulty < 0.3:
            return RoutingDecision(
                difficulty=difficulty,
                topology=TopologyType.FAST_PATH,
                planner_model="hydrogen",
                worker_model="hydrogen",
                rationale=(
                    f"Low structural complexity (d={difficulty:.2f} < 0.30); "
                    "routing to 1-node Hydrogen fast path."
                ),
            )

        if difficulty < 0.7:
            return RoutingDecision(
                difficulty=difficulty,
                topology=TopologyType.PIPELINE,
                planner_model="argon",
                worker_model="hydrogen",
                rationale=(
                    f"Moderate complexity (0.30 <= d={difficulty:.2f} < 0.70); "
                    "routing to 3-node Plan -> Execute -> Verify pipeline."
                ),
            )

        return RoutingDecision(
            difficulty=difficulty,
            topology=TopologyType.HYBRID_DAG,
            planner_model="argon",
            worker_model="hydrogen",
            rationale=(
                f"High structural complexity (d={difficulty:.2f} >= 0.70); "
                "routing to Plan -> Parallel Fan-Out -> Verify -> Synthesize hybrid DAG."
            ),
        )

    def _extract_subtasks(self, goal: str, count: int = 3) -> list[str]:
        """Split a compound goal into distinct, non-repeating subtask descriptions."""
        raw_parts = re.split(
            r"\s*(?:,|;|\band\b|\bthen\b|\bfurthermore\b|\bplus\b|\balso\b)\s*",
            goal.strip(),
            flags=re.IGNORECASE,
        )
        cleaned: list[str] = []
        for part in raw_parts:
            p = re.sub(r"^(?:first|second|third|next|finally|lastly)\s+", "", part.strip(), flags=re.IGNORECASE)
            p = p.strip(" .:-")
            if len(p) >= 8:
                cleaned.append(p[0].upper() + p[1:])

        # Merge overly tiny fragments or deduplicate while preserving order
        unique: list[str] = []
        for item in cleaned:
            if item not in unique:
                unique.append(item)

        if len(unique) >= count:
            return unique[:count]

        defaults = [
            f"Implement core architecture for: {goal[:60]}",
            f"Implement security, edge-case handling & integration",
            f"Benchmark performance & prepare verification suite",
        ]
        while len(unique) < count:
            unique.append(defaults[len(unique) % len(defaults)])
        return unique[:count]

    def build_initial_dag(self, goal: str, decision: RoutingDecision) -> DynamicDAG:
        """Construct the initial DynamicDAG with distinct subtasks and agent assignments."""
        dag = DynamicDAG()

        if decision.topology == TopologyType.FAST_PATH:
            dag.add_node(
                DAGNode(
                    node_id="fast_exec",
                    goal=goal,
                    operator=OperatorType.EXECUTE,
                    model_tier=decision.worker_model,
                    tools=["blackboard"],
                    metadata={
                        "topology": decision.topology.value,
                        "agent_name": "fast-worker-hydrogen",
                        "role": "Fast-Path Executor",
                        "lease_key": "artifact:fast_exec",
                        "subtask_title": goal[:72],
                    },
                )
            )
            return dag

        if decision.topology == TopologyType.PIPELINE:
            subtasks = self._extract_subtasks(goal, count=2)
            dag.add_node(
                DAGNode(
                    node_id="plan",
                    goal=f"Architect execution plan: {subtasks[0]}",
                    operator=OperatorType.PLAN,
                    model_tier=decision.planner_model,
                    tools=["blackboard"],
                    metadata={
                        "agent_name": "planner-argon",
                        "role": "Lead Architect",
                        "lease_key": "artifact:plan",
                        "subtask_title": f"Plan: {subtasks[0][:56]}",
                    },
                )
            )
            dag.add_node(
                DAGNode(
                    node_id="execute",
                    goal=subtasks[0],
                    operator=OperatorType.EXECUTE,
                    model_tier=decision.worker_model,
                    tools=["blackboard", "workspace"],
                    metadata={
                        "agent_name": "worker-hydrogen",
                        "role": "Implementation Worker",
                        "lease_key": "artifact:execute",
                        "subtask_title": subtasks[0][:64],
                    },
                )
            )
            dag.add_node(
                DAGNode(
                    node_id="verify",
                    goal=f"Verify & validate: {subtasks[1]}",
                    operator=OperatorType.VERIFY,
                    model_tier=decision.worker_model,
                    tools=["blackboard", "test_runner"],
                    metadata={
                        "agent_name": "verifier-hydrogen",
                        "role": "QA & Verification Agent",
                        "lease_key": "artifact:verify",
                        "subtask_title": f"Verify: {subtasks[1][:56]}",
                    },
                )
            )
            dag.add_edge("plan", "execute")
            dag.add_edge("execute", "verify")
            return dag

        if decision.topology == TopologyType.PARALLEL_DAG:
            subtasks = self._extract_subtasks(goal, count=2)
            dag.add_node(
                DAGNode(
                    node_id="plan",
                    goal=f"Decompose parallel workstreams for: {goal[:72]}",
                    operator=OperatorType.PLAN,
                    model_tier=decision.planner_model,
                    tools=["blackboard"],
                    metadata={
                        "agent_name": "planner-argon",
                        "role": "Swarm Coordinator",
                        "lease_key": "artifact:plan",
                        "subtask_title": "Decompose Parallel Workstreams",
                    },
                )
            )
            dag.add_node(
                DAGNode(
                    node_id="exec_primary",
                    goal=subtasks[0],
                    operator=OperatorType.EXECUTE,
                    model_tier=decision.worker_model,
                    tools=["blackboard", "workspace"],
                    metadata={
                        "consensus_group": "parallel_workers",
                        "agent_name": "worker-1-hydrogen",
                        "role": "Primary Stream Agent",
                        "lease_key": "artifact:exec_primary",
                        "subtask_title": subtasks[0][:64],
                    },
                )
            )
            dag.add_node(
                DAGNode(
                    node_id="exec_secondary",
                    goal=subtasks[1],
                    operator=OperatorType.EXECUTE,
                    model_tier=decision.worker_model,
                    tools=["blackboard", "workspace"],
                    metadata={
                        "consensus_group": "parallel_workers",
                        "agent_name": "worker-2-hydrogen",
                        "role": "Secondary Stream Agent",
                        "lease_key": "artifact:exec_secondary",
                        "subtask_title": subtasks[1][:64],
                    },
                )
            )
            dag.add_node(
                DAGNode(
                    node_id="synthesize",
                    goal=f"Synthesize parallel outputs into final deliverable",
                    operator=OperatorType.SYNTHESIZE,
                    model_tier=decision.planner_model,
                    tools=["blackboard"],
                    metadata={
                        "agent_name": "synthesizer-argon",
                        "role": "Final Synthesizer",
                        "lease_key": "artifact:synthesize",
                        "subtask_title": "Synthesize Parallel Outputs",
                    },
                )
            )
            dag.add_edge("plan", "exec_primary")
            dag.add_edge("plan", "exec_secondary")
            dag.add_edge("exec_primary", "synthesize")
            dag.add_edge("exec_secondary", "synthesize")
            return dag

        # HYBRID_DAG: Plan -> Parallel Fan-Out (3 distinct subtasks) -> Verify -> Synthesize
        subtasks = self._extract_subtasks(goal, count=4)
        dag.add_node(
            DAGNode(
                node_id="plan",
                goal=f"Architect system boundaries & assign parallel leases: {subtasks[0]}",
                operator=OperatorType.PLAN,
                model_tier=decision.planner_model,
                tools=["blackboard"],
                metadata={
                    "agent_name": "planner-argon",
                    "role": "Lead Swarm Architect",
                    "lease_key": "artifact:plan",
                    "subtask_title": f"Plan: {subtasks[0][:56]}",
                },
            )
        )
        branches = [
            ("exec_core", subtasks[0], "core", "worker-core-hydrogen", "Core Systems Agent"),
            ("exec_edge", subtasks[1], "edge", "worker-edge-hydrogen", "Integration & Security Agent"),
            ("exec_spec", subtasks[2], "spec", "worker-bench-hydrogen", "Benchmark & Spec Agent"),
        ]
        for node_id, branch_goal, branch_name, agent_name, role in branches:
            dag.add_node(
                DAGNode(
                    node_id=node_id,
                    goal=branch_goal,
                    operator=OperatorType.EXECUTE,
                    model_tier=decision.worker_model,
                    tools=["blackboard", "workspace"],
                    metadata={
                        "branch": branch_name,
                        "consensus_group": "hybrid_workers",
                        "agent_name": agent_name,
                        "role": role,
                        "lease_key": f"artifact:{node_id}",
                        "subtask_title": branch_goal[:64],
                    },
                )
            )
            dag.add_edge("plan", node_id)

        verify_goal = subtasks[3] if len(subtasks) > 3 else f"Verify & integration-test all branch artifacts"
        dag.add_node(
            DAGNode(
                node_id="verify",
                goal=verify_goal,
                operator=OperatorType.VERIFY,
                model_tier=decision.worker_model,
                tools=["blackboard", "test_runner"],
                metadata={
                    "agent_name": "verifier-hydrogen",
                    "role": "Verification & Chaos Agent",
                    "lease_key": "artifact:verify",
                    "subtask_title": verify_goal[:64],
                },
            )
        )
        for node_id, _, _, _, _ in branches:
            dag.add_edge(node_id, "verify")

        dag.add_node(
            DAGNode(
                node_id="synthesize",
                goal="Synthesize verified branch artifacts into final deliverable",
                operator=OperatorType.SYNTHESIZE,
                model_tier=decision.planner_model,
                tools=["blackboard"],
                metadata={
                    "agent_name": "synthesizer-argon",
                    "role": "Final Synthesizer",
                    "lease_key": "artifact:synthesize",
                    "subtask_title": "Synthesize Final Deliverable",
                },
            )
        )
        dag.add_edge("verify", "synthesize")
        return dag
