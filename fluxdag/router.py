"""Complexity-aware topology router and custom DAG builder for FluxDAG v2.0."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
import re
from typing import Any

from fluxdag.graph import DynamicDAG
from fluxdag.models import DAGNode, ModelTier, OperatorType, WorkspaceMode


class TopologyType(str, Enum):
    """Execution topologies selected by ComplexityRouter."""

    FAST_PATH = "fast_path"
    PIPELINE = "pipeline"
    PARALLEL_DAG = "parallel_dag"
    HYBRID_DAG = "hybrid_dag"


@dataclass
class RoutingDecision:
    """Result of complexity estimation and topology/model-tier assignment."""

    difficulty: float
    topology: TopologyType
    planner_model_tier: str
    worker_model_tier: str
    rationale: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "difficulty": round(self.difficulty, 4),
            "topology": self.topology.value,
            "planner_model_tier": self.planner_model_tier,
            "worker_model_tier": self.worker_model_tier,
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
        "isolated",
        "atomic",
    }
)

_PARALLEL_CUES = frozenset(
    {
        "parallel",
        "concurrent",
        "concurrently",
        "simultaneously",
        "both",
        "multiple",
        "independent",
        "separately",
        "fan-out",
        "shard",
        "shards",
    }
)

_VERIFY_CUES = frozenset(
    {
        "verify",
        "test",
        "tests",
        "benchmark",
        "audit",
        "validate",
        "recovery",
        "recover",
        "regression",
        "security",
        "chaos",
        "pytest",
        "integration",
    }
)

_STEP_CUES = frozenset(
    {
        "plan",
        "design",
        "implement",
        "build",
        "refactor",
        "debug",
        "fix",
        "deploy",
        "integrate",
        "migrate",
        "analyze",
        "compare",
        "synthesize",
        "distributed",
        "async",
        "pipeline",
        "architecture",
        "performance",
        "database",
        "api",
        "dag",
        "swarm",
        "worktree",
        "lease",
    }
)


class ComplexityRouter:
    """Estimates goal difficulty d in [0, 1] and builds initial or custom DynamicDAGs."""

    def score_difficulty(self, goal: str) -> float:
        text = goal.strip().lower()
        if not text:
            return 0.0

        tokens = re.findall(r"[a-z0-9_+-]+", text)
        word_count = len(tokens)
        token_set = set(tokens)

        length_score = min(word_count / 32.0, 1.0) * 0.24
        clause_seps = text.count(",") + text.count(";") + text.count("->") + text.count("\n")
        clause_score = min(clause_seps / 4.0, 1.0) * 0.14
        constraint_hits = sum(1 for tok in tokens if tok in _CONSTRAINT_CUES)
        constraint_score = min(constraint_hits / 3.0, 1.0) * 0.18
        parallel_hits = sum(1 for tok in tokens if tok in _PARALLEL_CUES)
        parallel_score = min(parallel_hits / 2.0, 1.0) * 0.16
        step_hits = len(token_set & (_STEP_CUES | _VERIFY_CUES))
        step_score = min(step_hits / 5.0, 1.0) * 0.28

        raw = length_score + clause_score + constraint_score + parallel_score + step_score
        return round(max(0.0, min(1.0, raw)), 4)

    def route(self, goal: str) -> RoutingDecision:
        text = goal.strip().lower()
        tokens = set(re.findall(r"[a-z0-9_+-]+", text))
        difficulty = self.score_difficulty(goal)
        has_parallel = bool(tokens & _PARALLEL_CUES)
        has_verify = bool(tokens & _VERIFY_CUES)
        has_multi_clause = len(self._split_raw_items(goal)) >= 2

        if difficulty < 0.28 and not (has_verify or has_parallel):
            return RoutingDecision(
                difficulty=difficulty,
                topology=TopologyType.FAST_PATH,
                planner_model_tier=ModelTier.FAST.value,
                worker_model_tier=ModelTier.FAST.value,
                rationale=(
                    f"Low structural complexity (d={difficulty:.2f} < 0.28); "
                    "routing to 1-node fast path."
                ),
            )

        if difficulty >= 0.72 or (difficulty >= 0.56 and has_parallel and has_verify):
            return RoutingDecision(
                difficulty=difficulty,
                topology=TopologyType.HYBRID_DAG,
                planner_model_tier=ModelTier.REASONING.value,
                worker_model_tier=ModelTier.BALANCED.value,
                rationale=(
                    f"High structural complexity (d={difficulty:.2f}); "
                    "routing to Plan -> Parallel Fan-Out -> Verify -> Synthesize hybrid DAG."
                ),
            )

        if (has_parallel or has_multi_clause) and not has_verify:
            return RoutingDecision(
                difficulty=difficulty,
                topology=TopologyType.PARALLEL_DAG,
                planner_model_tier=ModelTier.REASONING.value,
                worker_model_tier=ModelTier.BALANCED.value,
                rationale=(
                    f"Parallelizable moderate complexity (d={difficulty:.2f}); "
                    "routing to Plan -> Parallel Workers -> Synthesize DAG."
                ),
            )

        return RoutingDecision(
            difficulty=difficulty,
            topology=TopologyType.PIPELINE,
            planner_model_tier=ModelTier.REASONING.value,
            worker_model_tier=ModelTier.BALANCED.value,
            rationale=(
                f"Sequential complexity (d={difficulty:.2f}); "
                "routing to Plan -> Execute -> Verify pipeline."
            ),
        )

    @staticmethod
    def _split_raw_items(goal: str) -> list[str]:
        text = goal.strip()
        # Handle numbered or bulleted lists first
        lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
        list_items = [
            re.sub(r"^(?:[-*•]|\d+[.)])\s*", "", ln).strip()
            for ln in lines
            if re.match(r"^(?:[-*•]|\d+[.)])\s+", ln)
        ]
        if len(list_items) >= 2:
            return [item for item in list_items if len(item) >= 4]

        raw_parts = re.split(
            r"\s*(?:;|->|\band\b|\bthen\b|\bplus\b|\balso\b|,(?!\s*(?:etc|e\.g\.|i\.e\.)))\s*",
            text,
            flags=re.IGNORECASE,
        )
        cleaned: list[str] = []
        for part in raw_parts:
            p = re.sub(
                r"^(?:first|second|third|next|finally|lastly)\s+",
                "",
                part.strip(),
                flags=re.IGNORECASE,
            )
            p = p.strip(" .:-")
            if len(p) >= 8:
                cleaned.append(p[0].upper() + p[1:])
        return cleaned

    def _extract_subtasks(self, goal: str, count: int = 3) -> list[str]:
        cleaned = self._split_raw_items(goal)
        unique: list[str] = []
        for item in cleaned:
            if item not in unique:
                unique.append(item)

        if len(unique) >= count:
            return unique[:count]

        defaults = [
            f"Implement core changes for: {goal[:64]}",
            "Handle edge cases, integration, and interfaces",
            "Add focused tests and run verification checks",
            "Review diffs and confirm acceptance criteria",
        ]
        while len(unique) < count:
            unique.append(defaults[len(unique) % len(defaults)])
        return unique[:count]

    def build_initial_dag(
        self,
        goal: str,
        decision: RoutingDecision,
        adapter: str = "host",
        workspace_mode: WorkspaceMode = WorkspaceMode.INHERIT,
    ) -> DynamicDAG:
        dag = DynamicDAG()

        if decision.topology == TopologyType.FAST_PATH:
            dag.add_node(
                DAGNode(
                    node_id="fast_exec",
                    goal=goal,
                    operator=OperatorType.EXECUTE,
                    model_tier=decision.worker_model_tier,
                    adapter=adapter,
                    workspace_mode=workspace_mode,
                    tools=["blackboard", "workspace"],
                    lease_keys=["artifact:fast_exec"],
                    metadata={
                        "topology": decision.topology.value,
                        "agent_name": "fast-worker",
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
                    goal=f"Scope architecture and plan execution for: {goal}",
                    operator=OperatorType.PLAN,
                    model_tier=decision.planner_model_tier,
                    adapter=adapter,
                    workspace_mode=WorkspaceMode.INHERIT,
                    tools=["blackboard"],
                    lease_keys=["artifact:plan"],
                    metadata={
                        "agent_name": "planner",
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
                    model_tier=decision.worker_model_tier,
                    adapter=adapter,
                    workspace_mode=workspace_mode,
                    tools=["blackboard", "workspace"],
                    lease_keys=["artifact:execute"],
                    metadata={
                        "agent_name": "worker",
                        "role": "Implementation Worker",
                        "lease_key": "artifact:execute",
                        "subtask_title": subtasks[0][:64],
                    },
                )
            )
            dag.add_node(
                DAGNode(
                    node_id="verify",
                    goal=f"Verify and validate: {subtasks[1]}",
                    operator=OperatorType.VERIFY,
                    model_tier=decision.worker_model_tier,
                    adapter=adapter,
                    workspace_mode=WorkspaceMode.INHERIT,
                    tools=["blackboard", "test_runner"],
                    lease_keys=["artifact:verify"],
                    metadata={
                        "agent_name": "verifier",
                        "role": "Verification Agent",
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
                    goal=f"Decompose parallel workstreams for: {goal}",
                    operator=OperatorType.PLAN,
                    model_tier=decision.planner_model_tier,
                    adapter=adapter,
                    workspace_mode=WorkspaceMode.INHERIT,
                    tools=["blackboard"],
                    lease_keys=["artifact:plan"],
                    metadata={
                        "agent_name": "planner",
                        "role": "Swarm Coordinator",
                        "lease_key": "artifact:plan",
                        "subtask_title": "Decompose Parallel Workstreams",
                    },
                )
            )
            dag.add_node(
                DAGNode(
                    node_id="exec_1",
                    goal=subtasks[0],
                    operator=OperatorType.EXECUTE,
                    model_tier=decision.worker_model_tier,
                    adapter=adapter,
                    workspace_mode=workspace_mode,
                    tools=["blackboard", "workspace"],
                    lease_keys=["artifact:exec_1"],
                    metadata={
                        "consensus_group": "parallel_workers",
                        "agent_name": "worker-1",
                        "role": "Parallel Stream 1",
                        "lease_key": "artifact:exec_1",
                        "subtask_title": subtasks[0][:64],
                    },
                )
            )
            dag.add_node(
                DAGNode(
                    node_id="exec_2",
                    goal=subtasks[1],
                    operator=OperatorType.EXECUTE,
                    model_tier=decision.worker_model_tier,
                    adapter=adapter,
                    workspace_mode=workspace_mode,
                    tools=["blackboard", "workspace"],
                    lease_keys=["artifact:exec_2"],
                    metadata={
                        "consensus_group": "parallel_workers",
                        "agent_name": "worker-2",
                        "role": "Parallel Stream 2",
                        "lease_key": "artifact:exec_2",
                        "subtask_title": subtasks[1][:64],
                    },
                )
            )
            dag.add_node(
                DAGNode(
                    node_id="synthesize",
                    goal="Synthesize parallel branch outputs into the final deliverable",
                    operator=OperatorType.SYNTHESIZE,
                    model_tier=decision.planner_model_tier,
                    adapter=adapter,
                    workspace_mode=WorkspaceMode.INHERIT,
                    tools=["blackboard"],
                    lease_keys=["artifact:synthesize"],
                    metadata={
                        "agent_name": "synthesizer",
                        "role": "Final Synthesizer",
                        "lease_key": "artifact:synthesize",
                        "subtask_title": "Synthesize Parallel Outputs",
                    },
                )
            )
            dag.add_edge("plan", "exec_1")
            dag.add_edge("plan", "exec_2")
            dag.add_edge("exec_1", "synthesize")
            dag.add_edge("exec_2", "synthesize")
            return dag

        # HYBRID_DAG
        subtasks = self._extract_subtasks(goal, count=4)
        dag.add_node(
            DAGNode(
                node_id="plan",
                goal=f"Architect boundaries, leases, and parallel tasks for: {goal}",
                operator=OperatorType.PLAN,
                model_tier=decision.planner_model_tier,
                adapter=adapter,
                workspace_mode=WorkspaceMode.INHERIT,
                tools=["blackboard"],
                lease_keys=["artifact:plan"],
                metadata={
                    "agent_name": "planner",
                    "role": "Lead Swarm Architect",
                    "lease_key": "artifact:plan",
                    "subtask_title": f"Plan: {subtasks[0][:56]}",
                },
            )
        )
        branches = [
            ("exec_core", subtasks[0], "core", "worker-core", "Core Systems Agent"),
            ("exec_edge", subtasks[1], "edge", "worker-edge", "Integration & Security Agent"),
            ("exec_spec", subtasks[2], "spec", "worker-spec", "Benchmark & Spec Agent"),
        ]
        for node_id, branch_goal, branch_name, agent_name, role in branches:
            dag.add_node(
                DAGNode(
                    node_id=node_id,
                    goal=branch_goal,
                    operator=OperatorType.EXECUTE,
                    model_tier=decision.worker_model_tier,
                    adapter=adapter,
                    workspace_mode=workspace_mode,
                    tools=["blackboard", "workspace"],
                    lease_keys=[f"artifact:{node_id}"],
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

        verify_goal = subtasks[3] if len(subtasks) > 3 else "Verify and test all branch artifacts"
        dag.add_node(
            DAGNode(
                node_id="verify",
                goal=verify_goal,
                operator=OperatorType.VERIFY,
                model_tier=decision.worker_model_tier,
                adapter=adapter,
                workspace_mode=WorkspaceMode.INHERIT,
                tools=["blackboard", "test_runner"],
                lease_keys=["artifact:verify"],
                metadata={
                    "agent_name": "verifier",
                    "role": "Verification Agent",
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
                goal="Synthesize verified branch artifacts into the final deliverable",
                operator=OperatorType.SYNTHESIZE,
                model_tier=decision.planner_model_tier,
                adapter=adapter,
                workspace_mode=WorkspaceMode.INHERIT,
                tools=["blackboard"],
                lease_keys=["artifact:synthesize"],
                metadata={
                    "agent_name": "synthesizer",
                    "role": "Final Synthesizer",
                    "lease_key": "artifact:synthesize",
                    "subtask_title": "Synthesize Final Deliverable",
                },
            )
        )
        dag.add_edge("verify", "synthesize")
        return dag

    def build_custom_dag(
        self,
        nodes_spec: list[dict[str, Any]],
        edges_spec: list[tuple[str, str]] | None = None,
        default_adapter: str = "host",
        default_workspace_mode: WorkspaceMode = WorkspaceMode.INHERIT,
    ) -> DynamicDAG:
        """Build a validated custom DynamicDAG submitted by a host agent or user."""
        if not nodes_spec:
            raise ValueError("Custom DAG requires at least one node")
        dag = DynamicDAG()
        for spec in nodes_spec:
            node_id = str(spec["node_id"]).strip()
            if not node_id:
                raise ValueError("Each node must specify a non-empty 'node_id'")
            raw_op = str(spec.get("operator", OperatorType.EXECUTE.value)).lower()
            raw_ws = str(spec.get("workspace_mode", default_workspace_mode.value)).lower()
            lease_keys = list(spec.get("lease_keys", [])) or [f"artifact:{node_id}"]
            metadata = dict(spec.get("metadata", {}))
            metadata.setdefault("agent_name", str(spec.get("agent_name", node_id)))
            metadata.setdefault("role", str(spec.get("role", raw_op.title())))
            metadata.setdefault("lease_key", lease_keys[0])
            metadata.setdefault("subtask_title", str(spec.get("goal", node_id))[:72])
            if spec.get("consensus_group"):
                metadata["consensus_group"] = spec["consensus_group"]
            node = DAGNode(
                node_id=node_id,
                goal=str(spec.get("goal", node_id)),
                operator=OperatorType(raw_op),
                model_tier=str(spec.get("model_tier", ModelTier.BALANCED.value)),
                model=spec.get("model"),
                adapter=str(spec.get("adapter", default_adapter)),
                workspace_mode=WorkspaceMode(raw_ws),
                command=spec.get("command"),
                tools=list(spec.get("tools", ["blackboard", "workspace"])),
                lease_keys=lease_keys,
                dependencies=list(spec.get("dependencies", [])),
                max_retries=int(spec.get("max_retries", 2)),
                metadata=metadata,
            )
            dag.add_node(node)

        if edges_spec is not None:
            for src, dst in edges_spec:
                dag.add_edge(src, dst)
        else:
            for node in dag.nodes.values():
                for dep_id in list(node.dependencies):
                    dag.add_edge(dep_id, node.node_id)

        return dag
