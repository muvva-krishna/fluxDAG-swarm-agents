"""Dynamic task DAG, handoff contracts, and adaptive graph mutations for FluxDAG."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


MAX_CONTRACT_CHARS = 1200
MAX_CONTRACT_TOKENS = 300


class NodeStatus(str, Enum):
    """Execution lifecycle status of a DAG node."""

    PENDING = "pending"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
    PRUNED = "pruned"


class OperatorType(str, Enum):
    """Typed cognitive operator executed by a DAG node."""

    PLAN = "plan"
    EXECUTE = "execute"
    VERIFY = "verify"
    DIAGNOSE = "diagnose"
    PATCH = "patch"
    SYNTHESIZE = "synthesize"


def _truncate_summary(text: str, max_chars: int = MAX_CONTRACT_CHARS) -> str:
    """Cap a handoff summary to at most `max_chars` characters (~300 tokens)."""
    if len(text) <= max_chars:
        return text
    if max_chars <= 3:
        return text[:max_chars]
    return text[: max_chars - 3] + "..."


@dataclass
class HandoffContract:
    """Compact Cognitive Information Bottleneck (CIB) handoff between nodes."""

    source_node: str
    target_node: str
    summary: str
    status: str = "ok"
    artifact_ids: list[str] = field(default_factory=list)
    confidence: float = 1.0

    def __post_init__(self) -> None:
        self.summary = _truncate_summary(self.summary, MAX_CONTRACT_CHARS)

    def token_count(self) -> int:
        """Estimate token count of the summary using a 4-chars-per-token heuristic."""
        if not self.summary:
            return 0
        return (len(self.summary) + 3) // 4

    def to_dict(self) -> dict[str, Any]:
        """Serialize the contract to a JSON-compatible dictionary."""
        return {
            "source_node": self.source_node,
            "target_node": self.target_node,
            "summary": self.summary,
            "status": self.status,
            "artifact_ids": list(self.artifact_ids),
            "confidence": self.confidence,
            "token_count": self.token_count(),
        }


@dataclass
class DAGNode:
    """A single executable unit inside a DynamicDAG."""

    node_id: str
    goal: str
    operator: OperatorType
    model_tier: str = "argon"
    tools: list[str] = field(default_factory=list)
    status: NodeStatus = NodeStatus.PENDING
    dependencies: list[str] = field(default_factory=list)
    output_contract: HandoffContract | None = None
    importance_score: float = 1.0
    error: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize the node to a JSON-compatible dictionary."""
        return {
            "node_id": self.node_id,
            "goal": self.goal,
            "operator": self.operator.value if isinstance(self.operator, Enum) else str(self.operator),
            "model_tier": self.model_tier,
            "tools": list(self.tools),
            "status": self.status.value if isinstance(self.status, Enum) else str(self.status),
            "dependencies": list(self.dependencies),
            "output_contract": self.output_contract.to_dict() if self.output_contract else None,
            "importance_score": self.importance_score,
            "error": self.error,
            "metadata": dict(self.metadata),
        }


@dataclass
class DAGEdge:
    """Directed dependency edge between two DAG nodes with an optional handoff contract."""

    source: str
    target: str
    contract: HandoffContract | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize the edge to a JSON-compatible dictionary."""
        return {
            "source": self.source,
            "target": self.target,
            "contract": self.contract.to_dict() if self.contract else None,
        }


class DynamicDAG:
    """Mutable directed acyclic graph supporting adaptive splitting, pruning, and short-circuiting."""

    def __init__(self) -> None:
        self.nodes: dict[str, DAGNode] = {}
        self.edges: list[DAGEdge] = []

    def add_node(self, node: DAGNode) -> DAGNode:
        """Add a node to the DAG, raising ValueError if its ID already exists."""
        if node.node_id in self.nodes:
            raise ValueError(f"Node '{node.node_id}' already exists in DAG")
        self.nodes[node.node_id] = node
        return node

    def _has_path(self, start: str, goal: str) -> bool:
        """Return True if there is a directed path from `start` to `goal`."""
        visited: set[str] = set()
        queue: deque[str] = deque([start])
        while queue:
            current = queue.popleft()
            if current == goal:
                return True
            if current in visited:
                continue
            visited.add(current)
            for edge in self.edges:
                if edge.source == current and edge.target not in visited:
                    queue.append(edge.target)
        return False

    def add_edge(
        self,
        source: str,
        target: str,
        contract: HandoffContract | None = None,
    ) -> DAGEdge:
        """Add a directed edge `source -> target`, raising ValueError on missing nodes or cycles."""
        if source not in self.nodes:
            raise ValueError(f"Source node '{source}' does not exist in DAG")
        if target not in self.nodes:
            raise ValueError(f"Target node '{target}' does not exist in DAG")
        if source == target:
            raise ValueError(f"Self-loop detected on node '{source}'")
        if self._has_path(target, source):
            raise ValueError(f"Adding edge '{source}' -> '{target}' would create a cycle")

        for existing in self.edges:
            if existing.source == source and existing.target == target:
                if contract is not None:
                    existing.contract = contract
                if source not in self.nodes[target].dependencies:
                    self.nodes[target].dependencies.append(source)
                return existing

        edge = DAGEdge(source=source, target=target, contract=contract)
        self.edges.append(edge)
        if source not in self.nodes[target].dependencies:
            self.nodes[target].dependencies.append(source)
        return edge

    def ready_nodes(self) -> list[DAGNode]:
        """Return PENDING nodes whose non-PRUNED dependencies are all DONE."""
        ready: list[DAGNode] = []
        for node in self.nodes.values():
            if node.status != NodeStatus.PENDING:
                continue
            all_satisfied = True
            for dep_id in node.dependencies:
                dep_node = self.nodes.get(dep_id)
                if dep_node is None:
                    all_satisfied = False
                    break
                if dep_node.status == NodeStatus.PRUNED:
                    continue
                if dep_node.status != NodeStatus.DONE:
                    all_satisfied = False
                    break
            if all_satisfied:
                ready.append(node)
        return ready

    def _unique_node_id(self, base: str) -> str:
        """Generate a unique node_id not currently present in `self.nodes`."""
        if base not in self.nodes:
            return base
        idx = 2
        while f"{base}_{idx}" in self.nodes:
            idx += 1
        return f"{base}_{idx}"

    def split_node(
        self,
        failed_node_id: str,
        diagnose_goal: str,
        patch_goal: str,
        retest_goal: str,
    ) -> tuple[DAGNode, DAGNode, DAGNode]:
        """Insert a Diagnose -> Patch -> Retest recovery subgraph and rewire downstream dependents."""
        if failed_node_id not in self.nodes:
            raise ValueError(f"Node '{failed_node_id}' does not exist in DAG")

        failed_node = self.nodes[failed_node_id]
        failed_node.status = NodeStatus.FAILED

        upstream_deps = [dep for dep in failed_node.dependencies if dep in self.nodes]
        diag_id = self._unique_node_id(f"{failed_node_id}__diagnose")
        patch_id = self._unique_node_id(f"{failed_node_id}__patch")
        retest_id = self._unique_node_id(f"{failed_node_id}__retest")

        diagnose_node = DAGNode(
            node_id=diag_id,
            goal=diagnose_goal,
            operator=OperatorType.DIAGNOSE,
            model_tier="hydrogen",
            tools=list(failed_node.tools),
            status=NodeStatus.PENDING,
            dependencies=list(upstream_deps),
            metadata={"recovered_from": failed_node_id, "stage": "diagnose"},
        )
        patch_node = DAGNode(
            node_id=patch_id,
            goal=patch_goal,
            operator=OperatorType.PATCH,
            model_tier="hydrogen",
            tools=list(failed_node.tools),
            status=NodeStatus.PENDING,
            dependencies=[diag_id],
            metadata={"recovered_from": failed_node_id, "stage": "patch"},
        )
        retest_node = DAGNode(
            node_id=retest_id,
            goal=retest_goal,
            operator=OperatorType.VERIFY,
            model_tier=failed_node.model_tier,
            tools=list(failed_node.tools),
            status=NodeStatus.PENDING,
            dependencies=[patch_id],
            metadata={"recovered_from": failed_node_id, "stage": "retest"},
        )

        self.add_node(diagnose_node)
        self.add_node(patch_node)
        self.add_node(retest_node)

        for dep_id in upstream_deps:
            self.add_edge(dep_id, diag_id)
        self.add_edge(diag_id, patch_id)
        self.add_edge(patch_id, retest_id)

        # Rewire downstream dependents of `failed_node_id` to depend on `retest_id` instead.
        for node in self.nodes.values():
            if node.node_id in (failed_node_id, diag_id, patch_id, retest_id):
                continue
            if failed_node_id in node.dependencies:
                node.dependencies = [
                    retest_id if dep == failed_node_id else dep
                    for dep in node.dependencies
                ]

        for edge in self.edges:
            if edge.source == failed_node_id:
                edge.source = retest_id

        return diagnose_node, patch_node, retest_node

    def prune_branch(self, node_id: str) -> list[str]:
        """Mark `node_id` and any downstream nodes whose dependencies are all PRUNED as PRUNED."""
        if node_id not in self.nodes:
            raise ValueError(f"Node '{node_id}' does not exist in DAG")

        pruned: list[str] = []
        target = self.nodes[node_id]
        if target.status != NodeStatus.PRUNED:
            target.status = NodeStatus.PRUNED
            pruned.append(node_id)

        queue: deque[str] = deque([node_id])
        while queue:
            current = queue.popleft()
            for node in self.nodes.values():
                if node.status == NodeStatus.PRUNED:
                    continue
                if current not in node.dependencies:
                    continue
                if node.dependencies and all(
                    self.nodes[d].status == NodeStatus.PRUNED
                    for d in node.dependencies
                    if d in self.nodes
                ):
                    node.status = NodeStatus.PRUNED
                    pruned.append(node.node_id)
                    queue.append(node.node_id)
        return pruned

    def short_circuit(self, winner_node_id: str) -> list[str]:
        """Prune remaining PENDING sibling branches that share the same dependencies as `winner_node_id`."""
        if winner_node_id not in self.nodes:
            raise ValueError(f"Node '{winner_node_id}' does not exist in DAG")

        winner = self.nodes[winner_node_id]
        winner_deps = set(winner.dependencies)
        pruned: list[str] = []

        sibling_ids = [
            node.node_id
            for node in self.nodes.values()
            if node.node_id != winner_node_id
            and node.status == NodeStatus.PENDING
            and set(node.dependencies) == winner_deps
            and winner_node_id not in node.dependencies
        ]
        for sibling_id in sibling_ids:
            pruned.extend(self.prune_branch(sibling_id))
        return pruned

    def to_dict(self) -> dict[str, Any]:
        """Serialize the full DAG for Live Board JSON rendering."""
        return {
            "nodes": [node.to_dict() for node in self.nodes.values()],
            "edges": [edge.to_dict() for edge in self.edges],
        }
