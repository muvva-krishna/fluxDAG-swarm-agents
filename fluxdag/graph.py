"""Dynamic task DAG with sharding, TDAG split_node recovery, topological layers, and pruning."""

from __future__ import annotations

from collections import deque
from typing import Any

from fluxdag.models import (
    DAGEdge,
    DAGNode,
    HandoffContract,
    MAX_CONTRACT_CHARS,
    MAX_CONTRACT_TOKENS,
    ModelTier,
    NodeStatus,
    OperatorType,
    WorkspaceMode,
)

__all__ = [
    "DAGEdge",
    "DAGNode",
    "DynamicDAG",
    "HandoffContract",
    "MAX_CONTRACT_CHARS",
    "MAX_CONTRACT_TOKENS",
    "ModelTier",
    "NodeStatus",
    "OperatorType",
    "WorkspaceMode",
]


class DynamicDAG:
    """Mutable directed acyclic graph supporting adaptive sharding, splitting, and pruning."""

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
        """Add a directed edge `source -> target`, rejecting missing nodes, self-loops, and cycles."""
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

    def topological_layers(self) -> list[list[str]]:
        """Compute deterministic topological layers for rendering and frontier planning."""
        if not self.nodes:
            return []

        indegree: dict[str, int] = {nid: 0 for nid in self.nodes}
        adjacency: dict[str, list[str]] = {nid: [] for nid in self.nodes}
        seen_edges: set[tuple[str, str]] = set()

        for edge in self.edges:
            if edge.source in self.nodes and edge.target in self.nodes:
                key = (edge.source, edge.target)
                if key not in seen_edges:
                    seen_edges.add(key)
                    adjacency[edge.source].append(edge.target)
                    indegree[edge.target] += 1

        # Fallback: include any dependency not represented as an explicit edge
        for nid, node in self.nodes.items():
            for dep in node.dependencies:
                if dep in self.nodes and (dep, nid) not in seen_edges:
                    seen_edges.add((dep, nid))
                    adjacency[dep].append(nid)
                    indegree[nid] += 1

        layers: list[list[str]] = []
        current = [nid for nid, deg in indegree.items() if deg == 0]
        visited: set[str] = set()

        while current:
            layers.append(list(current))
            visited.update(current)
            next_layer: list[str] = []
            for nid in current:
                for nxt in adjacency[nid]:
                    indegree[nxt] -= 1
                    if indegree[nxt] == 0 and nxt not in visited:
                        next_layer.append(nxt)
            current = next_layer

        remaining = [nid for nid in self.nodes if nid not in visited]
        if remaining:
            layers.append(remaining)
        return layers

    def _unique_node_id(self, base: str) -> str:
        if base not in self.nodes:
            return base
        idx = 2
        while f"{base}_{idx}" in self.nodes:
            idx += 1
        return f"{base}_{idx}"

    def shard_node(
        self,
        base_name: str,
        tasks: list[str],
        role: str = "Shard Worker",
        operator: OperatorType = OperatorType.EXECUTE,
        model_tier: str = ModelTier.BALANCED.value,
        model: str | None = None,
        adapter: str = "host",
        workspace_mode: WorkspaceMode = WorkspaceMode.WORKTREE,
        dependencies: list[str] | None = None,
        downstream_node_id: str | None = None,
        tools: list[str] | None = None,
        consensus_group: str | None = None,
    ) -> list[DAGNode]:
        """Dynamically spawn `<base_name>-1`..`<base_name>-k` parallel shard nodes."""
        if not tasks:
            raise ValueError("Cannot shard with an empty task list")
        deps = list(dependencies or [])
        for dep_id in deps:
            if dep_id not in self.nodes:
                raise ValueError(f"Dependency node '{dep_id}' does not exist in DAG")
        if downstream_node_id is not None and downstream_node_id not in self.nodes:
            raise ValueError(f"Downstream node '{downstream_node_id}' does not exist in DAG")

        created: list[DAGNode] = []
        for idx, task_goal in enumerate(tasks, start=1):
            nid = self._unique_node_id(f"{base_name}-{idx}")
            node = DAGNode(
                node_id=nid,
                goal=task_goal,
                operator=operator,
                model_tier=model_tier,
                model=model,
                adapter=adapter,
                workspace_mode=workspace_mode,
                tools=list(tools or ["blackboard", "workspace"]),
                lease_keys=[f"artifact:{nid}"],
                dependencies=list(deps),
                metadata={
                    "agent_name": nid,
                    "role": role,
                    "shard_group": base_name,
                    "shard_index": idx,
                    "shard_total": len(tasks),
                    "lease_key": f"artifact:{nid}",
                    "subtask_title": task_goal[:72],
                    **({"consensus_group": consensus_group} if consensus_group else {}),
                },
            )
            self.add_node(node)
            for dep_id in deps:
                self.add_edge(dep_id, nid)
            if downstream_node_id is not None:
                self.add_edge(nid, downstream_node_id)
            created.append(node)
        return created

    def split_node(
        self,
        failed_node_id: str,
        diagnose_goal: str,
        patch_goal: str,
        retest_goal: str,
        error_context: str = "",
        preserve_workspace: bool = True,
    ) -> tuple[DAGNode, DAGNode, DAGNode]:
        """Insert a Diagnose -> Patch -> Retest recovery subgraph for ANY failed node."""
        if failed_node_id not in self.nodes:
            raise ValueError(f"Node '{failed_node_id}' does not exist in DAG")

        failed_node = self.nodes[failed_node_id]
        if failed_node.retry_count >= failed_node.max_retries:
            raise ValueError(
                f"Retry budget exhausted for '{failed_node_id}' "
                f"({failed_node.retry_count}/{failed_node.max_retries})"
            )

        failed_node.status = NodeStatus.FAILED
        if error_context and not failed_node.error:
            failed_node.error = error_context

        upstream_deps = [dep for dep in failed_node.dependencies if dep in self.nodes]
        diag_id = self._unique_node_id(f"{failed_node_id}__diagnose")
        patch_id = self._unique_node_id(f"{failed_node_id}__patch")
        retest_id = self._unique_node_id(f"{failed_node_id}__retest")

        ws_mode = failed_node.workspace_mode if preserve_workspace else WorkspaceMode.INHERIT
        next_retry = failed_node.retry_count + 1
        shared_meta = {
            "recovered_from": failed_node_id,
            "error_context": error_context or (failed_node.error or ""),
            "retry_attempt": next_retry,
        }

        diagnose_node = DAGNode(
            node_id=diag_id,
            goal=diagnose_goal,
            operator=OperatorType.DIAGNOSE,
            model_tier=ModelTier.BALANCED.value,
            model=failed_node.model,
            adapter=failed_node.metadata.get("diagnose_adapter", failed_node.adapter),
            workspace_mode=ws_mode,
            tools=list(failed_node.tools),
            lease_keys=[f"artifact:{diag_id}"],
            status=NodeStatus.PENDING,
            dependencies=list(upstream_deps),
            retry_count=next_retry,
            max_retries=failed_node.max_retries,
            metadata={
                **shared_meta,
                "stage": "diagnose",
                "agent_name": diag_id,
                "role": "Root-Cause Diagnostician",
                "lease_key": f"artifact:{diag_id}",
                "subtask_title": f"Diagnose: {failed_node_id}",
            },
        )
        patch_node = DAGNode(
            node_id=patch_id,
            goal=patch_goal,
            operator=OperatorType.PATCH,
            model_tier=ModelTier.BALANCED.value,
            model=failed_node.model,
            adapter=failed_node.metadata.get("patch_adapter", failed_node.adapter),
            workspace_mode=ws_mode,
            tools=list(failed_node.tools),
            lease_keys=[f"artifact:{patch_id}"],
            status=NodeStatus.PENDING,
            dependencies=[diag_id],
            retry_count=next_retry,
            max_retries=failed_node.max_retries,
            metadata={
                **shared_meta,
                "stage": "patch",
                "agent_name": patch_id,
                "role": "Targeted Patcher",
                "lease_key": f"artifact:{patch_id}",
                "subtask_title": f"Patch: {failed_node_id}",
            },
        )
        retest_node = DAGNode(
            node_id=retest_id,
            goal=retest_goal,
            operator=OperatorType.VERIFY,
            model_tier=failed_node.model_tier,
            model=failed_node.model,
            adapter=failed_node.adapter,
            workspace_mode=ws_mode,
            command=failed_node.command,
            tools=list(failed_node.tools),
            lease_keys=[f"artifact:{retest_id}"],
            status=NodeStatus.PENDING,
            dependencies=[patch_id],
            retry_count=next_retry,
            max_retries=failed_node.max_retries,
            metadata={
                **shared_meta,
                "stage": "retest",
                "retest_attempted": True,
                "agent_name": retest_id,
                "role": "Retest Verifier",
                "lease_key": f"artifact:{retest_id}",
                "subtask_title": f"Retest: {failed_node_id}",
            },
        )

        self.add_node(diagnose_node)
        self.add_node(patch_node)
        self.add_node(retest_node)

        for dep_id in upstream_deps:
            self.add_edge(dep_id, diag_id)
        self.add_edge(diag_id, patch_id)
        self.add_edge(patch_id, retest_id)

        # Rewire downstream dependents of failed_node_id to depend on retest_id.
        recovery_ids = {failed_node_id, diag_id, patch_id, retest_id}
        for node in self.nodes.values():
            if node.node_id in recovery_ids:
                continue
            if failed_node_id in node.dependencies:
                new_deps: list[str] = []
                for dep in node.dependencies:
                    mapped = retest_id if dep == failed_node_id else dep
                    if mapped not in new_deps:
                        new_deps.append(mapped)
                node.dependencies = new_deps

        for edge in self.edges:
            if edge.source == failed_node_id and edge.target not in recovery_ids:
                edge.source = retest_id

        return diagnose_node, patch_node, retest_node

    def prune_branch(self, node_id: str) -> list[str]:
        """Mark PENDING `node_id` and dependent PENDING nodes whose deps are all PRUNED."""
        if node_id not in self.nodes:
            raise ValueError(f"Node '{node_id}' does not exist in DAG")

        pruned: list[str] = []
        target = self.nodes[node_id]
        if target.status == NodeStatus.RUNNING:
            return pruned
        if target.status != NodeStatus.PRUNED:
            target.status = NodeStatus.PRUNED
            pruned.append(node_id)

        queue: deque[str] = deque([node_id])
        while queue:
            current = queue.popleft()
            for node in self.nodes.values():
                if node.status in (NodeStatus.PRUNED, NodeStatus.RUNNING, NodeStatus.DONE):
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
        """Prune remaining PENDING sibling branches sharing the same dependencies as `winner_node_id`."""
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
        """Serialize the full DAG including deterministic topological layers."""
        return {
            "nodes": [node.to_dict() for node in self.nodes.values()],
            "edges": [edge.to_dict() for edge in self.edges],
            "layers": self.topological_layers(),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DynamicDAG:
        """Reconstruct a DynamicDAG from a serialized dictionary."""
        dag = cls()
        raw_nodes = data.get("nodes", [])
        node_iter = raw_nodes.values() if isinstance(raw_nodes, dict) else raw_nodes
        for nd in node_iter:
            node = DAGNode.from_dict(nd)
            dag.nodes[node.node_id] = node
        for ed in data.get("edges", []):
            dag.edges.append(DAGEdge.from_dict(ed))
        return dag
