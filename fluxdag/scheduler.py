"""Async FluxScheduler combining MacNet frontier execution, TDAG split_node recovery, and DyLAN early-stop."""

from __future__ import annotations

import asyncio
import inspect
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Protocol, runtime_checkable

from .blackboard import VersionedBlackboard
from .graph import DAGNode, DynamicDAG, HandoffContract, NodeStatus, OperatorType
from .memloom_bridge import MemLoomBridge
from .router import ComplexityRouter, RoutingDecision, TopologyType


@dataclass
class LLMResponse:
    """Structured response returned by an LLMBackend for a single DAGNode execution."""

    content: str
    summary: str
    tokens_used: int
    confidence: float = 0.9
    status: str = "ok"
    error: str | None = None
    consensus_vote: bool = False


@runtime_checkable
class LLMBackend(Protocol):
    """Protocol for pluggable LLM backends used by FluxScheduler."""

    async def generate(
        self,
        node: DAGNode,
        predecessor_contracts: list[HandoffContract],
        blackboard_context: dict[str, Any],
        simulate_failure: bool = False,
    ) -> LLMResponse:
        """Execute a single DAGNode given minimal CIB predecessor contracts."""
        ...


class MockSwarmLLM:
    """Deterministic offline LLM backend for testing, demos, and benchmarks."""

    def __init__(self) -> None:
        self._failed_once: set[str] = set()

    def reset(self) -> None:
        """Reset per-run failure tracking state."""
        self._failed_once.clear()

    async def generate(
        self,
        node: DAGNode,
        predecessor_contracts: list[HandoffContract],
        blackboard_context: dict[str, Any],
        simulate_failure: bool = False,
    ) -> LLMResponse:
        """Deterministically simulate operator execution with optional VERIFY failure injection."""
        await asyncio.sleep(0.005)

        if (
            simulate_failure
            and node.operator == OperatorType.VERIFY
            and node.metadata.get("stage") != "retest"
            and node.node_id not in self._failed_once
        ):
            self._failed_once.add(node.node_id)
            return LLMResponse(
                content="",
                summary=f"Verification failed at {node.node_id}: contract assertion mismatch.",
                tokens_used=95,
                confidence=0.22,
                status="failed",
                error=f"Simulated verification failure on {node.node_id}",
                consensus_vote=False,
            )

        pred_refs = ", ".join(c.source_node for c in predecessor_contracts) or "root"

        if node.operator == OperatorType.PLAN:
            return LLMResponse(
                content=f"Plan for '{node.goal}' decomposed into scoped subtasks.",
                summary=f"Plan ready from {node.node_id}; scoped subtasks defined.",
                tokens_used=135,
                confidence=0.92,
            )

        if node.operator == OperatorType.EXECUTE:
            is_fast = node.node_id == "fast_exec"
            tokens = 110 if is_fast else 125
            confidence = 0.94 if node.metadata.get("consensus_group") else 0.90
            return LLMResponse(
                content=f"Executed [{node.node_id}] using inputs ({pred_refs}): {node.goal}",
                summary=f"{node.node_id} completed with verified artifact from {pred_refs}.",
                tokens_used=tokens,
                confidence=confidence,
                consensus_vote=bool(node.metadata.get("consensus_group")),
            )

        if node.operator == OperatorType.DIAGNOSE:
            return LLMResponse(
                content=f"Root cause identified for {node.metadata.get('recovered_from', 'verify')}: missing edge validation.",
                summary=f"Diagnosed root cause in {node.node_id}: missing edge validation.",
                tokens_used=90,
                confidence=0.89,
            )

        if node.operator == OperatorType.PATCH:
            return LLMResponse(
                content=f"Applied targeted patch in {node.node_id} to resolve edge validation.",
                summary=f"Patched edge validation issue in {node.node_id}.",
                tokens_used=105,
                confidence=0.91,
            )

        if node.operator == OperatorType.VERIFY:
            return LLMResponse(
                content=f"All checks passed in {node.node_id} across inputs ({pred_refs}).",
                summary=f"Verification passed in {node.node_id}.",
                tokens_used=95,
                confidence=0.95,
            )

        # OperatorType.SYNTHESIZE
        return LLMResponse(
            content=f"Synthesized final deliverable from ({pred_refs}) for goal: {node.goal}",
            summary=f"Final synthesis complete from {pred_refs}.",
            tokens_used=145,
            confidence=0.96,
        )


@dataclass
class NodeContribution:
    """Tracks DyLAN-style importance score and token usage for a single node."""

    node_id: str
    operator: str
    tokens_used: int
    confidence: float
    importance_score: float
    consensus_vote: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize contribution record to dictionary."""
        return {
            "node_id": self.node_id,
            "operator": self.operator,
            "tokens_used": self.tokens_used,
            "confidence": round(self.confidence, 4),
            "importance_score": round(self.importance_score, 4),
            "consensus_vote": self.consensus_vote,
        }


class AgentContributionTracker:
    """Tracks per-node DyLAN importance scores, token consumption, and consensus gating."""

    def __init__(self) -> None:
        self.records: dict[str, NodeContribution] = {}

    def record(
        self,
        node_id: str,
        operator: OperatorType,
        tokens_used: int,
        confidence: float,
        importance_score: float | None = None,
        consensus_vote: bool = False,
    ) -> NodeContribution:
        """Record execution metrics and compute DyLAN-style importance score."""
        op_weight = 1.15 if operator in (OperatorType.PLAN, OperatorType.VERIFY, OperatorType.SYNTHESIZE) else 1.0
        computed_score = (
            importance_score
            if importance_score is not None
            else round(min(1.0, max(0.0, confidence * op_weight)), 4)
        )
        entry = NodeContribution(
            node_id=node_id,
            operator=operator.value,
            tokens_used=tokens_used,
            confidence=confidence,
            importance_score=computed_score,
            consensus_vote=consensus_vote,
        )
        self.records[node_id] = entry
        return entry

    def get_importance(self, node_id: str) -> float:
        """Return the importance score for `node_id`, defaulting to 1.0 if unseen."""
        rec = self.records.get(node_id)
        return rec.importance_score if rec is not None else 1.0

    def total_tokens(self) -> int:
        """Return cumulative tokens used across all recorded nodes."""
        return sum(rec.tokens_used for rec in self.records.values())

    def check_consensus(
        self,
        node_ids: list[str],
        min_votes: int = 2,
        confidence_threshold: float = 0.88,
    ) -> str | None:
        """Return the highest-importance winner node_id if consensus gate is met."""
        eligible = [
            self.records[nid]
            for nid in node_ids
            if nid in self.records
            and self.records[nid].consensus_vote
            and self.records[nid].confidence >= confidence_threshold
        ]
        if len(eligible) < min_votes:
            return None
        winner = max(eligible, key=lambda r: (r.importance_score, r.confidence))
        return winner.node_id

    def to_dict(self) -> dict[str, Any]:
        """Serialize all tracked contributions and total tokens."""
        return {
            "total_tokens": self.total_tokens(),
            "nodes": {nid: rec.to_dict() for nid, rec in self.records.items()},
        }


@dataclass
class RunResult:
    """Complete result of a FluxScheduler.run() execution."""

    goal: str
    routing: RoutingDecision
    final_output: str
    status: str
    tokens_used: int
    group_chat_baseline_tokens: int
    token_savings_pct: float
    duration_ms: float
    nodes_executed: int
    nodes_pruned: int
    splits_triggered: int
    short_circuits_triggered: int
    dag: dict[str, Any]
    blackboard: dict[str, Any]
    contributions: dict[str, Any]
    events: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialize RunResult to a JSON-compatible dictionary."""
        return {
            "goal": self.goal,
            "routing": self.routing.to_dict(),
            "final_output": self.final_output,
            "status": self.status,
            "tokens_used": self.tokens_used,
            "group_chat_baseline_tokens": self.group_chat_baseline_tokens,
            "token_savings_pct": round(self.token_savings_pct, 2),
            "duration_ms": round(self.duration_ms, 2),
            "nodes_executed": self.nodes_executed,
            "nodes_pruned": self.nodes_pruned,
            "splits_triggered": self.splits_triggered,
            "short_circuits_triggered": self.short_circuits_triggered,
            "dag": self.dag,
            "blackboard": self.blackboard,
            "contributions": self.contributions,
            "events": list(self.events),
        }


def _estimate_group_chat_baseline_tokens(
    goal: str,
    topology: TopologyType,
    splits_triggered: int = 0,
) -> int:
    """Estimate flat O(N^2) group-chat broadcast tokens for an equivalent goal."""
    base_tokens = max(80, len(goal.split()) * 4)
    if topology == TopologyType.FAST_PATH:
        turns = 6
    elif topology == TopologyType.PIPELINE:
        turns = 10
    else:
        turns = 14
    turns += splits_triggered * 4
    # Each turn broadcasts growing shared history (~140 tokens/turn) to the active speaker.
    return sum(base_tokens + turn_idx * 140 for turn_idx in range(1, turns + 1))


class FluxScheduler:
    """Async frontier DAG scheduler with CIB contracts, TDAG split_node recovery, and DyLAN early-stop."""

    def __init__(
        self,
        llm: LLMBackend | None = None,
        router: ComplexityRouter | None = None,
        memloom_bridge: MemLoomBridge | None = None,
        max_concurrency: int = 2,
        enable_early_stop: bool = True,
        consensus_min_votes: int = 2,
        consensus_threshold: float = 0.88,
    ) -> None:
        self.llm: LLMBackend = llm or MockSwarmLLM()
        self.router: ComplexityRouter = router or ComplexityRouter()
        self.memloom_bridge: MemLoomBridge = memloom_bridge or MemLoomBridge()
        self.max_concurrency: int = max(1, max_concurrency)
        self.enable_early_stop: bool = enable_early_stop
        self.consensus_min_votes: int = max(1, consensus_min_votes)
        self.consensus_threshold: float = consensus_threshold

    async def _emit(
        self,
        events: list[dict[str, Any]],
        on_event: Callable[[dict[str, Any]], Any] | None,
        event_type: str,
        payload: dict[str, Any],
    ) -> None:
        event = {"type": event_type, **payload}
        events.append(event)
        if on_event is not None:
            res = on_event(event)
            if inspect.isawaitable(res):
                await res

    async def _execute_node(
        self,
        node: DAGNode,
        dag: DynamicDAG,
        blackboard: VersionedBlackboard,
        active_context: dict[str, Any],
        simulate_failure: bool,
    ) -> tuple[DAGNode, LLMResponse, str | None]:
        """Execute a single DAGNode with minimal CIB predecessor contracts and blackboard lease."""
        predecessor_contracts: list[HandoffContract] = []
        for dep_id in node.dependencies:
            dep_node = dag.nodes.get(dep_id)
            if dep_node is not None and dep_node.output_contract is not None:
                predecessor_contracts.append(dep_node.output_contract)

        artifact_key = f"artifact:{node.node_id}"
        blackboard.acquire_lease(artifact_key, node.node_id)
        try:
            response = await self.llm.generate(
                node=node,
                predecessor_contracts=predecessor_contracts,
                blackboard_context=active_context,
                simulate_failure=simulate_failure,
            )
            artifact_id: str | None = None
            if response.status == "ok":
                version = blackboard.commit_artifact(
                    artifact_key,
                    node.node_id,
                    {
                        "operator": node.operator.value,
                        "summary": response.summary,
                        "content": response.content,
                    },
                )
                artifact_id = version.artifact_id
            return node, response, artifact_id
        finally:
            blackboard.release_lease(artifact_key, node.node_id)

    async def run(
        self,
        goal: str,
        simulate_failure: bool = False,
        on_event: Callable[[dict[str, Any]], Any] | None = None,
    ) -> RunResult:
        """Route, build, and execute a DynamicDAG asynchronously with recovery and early stopping."""
        started = time.perf_counter()
        if isinstance(self.llm, MockSwarmLLM):
            self.llm.reset()

        blackboard = VersionedBlackboard()
        tracker = AgentContributionTracker()
        events: list[dict[str, Any]] = []

        self.memloom_bridge.ingest_goal(goal)
        active_context = self.memloom_bridge.get_active_context(goal)

        decision = self.router.route(goal)
        dag = self.router.build_initial_dag(goal, decision)

        await self._emit(
            events,
            on_event,
            "routing_completed",
            {"routing": decision.to_dict(), "node_count": len(dag.nodes)},
        )

        nodes_executed = 0
        splits_triggered = 0
        short_circuits_triggered = 0

        while True:
            ready = dag.ready_nodes()
            if not ready:
                break

            batch = ready[: self.max_concurrency]
            for node in batch:
                node.status = NodeStatus.RUNNING
                await self._emit(
                    events,
                    on_event,
                    "node_started",
                    {"node_id": node.node_id, "operator": node.operator.value, "model_tier": node.model_tier},
                )

            results = await asyncio.gather(
                *(
                    self._execute_node(node, dag, blackboard, active_context, simulate_failure)
                    for node in batch
                )
            )

            for node, response, artifact_id in results:
                nodes_executed += 1
                contrib = tracker.record(
                    node_id=node.node_id,
                    operator=node.operator,
                    tokens_used=response.tokens_used,
                    confidence=response.confidence,
                    consensus_vote=response.consensus_vote,
                )
                node.importance_score = contrib.importance_score

                if response.status != "ok":
                    node.error = response.error or response.summary
                    if (
                        node.operator == OperatorType.VERIFY
                        and not node.metadata.get("retest_attempted")
                    ):
                        diag, patch, retest = dag.split_node(
                            failed_node_id=node.node_id,
                            diagnose_goal=f"Diagnose failure on {node.node_id}: {node.error}",
                            patch_goal=f"Patch root cause from {node.node_id}",
                            retest_goal=f"Retest verification after patch for {node.node_id}",
                        )
                        retest.metadata["retest_attempted"] = True
                        splits_triggered += 1
                        await self._emit(
                            events,
                            on_event,
                            "node_split",
                            {
                                "failed_node_id": node.node_id,
                                "diagnose_id": diag.node_id,
                                "patch_id": patch.node_id,
                                "retest_id": retest.node_id,
                            },
                        )
                    else:
                        node.status = NodeStatus.FAILED
                        await self._emit(
                            events,
                            on_event,
                            "node_failed",
                            {"node_id": node.node_id, "error": node.error},
                        )
                    continue

                node.status = NodeStatus.DONE
                contract = HandoffContract(
                    source_node=node.node_id,
                    target_node="*",
                    summary=response.summary,
                    status="ok",
                    artifact_ids=[artifact_id] if artifact_id else [],
                    confidence=response.confidence,
                )
                node.output_contract = contract
                for edge in dag.edges:
                    if edge.source == node.node_id:
                        edge.contract = HandoffContract(
                            source_node=edge.source,
                            target_node=edge.target,
                            summary=response.summary,
                            status="ok",
                            artifact_ids=[artifact_id] if artifact_id else [],
                            confidence=response.confidence,
                        )

                await self._emit(
                    events,
                    on_event,
                    "node_completed",
                    {
                        "node_id": node.node_id,
                        "tokens_used": response.tokens_used,
                        "confidence": response.confidence,
                        "importance_score": contrib.importance_score,
                    },
                )

            if self.enable_early_stop:
                groups: dict[str, list[str]] = {}
                for n in dag.nodes.values():
                    group = n.metadata.get("consensus_group")
                    if group and n.status == NodeStatus.DONE:
                        groups.setdefault(str(group), []).append(n.node_id)

                for group_name, done_ids in groups.items():
                    winner_id = tracker.check_consensus(
                        done_ids,
                        min_votes=self.consensus_min_votes,
                        confidence_threshold=self.consensus_threshold,
                    )
                    if winner_id is not None:
                        pruned_ids = dag.short_circuit(winner_id)
                        if pruned_ids:
                            short_circuits_triggered += 1
                            await self._emit(
                                events,
                                on_event,
                                "short_circuit",
                                {
                                    "group": group_name,
                                    "winner_node_id": winner_id,
                                    "pruned_nodes": pruned_ids,
                                },
                            )

        done_nodes = [n for n in dag.nodes.values() if n.status == NodeStatus.DONE]
        pruned_nodes = [n for n in dag.nodes.values() if n.status == NodeStatus.PRUNED]
        failed_terminal = [
            n
            for n in dag.nodes.values()
            if n.status == NodeStatus.FAILED and n.metadata.get("retest_attempted")
        ]

        synth_node = next(
            (n for n in reversed(done_nodes) if n.operator == OperatorType.SYNTHESIZE),
            None,
        )
        final_node = synth_node or (done_nodes[-1] if done_nodes else None)
        final_output = (
            final_node.output_contract.summary
            if final_node is not None and final_node.output_contract is not None
            else f"No completed output for goal: {goal}"
        )
        status = "done" if final_node is not None and not failed_terminal else "failed"

        self.memloom_bridge.ingest_goal(goal, reply=final_output)

        tokens_used = tracker.total_tokens()
        baseline_tokens = _estimate_group_chat_baseline_tokens(
            goal=goal,
            topology=decision.topology,
            splits_triggered=splits_triggered,
        )
        savings_pct = (
            ((baseline_tokens - tokens_used) / baseline_tokens) * 100.0
            if baseline_tokens > 0
            else 0.0
        )
        duration_ms = (time.perf_counter() - started) * 1000.0

        return RunResult(
            goal=goal,
            routing=decision,
            final_output=final_output,
            status=status,
            tokens_used=tokens_used,
            group_chat_baseline_tokens=baseline_tokens,
            token_savings_pct=round(savings_pct, 2),
            duration_ms=round(duration_ms, 2),
            nodes_executed=nodes_executed,
            nodes_pruned=len(pruned_nodes),
            splits_triggered=splits_triggered,
            short_circuits_triggered=short_circuits_triggered,
            dag=dag.to_dict(),
            blackboard=blackboard.to_dict(),
            contributions=tracker.to_dict(),
            events=events,
        )

    def run_sync(
        self,
        goal: str,
        simulate_failure: bool = False,
        on_event: Callable[[dict[str, Any]], Any] | None = None,
    ) -> RunResult:
        """Synchronous convenience wrapper around `run()`."""
        return asyncio.run(self.run(goal=goal, simulate_failure=simulate_failure, on_event=on_event))
