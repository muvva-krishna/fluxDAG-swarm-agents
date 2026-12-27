"""Tests for DynamicDAG, sharding, split_node retry budgets, topological layers, and ComplexityRouter."""

from __future__ import annotations

import pytest

from fluxdag.graph import DynamicDAG
from fluxdag.models import DAGNode, HandoffContract, NodeStatus, OperatorType, WorkspaceMode
from fluxdag.router import ComplexityRouter, TopologyType


def test_all_four_topologies_reachable() -> None:
    router = ComplexityRouter()
    fast = router.route("What is HTTP 404?")
    pipe = router.route("Implement caching layer and verify edge cases")
    par = router.route("Build frontend parser and backend API client in parallel")
    hybrid = router.route(
        "Design, implement, benchmark, and verify a parallel distributed cache "
        "with strict atomic lease constraints and automated fault recovery"
    )
    assert fast.topology == TopologyType.FAST_PATH
    assert pipe.topology == TopologyType.PIPELINE
    assert par.topology == TopologyType.PARALLEL_DAG
    assert hybrid.topology == TopologyType.HYBRID_DAG


def test_router_uses_provider_agnostic_tiers() -> None:
    router = ComplexityRouter()
    for goal in ("Fix typo", "Implement feature and test", "Design and verify parallel distributed system"):
        dec = router.route(goal)
        assert dec.planner_model_tier in {"fast", "balanced", "reasoning"}
        assert dec.worker_model_tier in {"fast", "balanced", "reasoning"}


def test_cycle_detection_and_topological_layers() -> None:
    dag = DynamicDAG()
    for nid in ("a", "b", "c", "d"):
        dag.add_node(DAGNode(node_id=nid, goal=nid, operator=OperatorType.EXECUTE))
    dag.add_edge("a", "b")
    dag.add_edge("a", "c")
    dag.add_edge("b", "d")
    dag.add_edge("c", "d")

    with pytest.raises(ValueError, match="cycle"):
        dag.add_edge("d", "a")

    layers = dag.topological_layers()
    assert layers == [["a"], ["b", "c"], ["d"]]


def test_shard_node_wires_dependencies_and_barrier() -> None:
    dag = DynamicDAG()
    dag.add_node(DAGNode(node_id="plan", goal="plan", operator=OperatorType.PLAN))
    dag.add_node(DAGNode(node_id="verify", goal="verify", operator=OperatorType.VERIFY))
    shards = dag.shard_node(
        base_name="auth",
        tasks=["Add login endpoint", "Add logout endpoint", "Add refresh token"],
        dependencies=["plan"],
        downstream_node_id="verify",
        workspace_mode=WorkspaceMode.WORKTREE,
    )
    assert [s.node_id for s in shards] == ["auth-1", "auth-2", "auth-3"]
    assert all(s.dependencies == ["plan"] for s in shards)
    assert set(dag.nodes["verify"].dependencies) == {"auth-1", "auth-2", "auth-3"}


def test_split_node_any_operator_and_retry_budget() -> None:
    dag = DynamicDAG()
    dag.add_node(DAGNode(node_id="exec", goal="build", operator=OperatorType.EXECUTE, max_retries=1))
    dag.add_node(DAGNode(node_id="synth", goal="merge", operator=OperatorType.SYNTHESIZE))
    dag.add_edge("exec", "synth")

    diag, patch, retest = dag.split_node(
        failed_node_id="exec",
        diagnose_goal="diagnose exec",
        patch_goal="patch exec",
        retest_goal="retest exec",
        error_context="AssertionError: boom",
    )
    assert dag.nodes["exec"].status == NodeStatus.FAILED
    assert dag.nodes["synth"].dependencies == [retest.node_id]
    assert diag.metadata["error_context"] == "AssertionError: boom"
    assert retest.retry_count == 1

    # Retest now has retry_count == max_retries == 1, so splitting again must fail cleanly.
    with pytest.raises(ValueError, match="Retry budget exhausted"):
        dag.split_node(retest.node_id, "d2", "p2", "r2")


def test_handoff_contract_truncation_and_custom_dag() -> None:
    c = HandoffContract(source_node="a", target_node="b", summary="x" * 2000)
    assert len(c.summary) == 1200
    assert c.token_count() == 300

    router = ComplexityRouter()
    dag = router.build_custom_dag(
        nodes_spec=[
            {"node_id": "n1", "goal": "One", "operator": "plan"},
            {"node_id": "n2", "goal": "Two", "operator": "execute", "dependencies": ["n1"]},
        ]
    )
    assert dag.topological_layers() == [["n1"], ["n2"]]
    restored = DynamicDAG.from_dict(dag.to_dict())
    assert list(restored.nodes) == ["n1", "n2"]
