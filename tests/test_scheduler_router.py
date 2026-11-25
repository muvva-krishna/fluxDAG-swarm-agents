"""Unit and integration tests for fluxdag.router, fluxdag.scheduler, and fluxdag.memloom_bridge."""

import asyncio

import pytest

from fluxdag.graph import NodeStatus, OperatorType
from fluxdag.memloom_bridge import MemLoomBridge
from fluxdag.router import ComplexityRouter, TopologyType
from fluxdag.scheduler import FluxScheduler


def test_complexity_router_fast_path_pipeline_and_hybrid_dag() -> None:
    router = ComplexityRouter()

    assert router.score_difficulty("") == 0.0

    simple_goal = "Summarize README"
    d_simple = router.route(simple_goal)
    assert d_simple.difficulty < 0.3
    assert d_simple.topology == TopologyType.FAST_PATH
    dag_simple = router.build_initial_dag(simple_goal, d_simple)
    assert list(dag_simple.nodes.keys()) == ["fast_exec"]

    moderate_goal = "Implement and test an API cache module, then verify performance constraints before release"
    d_mod = router.route(moderate_goal)
    assert 0.3 <= d_mod.difficulty < 0.7
    assert d_mod.topology == TopologyType.PIPELINE
    dag_mod = router.build_initial_dag(moderate_goal, d_mod)
    assert list(dag_mod.nodes.keys()) == ["plan", "execute", "verify"]

    complex_goal = (
        "Design, implement, and verify a distributed async task scheduler with "
        "blackboard lease locking, cycle detection, failure recovery, and benchmark "
        "comparison; ensure strict latency constraints and also validate API security "
        "before deployment."
    )
    d_complex = router.route(complex_goal)
    assert d_complex.difficulty >= 0.7
    assert d_complex.topology == TopologyType.HYBRID_DAG
    dag_complex = router.build_initial_dag(complex_goal, d_complex)
    assert len(dag_complex.nodes) >= 5
    operators = {n.operator for n in dag_complex.nodes.values()}
    assert OperatorType.PLAN in operators
    assert OperatorType.VERIFY in operators
    assert OperatorType.SYNTHESIZE in operators


def test_flux_scheduler_async_fast_path_and_token_savings() -> None:
    scheduler = FluxScheduler()
    events: list[dict] = []

    result = asyncio.run(
        scheduler.run("Format changelog", on_event=events.append)
    )

    assert result.status == "done"
    assert result.routing.topology == TopologyType.FAST_PATH
    assert result.nodes_executed == 1
    assert result.tokens_used > 0
    assert result.tokens_used < result.group_chat_baseline_tokens
    assert result.token_savings_pct > 0
    assert len(events) > 0


def test_flux_scheduler_tdag_split_node_recovery_on_failure() -> None:
    scheduler = FluxScheduler()
    moderate_goal = "Implement and test an API cache module, then verify performance constraints before release"

    result = asyncio.run(scheduler.run(moderate_goal, simulate_failure=True))

    assert result.status == "done"
    assert result.splits_triggered >= 1
    node_ids = {n["node_id"] for n in result.dag["nodes"]}
    assert any(nid.endswith("__diagnose") for nid in node_ids)
    assert any(nid.endswith("__patch") for nid in node_ids)
    assert any(nid.endswith("__retest") for nid in node_ids)
    assert result.tokens_used < result.group_chat_baseline_tokens


def test_flux_scheduler_dylan_early_stop_prunes_siblings() -> None:
    complex_goal = (
        "Design, implement, and verify a distributed async task scheduler with "
        "blackboard lease locking, cycle detection, failure recovery, and benchmark "
        "comparison; ensure strict latency constraints and also validate API security "
        "before deployment."
    )

    scheduler_early = FluxScheduler(enable_early_stop=True)
    res_early = asyncio.run(scheduler_early.run(complex_goal))
    assert res_early.status == "done"
    assert res_early.routing.topology == TopologyType.HYBRID_DAG
    assert res_early.short_circuits_triggered >= 1
    assert res_early.nodes_pruned >= 1
    assert any(
        n["status"] == NodeStatus.PRUNED.value for n in res_early.dag["nodes"]
    )

    scheduler_full = FluxScheduler(enable_early_stop=False)
    res_full = asyncio.run(scheduler_full.run(complex_goal))
    assert res_full.status == "done"
    assert res_full.short_circuits_triggered == 0
    assert res_full.nodes_pruned == 0
    assert res_early.tokens_used < res_full.tokens_used


def test_memloom_bridge_fallback_mode() -> None:
    bridge = MemLoomBridge(use_memloom=False)
    assert bridge.mode == "fallback"
    assert bridge.is_connected is False

    ingested = bridge.ingest_goal("Test goal", reply="Done", topic_hint="testing")
    assert ingested["mode"] == "fallback"
    ctx = bridge.get_active_context("Test")
    assert ctx["mode"] == "fallback"
    assert len(ctx["messages"]) == 2
