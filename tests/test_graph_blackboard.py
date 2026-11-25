"""Unit tests for fluxdag.graph and fluxdag.blackboard."""

import pytest

from fluxdag.blackboard import LeaseError, VersionedBlackboard
from fluxdag.graph import (
    MAX_CONTRACT_CHARS,
    MAX_CONTRACT_TOKENS,
    DAGNode,
    DynamicDAG,
    HandoffContract,
    NodeStatus,
    OperatorType,
)


def test_handoff_contract_caps_summary_and_counts_tokens() -> None:
    long_summary = "x" * 2000
    contract = HandoffContract(
        source_node="n1",
        target_node="n2",
        summary=long_summary,
        artifact_ids=["art_1"],
        confidence=0.92,
    )
    assert len(contract.summary) <= MAX_CONTRACT_CHARS
    assert contract.summary.endswith("...")
    assert contract.token_count() <= MAX_CONTRACT_TOKENS

    empty = HandoffContract(source_node="n1", target_node="n2", summary="")
    assert empty.token_count() == 0

    payload = contract.to_dict()
    assert payload["source_node"] == "n1"
    assert payload["target_node"] == "n2"
    assert payload["artifact_ids"] == ["art_1"]
    assert payload["token_count"] == contract.token_count()


def test_dynamic_dag_cycle_detection_and_duplicate_nodes() -> None:
    dag = DynamicDAG()
    dag.add_node(DAGNode(node_id="a", goal="A", operator=OperatorType.PLAN))
    dag.add_node(DAGNode(node_id="b", goal="B", operator=OperatorType.EXECUTE))
    dag.add_node(DAGNode(node_id="c", goal="C", operator=OperatorType.VERIFY))

    with pytest.raises(ValueError, match="already exists"):
        dag.add_node(DAGNode(node_id="a", goal="dup", operator=OperatorType.PLAN))

    with pytest.raises(ValueError, match="Self-loop"):
        dag.add_edge("a", "a")

    with pytest.raises(ValueError, match="does not exist"):
        dag.add_edge("a", "missing")

    dag.add_edge("a", "b")
    dag.add_edge("b", "c")

    with pytest.raises(ValueError, match="cycle"):
        dag.add_edge("c", "a")


def test_dynamic_dag_ready_nodes_and_pruned_dependencies() -> None:
    dag = DynamicDAG()
    a = dag.add_node(DAGNode(node_id="a", goal="A", operator=OperatorType.PLAN))
    b = dag.add_node(DAGNode(node_id="b", goal="B", operator=OperatorType.EXECUTE))
    c = dag.add_node(DAGNode(node_id="c", goal="C", operator=OperatorType.EXECUTE))
    d = dag.add_node(DAGNode(node_id="d", goal="D", operator=OperatorType.SYNTHESIZE))

    dag.add_edge("a", "b")
    dag.add_edge("a", "c")
    dag.add_edge("b", "d")
    dag.add_edge("c", "d")

    assert [n.node_id for n in dag.ready_nodes()] == ["a"]

    a.status = NodeStatus.DONE
    assert {n.node_id for n in dag.ready_nodes()} == {"b", "c"}

    b.status = NodeStatus.DONE
    c.status = NodeStatus.PRUNED
    # d should be ready because non-PRUNED dependency (b) is DONE and c is PRUNED.
    assert [n.node_id for n in dag.ready_nodes()] == ["d"]


def test_dynamic_dag_split_node_inserts_recovery_subgraph_and_rewires() -> None:
    dag = DynamicDAG()
    plan = dag.add_node(DAGNode(node_id="plan", goal="Plan", operator=OperatorType.PLAN))
    verify = dag.add_node(DAGNode(node_id="verify", goal="Verify", operator=OperatorType.VERIFY))
    synth = dag.add_node(DAGNode(node_id="synth", goal="Synthesize", operator=OperatorType.SYNTHESIZE))

    dag.add_edge("plan", "verify")
    dag.add_edge("verify", "synth")
    plan.status = NodeStatus.DONE

    diag, patch, retest = dag.split_node(
        "verify",
        diagnose_goal="Diagnose failure",
        patch_goal="Apply patch",
        retest_goal="Re-run verify",
    )

    assert dag.nodes["verify"].status == NodeStatus.FAILED
    assert diag.operator == OperatorType.DIAGNOSE
    assert patch.operator == OperatorType.PATCH
    assert retest.operator == OperatorType.VERIFY
    assert diag.dependencies == ["plan"]
    assert patch.dependencies == [diag.node_id]
    assert retest.dependencies == [patch.node_id]
    assert synth.dependencies == [retest.node_id]

    assert [n.node_id for n in dag.ready_nodes()] == [diag.node_id]
    assert any(e.source == retest.node_id and e.target == "synth" for e in dag.edges)


def test_dynamic_dag_prune_branch_and_short_circuit() -> None:
    dag = DynamicDAG()
    root = dag.add_node(DAGNode(node_id="root", goal="Root", operator=OperatorType.PLAN))
    b1 = dag.add_node(DAGNode(node_id="b1", goal="Branch 1", operator=OperatorType.EXECUTE))
    b2 = dag.add_node(DAGNode(node_id="b2", goal="Branch 2", operator=OperatorType.EXECUTE))
    b3 = dag.add_node(DAGNode(node_id="b3", goal="Branch 3", operator=OperatorType.EXECUTE))
    only_b2 = dag.add_node(DAGNode(node_id="only_b2", goal="Child of b2", operator=OperatorType.VERIFY))
    join = dag.add_node(DAGNode(node_id="join", goal="Join", operator=OperatorType.SYNTHESIZE))

    dag.add_edge("root", "b1")
    dag.add_edge("root", "b2")
    dag.add_edge("root", "b3")
    dag.add_edge("b2", "only_b2")
    dag.add_edge("b1", "join")
    dag.add_edge("b2", "join")

    root.status = NodeStatus.DONE
    b1.status = NodeStatus.DONE

    pruned = dag.short_circuit("b1")
    assert set(pruned) == {"b2", "only_b2", "b3"}
    assert dag.nodes["b2"].status == NodeStatus.PRUNED
    assert dag.nodes["only_b2"].status == NodeStatus.PRUNED
    assert dag.nodes["b3"].status == NodeStatus.PRUNED
    # join still has live dependency b1, so it must NOT be pruned.
    assert dag.nodes["join"].status == NodeStatus.PENDING
    assert [n.node_id for n in dag.ready_nodes()] == ["join"]

    serialized = dag.to_dict()
    assert len(serialized["nodes"]) == 6
    assert len(serialized["edges"]) == 6


def test_versioned_blackboard_leases_versioning_and_events() -> None:
    bb = VersionedBlackboard()

    assert bb.acquire_lease("spec", "node_a") is True
    assert bb.get_leases() == {"spec": "node_a"}

    # Re-acquiring by the same node is idempotent.
    assert bb.acquire_lease("spec", "node_a") is True

    # Another node cannot acquire or release or commit while locked.
    with pytest.raises(LeaseError):
        bb.acquire_lease("spec", "node_b")
    with pytest.raises(LeaseError):
        bb.release_lease("spec", "node_b")
    with pytest.raises(LeaseError):
        bb.commit_artifact("spec", "node_b", {"v": 1})

    v1 = bb.commit_artifact("spec", "node_a", {"step": 1})
    v2 = bb.commit_artifact("spec", "node_a", {"step": 2})
    assert v1.version == 1
    assert v2.version == 2
    assert v1.checksum != v2.checksum
    assert bb.read_artifact("spec", version=1) == v1
    assert bb.read_artifact("spec") == v2
    assert bb.read_artifact("spec", version=99) is None
    assert bb.read_artifact("missing") is None

    assert bb.release_lease("spec", "node_a") is True
    assert bb.release_lease("spec", "node_a") is False
    assert bb.get_leases() == {}

    # Once released, node_b can commit without acquiring or after acquiring.
    v3 = bb.commit_artifact("spec", "node_b", {"step": 3})
    assert v3.version == 3
    assert list(bb.list_artifacts().keys()) == ["spec"]

    events = bb.get_events()
    event_types = [e["type"] for e in events]
    assert "lease_acquired" in event_types
    assert "artifact_committed" in event_types
    assert "lease_released" in event_types

    snapshot = bb.to_dict()
    assert len(snapshot["artifacts"]["spec"]) == 3
    assert snapshot["latest"]["spec"]["version"] == 3
    assert len(snapshot["events"]) == len(events)
