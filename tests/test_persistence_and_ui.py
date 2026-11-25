"""Tests for multi-process state persistence, Blackboard read tracking, and Futuristic Live Board UI."""

from __future__ import annotations

import json
from pathlib import Path

from fluxdag.live_board import BoardStateStore, LIVE_BOARD_HTML
from fluxdag.mcp_server import handle_rpc_request


def test_multiprocess_state_persistence_and_read_tracking(tmp_path: Path) -> None:
    state_file = tmp_path / "state.json"

    # Process 1: decompose a hybrid/pipeline goal
    s1 = BoardStateStore(state_path=state_file, persist=True)
    decomp = s1.decompose_goal(
        "Design, implement, benchmark, and verify a distributed rate-limiter microservice "
        "with Redis token-bucket state, gRPC auth interceptor, and PostgreSQL audit logging"
    )
    assert len(decomp["swarm_assignments"]) >= 3

    # Process 2: start & complete `plan`
    s2 = BoardStateStore(state_path=state_file, persist=True)
    s2.start_node("plan", agent_name="planner-hydrogen")
    s2.complete_node("plan", summary="Plan ready", artifact_content={"architecture": "token-bucket"})

    # Process 3: read `artifact:plan` via MCP with node_id, then start & complete downstream node
    s3 = BoardStateStore(state_path=state_file, persist=True)
    next_node_id = next(n["node_id"] for n in s3.snapshot()["dag"]["nodes"] if n["node_id"] != "plan")
    read_resp = handle_rpc_request(
        s3,
        {
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": {
                "name": "fluxdag_blackboard_read",
                "arguments": {"key": "artifact:plan", "node_id": next_node_id},
            },
        },
    )
    assert read_resp is not None
    assert read_resp["result"]["isError"] is False
    assert json.loads(read_resp["result"]["content"][0]["text"])["content"] == {"architecture": "token-bucket"}

    # Process 4: complete downstream node; verify plan artifact and plan -> next_node contract are preserved
    s4 = BoardStateStore(state_path=state_file, persist=True)
    s4.start_node(next_node_id, agent_name="worker-argon")
    s4.complete_node(next_node_id, summary="Implemented core", artifact_content={"status": "ok"})

    # Process 5: reload and inspect snapshot
    s5 = BoardStateStore(state_path=state_file, persist=True)
    snap = s5.snapshot()
    arts = snap["blackboard"]["artifacts"]
    assert "artifact:plan" in arts
    assert f"artifact:{next_node_id}" in arts
    assert arts["artifact:plan"][-1]["content"] == {"architecture": "token-bucket"}

    edges = {(e["source"], e["target"]): e for e in snap["dag"]["edges"]}
    assert ("plan", next_node_id) in edges
    assert edges[("plan", next_node_id)]["contract"] is not None
    assert edges[("plan", next_node_id)]["contract"]["summary"] == "Plan ready"

    # Verify read event was recorded and blackboard events were NOT exponentially duplicated
    bb_events = snap["blackboard"]["events"]
    read_events = [e for e in bb_events if e.get("type") == "artifact_read" and e.get("key") == "artifact:plan"]
    assert len(read_events) == 1
    assert read_events[0]["node_id"] == next_node_id

    # Default reader_node="host_agent" when node_id omitted
    s5.record_blackboard_read(f"artifact:{next_node_id}")
    snap2 = BoardStateStore(state_path=state_file, persist=True).snapshot()
    host_reads = [
        e for e in snap2["blackboard"]["events"]
        if e.get("type") == "artifact_read" and e.get("node_id") == "host_agent"
    ]
    assert len(host_reads) == 1


def test_futuristic_live_board_html_features() -> None:
    assert "FluxDAG Live Swarm Board" in LIVE_BOARD_HTML
    assert "#060913" in LIVE_BOARD_HTML
    assert "#00f0ff" in LIVE_BOARD_HTML
    assert "selectEdge" in LIVE_BOARD_HTML
    assert "access-stream-container" in LIVE_BOARD_HTML
    assert "Data Accessed on VersionedBlackboard" in LIVE_BOARD_HTML
    assert "Array.isArray(v) ? v[v.length - 1] : v" in LIVE_BOARD_HTML
